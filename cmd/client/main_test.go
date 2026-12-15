package main

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tvojacek/throughput-meter/internal/config/configtest"
	"github.com/tvojacek/throughput-meter/internal/inventory"
	"github.com/tvojacek/throughput-meter/internal/measurement"
	"github.com/tvojacek/throughput-meter/internal/mtls"
	"github.com/tvojacek/throughput-meter/internal/pki"
)

func TestParseConfig(t *testing.T) {
	c, err := parseConfig(nil, configtest.Env(nil))
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if c.DBHost != "db" || c.QueueSize != 10 || c.DrainTimeout != 10*time.Second ||
		c.Grace != defaultGrace || c.DataTimeout != measurement.DefaultDataTimeout {
		t.Fatalf("defaults %+v", c)
	}
	c, err = parseConfig([]string{"-queue-size", "3"}, configtest.Env(map[string]string{"QUEUE_SIZE": "5", "DB_HOST": "pg"}))
	if err != nil || c.QueueSize != 3 || c.DBHost != "pg" {
		t.Fatalf("%+v %v", c, err)
	}
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
	}{
		"invalid env int":      {nil, map[string]string{"QUEUE_SIZE": "ten"}},
		"invalid env duration": {nil, map[string]string{"DRAIN_TIMEOUT": "10"}},
		"queue zero":           {[]string{"-queue-size", "0"}, nil},
		"bad port":             {[]string{"-db-port", "70000"}, nil},
		"no targets":           {[]string{"-targets", ""}, nil},
		"no api cert":          {[]string{"-api-cert", ""}, nil},
		"zero data timeout":    {[]string{"-data-timeout", "0s"}, nil},
		"negative grace":       {nil, map[string]string{"GRACE": "-1s"}},
	} {
		if _, err := parseConfig(tc.args, configtest.Env(tc.env)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestDBConnectionURLEscapesPassword(t *testing.T) {
	const password = "p@ss:/word"
	dir := t.TempDir()
	pw := filepath.Join(dir, "password")
	// The trailing newline checks that it is trimmed from the file contents.
	if err := os.WriteFile(pw, []byte(password+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := Config{DBHost: "db", DBPort: 5432, DBName: "speedtest", DBUser: "throughput_client", DBPassFile: pw}
	dsn, err := c.dbConnectionURL()
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if p, _ := u.User.Password(); p != password || u.Host != "db:5432" || u.Path != "/speedtest" {
		t.Fatalf("dsn %q", dsn)
	}

	// an IPv6 literal is bracketed, or pgx reads its last group as the port
	c.DBHost = "fd00::5"
	if dsn, err = c.dbConnectionURL(); err != nil {
		t.Fatal(err)
	}
	if u, err = url.Parse(dsn); err != nil || u.Host != "[fd00::5]:5432" {
		t.Fatalf("ipv6 dsn %q: %v", dsn, err)
	}
}

func TestNewTargetClients(t *testing.T) {
	// ClientConfig only checks that a CA and a certificate are present; no handshake happens here.
	tlsCfg := mtls.Config{CA: x509.NewCertPool(), Cert: tls.Certificate{Certificate: [][]byte{{0}}}}
	list, err := newTargetClients([]inventory.Target{
		{Name: "a", URI: "https://target-a:8443/", Description: "d"},
		{Name: "b", URI: "https://10.0.0.2"},
	}, tlsCfg)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct{ uri, serverName string }{{"https://target-a:8443", "target-a"}, {"https://10.0.0.2", "10.0.0.2"}}
	if len(list) != len(want) {
		t.Fatalf("%+v", list)
	}
	for i, w := range want {
		if list[i].URI != w.uri || list[i].HTTP == nil {
			t.Fatalf("target %d: %+v", i, list[i])
		}
		if sn := list[i].HTTP.Transport.(*http.Transport).TLSClientConfig.ServerName; sn != w.serverName {
			t.Errorf("target %d: ServerName %q, want %q", i, sn, w.serverName)
		}
	}
	for _, uri := range []string{"http://target:8443", "https:///path", "://bad"} {
		if _, err := newTargetClients([]inventory.Target{{Name: "x", URI: uri}}, tlsCfg); err == nil {
			t.Errorf("%q: expected error", uri)
		}
	}
}

// testInputsConfig generates a cert set for client "c1" and target "t1" in a temp dir and
// returns a Config pointing to it (plus targets.json and a password file).
func testInputsConfig(t *testing.T) Config {
	t.Helper()
	dir := t.TempDir()
	set := pki.Set{
		Targets: []inventory.Target{{Name: "t1", URI: "https://target-1:8443/"}},
		Clients: []inventory.Identity{{Name: "c1"}},
	}
	b, err := pki.Issue(set, pki.DefaultValidity)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Replace(dir); err != nil {
		t.Fatal(err)
	}
	targets := filepath.Join(dir, "targets.json")
	if err := os.WriteFile(targets, []byte(`[{"name":"t1","uri":"https://target-1:8443/"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	pw := filepath.Join(dir, "password")
	if err := os.WriteFile(pw, []byte("secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cert, key := pki.ClientFiles("c1")
	apiCert, apiKey := pki.APIFiles("c1")
	clientDir := pki.ClientDir("c1")
	return Config{
		Listen:           ":0",
		CAFile:           filepath.Join(dir, clientDir, pki.MeasurementCAFile),
		CertFile:         filepath.Join(dir, cert),
		KeyFile:          filepath.Join(dir, key),
		APICAFile:        filepath.Join(dir, clientDir, pki.APICAFile),
		APICertFile:      filepath.Join(dir, apiCert),
		APIKeyFile:       filepath.Join(dir, apiKey),
		TargetsFile:      targets,
		DBHost:           "db",
		DBPort:           5432,
		DBName:           "speedtest",
		DBUser:           "throughput_client",
		DBPassFile:       pw,
		QueueSize:        10,
		RandomBufferSize: 64 * 1024,
		DrainTimeout:     10 * time.Second,
		StartTimeout:     30 * time.Second,
		DataTimeout:      measurement.DefaultDataTimeout,
	}
}

func TestLoadInputs(t *testing.T) {
	c := testInputsConfig(t)
	in, err := loadInputs(c)
	if err != nil {
		t.Fatal(err)
	}
	if in.name != "c1" {
		t.Errorf("name %q, want c1", in.name)
	}
	if len(in.targets) != 1 || in.targets[0].Name != "t1" || in.targets[0].URI != "https://target-1:8443" {
		t.Fatalf("targets %+v", in.targets)
	}
	if sn := in.targets[0].HTTP.Transport.(*http.Transport).TLSClientConfig.ServerName; sn != "target-1" {
		t.Errorf("ServerName %q, want target-1", sn)
	}
	if len(in.payload) != c.RandomBufferSize {
		t.Errorf("payload %d bytes, want %d", len(in.payload), c.RandomBufferSize)
	}
	u, err := url.Parse(in.dbURL)
	if err != nil {
		t.Fatal(err)
	}
	if p, _ := u.User.Password(); p != "secret" || u.Host != "db:5432" {
		t.Errorf("db url %q", in.dbURL)
	}
	if name, err := in.apiTLS.CommonName(); err != nil || name == "" {
		t.Errorf("api certificate CN %q: %v", name, err)
	}

	c.CAFile = filepath.Join(t.TempDir(), "missing.crt")
	if _, err := loadInputs(c); err == nil {
		t.Error("missing CA file: expected error")
	}
}

func TestNewAPIServer(t *testing.T) {
	c := testInputsConfig(t)
	in, err := loadInputs(c)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := newAPIServer(c, in.apiTLS, http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	if srv.Addr != c.Listen || srv.Handler == nil || srv.ErrorLog == nil {
		t.Errorf("server %+v", srv)
	}
	if srv.TLSConfig == nil || srv.TLSConfig.ClientAuth != tls.RequireAndVerifyClientCert ||
		srv.TLSConfig.MinVersion != tls.VersionTLS13 {
		t.Errorf("tls config %+v", srv.TLSConfig)
	}
	if srv.ReadHeaderTimeout != 5*time.Second || srv.ReadTimeout != 10*time.Second ||
		srv.WriteTimeout != 30*time.Second || srv.IdleTimeout != time.Minute || srv.MaxHeaderBytes != 16<<10 {
		t.Errorf("timeouts/limits %+v", srv)
	}
}
