package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/tvojacek/throughput-meter/internal/inventory"
	"github.com/tvojacek/throughput-meter/internal/mtls"
)

var (
	testTargets = []inventory.Target{
		{Name: "localhost", URI: "https://localhost:8443"},
		{Name: nameTarget, URI: testTargetURL},
		{Name: "ip", URI: "https://127.0.0.1:8443"},
	}
	testClients  = []inventory.Identity{{Name: nameClient}, {Name: nameClient2}}
	testAPIUsers = []inventory.Identity{{Name: nameCLI}}
	testSet      = Set{Targets: testTargets, Clients: testClients, APIUsers: testAPIUsers}
)

func generate(t *testing.T, validity time.Duration) (string, Result) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "certs") // not existing yet: Replace must create it
	res, err := Generate(dir, testSet, validity)
	if err != nil {
		t.Fatal(err)
	}
	return dir, res
}

func readCert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		t.Fatalf("%s: no certificate PEM", path)
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestGenerateFiles(t *testing.T) {
	dir, res := generate(t, DefaultValidity)

	// every directory holds exactly what its service needs: own key, own cert, CA(s)
	want := map[string]os.FileMode{
		"ca-measurement.crt": 0o644, "ca-api.crt": 0o644,
	}
	for _, d := range []string{"target/localhost", "target/target", "target/ip"} {
		want[d+"/ca-measurement.crt"], want[d+"/measurement.crt"], want[d+"/measurement.key"] = 0o644, 0o644, 0o600
	}
	for _, d := range []string{"client/client", "client/client2"} {
		want[d+"/ca-measurement.crt"], want[d+"/measurement.crt"], want[d+"/measurement.key"] = 0o644, 0o644, 0o600
		want[d+"/ca-api.crt"], want[d+"/api.crt"], want[d+"/api.key"] = 0o644, 0o644, 0o600
	}
	want["api-user/cli/ca-api.crt"], want["api-user/cli/api.crt"], want["api-user/cli/api.key"] = 0o644, 0o644, 0o600
	got := map[string]os.FileMode{}
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		info, err := d.Info()
		if err != nil {
			return err
		}
		got[filepath.ToSlash(rel)] = info.Mode().Perm()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, want) {
		t.Errorf("files (CA keys must not be written, no key outside its directory):\n got %v\nwant %v", got, want)
	}
	if len(res.Files) != len(want) {
		t.Errorf("Result.Files has %d entries, want %d", len(res.Files), len(want))
	}
	if files := testSet.Files(); len(files) != len(want) {
		t.Errorf("Set.Files has %d entries, want %d", len(files), len(want))
	}
}

// CA copies in the subdirectories are the same CA as the top-level files.
func TestGenerateCACopies(t *testing.T) {
	dir, _ := generate(t, DefaultValidity)
	same := func(a, b string) {
		t.Helper()
		x, _ := os.ReadFile(filepath.Join(dir, a))
		y, _ := os.ReadFile(filepath.Join(dir, b))
		if len(x) == 0 || string(x) != string(y) {
			t.Errorf("%s differs from %s", b, a)
		}
	}
	same(MeasurementCAFile, filepath.Join(TargetDir(nameTarget), MeasurementCAFile))
	same(MeasurementCAFile, filepath.Join(ClientDir(nameClient), MeasurementCAFile))
	same(APICAFile, filepath.Join(ClientDir(nameClient), APICAFile))
	same(APICAFile, filepath.Join(APIUserDir(nameCLI), APICAFile))
}

// Replace deletes the role directories an earlier run left, including identities no longer in the config.
func TestGenerateCleansOldOutput(t *testing.T) {
	dir := t.TempDir()
	old := []string{
		"target/removed/ca-measurement.crt", "target/removed/measurement.key", // name no longer in config
	}
	keep := []string{"unrelated.txt", "notes/target-x.key"}
	for _, f := range append(old, keep...) {
		p := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Generate(dir, testSet, DefaultValidity); err != nil {
		t.Fatal(err)
	}
	for _, f := range append(old, "target/removed") {
		if _, err := os.Stat(filepath.Join(dir, f)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s: not removed (%v)", f, err)
		}
	}
	for _, f := range keep {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Errorf("unrelated file must stay: %v", err)
		}
	}
}

// An issuing error (bad config) must not touch an existing set: all is issued before writing.
func TestGenerateIssueErrorKeepsExisting(t *testing.T) {
	dir, _ := generate(t, DefaultValidity)
	before, err := os.ReadFile(filepath.Join(dir, MeasurementCAFile))
	if err != nil {
		t.Fatal(err)
	}
	bad := testSet
	bad.Targets = append(slices.Clone(testTargets), inventory.Target{Name: "bad", URI: "http://bad:8443"})
	if _, err = Generate(dir, bad, DefaultValidity); err == nil {
		t.Fatal("expected error for a target with http uri")
	}
	after, err := os.ReadFile(filepath.Join(dir, MeasurementCAFile))
	if err != nil || string(after) != string(before) {
		t.Fatalf("existing CA changed or removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, TargetDir("bad"))); !os.IsNotExist(err) {
		t.Fatalf("partial output written: %v", err)
	}
	if ok, _, err := VerifyExisting(dir, testSet, time.Now()); !ok || err != nil {
		t.Fatalf("existing set no longer complete: ok=%v err=%v", ok, err)
	}
}

func TestGenerateCertificateContent(t *testing.T) {
	validity := 7 * 24 * time.Hour
	before := time.Now()
	dir, res := generate(t, validity)

	ca := readCert(t, filepath.Join(dir, MeasurementCAFile))
	if !ca.IsCA || !ca.MaxPathLenZero {
		t.Error("CA: IsCA and MaxPathLen 0 expected")
	}
	if d := ca.NotAfter.Sub(before.Add(validity)); d < -time.Second || d > time.Minute {
		t.Errorf("CA NotAfter %v, want about now+%v", ca.NotAfter, validity)
	}
	if !ca.NotAfter.Equal(res.NotAfter.Truncate(time.Second)) {
		t.Errorf("Result.NotAfter %v != CA NotAfter %v", res.NotAfter, ca.NotAfter)
	}

	apiCA := readCert(t, filepath.Join(dir, APICAFile))
	if !apiCA.IsCA || apiCA.Subject.CommonName == ca.Subject.CommonName {
		t.Error("API CA must be a separate CA")
	}
	check := func(file, cn, ou string, eku ...x509.ExtKeyUsage) *x509.Certificate {
		c := readCert(t, filepath.Join(dir, file))
		ca := ca // measurement CA, api-* and api-user-* are signed by the API CA
		if ou == "api" || ou == "api-user" {
			ca = apiCA
		}
		if c.Subject.CommonName != cn {
			t.Errorf("%s: CN %q, want %q", file, c.Subject.CommonName, cn)
		}
		if len(c.Subject.OrganizationalUnit) != 1 || c.Subject.OrganizationalUnit[0] != ou {
			t.Errorf("%s: OU %v, want %q", file, c.Subject.OrganizationalUnit, ou)
		}
		if !slices.Equal(c.ExtKeyUsage, eku) {
			t.Errorf("%s: EKU %v, want %v", file, c.ExtKeyUsage, eku)
		}
		if c.IsCA {
			t.Errorf("%s: leaf must not be CA", file)
		}
		if !c.NotAfter.Equal(ca.NotAfter) {
			t.Errorf("%s: NotAfter %v differs from CA %v", file, c.NotAfter, ca.NotAfter)
		}
		if pub, ok := c.PublicKey.(*ecdsa.PublicKey); !ok || pub.Curve != elliptic.P256() {
			t.Errorf("%s: want ECDSA P-256 key", file)
		}
		if err := c.CheckSignatureFrom(ca); err != nil {
			t.Errorf("%s: not signed by CA: %v", file, err)
		}
		return c
	}

	tcFile, _ := TargetFiles(nameTarget)
	tc := check(tcFile, nameTarget, nameTarget, x509.ExtKeyUsageServerAuth)
	if err := tc.VerifyHostname(nameTarget); err != nil {
		t.Error(err)
	}
	if err := tc.VerifyHostname("localhost"); err == nil {
		t.Error("target cert must not be valid for localhost")
	}
	ipFile, _ := TargetFiles("ip")
	ip := check(ipFile, "ip", nameTarget, x509.ExtKeyUsageServerAuth)
	if err := ip.VerifyHostname("127.0.0.1"); err != nil {
		t.Error(err)
	}
	// the target name is CN only, never a SAN: it must not make the cert valid for that host
	if err := ip.VerifyHostname("ip"); err == nil || len(ip.DNSNames) != 0 {
		t.Errorf("target name must not be a SAN: %v", ip.DNSNames)
	}
	lh, _ := TargetFiles("localhost")
	if c := readCert(t, filepath.Join(dir, lh)); !slices.Equal(c.DNSNames, []string{"localhost"}) || len(c.IPAddresses) != 0 {
		t.Errorf("localhost SAN: %v %v", c.DNSNames, c.IPAddresses)
	}
	clFile, _ := ClientFiles(nameClient)
	cl := check(clFile, nameClient, nameClient, x509.ExtKeyUsageClientAuth)
	if len(cl.DNSNames)+len(cl.IPAddresses) != 0 {
		t.Error("measurement client cert should have no SAN")
	}
	apiFile, _ := APIFiles(nameClient)
	api := check(apiFile, nameClient, "api", x509.ExtKeyUsageServerAuth)
	if err := api.VerifyHostname(nameClient); err != nil || len(api.IPAddresses) != 0 {
		t.Errorf("api cert SAN: %v %v", api.DNSNames, api.IPAddresses)
	}
	if err := api.CheckSignatureFrom(ca); err == nil {
		t.Error("api cert must not be signed by the measurement CA")
	}
	ctlFile, _ := APIUserFiles(nameCLI)
	check(ctlFile, nameCLI, "api-user", x509.ExtKeyUsageClientAuth)
}

func TestGenerateSerialsUnique(t *testing.T) {
	dir, _ := generate(t, DefaultValidity)
	seen := map[string]string{}
	tc, _ := TargetFiles(nameTarget)
	ip, _ := TargetFiles("ip")
	cl, _ := ClientFiles(nameClient)
	api, _ := APIFiles(nameClient)
	ctl, _ := APIUserFiles(nameCLI)
	for _, f := range []string{MeasurementCAFile, APICAFile, tc, ip, cl, api, ctl} {
		s := readCert(t, filepath.Join(dir, f)).SerialNumber.String()
		if other, ok := seen[s]; ok {
			t.Errorf("%s and %s share serial %s", f, other, s)
		}
		seen[s] = f
	}
}

func TestGenerateInvalidValidity(t *testing.T) {
	for _, v := range []time.Duration{0, -time.Hour} {
		if _, err := Generate(t.TempDir(), testSet, v); err == nil {
			t.Errorf("validity %v: expected error", v)
		}
	}
}

// Overwriting an existing key with wrong permissions must fix them.
func TestGenerateOverwriteFixesPermissions(t *testing.T) {
	dir := t.TempDir()
	_, k := ClientFiles(nameClient)
	key := filepath.Join(dir, k)
	if err := os.MkdirAll(filepath.Dir(key), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Generate(dir, testSet, DefaultValidity); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(key)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("perm %o, want 600", info.Mode().Perm())
	}
}

// --- end to end: generated files -> measurement TLS configs -> handshake ---

func loadTLS(t *testing.T, dir, certFile, keyFile, serverName string) mtls.Config {
	t.Helper()
	return loadTLSCA(t, dir, MeasurementCAFile, certFile, keyFile, serverName)
}

func loadTLSCA(t *testing.T, dir, caFile, certFile, keyFile, serverName string) mtls.Config {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, certFile), filepath.Join(dir, keyFile))
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := os.ReadFile(filepath.Join(dir, caFile))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("bad CA PEM")
	}
	return mtls.Config{CA: pool, Cert: cert, ServerName: serverName}
}

func startServer(t *testing.T, cfg mtls.Config) *httptest.Server {
	t.Helper()
	srvCfg, err := mtls.ServerConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {}))
	srv.TLS = srvCfg
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, cfg mtls.Config, url string) error {
	t.Helper()
	clientCfg, err := mtls.ClientConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tr := &http.Transport{TLSClientConfig: clientCfg} // no proxy: Proxy is nil
	defer tr.CloseIdleConnections()
	resp, err := getCtx(t.Context(), &http.Client{Transport: tr}, url)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// Each service works with its own directory alone (what compose mounts as /certs).
func TestGeneratedCertsHandshake(t *testing.T) {
	dir, _ := generate(t, DefaultValidity)
	tCert, tKey := TargetFiles("localhost")
	srv := startServer(t, loadTLSCA(t, dir, filepath.Join(TargetDir("localhost"), MeasurementCAFile), tCert, tKey, ""))

	for _, name := range []string{nameClient, nameClient2} {
		t.Run(name, func(t *testing.T) {
			cCert, cKey := ClientFiles(name)
			if err := get(t, loadTLSCA(t, dir, filepath.Join(ClientDir(name), MeasurementCAFile), cCert, cKey, "localhost"), srv.URL); err != nil {
				t.Fatalf("handshake failed: %v", err)
			}
		})
	}
}

func TestGeneratedCertsRejects(t *testing.T) {
	dir, _ := generate(t, DefaultValidity)
	tCert, tKey := TargetFiles("localhost")
	cCert, cKey := ClientFiles(nameClient)

	t.Run("client cert as server cert", func(t *testing.T) {
		srv := startServer(t, loadTLS(t, dir, cCert, cKey, ""))
		if err := get(t, loadTLS(t, dir, cCert, cKey, "localhost"), srv.URL); err == nil {
			t.Fatal("expected failure")
		}
	})
	t.Run("target cert as client cert", func(t *testing.T) {
		srv := startServer(t, loadTLS(t, dir, tCert, tKey, ""))
		if err := get(t, loadTLS(t, dir, tCert, tKey, "localhost"), srv.URL); err == nil {
			t.Fatal("expected failure")
		}
	})
	t.Run("wrong target name", func(t *testing.T) {
		srv := startServer(t, loadTLS(t, dir, tCert, tKey, ""))
		if err := get(t, loadTLS(t, dir, cCert, cKey, nameTarget), srv.URL); err == nil {
			t.Fatal("expected failure")
		}
	})
	t.Run("client from previous run", func(t *testing.T) {
		oldDir, _ := generate(t, DefaultValidity)
		srv := startServer(t, loadTLS(t, dir, tCert, tKey, ""))
		// old client trusts only old CA and presents old cert -> both directions fail
		if err := get(t, loadTLS(t, oldDir, cCert, cKey, "localhost"), srv.URL); err == nil {
			t.Fatal("expected failure")
		}
	})
}

func TestExpiredCertsRejected(t *testing.T) {
	// validity 1ns: NotAfter is already in the past when the handshake happens
	dir, _ := generate(t, time.Nanosecond)
	tCert, tKey := TargetFiles("localhost")
	cCert, cKey := ClientFiles(nameClient)
	time.Sleep(time.Millisecond)
	srv := startServer(t, loadTLS(t, dir, tCert, tKey, ""))
	if err := get(t, loadTLS(t, dir, cCert, cKey, "localhost"), srv.URL); err == nil {
		t.Fatal("expected failure for expired certificates")
	}
}

// The two trust domains are separate: API certificates do not work against targets and
// measurement certificates do not work against the API.
func TestTrustDomainsSeparated(t *testing.T) {
	dir, _ := generate(t, DefaultValidity)
	tCert, tKey := TargetFiles("localhost")
	cCert, cKey := ClientFiles(nameClient)
	aCert, aKey := APIFiles(nameClient)
	ctlCert, ctlKey := APIUserFiles(nameCLI)

	target := startServer(t, loadTLS(t, dir, tCert, tKey, ""))
	api := startServer(t, loadTLSCA(t, dir, APICAFile, aCert, aKey, ""))
	apiURL := "https://localhost:" + api.URL[len("https://127.0.0.1:"):]

	if err := get(t, loadTLSCA(t, dir, APICAFile, ctlCert, ctlKey, nameClient), apiURL); err != nil {
		t.Fatalf("API user -> API: %v", err)
	}
	cases := map[string]error{
		// API user cert presented to a target (target trusts only the measurement CA)
		"API user -> target": get(t, loadTLSCA(t, dir, MeasurementCAFile, ctlCert, ctlKey, "localhost"), target.URL),
		// measurement client cert presented to the API (API trusts only the API CA)
		"client cert -> API": get(t, loadTLSCA(t, dir, APICAFile, cCert, cKey, nameClient), apiURL),
		// target cert presented to the API
		"target cert -> API": get(t, loadTLSCA(t, dir, APICAFile, tCert, tKey, nameClient), apiURL),
		// API server cert used as a server for measurement (client trusts only the measurement CA)
		"api cert as target": func() error {
			fake := startServer(t, loadTLSCA(t, dir, MeasurementCAFile, aCert, aKey, ""))
			return get(t, loadTLS(t, dir, cCert, cKey, nameClient), "https://localhost:"+fake.URL[len("https://127.0.0.1:"):])
		}(),
	}
	for name, err := range cases {
		if err == nil {
			t.Errorf("%s: expected TLS failure", name)
		}
	}
}
