package mtls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert: cert, key: key, pool: pool}
}

var serial int64 = 100

// issue returns a leaf cert; server=true -> ServerAuth with SAN localhost + 127.0.0.1.
func (ca *testCA) issue(t *testing.T, cn string, server bool) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial++
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.DNSNames = []string{testHost}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// CommonName reads the parsed Leaf; without it there is an error, no re-parsing.
func TestCommonName(t *testing.T) {
	cert := newTestCA(t).issue(t, "client", false)
	if cn, err := (Config{Cert: cert}).CommonName(); err != nil || cn != "client" {
		t.Fatalf("with leaf: CN %q, %v", cn, err)
	}
	noLeaf := tls.Certificate{Certificate: cert.Certificate, PrivateKey: cert.PrivateKey}
	if cn, err := (Config{Cert: noLeaf}).CommonName(); err == nil {
		t.Fatalf("without leaf: expected error, got CN %q", cn)
	}
}

func TestConfigRequiresFields(t *testing.T) {
	ca := newTestCA(t)
	server := ca.issue(t, "target", true)
	client := ca.issue(t, "client", false)

	clientCases := map[string]Config{
		"missing CA":          {Cert: client, ServerName: testHost},
		"missing cert":        {CA: ca.pool, ServerName: testHost},
		"missing server name": {CA: ca.pool, Cert: client},
	}
	for name, cfg := range clientCases {
		t.Run("client "+name, func(t *testing.T) {
			if _, err := ClientConfig(cfg); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	serverCases := map[string]Config{
		"missing CA":   {Cert: server},
		"missing cert": {CA: ca.pool},
	}
	for name, cfg := range serverCases {
		t.Run("server "+name, func(t *testing.T) {
			if _, err := ServerConfig(cfg); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

// Load + ClientConfig + ServerConfig give a working TLS 1.3 HTTP/1.1 mTLS connection.
func TestLoadAndHandshake(t *testing.T) {
	ca := newTestCA(t)
	dir := t.TempDir()
	writePEM(t, filepath.Join(dir, "ca.crt"), "CERTIFICATE", ca.cert.Raw)
	cc := ca.issue(t, "client", false)
	writePEM(t, filepath.Join(dir, "client.crt"), "CERTIFICATE", cc.Certificate[0])
	keyDER, err := x509.MarshalPKCS8PrivateKey(cc.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, filepath.Join(dir, "client.key"), "PRIVATE KEY", keyDER)

	loaded, err := Load(filepath.Join(dir, "ca.crt"), filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key"))
	if err != nil {
		t.Fatal(err)
	}
	if cn, cerr := loaded.CommonName(); cerr != nil || cn != "client" {
		t.Fatalf("CN %q, %v", cn, cerr)
	}

	srvTLS, err := ServerConfig(Config{CA: ca.pool, Cert: ca.issue(t, "target", true)})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, r.TLS.PeerCertificates[0].Subject.CommonName+" "+r.Proto)
	}))
	srv.TLS = srvTLS
	srv.StartTLS()
	defer srv.Close()

	loaded.ServerName = testHost
	ct, err := ClientConfig(loaded)
	if err != nil {
		t.Fatal(err)
	}
	c := &http.Client{Transport: &http.Transport{TLSClientConfig: ct}}
	resp, err := getCtx(t.Context(), c, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "client HTTP/1.1" || resp.TLS.Version != tls.VersionTLS13 {
		t.Fatalf("body %q, TLS %x", body, resp.TLS.Version)
	}
}

// http.Server adds h2 to the TLS config on its own; ServerProtocols keeps it HTTP/1.1 only,
// also for a client that offers nothing but h2.
func TestServerProtocolsNoH2(t *testing.T) {
	ca := newTestCA(t)
	srvTLS, err := ServerConfig(Config{CA: ca.pool, Cert: ca.issue(t, "target", true)})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.NotFoundHandler(), TLSConfig: srvTLS, Protocols: ServerProtocols(),
		ReadHeaderTimeout: time.Second}
	go func() { _ = srv.ServeTLS(ln, "", "") }()
	defer srv.Close()

	h2, err := ClientConfig(Config{CA: ca.pool, Cert: ca.issue(t, "client", false), ServerName: testHost})
	if err != nil {
		t.Fatal(err)
	}
	h2.NextProtos = []string{"h2"}
	conn, err := (&tls.Dialer{Config: h2}).DialContext(t.Context(), "tcp", ln.Addr().String())
	if err != nil {
		return // no common protocol: refused, which is fine too
	}
	defer conn.Close()
	if p := conn.(*tls.Conn).ConnectionState().NegotiatedProtocol; p == "h2" {
		t.Fatal("server negotiated h2")
	}
}

func TestLoadRejectsEmptyCA(t *testing.T) {
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(ca, []byte("not a cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(ca, ca, ca); err == nil {
		t.Fatal("expected error")
	}
}

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}
