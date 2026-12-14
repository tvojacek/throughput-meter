// Package mtls is the shared mutual TLS setup for measurement and the Client API:
// TLS 1.3 only, only our CA is trusted, a client certificate is always required.
package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
)

// Config holds what is needed for mutual TLS on either side.
type Config struct {
	CA   *x509.CertPool  // our self-signed CA
	Cert tls.Certificate // own certificate + key
	// ServerName is the expected identity of the server (client side only).
	// Must match a SAN in the server certificate.
	ServerName string
}

// HTTP/2 is disabled on both sides: a single HTTP/1.1 stream is easier to reason
// about for throughput (no h2 flow-control windows, no multiplexing).
var nextProtos = []string{"http/1.1"}

// ServerProtocols is for http.Server.Protocols: HTTP/1.1 only. NextProtos alone is not
// enough, http.Server adds "h2" to the TLS config unless Protocols (or TLSNextProto) says
// otherwise, and a client offering only h2 would get it.
func ServerProtocols() *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	return p
}

// ClientConfig builds tls.Config for the client side:
// presents own cert, trusts only our CA, verifies server identity via ServerName.
// All fields are required, a missing one is an error (better broken than unsafe).
func ClientConfig(cfg Config) (*tls.Config, error) {
	if cfg.CA == nil {
		return nil, errors.New("tls client: CA is required")
	}
	if len(cfg.Cert.Certificate) == 0 {
		return nil, errors.New("tls client: client certificate is required")
	}
	if cfg.ServerName == "" {
		return nil, errors.New("tls client: server name is required")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      cfg.CA, // only our CA, not system roots
		Certificates: []tls.Certificate{cfg.Cert},
		ServerName:   cfg.ServerName, // checked against server cert SAN
		NextProtos:   nextProtos,
		// InsecureSkipVerify stays false: standard chain + hostname verification.
	}, nil
}

// ServerConfig builds tls.Config for the server side (Target, Client API):
// presents own cert, requires and verifies client cert signed by our CA.
func ServerConfig(cfg Config) (*tls.Config, error) {
	if cfg.CA == nil {
		return nil, errors.New("tls server: CA is required")
	}
	if len(cfg.Cert.Certificate) == 0 {
		return nil, errors.New("tls server: server certificate is required")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cfg.Cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    cfg.CA,
		NextProtos:   nextProtos,
	}, nil
}

// Load reads the CA certificate and own certificate + key (PEM files written by
// cmd/gencerts). ServerName is left empty: the client sets it per server.
func Load(caFile, certFile, keyFile string) (Config, error) {
	caPEM, err := os.ReadFile(caFile) //nolint:gosec // G304: path from operator flags or config, not untrusted input
	if err != nil {
		return Config{}, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return Config{}, fmt.Errorf("%s: no certificate found", caFile)
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return Config{}, err
	}
	return Config{CA: pool, Cert: cert}, nil
}

// CommonName returns the subject CN of the own certificate (the mTLS identity).
// It reads Cert.Leaf, which tls.LoadX509KeyPair (used by Load) fills in since Go 1.23
// (unless GODEBUG=x509keypairleaf=0). A certificate without a parsed Leaf is an error.
func (c Config) CommonName() (string, error) {
	if c.Cert.Leaf == nil {
		return "", errors.New("certificate has no parsed leaf")
	}
	return c.Cert.Leaf.Subject.CommonName, nil
}
