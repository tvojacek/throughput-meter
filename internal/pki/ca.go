package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"time"

	"github.com/tvojacek/throughput-meter/internal/inventory"
)

const (
	// DefaultValidity of CA and all leaf certificates.
	DefaultValidity = 7 * 24 * time.Hour
	// clockSkew moves NotBefore back so containers with slightly different clocks accept the cert.
	clockSkew = 5 * time.Minute

	ouTarget  = "target"
	ouClient  = "client"
	ouAPI     = "api"
	ouAPIUser = "api-user"
)

// CA is an in-memory certificate authority. Its private key is never written to disk:
// after gencerts exits nobody can issue more certificates for this CA.
type CA struct {
	cert      *x509.Certificate
	key       *ecdsa.PrivateKey
	notBefore time.Time
	notAfter  time.Time
}

// Issued is a PEM encoded certificate and its private key.
type Issued struct {
	CertPEM []byte
	KeyPEM  []byte
}

// NewCA creates a self-signed CA valid for validity. All leaves share its NotAfter.
func NewCA(commonName string, validity time.Duration) (*CA, error) {
	if validity <= 0 {
		return nil, errors.New("validity must be positive")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	ca := &CA{key: key, notBefore: now.Add(-clockSkew), notAfter: now.Add(validity)}
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             ca.notBefore,
		NotAfter:              ca.notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLen:            0,
		MaxPathLenZero:        true, // CA can sign only leaves, no intermediates
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	if ca.cert, err = x509.ParseCertificate(der); err != nil {
		return nil, err
	}
	return ca, nil
}

// CertPEM returns the CA certificate (the only CA file written to disk).
func (ca *CA) CertPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})
}

// NotAfter of the CA and of every certificate it issues.
func (ca *CA) NotAfter() time.Time { return ca.notAfter }

// IssueTarget issues a server certificate (EKU ServerAuth) for a target.
func (ca *CA) IssueTarget(t inventory.Target) (Issued, error) {
	dns, ips, err := targetSANs(t)
	if err != nil {
		return Issued{}, err
	}
	tmpl := &x509.Certificate{
		Subject:     pkix.Name{CommonName: t.Name, OrganizationalUnit: []string{ouTarget}},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    dns,
		IPAddresses: ips,
	}
	return ca.issue(tmpl)
}

// IssueClient issues a measurement client certificate (EKU ClientAuth, measurement CA).
// Identity = CN. Used only for calls to targets.
func (ca *CA) IssueClient(c inventory.Identity) (Issued, error) {
	tmpl := &x509.Certificate{
		Subject:     pkix.Name{CommonName: c.Name, OrganizationalUnit: []string{ouClient}},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	return ca.issue(tmpl)
}

// IssueAPIServer issues the API server certificate of a Client service (EKU ServerAuth,
// DNS SAN = client name, API CA): https://<name>:8443.
func (ca *CA) IssueAPIServer(c inventory.Identity) (Issued, error) {
	tmpl := &x509.Certificate{
		Subject:     pkix.Name{CommonName: c.Name, OrganizationalUnit: []string{ouAPI}},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    []string{c.Name},
	}
	return ca.issue(tmpl)
}

// IssueAPIUser issues a certificate for a caller of the Client API, e.g. the CLI
// (EKU ClientAuth, API CA). It is useless against targets (they trust only the measurement CA).
func (ca *CA) IssueAPIUser(c inventory.Identity) (Issued, error) {
	tmpl := &x509.Certificate{
		Subject:     pkix.Name{CommonName: c.Name, OrganizationalUnit: []string{ouAPIUser}},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	return ca.issue(tmpl)
}

// issue fills common fields. OU is informational only, the role is enforced by EKU.
func (ca *CA) issue(tmpl *x509.Certificate) (Issued, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return Issued{}, err
	}
	if tmpl.SerialNumber, err = randomSerial(); err != nil {
		return Issued{}, err
	}
	tmpl.NotBefore = ca.notBefore
	tmpl.NotAfter = ca.notAfter
	tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	tmpl.BasicConstraintsValid = true

	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return Issued{}, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return Issued{}, err
	}
	return Issued{
		CertPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		KeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	}, nil
}

// randomSerial returns a random 128-bit serial number.
func randomSerial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
}
