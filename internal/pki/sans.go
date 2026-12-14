// Package pki generates the self-signed CA and mTLS certificates for targets and clients.
// Who gets a certificate comes from internal/inventory.
package pki

import (
	"net"

	"github.com/tvojacek/throughput-meter/internal/inventory"
)

// targetSANs returns Subject Alternative Names for the target certificate: only the host from
// URI (IP SAN if it parses as IP, else DNS SAN). The name goes to CN only: as a SAN it would
// make the certificate valid for whatever host that name resolves to.
func targetSANs(t inventory.Target) (dns []string, ips []net.IP, err error) {
	h, err := t.Host()
	if err != nil {
		return nil, nil, err
	}
	if ip := net.ParseIP(h); ip != nil {
		return nil, []net.IP{ip}, nil
	}
	return []string{h}, nil, nil
}
