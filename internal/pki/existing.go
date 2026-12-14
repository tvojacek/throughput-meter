package pki

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/tvojacek/throughput-meter/internal/inventory"
)

// ErrIncomplete: some but not all certificate files exist (config changed or a failed run).
var ErrIncomplete = errors.New("certificates incomplete")

// ErrInvalid: all files exist but a pair is unusable: unreadable or mismatched key,
// a certificate from another run or CA, expired, wrong usage, or a target certificate not
// valid for the host in its uri (uri changed).
var ErrInvalid = errors.New("certificates invalid")

// VerifyExisting tells whether dir already holds a complete, valid set for this config,
// i.e. whether the services can use it as it is.
// ok=true: every pair loads, its key matches, it chains to its CA copy (same CA as the
// top-level one) with the right usage and is valid now; nothing to do.
// ok=false, err=nil: none of the certificate files exists yet (fresh dir; files gencerts does
// not write are ignored), Issue + Replace may write.
// err != nil: partial (ErrIncomplete), invalid (ErrInvalid) or expired CA; only an explicit
// regeneration fixes it.
func VerifyExisting(dir string, set Set, now time.Time) (ok bool, notAfter time.Time, err error) {
	exists, err := checkComplete(dir, set.Files())
	if !exists || err != nil {
		return false, time.Time{}, err
	}
	// Both CAs are created together with the same validity, so the measurement CA decides.
	ca, err := readCertFile(filepath.Join(dir, MeasurementCAFile))
	if err != nil {
		return false, time.Time{}, err
	}
	if !now.Before(ca.NotAfter) {
		return false, ca.NotAfter, fmt.Errorf("CA expired at %s", ca.NotAfter.UTC().Format(time.RFC3339))
	}
	for _, p := range set.pairs() {
		if err := verifyPair(dir, p, now); err != nil {
			return false, ca.NotAfter, fmt.Errorf("%w: %s: %w", ErrInvalid, p.label, err)
		}
	}
	return true, ca.NotAfter, nil
}

// checkComplete: exists=false when none of files exists, ErrIncomplete when only some do.
func checkComplete(dir string, files []string) (exists bool, err error) {
	var missing []string
	for _, f := range files {
		if _, err := os.Stat(filepath.Join(dir, f)); errors.Is(err, os.ErrNotExist) {
			missing = append(missing, f)
		} else if err != nil {
			return false, err
		}
	}
	switch {
	case len(missing) == len(files):
		return false, nil
	case len(missing) > 0:
		return true, fmt.Errorf("%w: missing %v", ErrIncomplete, missing)
	}
	return true, nil
}

// pair is one key + certificate a service loads, with what it is verified against.
type pair struct {
	label     string // for errors, e.g. `target "target-1"`
	cert, key string
	caCopy    string // CA certificate in the identity's directory (what the service trusts)
	rootCA    string // top-level CA it must be identical to (same gencerts run)
	usage     x509.ExtKeyUsage
	target    *inventory.Target // targets only: certificate must be valid for its uri host
}

// pairs lists every pair of the set; mirrors what Issue writes.
func (s Set) pairs() []pair {
	var out []pair
	add := func(what, name, dir string, files func(string) (string, string), caFile string, usage x509.ExtKeyUsage, t *inventory.Target) {
		cert, key := files(name)
		out = append(out, pair{label: fmt.Sprintf("%s %q", what, name), cert: cert, key: key,
			caCopy: filepath.Join(dir, caFile), rootCA: caFile, usage: usage, target: t})
	}
	for i := range s.Targets {
		t := &s.Targets[i]
		add("target", t.Name, TargetDir(t.Name), TargetFiles, MeasurementCAFile, x509.ExtKeyUsageServerAuth, t)
	}
	for _, c := range s.Clients {
		add("client", c.Name, ClientDir(c.Name), ClientFiles, MeasurementCAFile, x509.ExtKeyUsageClientAuth, nil)
		add("api", c.Name, ClientDir(c.Name), APIFiles, APICAFile, x509.ExtKeyUsageServerAuth, nil)
	}
	for _, u := range s.APIUsers {
		add("api-user", u.Name, APIUserDir(u.Name), APIUserFiles, APICAFile, x509.ExtKeyUsageClientAuth, nil)
	}
	return out
}

// verifyPair checks one pair the way the service and its peers will use it.
func verifyPair(dir string, p pair, now time.Time) error {
	roots, err := caCopyPool(dir, p.caCopy, p.rootCA)
	if err != nil {
		return err
	}
	// parses both PEM files and checks that the key belongs to the certificate
	kp, err := tls.LoadX509KeyPair(filepath.Join(dir, p.cert), filepath.Join(dir, p.key))
	if err != nil {
		return err
	}
	leaf, err := x509.ParseCertificate(kp.Certificate[0])
	if err != nil {
		return err
	}
	opts := x509.VerifyOptions{Roots: roots, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{p.usage}}
	if p.target != nil {
		if opts.DNSName, err = p.target.Host(); err != nil { // same name, other host in uri: stale SAN
			return err
		}
	}
	_, err = leaf.Verify(opts)
	return err
}

// caCopyPool returns the CA copy of an identity directory as a pool, after checking that it
// is the same certificate as the top-level CA (not left over from another run).
func caCopyPool(dir, caCopy, rootCA string) (*x509.CertPool, error) {
	copyPEM, err := os.ReadFile(filepath.Join(dir, caCopy)) //nolint:gosec // G304: path from operator flags or config, not untrusted input
	if err != nil {
		return nil, err
	}
	rootPEM, err := os.ReadFile(filepath.Join(dir, rootCA)) //nolint:gosec // G304: path from operator flags or config, not untrusted input
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(copyPEM, rootPEM) {
		return nil, fmt.Errorf("%s differs from %s", caCopy, rootCA)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(copyPEM) {
		return nil, fmt.Errorf("%s: no PEM certificate", caCopy)
	}
	return pool, nil
}

func readCertFile(path string) (*x509.Certificate, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: path from operator flags or config, not untrusted input
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("%s: no PEM certificate", path)
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}
