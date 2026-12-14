package pki

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/tvojacek/throughput-meter/internal/inventory"
)

const (
	// MeasurementCAFile is the measurement CA: targets and measurement clients (Client -> Target).
	MeasurementCAFile = "ca-measurement.crt"
	// APICAFile is the API CA: Client service API servers and API users (CLI -> Client).
	APICAFile = "ca-api.crt"

	measurementBase = "measurement" // own certificate in the measurement domain
	apiBase         = "api"         // own certificate in the API domain

	certPerm = 0o644
	keyPerm  = 0o600
	dirPerm  = 0o755 // keys are protected by keyPerm; a service sees only its own directory
)

// Every identity gets its own subdirectory with only what its service needs: own key and
// certificate plus the CA certificate(s) it verifies peers with. A service mounts only its
// directory (compose volume subpath), so it never sees another identity's key.
//
//	target/<name>/    ca-measurement.crt, measurement.crt/.key
//	client/<name>/    ca-measurement.crt, measurement.crt/.key (to targets),
//	                  ca-api.crt, api.crt/.key (its API server)
//	api-user/<name>/  ca-api.crt, api.crt/.key
//
// File names inside a directory do not contain the name, so the services have fixed default
// paths (/certs/measurement.crt, ...) and only the mounted directory says who they are.
// Both CA certificates are also written to the top level (public, informational).

// TargetDir / ClientDir / APIUserDir return the subdirectory of one identity.
func TargetDir(name string) string  { return filepath.Join(roleTarget, name) }
func ClientDir(name string) string  { return filepath.Join(roleClient, name) }
func APIUserDir(name string) string { return filepath.Join(roleAPIUser, name) }

// One top-level directory per role, one subdirectory per identity in it.
const (
	roleTarget  = "target"
	roleClient  = "client"
	roleAPIUser = "api-user"
)

// TargetFiles / ClientFiles / APIFiles / APIUserFiles return cert and key paths relative
// to the output directory. The API server certificate of a client lives in its client directory.
func TargetFiles(name string) (cert, key string)  { return files(TargetDir(name), measurementBase) }
func ClientFiles(name string) (cert, key string)  { return files(ClientDir(name), measurementBase) }
func APIFiles(name string) (cert, key string)     { return files(ClientDir(name), apiBase) }
func APIUserFiles(name string) (cert, key string) { return files(APIUserDir(name), apiBase) }

func files(dir, base string) (string, string) {
	return filepath.Join(dir, base+".crt"), filepath.Join(dir, base+".key")
}

// Set is everything gencerts issues certificates for.
//
// Two independent CAs separate the two trust domains, so a certificate stolen from one
// cannot be used in the other:
//   - measurement CA: target/<name> (ServerAuth) and client/<name> (ClientAuth);
//     targets accept only clients of this CA.
//   - API CA: api-<client> (ServerAuth, Client service API) and api-user/<name>
//     (ClientAuth, e.g. the CLI); the API accepts only API users of this CA.
type Set struct {
	Targets  []inventory.Target
	Clients  []inventory.Identity
	APIUsers []inventory.Identity
}

// Files returns all file names Replace writes for this set (relative to the output dir).
func (s Set) Files() []string {
	out := []string{MeasurementCAFile, APICAFile}
	add := func(f func(string) (string, string), name string) {
		c, k := f(name)
		out = append(out, c, k)
	}
	for _, t := range s.Targets {
		out = append(out, filepath.Join(TargetDir(t.Name), MeasurementCAFile))
		add(TargetFiles, t.Name)
	}
	for _, c := range s.Clients {
		out = append(out, filepath.Join(ClientDir(c.Name), MeasurementCAFile), filepath.Join(ClientDir(c.Name), APICAFile))
		add(ClientFiles, c.Name)
		add(APIFiles, c.Name)
	}
	for _, c := range s.APIUsers {
		out = append(out, filepath.Join(APIUserDir(c.Name), APICAFile))
		add(APIUserFiles, c.Name)
	}
	return out
}

// clean deletes the role directories (target/, client/, api-user/) in dir with everything in
// them, also identities no longer in the config and files gencerts did not write: they belong
// to gencerts. Files outside them are kept.
func clean(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() && (e.Name() == roleTarget || e.Name() == roleClient || e.Name() == roleAPIUser) {
			if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

// Result describes what Replace wrote.
type Result struct {
	Files    []string
	NotAfter time.Time
}

// Bundle is a complete set of CA and identity certificates issued in memory, not yet on disk.
type Bundle struct {
	files    []file
	notAfter time.Time
}

type file struct {
	name string // relative to the output directory
	data []byte
	perm os.FileMode
}

// Generate issues set and writes it to dir: Issue in memory, then Replace on disk. A failing
// Issue leaves dir untouched.
func Generate(dir string, set Set, validity time.Duration) (Result, error) {
	b, err := Issue(set, validity)
	if err != nil {
		return Result{}, err
	}
	return b.Replace(dir)
}

// Issue creates both CAs and all certificates of set in memory; nothing touches the disk,
// so a bad config (e.g. an invalid SAN) leaves an existing output directory as it is.
// CA keys are dropped after issuing: nobody can issue more certificates for these CAs.
func Issue(set Set, validity time.Duration) (Bundle, error) {
	ca, err := NewCA("throughput-meter measurement CA", validity)
	if err != nil {
		return Bundle{}, err
	}
	apiCA, err := NewCA("throughput-meter API CA", validity)
	if err != nil {
		return Bundle{}, err
	}
	b := &Bundle{notAfter: ca.NotAfter()}
	b.add(MeasurementCAFile, ca.CertPEM(), certPerm)
	b.add(APICAFile, apiCA.CertPEM(), certPerm)
	for _, t := range set.Targets {
		if err := b.addTarget(ca, t); err != nil {
			return Bundle{}, err
		}
	}
	for _, c := range set.Clients {
		if err := b.addClient(ca, apiCA, c); err != nil {
			return Bundle{}, err
		}
	}
	for _, c := range set.APIUsers {
		if err := b.addAPIUser(apiCA, c); err != nil {
			return Bundle{}, err
		}
	}
	return *b, nil
}

func (b *Bundle) add(name string, data []byte, perm os.FileMode) {
	b.files = append(b.files, file{name, data, perm})
}

// addPair appends the key and the certificate of one identity.
func (b *Bundle) addPair(what string, paths func(string) (string, string), name string, issue func() (Issued, error)) error {
	is, err := issue()
	if err != nil {
		return fmt.Errorf("%s %q: %w", what, name, err)
	}
	cert, key := paths(name)
	b.add(key, is.KeyPEM, keyPerm)
	b.add(cert, is.CertPEM, certPerm)
	return nil
}

func (b *Bundle) addTarget(ca *CA, t inventory.Target) error {
	b.add(filepath.Join(TargetDir(t.Name), MeasurementCAFile), ca.CertPEM(), certPerm)
	return b.addPair("target", TargetFiles, t.Name, func() (Issued, error) { return ca.IssueTarget(t) })
}

func (b *Bundle) addClient(ca, apiCA *CA, c inventory.Identity) error {
	b.add(filepath.Join(ClientDir(c.Name), MeasurementCAFile), ca.CertPEM(), certPerm)
	b.add(filepath.Join(ClientDir(c.Name), APICAFile), apiCA.CertPEM(), certPerm)
	if err := b.addPair("client", ClientFiles, c.Name, func() (Issued, error) { return ca.IssueClient(c) }); err != nil {
		return err
	}
	return b.addPair("api", APIFiles, c.Name, func() (Issued, error) { return apiCA.IssueAPIServer(c) })
}

func (b *Bundle) addAPIUser(apiCA *CA, c inventory.Identity) error {
	b.add(filepath.Join(APIUserDir(c.Name), APICAFile), apiCA.CertPEM(), certPerm)
	return b.addPair("api-user", APIUserFiles, c.Name, func() (Issued, error) { return apiCA.IssueAPIUser(c) })
}

// Replace DELETES the role directories in dir with everything in them (clean), also identities
// no longer in the config (files outside them are kept), and then writes the bundle (save). Callers check with
// VerifyExisting whether replacing is wanted. The two steps are one call on purpose: saving
// without cleaning would leave stale identities next to the new CA, cleaning without saving
// leaves no certificates at all.
// A write error leaves a partial set as it is (for diagnosis); VerifyExisting reports it and
// -force replaces it again.
func (b Bundle) Replace(dir string) (Result, error) {
	if err := os.MkdirAll(dir, dirPerm); err != nil {
		return Result{}, err
	}
	if err := clean(dir); err != nil {
		return Result{}, err
	}
	return b.save(dir)
}

// save writes every file of the bundle into dir, creating identity directories.
func (b Bundle) save(dir string) (Result, error) {
	res := Result{NotAfter: b.notAfter}
	for _, f := range b.files {
		p := filepath.Join(dir, f.name)
		if err := os.MkdirAll(filepath.Dir(p), dirPerm); err != nil {
			return res, err
		}
		if err := writeFile(p, f.data, f.perm); err != nil {
			return res, err
		}
		res.Files = append(res.Files, p)
	}
	return res, nil
}

// writeFile writes data and enforces perm also when the file already existed
// (os.WriteFile keeps permissions of an existing file).
func writeFile(path string, data []byte, perm os.FileMode) error {
	if err := os.WriteFile(path, data, perm); err != nil {
		return err
	}
	return os.Chmod(path, perm)
}
