package pki

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tvojacek/throughput-meter/internal/inventory"
)

func TestVerifyExisting(t *testing.T) {
	set := Set{Targets: []inventory.Target{{Name: nameTarget, URI: testTargetURL}}, Clients: []inventory.Identity{{Name: nameClient}},
		APIUsers: []inventory.Identity{{Name: nameCLI}}}
	dir := t.TempDir()
	now := time.Now()

	if ok, _, err := VerifyExisting(dir, set, now); ok || err != nil {
		t.Fatalf("empty dir: ok=%v err=%v, want generate", ok, err)
	}
	res, err := Generate(dir, set, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ok, notAfter, err := VerifyExisting(dir, set, now)
	if !ok || err != nil || !notAfter.Equal(res.NotAfter.Truncate(time.Second)) {
		t.Fatalf("complete: ok=%v notAfter=%v err=%v", ok, notAfter, err)
	}
	if _, _, err := VerifyExisting(dir, set, now.Add(2*time.Hour)); err == nil {
		t.Fatal("expired CA: expected error")
	}
	// config grew: new client has no files
	more := set
	more.Clients = append(more.Clients, inventory.Identity{Name: nameClient2})
	if _, _, err := VerifyExisting(dir, more, now); !errors.Is(err, ErrIncomplete) {
		t.Fatalf("new client: err=%v, want ErrIncomplete", err)
	}
	// same target name, other host in uri: files exist but the SAN is stale
	moved := set
	moved.Targets = []inventory.Target{{Name: nameTarget, URI: "https://target.example.com:8443"}}
	if _, _, err := VerifyExisting(dir, moved, now); !errors.Is(err, ErrInvalid) {
		t.Fatalf("moved target: err=%v, want ErrInvalid", err)
	}
	ip := set
	ip.Targets = []inventory.Target{{Name: nameTarget, URI: "https://10.0.0.5:8443"}}
	if _, _, err := VerifyExisting(dir, ip, now); !errors.Is(err, ErrInvalid) {
		t.Fatalf("target moved to an IP: err=%v, want ErrInvalid", err)
	}
	// files gencerts does not write are ignored: none of its files exists, so it generates
	other := t.TempDir()
	for _, f := range []string{"README", "notes.txt"} {
		if err := os.WriteFile(filepath.Join(other, f), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if ok, _, err := VerifyExisting(other, set, now); ok || err != nil {
		t.Fatalf("unrelated files: ok=%v err=%v, want generate", ok, err)
	}
	if err := os.WriteFile(filepath.Join(dir, MeasurementCAFile), []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyExisting(dir, set, now); err == nil {
		t.Fatal("broken CA: expected error")
	}
}

// Every file exists but one pair is unusable: VerifyExisting must say so (ErrInvalid),
// not "certificates exist".
func TestVerifyExistingInvalidPairs(t *testing.T) {
	set := Set{Targets: []inventory.Target{{Name: nameTarget, URI: testTargetURL}},
		Clients: []inventory.Identity{{Name: nameClient}}, APIUsers: []inventory.Identity{{Name: nameCLI}}}
	now := time.Now()
	other, err := Generate(t.TempDir(), set, time.Hour) // a second, independent run
	if err != nil {
		t.Fatal(err)
	}
	otherDir := filepath.Dir(other.Files[0])
	tCert, tKey := TargetFiles(nameTarget)
	cCert, cKey := ClientFiles(nameClient)
	uCert, _ := APIUserFiles(nameCLI)

	tests := []struct {
		name   string
		damage func(dir string) error
	}{
		{"truncated key", func(dir string) error { return truncate(filepath.Join(dir, tKey)) }},
		{"key of another identity", func(dir string) error { return copyFile(filepath.Join(dir, cKey), filepath.Join(dir, tKey)) }},
		{"certificate from another run", func(dir string) error {
			if err := copyFile(filepath.Join(otherDir, cCert), filepath.Join(dir, cCert)); err != nil {
				return err
			}
			return copyFile(filepath.Join(otherDir, cKey), filepath.Join(dir, cKey))
		}},
		{"CA copy from another run", func(dir string) error {
			return copyFile(filepath.Join(otherDir, APIUserDir(nameCLI), APICAFile), filepath.Join(dir, APIUserDir(nameCLI), APICAFile))
		}},
		{"truncated certificate", func(dir string) error { return truncate(filepath.Join(dir, uCert)) }},
		{"target certificate with a client key pair (wrong usage)", func(dir string) error {
			if err := copyFile(filepath.Join(dir, cCert), filepath.Join(dir, tCert)); err != nil {
				return err
			}
			return copyFile(filepath.Join(dir, cKey), filepath.Join(dir, tKey))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if _, err := Generate(dir, set, time.Hour); err != nil {
				t.Fatal(err)
			}
			if err := tc.damage(dir); err != nil {
				t.Fatal(err)
			}
			if ok, _, err := VerifyExisting(dir, set, now); ok || !errors.Is(err, ErrInvalid) {
				t.Fatalf("ok=%v err=%v, want ErrInvalid", ok, err)
			}
		})
	}
}

func truncate(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data[:len(data)/2], 0o600)
}

func copyFile(from, to string) error {
	data, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	return os.WriteFile(to, data, 0o600)
}
