package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRunWithDefaultConfig(t *testing.T) {
	out := filepath.Join(t.TempDir(), "certs")
	if err := run("../../config/targets.json", "../../config/clients.json", "../../config/api-users.json", out, time.Hour, false); err != nil {
		t.Fatal(err)
	}
	// one directory per service, mounted as /certs (compose volume subpath)
	for _, f := range []string{"ca-measurement.crt", "ca-api.crt",
		"target/target-1/ca-measurement.crt", "target/target-1/measurement.crt", "target/target-1/measurement.key",
		"client/client-1/ca-measurement.crt", "client/client-1/measurement.crt", "client/client-1/measurement.key",
		"client/client-1/ca-api.crt", "client/client-1/api.crt", "client/client-1/api.key",
		"api-user/user1/ca-api.crt", "api-user/user1/api.crt", "api-user/user1/api.key"} {
		if _, err := os.Stat(filepath.Join(out, f)); err != nil {
			t.Error(err)
		}
	}
}

func TestRunErrors(t *testing.T) {
	out := t.TempDir()
	if err := run("missing.json", "../../config/clients.json", "../../config/api-users.json", out, time.Hour, false); err == nil {
		t.Error("missing targets: expected error")
	}
	if err := run("../../config/targets.json", "missing.json", "../../config/api-users.json", out, time.Hour, false); err == nil {
		t.Error("missing clients: expected error")
	}
	if err := run("../../config/targets.json", "../../config/clients.json", "missing.json", out, time.Hour, false); err == nil {
		t.Error("missing API users: expected error")
	}
	if err := run("../../config/targets.json", "../../config/clients.json", "../../config/api-users.json", out, 0, false); err == nil {
		t.Error("zero validity: expected error")
	}
}

// Existing certificates are kept; only -force writes a new CA.
func TestRunKeepsExisting(t *testing.T) {
	out := filepath.Join(t.TempDir(), "certs")
	gen := func(force bool) error {
		return run("../../config/targets.json", "../../config/clients.json", "../../config/api-users.json", out, time.Hour, force)
	}
	if err := gen(false); err != nil {
		t.Fatal(err)
	}
	ca := filepath.Join(out, "ca-measurement.crt")
	first, _ := os.ReadFile(ca)

	if err := gen(false); err != nil {
		t.Fatalf("second run: %v", err)
	}
	if second, _ := os.ReadFile(ca); string(second) != string(first) {
		t.Fatal("existing CA was overwritten without -force")
	}

	if err := gen(true); err != nil {
		t.Fatal(err)
	}
	if forced, _ := os.ReadFile(ca); string(forced) == string(first) {
		t.Fatal("-force did not regenerate the CA")
	}

	// a missing file (e.g. new client in config) is an error, not a silent partial write
	os.Remove(filepath.Join(out, "api-user", "user1", "api.key"))
	if err := gen(false); err == nil {
		t.Fatal("partial set: expected error")
	}
	if err := gen(true); err != nil {
		t.Fatalf("force fixes a partial set: %v", err)
	}
}
