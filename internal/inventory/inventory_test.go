package inventory

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "f.json")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadTargets(t *testing.T) {
	tests := []struct {
		name    string
		json    string
		wantErr string // "" = ok
	}{
		{"ok", `[{"name":"target","uri":"https://target:8443","description":"x"}]`, ""},
		{"ok without description", `[{"name":"a","uri":"https://10.0.0.5:8443"}]`, ""},
		{"empty list", `[]`, "no targets"},
		{errUnknownField, `[{"name":"a","uri":"https://a","server_name":"x"}]`, errUnknownField},
		{"bad json", `[{`, "unexpected EOF"},
		{"trailing garbage", `[{"name":"a","uri":"https://a"}] trailing`, "unexpected data after JSON value"},
		{"two values", `[{"name":"a","uri":"https://a"}][{"name":"b","uri":"https://b"}]`, "unexpected data after JSON value"},
		{"trailing newline", "[{\"name\":\"a\",\"uri\":\"https://a\"}]\n", ""},
		{"uppercase name", `[{"name":"Target","uri":"https://a"}]`, errInvalidName},
		{"name with slash", `[{"name":"../x","uri":"https://a"}]`, errInvalidName},
		{"empty name", `[{"name":"","uri":"https://a"}]`, errInvalidName},
		{errDuplicate, `[{"name":"a","uri":"https://a"},{"name":"a","uri":"https://b"}]`, errDuplicate},
		{"http scheme", `[{"name":"a","uri":"http://a:8080"}]`, "https"},
		{"missing host", `[{"name":"a","uri":"https://:8443"}]`, "missing host"},
		{"not a url", `[{"name":"a","uri":"target:8443"}]`, "https"},
		{"path", `[{"name":"a","uri":"https://a:8443/speedtest"}]`, errURIParts},
		{"query", `[{"name":"a","uri":"https://a:8443?x=1"}]`, errURIParts},
		{"fragment", `[{"name":"a","uri":"https://a:8443#x"}]`, errURIParts},
		{"userinfo", `[{"name":"a","uri":"https://u@a:8443"}]`, errURIParts},
		{"port too big", `[{"name":"a","uri":"https://a:99999"}]`, "port must be"},
		{"port zero", `[{"name":"a","uri":"https://a:0"}]`, "port must be"},
		{"trailing slash", `[{"name":"a","uri":"https://a:8443/"}]`, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadTargets(writeTemp(t, tc.json))
			checkErr(t, err, tc.wantErr)
		})
	}
}

func TestLoadClients(t *testing.T) {
	tests := []struct {
		name    string
		json    string
		wantErr string
	}{
		{"ok", `[{"name":"client","description":"x"},{"name":"cli"}]`, ""},
		{"empty list", `[]`, "no clients"},
		{errUnknownField, `[{"name":"a","uri":"https://a"}]`, errUnknownField},
		{"bad name", `[{"name":"a b"}]`, errInvalidName},
		{errDuplicate, `[{"name":"a"},{"name":"a"}]`, errDuplicate},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadClients(writeTemp(t, tc.json))
			checkErr(t, err, tc.wantErr)
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := LoadTargets(filepath.Join(t.TempDir(), "nope.json")); err == nil {
		t.Fatal("expected error")
	}
}

func TestDefaultConfigFiles(t *testing.T) {
	if _, err := LoadTargets("../../config/targets.json"); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadClients("../../config/clients.json"); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAPIUsers("../../config/api-users.json"); err != nil {
		t.Fatal(err)
	}
}

func TestTargetHost(t *testing.T) {
	for uri, want := range map[string]string{
		"https://target-1:8443": "target-1", "https://target": "target",
		"https://127.0.0.1:8443": "127.0.0.1", "https://[::1]:8443": "::1",
	} {
		got, err := Target{Name: "t", URI: uri}.Host()
		if err != nil || got != want {
			t.Errorf("%s: got %q, %v, want %q", uri, got, err, want)
		}
	}
}

func checkErr(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("expected error containing %q", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error %q does not contain %q", err, want)
	}
}
