package config

import (
	"testing"
	"time"
)

func TestEnv(t *testing.T) {
	vars := map[string]string{
		"S": "value", "EMPTY": "",
		"D": "1500ms", "BAD_D": "5",
		"N": "42", "BAD_N": "x",
	}
	lookup := func(k string) (string, bool) { v, ok := vars[k]; return v, ok }

	e := Env{Lookup: lookup}
	if got := e.String("S", "def"); got != "value" {
		t.Errorf("String = %q", got)
	}
	if got := e.String("EMPTY", "def"); got != "def" {
		t.Errorf("empty String = %q, want default", got)
	}
	if got := e.String("MISSING", "def"); got != "def" {
		t.Errorf("missing String = %q", got)
	}
	if got := e.Duration("D", time.Second); got != 1500*time.Millisecond {
		t.Errorf("Duration = %v", got)
	}
	if got := e.Duration("MISSING", time.Second); got != time.Second {
		t.Errorf("missing Duration = %v", got)
	}
	if got := e.Int("N", 1); got != 42 {
		t.Errorf("Int = %d", got)
	}
	if err := e.Err(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	bad := Env{Lookup: lookup}
	bad.Duration("BAD_D", time.Second)
	bad.Int("BAD_N", 1)
	if err := bad.Err(); err == nil {
		t.Fatal("invalid values must be reported")
	}
	if len(bad.errs) != 2 {
		t.Fatalf("unexpected number of errors got:%d, want:2", 2)
	}
}
