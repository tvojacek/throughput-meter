package main

import (
	"bytes"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tvojacek/throughput-meter/internal/config/configtest"
)

func TestConfigValidate(t *testing.T) {
	ok := Config{API: testClientURL, CAFile: "a", CertFile: "b", KeyFile: "c", Timeout: 1}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, api := range []string{"", "http://client:8443", "client:8443", "https://"} {
		c := ok
		c.API = api
		if err := c.Validate(); err == nil {
			t.Errorf("%q accepted", api)
		}
	}
}

func TestUnknownCommandAndMissingCerts(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"-api", testClientURL, "-ca", "/nonexistent", "targets"}, configtest.Env(nil), &out); err == nil {
		t.Fatal("missing CA must fail")
	}
	if err := run(nil, configtest.Env(nil), &out); err == nil || !strings.Contains(err.Error(), "CLIENT_API is required") {
		t.Fatalf("no API: err %v", err)
	}
	if err := run([]string{"-api", testClientURL}, configtest.Env(nil), &out); err == nil || !strings.Contains(err.Error(), "missing command") {
		t.Fatalf("err %v", err)
	}
}

// run requires -target: without it, it fails before any request; with it, the target is sent.
func TestRunRequiresTarget(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		hit = true
	}))
	defer srv.Close()
	a := &apiClient{base: srv.URL, http: srv.Client(), timeout: time.Second}
	var out bytes.Buffer
	if err := a.runCmd(&out, []string{"-wait"}); err == nil || err.Error() != "-target is required (list targets with: cli targets)" {
		t.Fatalf("err %v", err)
	}
	if hit {
		t.Fatal("run without -target made an HTTP request")
	}

	var posted string
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/runs" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		b, _ := io.ReadAll(r.Body)
		posted = string(b)
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, `{"id":1,"status":"queued"}`)
	})
	if err := a.runCmd(&out, []string{flagTarget, "b"}); err != nil || !strings.Contains(posted, `"target":"b"`) {
		t.Fatalf("explicit: err %v, posted %s", err, posted)
	}
}

// Arguments a command does not take are an error: flag parsing stops at the first of them,
// so the flags after it would be silently ignored. No request is sent.
func TestExtraArgumentsRejected(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) { hit = true }))
	defer srv.Close()
	a := &apiClient{base: srv.URL, http: srv.Client(), timeout: time.Second}
	var out bytes.Buffer
	fs := flag.NewFlagSet("cli", flag.ContinueOnError)
	for _, args := range [][]string{
		{"run", flagTarget, "t", "-tests", "latency", "download", "-duration", "10s"},
		{"list", "50"},
		{"stats", "-since", "1h", "x"},
		{"targets", "x"},
	} {
		err := dispatch(a, &out, fs, args[0], args[1:])
		if err == nil || !strings.Contains(err.Error(), "unexpected argument") {
			t.Errorf("%v: err %v", args, err)
		}
	}
	if hit {
		t.Fatal("a request was sent")
	}
}

// A response over the limit is an error, not silently cut JSON with exit code 0.
func TestResponseTooLarge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(bytes.Repeat([]byte("x"), maxResponse+1))
	}))
	defer srv.Close()
	a := &apiClient{base: srv.URL, http: srv.Client(), timeout: 5 * time.Second}
	if _, err := a.do(http.MethodGet, "/analytics", nil); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("err %v", err)
	}
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(bytes.Repeat([]byte("x"), maxResponse))
	})
	if data, err := a.do(http.MethodGet, "/analytics", nil); err != nil || len(data) != maxResponse {
		t.Fatalf("exactly the limit: %d bytes, err %v", len(data), err)
	}
}

// -wait-timeout also bounds a GET in progress (not only the time between polls).
func TestWaitTimeoutBoundsSlowGet(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			w.WriteHeader(http.StatusAccepted)
			io.WriteString(w, `{"id":7,"status":"queued"}`)
		default: // a GET that hangs longer than -wait-timeout
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			io.WriteString(w, `{"status":"succeeded"}`)
		}
	}))
	defer srv.Close()
	a := &apiClient{base: srv.URL, http: srv.Client(), timeout: 10 * time.Second}
	var out bytes.Buffer
	start := time.Now()
	err := a.runCmd(&out, []string{flagTarget, "t", "-wait", "-wait-timeout", "300ms"})
	if err == nil || !strings.Contains(err.Error(), "still queued") {
		t.Fatalf("err %v, out %s", err, out.String())
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("waited %v, want about 300ms", d)
	}
}

// A negative -pings is an error, not the server default.
func TestNegativePingsRejected(t *testing.T) {
	if _, err := buildRunRequest(runFlags{target: "target-1", pings: -5}); err == nil {
		t.Fatal("pings -5 accepted")
	}
}
