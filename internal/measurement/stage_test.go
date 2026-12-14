package measurement

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// wantStage checks that err is a *StageError of the given kind and stage and that its text
// starts with "kind: stage".
func wantStage(t *testing.T, err error, k Kind, s Stage) *StageError {
	t.Helper()
	se, ok := errors.AsType[*StageError](err)
	if !ok {
		t.Fatalf("error %v (%T) is not a *StageError", err, err)
	}
	if se.Kind != k || se.Stage != s {
		t.Fatalf("got %s/%s, want %s/%s (%v)", se.Kind, se.Stage, k, s, err)
	}
	if prefix := string(k) + ": " + string(s); !strings.HasPrefix(err.Error(), prefix) {
		t.Fatalf("error %q does not start with %q", err, prefix)
	}
	if strings.Contains(err.Error(), `"http`) {
		t.Fatalf("error %q still contains the url.Error prefix", err)
	}
	t.Logf("%v", err)
	return se
}

// closedURL returns the URL of a port that nobody listens on.
func closedURL(t *testing.T) string {
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

// abortAfter is a handler that sends (download) or reads (upload) for d, then drops the
// connection without finishing the response.
func abortAfter(d time.Duration, payload []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		deadline := time.Now().Add(d)
		if r.Method == http.MethodPost {
			buf := make([]byte, 64*1024)
			for time.Now().Before(deadline) {
				if _, err := r.Body.Read(buf); err != nil {
					return
				}
			}
		} else {
			w.WriteHeader(http.StatusOK)
			for time.Now().Before(deadline) {
				if _, err := w.Write(payload); err != nil {
					return
				}
			}
		}
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			conn.Close()
		}
	}
}

func TestStageConfig(t *testing.T) {
	ctx, client := context.Background(), NewClient(nil)
	_, _, err := Download(ctx, client, RunConfig{BaseURL: testURL, Duration: 0})
	wantStage(t, err, KindDownload, StageConfig)
	_, _, err = Upload(ctx, client, RunConfig{BaseURL: testURL, Duration: time.Second}, nil)
	wantStage(t, err, KindUpload, StageConfig)
	_, _, err = Latency(ctx, client, testURL, 0)
	wantStage(t, err, KindLatency, StageConfig)
}

func TestStageDNS(t *testing.T) {
	base := "http://no-such-target.invalid:8443" // .invalid never resolves (RFC 2606)
	cfg := RunConfig{BaseURL: base, Duration: 100 * time.Millisecond}
	ctx, client := context.Background(), NewClient(nil)
	_, _, err := Download(ctx, client, cfg)
	wantStage(t, err, KindDownload, StageDNS)
	_, _, err = Upload(ctx, client, cfg, testPayload(t))
	wantStage(t, err, KindUpload, StageDNS)
	_, _, err = Latency(ctx, client, base, 3)
	wantStage(t, err, KindLatency, StageDNS)
	wantRunStage(t, client, base, StageDNS)
}

func TestStageConnect(t *testing.T) {
	base := closedURL(t)
	cfg := RunConfig{BaseURL: base, Duration: 100 * time.Millisecond}
	ctx, client := context.Background(), NewClient(nil)
	_, _, err := Download(ctx, client, cfg)
	wantStage(t, err, KindDownload, StageConnect)
	_, _, err = Upload(ctx, client, cfg, testPayload(t))
	wantStage(t, err, KindUpload, StageConnect)
	_, _, err = Latency(ctx, client, base, 3)
	wantStage(t, err, KindLatency, StageConnect)
	wantRunStage(t, client, base, StageConnect)
}

func TestStageTLS(t *testing.T) {
	p := newPKI(t)
	payload := testPayload(t)
	srv := startMTLS(t, payload, p.ca, p.ca.issue(t, "target", true))
	cases := map[string]*http.Client{
		"server cert not trusted":  mtlsClient(t, p.otherCA, p.ca.issue(t, "client", false), "localhost"),
		"client cert not accepted": mtlsClient(t, p.ca, p.otherCA.issue(t, "client", false), "localhost"),
	}
	for name, client := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond}
			_, _, err := Download(context.Background(), client, cfg)
			wantStage(t, err, KindDownload, StageTLS)
			_, _, err = Latency(context.Background(), client, srv.URL, 3)
			wantStage(t, err, KindLatency, StageTLS)
			wantRunStage(t, client, srv.URL, StageTLS)
		})
	}
}

// wantRunStage checks that Run, whose first request opens the session, reports a Target
// that does not answer with the connection stage of every subtest, not as lease.
func wantRunStage(t *testing.T, client *http.Client, base string, stage Stage) {
	t.Helper()
	cfg := RunConfig{BaseURL: base, Duration: 100 * time.Millisecond, LeaseWait: 500 * time.Millisecond}
	res, err := Run(context.Background(), client, cfg, testPayload(t), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, sub := range res.Tests {
		wantStage(t, sub.Err, sub.Kind, stage)
	}
}

func TestStageRequestStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "busy", http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)
	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond}
	ctx, client := context.Background(), NewClient(nil)
	_, _, err := Download(ctx, client, cfg)
	wantStage(t, err, KindDownload, StageRequest)
	if !strings.Contains(err.Error(), "429 Too Many Requests") {
		t.Fatalf("status text missing: %v", err)
	}
	_, _, err = Upload(ctx, client, cfg, testPayload(t))
	wantStage(t, err, KindUpload, StageRequest)
	_, _, err = Latency(ctx, client, srv.URL, 3)
	wantStage(t, err, KindLatency, StageRequest)
}

func TestStageDownloadBody(t *testing.T) {
	payload := testPayload(t)
	srv := httptest.NewServer(abortAfter(300*time.Millisecond, payload))
	t.Cleanup(srv.Close)
	client := NewClient(nil)

	// connection dropped after 300 ms: inside a 1 s warm-up, or in the measured part after 100 ms
	_, _, err := Download(context.Background(), client, RunConfig{BaseURL: srv.URL, Warmup: time.Second, Duration: time.Second})
	se := wantStage(t, err, KindDownload, StageWarmup)
	if !strings.HasSuffix(se.Detail, " received") {
		t.Fatalf("detail %q, want bytes received", se.Detail)
	}
	res, _, err := Download(context.Background(), client, RunConfig{BaseURL: srv.URL, Warmup: 100 * time.Millisecond, Duration: time.Second})
	wantStage(t, err, KindDownload, StageMeasure)
	if res.Bytes == 0 {
		t.Fatal("partial bytes of the measured part are lost")
	}
}

// Without a warm-up, a download that stalls before its first body byte fails in the measured
// part, not in a warm-up it does not have.
func TestStageDownloadNoWarmupStall(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush() // headers, then nothing
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	cfg := RunConfig{BaseURL: srv.URL, Duration: time.Second, DataTimeout: 200 * time.Millisecond}
	_, _, err := Download(context.Background(), NewClient(nil), cfg)
	wantStage(t, err, KindDownload, StageMeasure)
}

// A ping after the Target closed the keep-alive connection opens a new one: it is flagged
// and left out of the stats, the others are not.
func TestLatencyFlagsNewConnection(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if n.Add(1) == 3 { // untimed + 2 timed: close after the second timed ping
			w.Header().Set("Connection", "close")
		}
	}))
	t.Cleanup(srv.Close)
	stats, _, err := latency(context.Background(), NewClient(nil), srv.URL, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(stats.NewConn, []int{2}) || len(stats.Samples) != 4 {
		t.Fatalf("new connection at %v of %d samples, want [2] of 4", stats.NewConn, len(stats.Samples))
	}
}

func TestStageUploadBody(t *testing.T) {
	srv := httptest.NewServer(abortAfter(300*time.Millisecond, nil))
	t.Cleanup(srv.Close)
	client, payload := NewClient(nil), testPayload(t)

	_, _, err := Upload(context.Background(), client, RunConfig{BaseURL: srv.URL, Warmup: 2 * time.Second, Duration: time.Second}, payload)
	se := wantStage(t, err, KindUpload, StageWarmup)
	if !strings.HasSuffix(se.Detail, " sent") {
		t.Fatalf("detail %q, want bytes sent", se.Detail)
	}
	_, _, err = Upload(context.Background(), client, RunConfig{BaseURL: srv.URL, Warmup: 100 * time.Millisecond, Duration: 2 * time.Second}, payload)
	wantStage(t, err, KindUpload, StageMeasure)
}

func TestStageUploadResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, "not json")
	}))
	t.Cleanup(srv.Close)
	_, _, err := Upload(context.Background(), NewClient(nil), RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond}, testPayload(t))
	wantStage(t, err, KindUpload, StageResponse)
}

func TestStageUploadNoData(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, `{"bytes":0,"elapsed_ns":0}`)
	}))
	t.Cleanup(srv.Close)
	_, _, err := Upload(context.Background(), NewClient(nil), RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond}, testPayload(t))
	wantStage(t, err, KindUpload, StageMeasure)
}

func TestStagePing(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if n.Add(1) > 3 { // handshake ping + 2 samples, then every request dies
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				conn.Close()
			}
			return
		}
	}))
	t.Cleanup(srv.Close)
	stats, _, err := Latency(context.Background(), NewClient(nil), srv.URL, 5)
	se := wantStage(t, err, KindLatency, StagePing)
	if se.Detail != "sample 3/5" {
		t.Fatalf("detail %q, want sample 3/5", se.Detail)
	}
	if len(stats.Samples) != 2 {
		t.Fatalf("%d samples kept, want 2", len(stats.Samples))
	}
}

func TestStageKeepsCancel(t *testing.T) {
	srv := startPlain(t, testPayload(t))
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	_, _, err := Download(ctx, NewClient(nil), RunConfig{BaseURL: srv.URL, Warmup: 100 * time.Millisecond, Duration: 5 * time.Second})
	wantStage(t, err, KindDownload, StageMeasure)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("errors.Is(context.Canceled) lost: %v", err)
	}
}

func TestFormatBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 999: "999 B", 1000: "1.00 kB", 3_880_000_000: "3.88 GB"} {
		if got := formatBytes(n); got != want {
			t.Errorf("formatBytes(%d) = %q, want %q", n, got, want)
		}
	}
}

// Retry-After is clamped before it becomes a Duration: a huge value must not overflow.
func TestRetryAfterClamp(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"": time.Second, "x": time.Second, "0": time.Second, "-3": time.Second,
		"2": 2 * time.Second, "60": 5 * time.Second, "10000000000": 5 * time.Second,
	} {
		if got := retryAfter(in); got != want {
			t.Errorf("Retry-After %q: %v, want %v", in, got, want)
		}
	}
}
