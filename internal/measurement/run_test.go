package measurement

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestNewLatencyStats(t *testing.T) {
	ms := func(v ...int) []time.Duration {
		out := make([]time.Duration, len(v))
		for i, x := range v {
			out[i] = time.Duration(x) * time.Millisecond
		}
		return out
	}
	tests := []struct {
		name    string
		samples []time.Duration
		want    LatencyStats
	}{
		{"empty", nil, LatencyStats{}},
		{"one", ms(5), LatencyStats{Samples: ms(5), Min: 5e6, Avg: 5e6, Median: 5e6, Max: 5e6}},
		// send order 4,1,3,2: sorted 1,2,3,4 -> upper median 3; jitter (3+2+1)/3 = 2
		{"even", ms(4, 1, 3, 2), LatencyStats{Samples: ms(4, 1, 3, 2), Min: 1e6, Avg: 2.5e6, Median: 3e6, Max: 4e6, Jitter: 2e6}},
		{"odd", ms(1, 1, 7), LatencyStats{Samples: ms(1, 1, 7), Min: 1e6, Avg: 3e6, Median: 1e6, Max: 7e6, Jitter: 3e6}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := NewLatencyStats(tc.samples)
			if !slices.Equal(got.Samples, tc.want.Samples) {
				t.Fatalf("samples %v, want %v", got.Samples, tc.want.Samples)
			}
			got.Samples, tc.want.Samples = nil, nil
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
	// input order must not change
	in := ms(3, 1, 2)
	NewLatencyStats(in)
	if !slices.Equal(in, ms(3, 1, 2)) {
		t.Fatalf("input modified: %v", in)
	}
}

// Pings on a new connection stay in Samples but not in the stats; if every one is, the stats
// use them all.
func TestLatencyStatsNewConn(t *testing.T) {
	ms := func(v ...int) []time.Duration {
		out := make([]time.Duration, len(v))
		for i, x := range v {
			out[i] = time.Duration(x) * time.Millisecond
		}
		return out
	}
	got := newLatencyStats(ms(1, 30, 3, 2), []int{1})
	want := LatencyStats{Samples: ms(1, 30, 3, 2), NewConn: []int{1}, Min: 1e6, Avg: 2e6, Median: 2e6, Max: 3e6, Jitter: 1.5e6}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	all := newLatencyStats(ms(10, 20), []int{0, 1})
	if all.Min != 10e6 || all.Max != 20e6 || len(all.NewConn) != 2 {
		t.Fatalf("all flagged: %+v", all)
	}
}

// Run executes the requested subtests in the fixed order, whatever the request order.
func TestRunOrder(t *testing.T) {
	payload := testPayload(t)
	srv, _ := startTarget(t, payload, testLimits())
	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond, Pings: 2}
	res, err := Run(context.Background(), NewClient(nil), cfg, payload, []Kind{KindUpload, KindLatency})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Tests) != 2 || res.Tests[0].Kind != KindLatency || res.Tests[1].Kind != KindUpload {
		t.Fatalf("result order %+v", res.Tests)
	}
	for _, sub := range res.Tests {
		if sub.Err != nil {
			t.Fatalf("%s: %v", sub.Kind, sub.Err)
		}
	}
}

const pathDownload = "/download"

// A canceled context stops before the next subtest and Run reports it.
func TestRunCancelledStopsBeforeNext(t *testing.T) {
	payload := testPayload(t)
	tg := NewTarget(payload, testLimits())
	ctx, cancel := context.WithCancel(context.Background())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == pathDownload {
			cancel() // latency is done, download is starting
		}
		tg.Handler().ServeHTTP(w, r)
	}))
	defer srv.Close()
	res, err := Run(ctx, NewClient(nil), RunConfig{BaseURL: srv.URL, Duration: time.Second, Pings: 1}, payload, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if _, ok := res.Get(KindUpload); ok {
		t.Fatalf("upload should not run, got %+v", res.Tests)
	}
	if d, ok := res.Get(KindDownload); ok && d.Err == nil {
		t.Fatal("download should be canceled")
	}
}

// A download cut in the middle returns the bytes received so far with the error,
// and no sender count (the trailer never came).
func TestDownloadPartialOnBrokenStream(t *testing.T) {
	payload := testPayload(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(10*len(payload)))
		w.Write(payload)
		w.(http.Flusher).Flush()
		time.Sleep(50 * time.Millisecond)
		w.Write(payload)
		// handler returns before Content-Length is reached -> client gets unexpected EOF
	}))
	defer srv.Close()
	res, meta, err := Download(context.Background(), NewClient(nil), RunConfig{BaseURL: srv.URL, Duration: time.Second})
	if err == nil {
		t.Fatal("expected error")
	}
	if res.Bytes+res.WarmupBytes != int64(2*len(payload)) {
		t.Fatalf("partial bytes %+v, want %d received", res, 2*len(payload))
	}
	if res.HasSentBytes {
		t.Fatal("sent bytes must be unknown without trailer")
	}
	if meta.FinishedAt.IsZero() || !meta.PeerAddr.IsValid() {
		t.Fatalf("meta not kept on error: %+v", meta)
	}
}

// Upload response carries the warm-up totals measured by the Target.
func TestUploadWarmupTotals(t *testing.T) {
	payload := testPayload(t)
	srv := startPlain(t, payload)
	cfg := RunConfig{BaseURL: srv.URL, Duration: 200 * time.Millisecond, Warmup: 200 * time.Millisecond}
	res, _, err := Upload(context.Background(), NewClient(nil), cfg, payload)
	if err != nil {
		t.Fatal(err)
	}
	if res.WarmupBytes <= 0 || res.WarmupElapsed < 200*time.Millisecond {
		t.Fatalf("warm-up totals %d bytes / %v", res.WarmupBytes, res.WarmupElapsed)
	}
	if res.SentBytes < res.Bytes+res.WarmupBytes {
		t.Fatalf("sent %d < received %d", res.SentBytes, res.Bytes+res.WarmupBytes)
	}
}

// Canceled during the last subtest: Run still returns the cancel, so the caller does not
// take the run for finished.
func TestRunCancelledInLastSubtest(t *testing.T) {
	payload := testPayload(t)
	tg := NewTarget(payload, testLimits())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/upload" {
			cancel() // download is done, upload is starting
		}
		tg.Handler().ServeHTTP(w, r)
	}))
	defer srv.Close()
	cfg := RunConfig{BaseURL: srv.URL, Duration: 200 * time.Millisecond}
	res, err := Run(ctx, NewClient(nil), cfg, payload, []Kind{KindDownload, KindUpload})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if d, ok := res.Get(KindDownload); !ok || d.Err != nil {
		t.Fatalf("download should succeed, got %+v", res.Tests)
	}
	if u, ok := res.Get(KindUpload); !ok || u.Err == nil {
		t.Fatalf("upload should be canceled, got %+v", res.Tests)
	}
}

// The latency plan gives every ping at least pingFloor: back-to-back pings still take an RTT.
func TestLatencyPlan(t *testing.T) {
	for _, tc := range []struct {
		cfg  RunConfig
		want time.Duration
	}{
		{RunConfig{Pings: 1000}, 1000 * pingFloor},
		{RunConfig{Pings: 10, PingInterval: time.Second}, 10 * time.Second},
		{RunConfig{PingInterval: 100 * time.Millisecond}, DefaultPings * 100 * time.Millisecond},
	} {
		if got := tc.cfg.LatencyPlan(); got != tc.want {
			t.Errorf("%+v: %v, want %v", tc.cfg, got, tc.want)
		}
	}
}
