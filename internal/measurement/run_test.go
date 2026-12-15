package measurement

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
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

// Run sends Started/Finished per subtest in execution order; Finished carries the result.
func TestRunEvents(t *testing.T) {
	payload := testPayload(t)
	srv, _ := startTarget(t, payload, testLimits())
	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond, Pings: 2}

	events := make(chan Event)
	var got []Event
	done := make(chan struct{})
	go func() {
		defer close(done)
		for e := range events {
			got = append(got, e)
			e.Ack()
		}
	}()
	res, err := Run(context.Background(), NewClient(nil), cfg, payload, []Kind{KindUpload, KindLatency}, events)
	close(events)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		k Kind
		p Phase
	}{{KindLatency, Started}, {KindLatency, Finished}, {KindUpload, Started}, {KindUpload, Finished}}
	if len(got) != len(want) {
		t.Fatalf("got %d events, want %d", len(got), len(want))
	}
	for i, w := range want {
		e := got[i]
		if e.Kind != w.k || e.Phase != w.p || e.At.IsZero() {
			t.Fatalf("event %d = %s %s, want %s %s", i, e.Kind, e.Phase, w.k, w.p)
		}
		if (e.Phase == Finished) != (e.Result != nil) {
			t.Fatalf("event %d: result only on finished", i)
		}
		if e.Result != nil && e.Result.Err != nil {
			t.Fatalf("event %d: %v", i, e.Result.Err)
		}
	}
	if len(res.Tests) != 2 || res.Tests[0].Kind != KindLatency || res.Tests[1].Kind != KindUpload {
		t.Fatalf("result order %+v", res.Tests)
	}
}

// No traffic before Started is acknowledged (stored): an unacknowledged Started blocks the
// subtest until ctx is done, and nothing is measured.
func TestRunWaitsForStartedAck(t *testing.T) {
	payload := testPayload(t)
	var requests atomic.Int64
	srv, _ := startTarget(t, payload, testLimits())
	counting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/session" {
			requests.Add(1)
		}
		u := *r.URL
		u.Scheme, u.Host = "http", strings.TrimPrefix(srv.URL, "http://")
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, u.String(), r.Body)
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
	}))
	defer counting.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	events := make(chan Event)
	go func() {
		for range events { // never acknowledges: the DB is down
		}
	}()
	res, err := Run(ctx, NewClient(nil), RunConfig{BaseURL: counting.URL, Duration: time.Second, Pings: 1}, payload, nil, events)
	close(events)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if len(res.Tests) != 0 || requests.Load() != 0 {
		t.Fatalf("measured without a stored Started: %d tests, %d requests", len(res.Tests), requests.Load())
	}
}

// A canceled context stops before the next subtest and Run reports it.
func TestRunCancelledStopsBeforeNext(t *testing.T) {
	payload := testPayload(t)
	srv, _ := startTarget(t, payload, testLimits())
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan Event)
	go func() {
		for e := range events {
			if e.Kind == KindLatency && e.Phase == Finished {
				cancel()
			}
			e.Ack()
		}
	}()
	res, err := Run(ctx, NewClient(nil), RunConfig{BaseURL: srv.URL, Duration: time.Second, Pings: 1}, payload, nil, events)
	close(events)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	// cancel races with the start of download (it then fails at once), upload never starts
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
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/upload" {
			cancel() // download is done, upload is starting
		}
		tg.Handler().ServeHTTP(w, r)
	}))
	srv.Config.ConnContext = tg.ConnContext
	srv.Start()
	defer srv.Close()
	cfg := RunConfig{BaseURL: srv.URL, Duration: 200 * time.Millisecond}
	res, err := Run(ctx, NewClient(nil), cfg, payload, []Kind{KindDownload, KindUpload}, nil)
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
