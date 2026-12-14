package measurement

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tvojacek/throughput-meter/internal/mtls"
)

// --- shared cases, run over plain HTTP and over mTLS ---

type measureCase struct {
	name     string
	duration time.Duration
	warmup   time.Duration
}

var measureCases = []measureCase{
	{"200ms", 200 * time.Millisecond, 0},
	{"500ms", 500 * time.Millisecond, 0},
	{"1s", time.Second, 0},
	{"500ms warmup 300ms", 500 * time.Millisecond, 300 * time.Millisecond},
}

func runCases(t *testing.T, client *http.Client, baseURL string, payload []byte) {
	t.Helper()
	ctx := context.Background()

	t.Run("latency", func(t *testing.T) {
		lat, meta, err := Latency(ctx, client, baseURL, 5)
		if err != nil {
			t.Fatal(err)
		}
		if lat.Median <= 0 || lat.Median > time.Second || len(lat.Samples) != 5 {
			t.Fatalf("latency %+v out of range", lat)
		}
		checkMeta(t, meta, strings.HasPrefix(baseURL, "https"))
	})

	for _, tc := range measureCases {
		cfg := RunConfig{BaseURL: baseURL, Duration: tc.duration, Warmup: tc.warmup, Streams: 1}
		t.Run("download "+tc.name, func(t *testing.T) {
			start := time.Now()
			res, meta, err := Download(ctx, client, cfg)
			if err != nil {
				t.Fatal(err)
			}
			checkMeta(t, meta, strings.HasPrefix(baseURL, "https"))
			checkSent(t, res)
			checkThroughput(t, res, tc.duration)
			checkTotal(t, time.Since(start), tc.warmup+tc.duration)
			t.Logf("download %.0f Mbit/s", res.Bps()/1e6)
		})
		t.Run("upload "+tc.name, func(t *testing.T) {
			start := time.Now()
			res, meta, err := Upload(ctx, client, cfg, payload)
			if err != nil {
				t.Fatal(err)
			}
			checkMeta(t, meta, strings.HasPrefix(baseURL, "https"))
			checkSent(t, res)
			checkThroughput(t, res, tc.duration)
			checkTotal(t, time.Since(start), tc.warmup+tc.duration)
			t.Logf("upload %.0f Mbit/s", res.Bps()/1e6)
		})
	}
}

// measured part ~ duration (warm-up excluded); generous tolerance, we test correctness not speed
func checkThroughput(t *testing.T, res Throughput, d time.Duration) {
	t.Helper()
	if res.Bytes <= 0 {
		t.Fatalf("bytes = %d", res.Bytes)
	}
	if res.Elapsed < d*8/10 || res.Elapsed > d+500*time.Millisecond {
		t.Fatalf("elapsed %v, want about %v", res.Elapsed, d)
	}
	if res.Bps() <= 0 {
		t.Fatalf("bps = %v", res.Bps())
	}
}

// sender count is known and covers everything received (warm-up + measured)
func checkSent(t *testing.T, res Throughput) {
	t.Helper()
	if !res.HasSentBytes || res.SentBytes < res.Bytes+res.WarmupBytes {
		t.Fatalf("sent %d (known %v) < received %d + warm-up %d", res.SentBytes, res.HasSentBytes, res.Bytes, res.WarmupBytes)
	}
}

// connection metadata is filled; cert hash only over TLS
func checkMeta(t *testing.T, m Meta, tls bool) {
	t.Helper()
	if m.StartedAt.IsZero() || m.FinishedAt.Before(m.StartedAt) {
		t.Fatalf("bad times %v .. %v", m.StartedAt, m.FinishedAt)
	}
	if !m.PeerAddr.IsLoopback() || !m.LocalAddr.IsLoopback() {
		t.Fatalf("addresses %v -> %v, want loopback", m.LocalAddr, m.PeerAddr)
	}
	if tls != (len(m.CertSHA256) == 32) {
		t.Fatalf("cert hash %x, tls=%v", m.CertSHA256, tls)
	}
}

// whole call takes ~ warmup + duration
func checkTotal(t *testing.T, total, want time.Duration) {
	t.Helper()
	if total < want || total > want+time.Second {
		t.Fatalf("call took %v, want about %v", total, want)
	}
}

// --- servers ---

// startPlain serves the Target handlers without sessions (Download, Upload, Latency alone).
func startPlain(t testing.TB, payload []byte) *httptest.Server {
	srv := httptest.NewServer(newTestMux(t, payload))
	t.Cleanup(srv.Close)
	return srv
}

// testLimits are DefaultLimits that accept back-to-back pings (RunConfig.PingInterval 0).
func testLimits() Limits {
	l := DefaultLimits()
	l.MinPingInterval = 0
	return l
}

// startTarget serves the full Target with sessions (what Run talks to).
func startTarget(t testing.TB, payload []byte, lim Limits) (*httptest.Server, *Target) {
	t.Helper()
	tg := NewTarget(payload, lim)
	srv := httptest.NewUnstartedServer(tg.Handler())
	srv.Config.ConnContext = tg.ConnContext
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, tg
}

type pki struct {
	ca, otherCA *testCA
}

func newPKI(t testing.TB) pki {
	return pki{ca: newTestCA(t, "test-ca"), otherCA: newTestCA(t, "other-ca")}
}

func startMTLS(t testing.TB, payload []byte, ca *testCA, serverCert tls.Certificate) *httptest.Server {
	t.Helper()
	srvCfg, err := mtls.ServerConfig(mtls.Config{CA: ca.pool, Cert: serverCert})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(newTestMux(t, payload))
	srv.TLS = srvCfg
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func mtlsClient(t testing.TB, ca *testCA, cert tls.Certificate, serverName string) *http.Client {
	t.Helper()
	cfg, err := mtls.ClientConfig(mtls.Config{CA: ca.pool, Cert: cert, ServerName: serverName})
	if err != nil {
		t.Fatal(err)
	}
	return NewClient(cfg)
}

// --- tests ---

func TestLocalHostHTTP(t *testing.T) {
	payload := testPayload(t)
	srv := startPlain(t, payload)
	runCases(t, NewClient(nil), srv.URL, payload)
}

func TestLocalHostHTTPS(t *testing.T) {
	p := newPKI(t)
	payload := testPayload(t)
	srv := startMTLS(t, payload, p.ca, p.ca.issue(t, "target", true))
	client := mtlsClient(t, p.ca, p.ca.issue(t, "client", false), "localhost")
	runCases(t, client, srv.URL, payload)
}

// Every misconfiguration must fail the connection ("better broken than unsafe").
func TestMTLSRejects(t *testing.T) {
	p := newPKI(t)
	payload := testPayload(t)
	goodServer := p.ca.issue(t, "target", true)
	goodClient := p.ca.issue(t, "client", false)

	tests := []struct {
		name       string
		serverCert tls.Certificate
		client     func() *http.Client
	}{
		{
			name:       "client without certificate",
			serverCert: goodServer,
			client: func() *http.Client {
				// built by hand: mtls.ClientConfig refuses a config without cert
				return NewClient(&tls.Config{RootCAs: p.ca.pool, ServerName: "localhost", MinVersion: tls.VersionTLS13})
			},
		},
		{
			name:       "client cert from foreign CA",
			serverCert: goodServer,
			client:     func() *http.Client { return mtlsClient(t, p.ca, p.otherCA.issue(t, "client", false), "localhost") },
		},
		{
			name:       "server cert from foreign CA",
			serverCert: p.otherCA.issue(t, "target", true),
			client:     func() *http.Client { return mtlsClient(t, p.ca, goodClient, "localhost") },
		},
		{
			name:       "wrong server name",
			serverCert: goodServer,
			client:     func() *http.Client { return mtlsClient(t, p.ca, goodClient, "other-target") },
		},
		{
			name:       "client cert used as server cert",
			serverCert: p.ca.issue(t, "target", false),
			client:     func() *http.Client { return mtlsClient(t, p.ca, goodClient, "localhost") },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := startMTLS(t, payload, p.ca, tc.serverCert)
			if _, _, err := Latency(context.Background(), tc.client(), srv.URL, 1); err == nil {
				t.Fatal("expected connection to fail")
			}
		})
	}
}

func TestPlainClientCannotTalkToMTLS(t *testing.T) {
	p := newPKI(t)
	payload := testPayload(t)
	srv := startMTLS(t, payload, p.ca, p.ca.issue(t, "target", true))
	if _, _, err := Latency(context.Background(), NewClient(nil), srv.URL, 1); err == nil {
		t.Fatal("expected error")
	}
}

func TestDownloadContextCancel(t *testing.T) {
	payload := testPayload(t)
	srv := startPlain(t, payload)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err := Download(ctx, NewClient(nil), RunConfig{BaseURL: srv.URL, Duration: 5 * time.Second, Streams: 1})
	if err == nil {
		t.Fatal("expected error on canceled context")
	}
	if time.Since(start) > time.Second {
		t.Fatal("download did not stop on context cancel")
	}
}

// A download that stops receiving data fails after the data timeout with its own error
// (not context.Canceled, which would mark the subtest interrupted); a slow but steady one does not.
func TestDownloadDataTimeout(t *testing.T) {
	cases := map[string]struct {
		gap     time.Duration // pause between writes of the stub Target
		wantErr bool
	}{
		"stalled": {gap: time.Hour, wantErr: true},
		"steady":  {gap: 20 * time.Millisecond, wantErr: false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			stop := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				end := time.Now().Add(400 * time.Millisecond)
				for time.Now().Before(end) {
					w.Write(make([]byte, 1024))
					w.(http.Flusher).Flush()
					select {
					case <-time.After(tc.gap):
					case <-stop:
						return
					case <-r.Context().Done():
						return
					}
				}
			}))
			defer srv.Close()
			defer close(stop)
			start := time.Now()
			cfg := RunConfig{BaseURL: srv.URL, Duration: 400 * time.Millisecond, DataTimeout: 150 * time.Millisecond}
			res, _, err := Download(context.Background(), NewClient(nil), cfg)
			el := time.Since(start)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("steady download failed: %v", err)
				}
				return
			}
			var se *StageError
			if !errors.Is(err, ErrDataTimeout) || errors.Is(err, context.Canceled) || !errors.As(err, &se) || se.Stage != StageMeasure {
				t.Fatalf("err = %v, want stage measure with ErrDataTimeout", err)
			}
			// the first chunk starts the clock, so it counts as warm-up
			if got := res.WarmupBytes + res.Bytes; got != 1024 {
				t.Fatalf("received %d bytes, want the 1024 sent before the stall", got)
			}
			if el < 150*time.Millisecond || el > 2*time.Second {
				t.Fatalf("stopped after %v, want about the 150ms data timeout", el)
			}
		})
	}
}

// An upload whose body the connection stops taking (the Target reads no more, so the socket
// buffers fill) fails after the data timeout with its own error. A slow but steady reader
// does not trip it, nor does a result that comes later than the timeout after the body
// ended: the Target may still be reading what is buffered.
func TestUploadDataTimeout(t *testing.T) {
	cases := map[string]struct {
		chunk   int64         // bytes the stub Target reads per step, 0 = everything at once
		gap     time.Duration // pause between reads
		answer  time.Duration // pause between the end of the body and the result
		wantErr bool
	}{
		"stalled":     {chunk: 1024, gap: time.Hour, wantErr: true},
		"steady":      {chunk: 256 << 10, gap: 20 * time.Millisecond},
		"slow result": {answer: 400 * time.Millisecond},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			stop := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var got int64
				for {
					var n int64
					var err error
					if tc.chunk == 0 {
						n, err = io.Copy(io.Discard, r.Body)
					} else {
						n, err = io.CopyN(io.Discard, r.Body, tc.chunk)
					}
					got += n
					if err != nil || tc.chunk == 0 {
						break
					}
					select {
					case <-time.After(tc.gap):
					case <-stop:
						return
					case <-r.Context().Done():
						return
					}
				}
				select {
				case <-time.After(tc.answer):
				case <-stop:
					return
				}
				fmt.Fprintf(w, `{"bytes":%d,"elapsed_ns":1}`, got)
			}))
			defer srv.Close()
			defer close(stop)
			duration := 300 * time.Millisecond
			if tc.wantErr {
				duration = 5 * time.Second
			}
			start := time.Now()
			cfg := RunConfig{BaseURL: srv.URL, Duration: duration, DataTimeout: 150 * time.Millisecond}
			res, _, err := Upload(context.Background(), NewClient(nil), cfg, testPayload(t))
			el := time.Since(start)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("upload failed: %v", err)
				}
				return
			}
			var se *StageError
			if !errors.Is(err, ErrDataTimeout) || errors.Is(err, context.Canceled) || !errors.As(err, &se) || se.Stage != StageMeasure {
				t.Fatalf("err = %v, want stage measure with ErrDataTimeout", err)
			}
			if !res.HasSentBytes || res.SentBytes == 0 {
				t.Fatalf("sent bytes lost: %+v", res)
			}
			if el < 150*time.Millisecond || el > 2*time.Second {
				t.Fatalf("stopped after %v, want about the 150ms data timeout", el)
			}
		})
	}
}

func TestWatchdog(t *testing.T) {
	fired := make(chan struct{}, 1)
	wd := newWatchdog(50*time.Millisecond, func() { fired <- struct{}{} })
	select {
	case <-fired:
		t.Fatal("fired before the first kick")
	case <-time.After(100 * time.Millisecond):
	}
	wd.kick()
	select {
	case <-fired:
	case <-time.After(time.Second):
		t.Fatal("did not fire after a kick")
	}
	wd.kick()
	wd.stop()
	wd.kick() // ignored after stop
	select {
	case <-fired:
		t.Fatal("fired after stop")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestThroughputBps(t *testing.T) {
	tests := []struct {
		in   Throughput
		want float64
	}{
		{Throughput{Bytes: 125_000_000, Elapsed: time.Second}, 1e9},
		{Throughput{Bytes: 1_000, Elapsed: 2 * time.Second}, 4_000},
		{Throughput{Bytes: 1_000, Elapsed: 0}, 0}, // no division by zero
	}
	for _, tc := range tests {
		if got := tc.in.Bps(); got != tc.want {
			t.Errorf("%+v.Bps() = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestRunConfigValidate(t *testing.T) {
	ok := RunConfig{BaseURL: testURL, Duration: time.Second}
	tests := []struct {
		name    string
		mod     func(*RunConfig)
		wantErr bool
	}{
		{"ok", func(_ *RunConfig) {}, false},
		{"ok with warmup", func(c *RunConfig) { c.Warmup = time.Second }, false},
		{"ok max total", func(c *RunConfig) { c.Duration = MaxDuration - time.Second; c.Warmup = time.Second }, false},
		{"ok 1 stream", func(c *RunConfig) { c.Streams = 1 }, false},
		{"empty url", func(c *RunConfig) { c.BaseURL = "" }, true},
		{"zero duration", func(c *RunConfig) { c.Duration = 0 }, true},
		{"negative warmup", func(c *RunConfig) { c.Warmup = -time.Second }, true},
		{"total over max", func(c *RunConfig) { c.Duration = MaxDuration; c.Warmup = time.Second }, true},
		{"sum overflows", func(c *RunConfig) { c.Duration = 2_000_000 * time.Hour; c.Warmup = 2_000_000 * time.Hour }, true},
		{"warmup alone over max", func(c *RunConfig) { c.Warmup = MaxDuration + time.Second }, true},
		{"2 streams", func(c *RunConfig) { c.Streams = 2 }, true},
		{"negative pings", func(c *RunConfig) { c.Pings = -1 }, true},
		{"negative data timeout", func(c *RunConfig) { c.DataTimeout = -time.Second }, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := ok
			tc.mod(&c)
			if err := c.Validate(); (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestLatencyInvalidN(t *testing.T) {
	if _, _, err := Latency(context.Background(), NewClient(nil), "http://127.0.0.1:1", 0); err == nil {
		t.Fatal("expected error")
	}
}

// Upload must use the numbers measured by the receiver, not its own sent bytes.
func TestUploadUsesReceiverResult(t *testing.T) {
	tests := []struct {
		name    string
		resp    string
		want    Throughput
		wantErr bool
	}{
		{"receiver numbers", `{"bytes":1000,"elapsed_ns":1000000000,"warmup_bytes":10,"warmup_ns":5}`,
			Throughput{Bytes: 1000, Elapsed: time.Second, WarmupBytes: 10, WarmupElapsed: 5}, false},
		{"nothing after warmup", `{"bytes":0,"elapsed_ns":0,"warmup_bytes":10,"warmup_ns":5}`,
			Throughput{WarmupBytes: 10, WarmupElapsed: 5}, true},
		{"bad json", `not json`, Throughput{}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.URL.Query().Get("warmup"); got != dur100ms {
					t.Errorf("warmup query %q, want 100ms", got)
				}
				io.Copy(io.Discard, r.Body)
				w.Write([]byte(tc.resp))
			}))
			defer srv.Close()
			cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond, Warmup: 100 * time.Millisecond}
			got, _, err := Upload(context.Background(), NewClient(nil), cfg, testPayload(t))
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			// client-side count is always known and only informational
			if !got.HasSentBytes || got.SentBytes <= 0 {
				t.Fatalf("sent bytes %d known %v", got.SentBytes, got.HasSentBytes)
			}
			got.SentBytes, got.HasSentBytes = 0, false
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestUploadErrorStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "busy", http.StatusConflict)
	}))
	defer srv.Close()
	cfg := RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond}
	if _, _, err := Upload(context.Background(), NewClient(nil), cfg, testPayload(t)); err == nil {
		t.Fatal("expected error")
	}
}

func TestRun(t *testing.T) {
	payload := testPayload(t)
	srv, _ := startTarget(t, payload, testLimits())
	cfg := RunConfig{BaseURL: srv.URL, Duration: 200 * time.Millisecond, Pings: 3}
	ctx := context.Background()

	tests := []struct {
		name              string
		kinds             []Kind
		latency, down, up bool
	}{
		{"all by default", nil, true, true, true},
		{"only upload", []Kind{KindUpload}, false, false, true},
		{"latency and download, any order", []Kind{KindDownload, KindLatency}, true, true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := Run(ctx, NewClient(nil), cfg, payload, tc.kinds, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range res.Tests {
				if s.Err != nil {
					t.Fatalf("%s: %v", s.Kind, s.Err)
				}
			}
			_, lat := res.Get(KindLatency)
			_, down := res.Get(KindDownload)
			_, up := res.Get(KindUpload)
			if lat != tc.latency || down != tc.down || up != tc.up {
				t.Fatalf("got latency=%v download=%v upload=%v", lat, down, up)
			}
		})
	}
}

func TestRunInvalidRequest(t *testing.T) {
	cfg := RunConfig{BaseURL: "http://127.0.0.1:1", Duration: time.Second}
	for name, kinds := range map[string][]Kind{
		"unknown":   {"jitter"},
		"duplicate": {KindUpload, KindUpload},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Run(context.Background(), NewClient(nil), cfg, nil, kinds, nil); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	if _, err := Run(context.Background(), NewClient(nil), RunConfig{}, nil, nil, nil); err == nil {
		t.Fatal("invalid config: expected error")
	}
}

// A failing test is reported in its SubResult and does not stop the others.
func TestRunPartial(t *testing.T) {
	payload := testPayload(t)
	tg := NewTarget(payload, testLimits())
	mux := http.NewServeMux()
	mux.Handle("/", tg.Handler())
	mux.HandleFunc("GET /download", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "broken", http.StatusInternalServerError)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	res, err := Run(context.Background(), NewClient(nil), RunConfig{BaseURL: srv.URL, Duration: 200 * time.Millisecond, Pings: 3}, payload, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	lat, _ := res.Get(KindLatency)
	up, _ := res.Get(KindUpload)
	if lat.Err != nil || up.Err != nil {
		t.Fatalf("latency and upload should succeed: %v, %v", lat.Err, up.Err)
	}
	down, ok := res.Get(KindDownload)
	if !ok || down.Err == nil {
		t.Fatalf("download should fail, got %+v", down)
	}
	// metadata is kept on error: the connection was made
	if down.Meta.StartedAt.IsZero() || !down.Meta.PeerAddr.IsValid() {
		t.Fatalf("meta lost on error: %+v", down.Meta)
	}
}

// --- TLS penalty on localhost: go test -bench . -run ^$ ./internal/measurement ---

func benchDownload(b *testing.B, client *http.Client, url string) {
	var total Throughput
	for i := 0; i < b.N; i++ {
		res, _, err := Download(context.Background(), client, RunConfig{BaseURL: url, Duration: time.Second, Streams: 1})
		if err != nil {
			b.Fatal(err)
		}
		total.Bytes += res.Bytes
		total.Elapsed += res.Elapsed
	}
	b.ReportMetric(total.Bps()/1e6, "Mbit/s")
}

func BenchmarkDownloadHTTP(b *testing.B) {
	payload, _ := NewRandomBuffer(DefaultRandomBufferSize)
	srv := startPlain(b, payload)
	benchDownload(b, NewClient(nil), srv.URL)
}

func BenchmarkDownloadHTTPS(b *testing.B) {
	p := newPKI(b)
	payload, _ := NewRandomBuffer(DefaultRandomBufferSize)
	srv := startMTLS(b, payload, p.ca, p.ca.issue(b, "target", true))
	benchDownload(b, mtlsClient(b, p.ca, p.ca.issue(b, "client", false), "localhost"), srv.URL)
}

// The upload send window starts at the first body Read, not when Upload is called: a slow
// connection setup must not eat the planned duration.
func TestTimedReaderStartsAtFirstRead(t *testing.T) {
	r := &timedReader{payload: []byte("payload"), length: 100 * time.Millisecond}
	time.Sleep(200 * time.Millisecond) // connection setup longer than the whole window
	buf := make([]byte, 4)
	if n, err := r.Read(buf); n == 0 || err != nil {
		t.Fatalf("first read after setup: n=%d err=%v, want data", n, err)
	}
	time.Sleep(150 * time.Millisecond)
	if n, err := r.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after the window: n=%d err=%v, want EOF", n, err)
	}
	if r.sentBytes() != 4 {
		t.Fatalf("sent %d, want 4", r.sentBytes())
	}
}

// Read is called for every few kB of an upload: after the first one it must not allocate.
func TestTimedReaderReadDoesNotAllocate(t *testing.T) {
	r := &timedReader{payload: make([]byte, 64), length: time.Hour}
	buf := make([]byte, 16)
	if _, err := r.Read(buf); err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(100, func() { _, _ = r.Read(buf) }); n != 0 {
		t.Fatalf("Read allocates %v times, want 0", n)
	}
}
