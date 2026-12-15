package clientsvc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tvojacek/throughput-meter/internal/inventory"
	"github.com/tvojacek/throughput-meter/internal/measurement"
	"github.com/tvojacek/throughput-meter/internal/mtls"
	"github.com/tvojacek/throughput-meter/internal/pki"
	"github.com/tvojacek/throughput-meter/internal/store"
)

// fakeStore keeps runs and events in memory. finish rule mirrors finish_run:
// a run ends when every requested test has a Finished event.
type fakeStore struct {
	mu       sync.Mutex
	createEr error
	lostAck  error         // CreateRun commits the run but returns this error (lost COMMIT response)
	block    chan struct{} // CreateRun waits for it to close (nil = no wait)
	sweepErr error
	finErr   error // returned for every Finished event (e.g. a permanent DB error)
	runs     map[int64]*fakeRun
	nextID   int64
}

type fakeRun struct {
	req    store.NewRun
	status string
	events []measurement.Event
}

func newFakeStore() *fakeStore { return &fakeStore{runs: map[int64]*fakeRun{}} }

func (f *fakeStore) CreateRun(_ context.Context, r store.NewRun) (int64, error) {
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createEr != nil {
		return 0, f.createEr
	}
	f.nextID++
	f.runs[f.nextID] = &fakeRun{req: r, status: jobQueued}
	return f.nextID, f.lostAck
}

func (f *fakeStore) StartRun(_ context.Context, id int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.runs[id]
	if r == nil || r.status != jobQueued {
		return false, nil
	}
	r.status = jobRunning
	return true, nil
}

func (f *fakeStore) WriteEvent(_ context.Context, id int64, ev measurement.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.runs[id]
	if ev.Phase == measurement.Finished && f.finErr != nil {
		return f.finErr
	}
	r.events = append(r.events, ev)
	// mirrors finish_run (db/001_runs.sql): only a 'running' run ends, a retried event counts
	// once per subtest, and only succeeded/failed subtests count; a canceled one ('interrupted')
	// leaves the run for the sweep
	if r.status != jobRunning {
		return nil
	}
	last := map[measurement.Kind]*measurement.SubResult{}
	for _, e := range r.events {
		if e.Phase == measurement.Finished {
			last[e.Kind] = e.Result
		}
	}
	done, ok := 0, 0
	for _, res := range last {
		switch {
		case res.Err == nil:
			done++
			ok++
		case !errors.Is(res.Err, context.Canceled):
			done++
		}
	}
	if done == len(r.req.Tests) {
		switch {
		case ok == done:
			r.status = "succeeded"
		case ok > 0:
			r.status = "partial"
		default:
			r.status = "failed"
		}
	}
	return nil
}

func (f *fakeStore) GetRun(_ context.Context, id int64) (store.Run, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.runs[id]
	if r == nil {
		return store.Run{}, store.ErrNotFound
	}
	return store.Run{ID: id, Status: r.status, Target: r.req.TargetName}, nil
}

func (f *fakeStore) ListRuns(_ context.Context, _ int) ([]store.Run, error) { return nil, nil }
func (f *fakeStore) Analytics(_ context.Context, q store.AnalyticsQuery) (store.Analytics, error) {
	return store.Analytics{Since: q.Since, Target: q.Target}, nil
}
func (f *fakeStore) InterruptRun(_ context.Context, id int64, _ string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.runs[id]; ok && (r.status == jobQueued || r.status == jobRunning) {
		r.status = "interrupted"
		return true, nil
	}
	return false, nil
}

func (f *fakeStore) Sweep(_ context.Context, _, _ string) (int64, error) {
	return 0, f.sweepErr
}

func (f *fakeStore) run(id int64) fakeRun {
	f.mu.Lock()
	defer f.mu.Unlock()
	return *f.runs[id]
}

// env is a target and a Client service over real mTLS with certificates from internal/pki.
type env struct {
	svc    *Service
	store  *fakeStore
	api    *httptest.Server
	cli    *http.Client // API user with the "cli" certificate
	target *http.Client // a target certificate used as client (must be rejected)
	// the Client's own measurement certificate used against the API (must be rejected: other CA)
	measurementClient *http.Client
}

func load(t *testing.T, dir, cert, key string) mtls.Config {
	t.Helper()
	return loadCA(t, dir, pki.MeasurementCAFile, cert, key)
}

func loadCA(t *testing.T, dir, ca, cert, key string) mtls.Config {
	t.Helper()
	c, err := mtls.Load(filepath.Join(dir, ca), filepath.Join(dir, cert), filepath.Join(dir, key))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func newEnv(t *testing.T, queue int, worker bool) *env {
	t.Helper()
	dir := t.TempDir()
	bundle, err := pki.Issue(pki.Set{
		Targets:  []inventory.Target{{Name: nameTarget, URI: "https://localhost:1"}},
		Clients:  []inventory.Identity{{Name: nameClient}},
		APIUsers: []inventory.Identity{{Name: "cli"}},
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = bundle.Replace(dir); err != nil {
		t.Fatal(err)
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Target service
	tCert, tKey := pki.TargetFiles("target")
	targetTLS := load(t, dir, tCert, tKey)
	payload, _ := measurement.NewRandomBuffer(measurement.DefaultRandomBufferSize)
	tg := measurement.NewTarget(payload, measurement.DefaultLimits())
	tsrv := httptest.NewUnstartedServer(tg.Handler())
	tsrv.Config.ConnContext = tg.ConnContext
	tsrv.TLS, err = mtls.ServerConfig(targetTLS)
	if err != nil {
		t.Fatal(err)
	}
	tsrv.Config.ErrorLog = slog.NewLogLogger(quiet.Handler(), slog.LevelError)
	tsrv.StartTLS()
	t.Cleanup(tsrv.Close)

	// Client service: its own cert as API server cert and for calls to the target
	cCert, cKey := pki.ClientFiles("client")
	clientTLS := load(t, dir, cCert, cKey)
	toTarget := clientTLS
	toTarget.ServerName = "localhost"
	ct, err := mtls.ClientConfig(toTarget)
	if err != nil {
		t.Fatal(err)
	}
	fs := newFakeStore()
	svc, err := New(Options{
		Name: nameClient, Store: fs, Payload: payload, QueueSize: queue, Log: quiet,
		Targets: []Target{{Name: nameTarget, URI: tsrv.URL, HTTP: measurement.NewClient(ct)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer(svc.Handler())
	aCert, aKey := pki.APIFiles("client")
	api.TLS, err = mtls.ServerConfig(loadCA(t, dir, pki.APICAFile, aCert, aKey))
	if err != nil {
		t.Fatal(err)
	}
	api.Config.ErrorLog = slog.NewLogLogger(quiet.Handler(), slog.LevelError)
	api.StartTLS()
	t.Cleanup(api.Close)

	if worker {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { svc.Worker(ctx, context.Background()); close(done) }()
		t.Cleanup(func() { cancel(); <-done })
	}

	mtlsClient := func(cert, key string) *http.Client {
		c := loadCA(t, dir, pki.APICAFile, cert, key)
		c.ServerName = "client" // SAN of the client certificate
		cfg, err := mtls.ClientConfig(c)
		if err != nil {
			t.Fatal(err)
		}
		return measurement.NewClient(cfg)
	}
	cliCert, cliKey := pki.APIUserFiles("cli")
	return &env{svc: svc, store: fs, api: api, cli: mtlsClient(cliCert, cliKey), target: mtlsClient(tCert, tKey),
		measurementClient: mtlsClient(cCert, cKey)}
}

func (e *env) post(t *testing.T, body string) (int, map[string]any) {
	t.Helper()
	resp, err := postCtx(t.Context(), e.cli, e.api.URL+"/runs", "application/json", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// End to end in process: API user -> Client API -> queue -> worker -> Target, events -> store.
func TestEndToEnd(t *testing.T) {
	e := newEnv(t, 2, true)
	status, out := e.post(t, `{"target":"target","duration":"200ms","warmup":"100ms","pings":3}`)
	if status != http.StatusAccepted {
		t.Fatalf("status %d %v", status, out)
	}
	id := int64(out["id"].(float64))

	deadline := time.Now().Add(10 * time.Second)
	for e.store.run(id).status == jobQueued || e.store.run(id).status == jobRunning {
		if time.Now().After(deadline) {
			t.Fatal("run did not finish")
		}
		time.Sleep(20 * time.Millisecond)
	}
	r := e.store.run(id)
	if r.status != "succeeded" {
		t.Fatalf("status %q, events %+v", r.status, r.events)
	}
	if len(r.events) != 6 {
		t.Fatalf("%d events, want 6", len(r.events))
	}
	for _, ev := range r.events {
		if ev.Phase != measurement.Finished {
			continue
		}
		if len(ev.Result.Meta.CertSHA256) != 32 || !ev.Result.Meta.PeerAddr.IsValid() {
			t.Fatalf("%s: meta %+v", ev.Kind, ev.Result.Meta)
		}
		if ev.Kind != measurement.KindLatency && !ev.Result.Throughput.HasSentBytes {
			t.Fatalf("%s: sent bytes missing", ev.Kind)
		}
	}
	if r.req.ClientName != "client" || r.req.Duration != 200*time.Millisecond || len(r.req.Tests) != 3 {
		t.Fatalf("stored request %+v", r.req)
	}
	if r.req.PingInterval != measurement.DefaultPingInterval {
		t.Fatalf("stored ping interval %v, want the default", r.req.PingInterval)
	}

	resp, err := getCtx(t.Context(), e.cli, e.api.URL+"/runs/"+"1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET run: %d", resp.StatusCode)
	}
}

func TestPostRunValidation(t *testing.T) {
	e := newEnv(t, 1, false)
	for name, body := range map[string]string{
		"unknown target":    `{"target":"evil"}`,
		"bad duration":      `{"target":"target","duration":"5"}`,
		"too long":          `{"target":"target","duration":"61m"}`,
		"overflowing sum":   `{"target":"target","duration":"2000000h","warmup":"2000000h"}`,
		"unknown test":      `{"target":"target","tests":["jitter"]}`,
		"unknown field":     `{"target":"target","url":"https://evil"}`,
		"negative warm-up":  `{"target":"target","warmup":"-1s"}`,
		"bad interval":      `{"target":"target","ping_interval":"5"}`,
		"negative interval": `{"target":"target","ping_interval":"-1ms"}`,
		"interval too long": `{"target":"target","ping_interval":"61m"}`,
		"too many pings":    `{"target":"target","pings":100001}`,
		"bad lease wait":    `{"target":"target","lease_wait":"5"}`,
		"zero lease wait":   `{"target":"target","lease_wait":"0s"}`,
		"lease wait long":   `{"target":"target","lease_wait":"61m"}`,
		"not json":          `{`,
		"two values":        `{"target":"target"}{"target":"target"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if status, out := e.post(t, body); status != http.StatusBadRequest {
				t.Fatalf("status %d %v, want 400", status, out)
			}
		})
	}
}

// ping_interval: unset -> default, "0s" is kept as an explicit 0 (back-to-back).
func TestPostRunPingInterval(t *testing.T) {
	e := newEnv(t, 3, false)
	for body, want := range map[string]time.Duration{
		`{"target":"target"}`:                         measurement.DefaultPingInterval,
		`{"target":"target","ping_interval":"0s"}`:    0,
		`{"target":"target","ping_interval":"250ms"}`: 250 * time.Millisecond,
	} {
		status, out := e.post(t, body)
		if status != http.StatusAccepted {
			t.Fatalf("%s: status %d %v", body, status, out)
		}
		if got := e.store.run(int64(out["id"].(float64))).req.PingInterval; got != want {
			t.Fatalf("%s: stored %v, want %v", body, got, want)
		}
	}
}

// Queue full -> 409 and nothing stored; DB down -> 503 and the slot is released.
func TestPostRunQueueAndDB(t *testing.T) {
	e := newEnv(t, 1, false) // no worker: the queue never drains
	if status, _ := e.post(t, `{"target":"target"}`); status != http.StatusAccepted {
		t.Fatalf("first: %d", status)
	}
	if status, _ := e.post(t, `{"target":"target"}`); status != http.StatusConflict {
		t.Fatalf("second: %d, want 409", status)
	}
	if len(e.store.runs) != 1 {
		t.Fatalf("%d runs stored, want 1", len(e.store.runs))
	}

	e2 := newEnv(t, 1, false)
	e2.store.createEr = errors.New("connection refused")
	if status, _ := e2.post(t, `{"target":"target"}`); status != http.StatusServiceUnavailable {
		t.Fatalf("db down: %d, want 503", status)
	}
	e2.store.createEr = nil
	if status, _ := e2.post(t, `{"target":"target"}`); status != http.StatusAccepted {
		t.Fatalf("slot not released after 503: %d", status)
	}

	// the insert committed but its answer was lost: the run is found by id and queued
	e3 := newEnv(t, 2, false)
	e3.store.lostAck = errors.New("timeout after commit")
	if status, _ := e3.post(t, `{"target":"target"}`); status != http.StatusAccepted {
		t.Fatalf("committed run: %d, want 202", status)
	}
	if len(e3.svc.queue) != 1 {
		t.Fatalf("%d jobs queued, want 1", len(e3.svc.queue))
	}
}

// The shutdown sweep waits for an insert still in progress, so it sees the row.
func TestWaitCreates(t *testing.T) {
	e := newEnv(t, 2, false)
	e.store.block = make(chan struct{})
	posted := make(chan int)
	go func() { status, _ := e.post(t, `{"target":"target"}`); posted <- status }()
	time.Sleep(100 * time.Millisecond) // the handler is now blocked inside CreateRun
	done := make(chan struct{})
	go func() { e.svc.WaitCreates(); close(done) }()
	select {
	case <-done:
		t.Fatal("WaitCreates returned while an insert is in progress")
	case <-time.After(100 * time.Millisecond):
	}
	close(e.store.block)
	<-done
	if status := <-posted; status != http.StatusAccepted {
		t.Fatalf("post: %d", status)
	}
	// after it, inserts are refused: they would commit after the sweep
	e.store.block = nil
	if status, _ := e.post(t, `{"target":"target"}`); status != http.StatusServiceUnavailable {
		t.Fatalf("post after WaitCreates: %d, want 503", status)
	}
}

func TestGetEndpoints(t *testing.T) {
	e := newEnv(t, 1, false)
	for path, want := range map[string]int{
		"/runs/999":                 http.StatusNotFound,
		"/runs/x":                   http.StatusBadRequest,
		"/runs?limit=0":             http.StatusBadRequest,
		"/runs":                     http.StatusOK,
		"/targets":                  http.StatusOK,
		"/analytics":                http.StatusOK,
		"/analytics?since=1h&top=5": http.StatusOK,
		"/analytics?since=-1h":      http.StatusBadRequest,
		"/analytics?bucket=1s":      http.StatusBadRequest,
	} {
		resp, err := getCtx(t.Context(), e.cli, e.api.URL+path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s: %d, want %d", path, resp.StatusCode, want)
		}
	}
}

// Only API user certificates of the API CA may call the API: a target certificate or a
// measurement client certificate (other CA) is rejected in the TLS handshake.
func TestAPIRequiresClientCertificate(t *testing.T) {
	e := newEnv(t, 1, false)
	if resp, err := getCtx(t.Context(), e.target, e.api.URL+"/targets"); err == nil {
		resp.Body.Close()
		t.Fatal("target certificate accepted as API client")
	}
	if resp, err := getCtx(t.Context(), e.measurementClient, e.api.URL+"/targets"); err == nil {
		resp.Body.Close()
		t.Fatal("measurement client certificate accepted as API client")
	}
	plain := &http.Client{Transport: &http.Transport{TLSClientConfig: e.cli.Transport.(*http.Transport).TLSClientConfig.Clone()}}
	plain.Transport.(*http.Transport).TLSClientConfig.Certificates = nil
	if resp, err := getCtx(t.Context(), plain, e.api.URL+"/targets"); err == nil {
		resp.Body.Close()
		t.Fatal("client without certificate accepted")
	}
}

// A failed sweep is returned, so the startup can retry it or fail (no API before recovery).
func TestSweepError(t *testing.T) {
	fs := newFakeStore()
	fs.sweepErr = errors.New("db down")
	svc, err := New(Options{Name: nameClient, Store: fs, Payload: []byte{1}, QueueSize: 1, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Targets: []Target{{Name: nameTarget, URI: "https://target:1", HTTP: http.DefaultClient}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Sweep(context.Background(), "client restarted"); err == nil || !strings.Contains(err.Error(), "db down") {
		t.Fatalf("err %v", err)
	}
	fs.sweepErr = nil
	if err := svc.Sweep(context.Background(), "client restarted"); err != nil {
		t.Fatal(err)
	}
}

// A result the DB permanently rejects must not leave the run 'running' until the next sweep.
func TestUnwrittenResultInterruptsRun(t *testing.T) {
	e := newEnv(t, 2, true)
	e.store.mu.Lock()
	e.store.finErr = &pgconn.PgError{Code: "23514", Message: "check violation"}
	e.store.mu.Unlock()
	status, out := e.post(t, `{"target":"target","tests":["latency"],"pings":2}`)
	if status != http.StatusAccepted {
		t.Fatalf("status %d %v", status, out)
	}
	id := int64(out["id"].(float64))
	deadline := time.Now().Add(10 * time.Second)
	for e.store.run(id).status == jobQueued || e.store.run(id).status == jobRunning {
		if time.Now().After(deadline) {
			t.Fatal("run stayed unfinished")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if r := e.store.run(id); r.status != "interrupted" {
		t.Fatalf("status %q, want interrupted", r.status)
	}
}
