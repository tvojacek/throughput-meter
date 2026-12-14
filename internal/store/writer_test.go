package store

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tvojacek/throughput-meter/internal/measurement"
)

// flakyStore fails the first `fail` writes with err, then succeeds.
type flakyStore struct {
	mu      sync.Mutex
	fail    int
	err     error
	written []measurement.Event
	calls   int
}

func (f *flakyStore) WriteEvent(_ context.Context, _ int64, ev measurement.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.fail != 0 {
		if f.fail > 0 {
			f.fail--
		}
		return f.err
	}
	f.written = append(f.written, ev)
	return nil
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func send(events chan<- measurement.Event, kinds ...measurement.Kind) {
	for _, k := range kinds {
		events <- measurement.Event{Kind: k, Phase: measurement.Started, At: time.Now()}
	}
	close(events)
}

func TestWriterRetriesUntilWritten(t *testing.T) {
	st := &flakyStore{fail: 3, err: errors.New("connection refused")}
	w := &Writer{Store: st, Log: quiet(), MinBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond}
	events := make(chan measurement.Event)
	go send(events, measurement.KindLatency, measurement.KindDownload)
	if n := w.Consume(context.Background(), 1, events); n != 0 {
		t.Fatalf("%d unwritten", n)
	}
	if len(st.written) != 2 || st.written[0].Kind != measurement.KindLatency || st.calls != 5 {
		t.Fatalf("written %d in %d calls", len(st.written), st.calls)
	}
}

// While the writer retries it does not read the channel: the producer (Run) is blocked.
func TestWriterBackpressure(t *testing.T) {
	st := &flakyStore{fail: -1, err: errors.New("db down")}
	w := &Writer{Store: st, Log: quiet(), MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan measurement.Event)
	done := make(chan int)
	go func() { done <- w.Consume(ctx, 1, events) }()

	events <- measurement.Event{Kind: measurement.KindLatency}
	select {
	case events <- measurement.Event{Kind: measurement.KindDownload}:
		t.Fatal("second event accepted while the first is not written")
	case <-time.After(50 * time.Millisecond):
	}
	// drain deadline: the stuck event is given up (logged), later ones are still read
	cancel()
	events <- measurement.Event{Kind: measurement.KindDownload}
	close(events)
	if n := <-done; n != 2 {
		t.Fatalf("unwritten %d, want 2", n)
	}
}

// A permanent error (e.g. constraint violation) is not retried forever.
func TestWriterPermanentError(t *testing.T) {
	st := &flakyStore{fail: -1, err: &pgconn.PgError{Code: "23514"}}
	w := &Writer{Store: st, Log: quiet(), MinBackoff: time.Millisecond}
	events := make(chan measurement.Event)
	go send(events, measurement.KindUpload)
	if n := w.Consume(context.Background(), 1, events); n != 1 || st.calls != 1 {
		t.Fatalf("unwritten %d calls %d, want 1 / 1", n, st.calls)
	}
}

func TestPermanent(t *testing.T) {
	for err, want := range map[error]bool{
		errors.New("x"):                false,
		&pgconn.PgError{Code: "08006"}: false, // connection failure
		&pgconn.PgError{Code: "57P01"}: false, // admin shutdown
		&pgconn.PgError{Code: "23505"}: true,
		&pgconn.PgError{Code: "42501"}: true, // insufficient privilege
		context.Canceled:               false,
	} {
		if got := Permanent(err); got != want {
			t.Errorf("Permanent(%v) = %v", err, got)
		}
	}
}

func TestRetryStopsOnContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	calls := 0
	err := Retry(ctx, time.Millisecond, 5*time.Millisecond, func(context.Context) error { calls++; return errors.New("down") })
	if !errors.Is(err, context.DeadlineExceeded) || calls < 2 {
		t.Fatalf("err %v after %d calls", err, calls)
	}
}

func TestEventLogKeepsResult(t *testing.T) {
	r := measurement.SubResult{Kind: measurement.KindDownload, Err: errors.New("boom"),
		Throughput: measurement.Throughput{Bytes: 5}}
	e := eventLog(measurement.Event{Kind: r.Kind, Phase: measurement.Finished, Result: &r})
	if e.Err != "boom" || e.Throughput == nil || e.Throughput.Bytes != 5 || e.Phase != "finished" {
		t.Fatalf("%+v", e)
	}
}

// A Started event the DB rejects for good stops the run: no traffic that cannot be recorded.
func TestWriterRejectStopsRun(t *testing.T) {
	payload := make([]byte, 64<<10)
	tg := measurement.NewTarget(payload, measurement.DefaultLimits())
	srv := httptest.NewUnstartedServer(tg.Handler())
	srv.Config.ConnContext = tg.ConnContext
	srv.Start()
	t.Cleanup(srv.Close)

	st := &flakyStore{fail: -1, err: &pgconn.PgError{Code: "42501"}}
	w := &Writer{Store: st, Log: quiet(), MinBackoff: time.Millisecond}
	events := make(chan measurement.Event)
	done := make(chan int)
	go func() { done <- w.Consume(context.Background(), 1, events) }()
	cfg := measurement.RunConfig{BaseURL: srv.URL, Duration: 100 * time.Millisecond, PingInterval: 20 * time.Millisecond}
	res, err := measurement.Run(context.Background(), measurement.NewClient(nil), cfg, payload, nil, events)
	close(events)
	if n := <-done; n != 1 {
		t.Fatalf("unwritten %d, want 1 (the first Started)", n)
	}
	if !errors.Is(err, measurement.ErrNotRecorded) {
		t.Fatalf("run error %v, want ErrNotRecorded", err)
	}
	if len(res.Tests) != 0 {
		t.Fatalf("%d subtests ran after a rejected start", len(res.Tests))
	}
}

// inet has no zone: a link-local peer address is stored without it.
func TestNullAddrDropsZone(t *testing.T) {
	a := netip.MustParseAddr("fe80::1%eth0")
	if got := nullAddr(a); got != "fe80::1" {
		t.Fatalf("got %v, want fe80::1", got)
	}
}
