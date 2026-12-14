// Package clientsvc is the Client service: HTTP API for an API user (CLI), an in-memory
// queue with a single worker that runs measurements against allowlisted targets, and the
// hand-over of results to the database writer.
package clientsvc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/tvojacek/throughput-meter/internal/measurement"
	"github.com/tvojacek/throughput-meter/internal/store"
)

// Store is the database API the service needs (*store.Store, or a fake in tests).
type Store interface {
	store.EventStore
	CreateRun(ctx context.Context, r store.NewRun) (int64, error)
	StartRun(ctx context.Context, id int64) (bool, error)
	GetRun(ctx context.Context, id int64) (store.Run, error)
	ListRuns(ctx context.Context, limit int) ([]store.Run, error)
	Analytics(ctx context.Context, q store.AnalyticsQuery) (store.Analytics, error)
	Sweep(ctx context.Context, clientName, reason string) (int64, error)
	InterruptRun(ctx context.Context, id int64, reason string) (bool, error)
}

// Target is one allowlisted target with its own mTLS HTTP client
// (ServerName = host from its URI, checked against the target certificate).
type Target struct {
	Name        string
	URI         string
	Description string
	HTTP        *http.Client
}

// Options of the service.
type Options struct {
	Name       string // own mTLS identity, stored as client_name
	Store      Store
	Targets    []Target
	Payload    []byte // upload data
	QueueSize  int    // waiting runs; a full queue answers 409
	Log        *slog.Logger
	MinBackoff time.Duration // DB retry, defaults in store.Retry
	MaxBackoff time.Duration

	// Into every run (measurement.RunConfig): 0 = the Target's grace, 0 = DefaultDataTimeout.
	Grace       time.Duration
	DataTimeout time.Duration
}

type job struct {
	id     int64
	target Target
	cfg    measurement.RunConfig
	tests  []measurement.Kind
}

// Service holds the queue. Create with New, run Worker in one goroutine, serve Handler.
type Service struct {
	opt     Options
	targets map[string]Target
	log     *slog.Logger
	// slots limits accepted runs (queued + being inserted). A slot is taken before the DB
	// insert, so a run that got an id always fits into queue.
	slots  chan struct{}
	queue  chan job
	writer *store.Writer
	// creating is read-held by every POST /runs insert: they are detached from the request
	// and may outlive the API shutdown; the shutdown sweep waits for them (WaitCreates).
	creating       sync.RWMutex
	createsStopped bool // set by WaitCreates: later inserts are refused
}

// WaitCreates waits until no run insert is in progress and refuses later ones, so a sweep
// after it sees every row. Each insert is bounded (createRunTimeout, plus the same for its
// commit check).
func (s *Service) WaitCreates() {
	s.creating.Lock()
	s.createsStopped = true
	s.creating.Unlock()
}

func New(opt Options) (*Service, error) {
	if opt.Name == "" || opt.Store == nil || len(opt.Targets) == 0 || len(opt.Payload) == 0 {
		return nil, errors.New("clientsvc: name, store, targets and payload are required")
	}
	if opt.QueueSize < 1 {
		return nil, errors.New("clientsvc: queue size must be >= 1")
	}
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	s := &Service{
		opt:     opt,
		targets: map[string]Target{},
		log:     opt.Log,
		slots:   make(chan struct{}, opt.QueueSize),
		queue:   make(chan job, opt.QueueSize),
		writer:  &store.Writer{Store: opt.Store, Log: opt.Log, MinBackoff: opt.MinBackoff, MaxBackoff: opt.MaxBackoff},
	}
	for _, t := range opt.Targets {
		s.targets[t.Name] = t
	}
	return s, nil
}

// Worker runs queued jobs one at a time until ctx is done.
//
// ctx cancels the running measurement (no new subtest starts). drainCtx bounds how long
// the writer may still retry the events of that run; after it, they are logged.
// Runs left queued or running are marked interrupted by the sweep (startup / shutdown).
func (s *Service) Worker(ctx, drainCtx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-s.queue:
			<-s.slots
			if ctx.Err() != nil {
				// select picks at random when both are ready: a job dequeued during shutdown
				// stays 'queued' in the DB and the sweep marks it interrupted
				return
			}
			s.runJob(ctx, drainCtx, j)
		}
	}
}

func (s *Service) runJob(ctx, drainCtx context.Context, j job) {
	log := s.log.With("run_id", j.id, "target", j.target.Name)
	if !s.startRun(ctx, j, log) {
		return
	}

	log.Info("run started", "tests", j.tests)
	events := make(chan measurement.Event)
	done := make(chan int)
	go func() { done <- s.writer.Consume(drainCtx, j.id, events) }()
	res, err := measurement.Run(ctx, j.target.HTTP, j.cfg, s.opt.Payload, j.tests, events)
	close(events)
	unwritten := <-done

	attrs := resultAttrs(res, unwritten)
	if unwritten > 0 {
		s.closeUnwritten(drainCtx, j, log, attrs, unwritten)
		return
	}
	if err != nil {
		log.Warn("run canceled", append(attrs, "err", err)...)
		return
	}
	log.Info("run finished", attrs...)
}

// startRun marks the run 'running', waiting for the DB as long as it takes: no traffic
// without a committed 'running' row. false = do not measure (DB error or run no longer queued).
func (s *Service) startRun(ctx context.Context, j job, log *slog.Logger) bool {
	var started bool
	err := store.Retry(ctx, s.opt.MinBackoff, s.opt.MaxBackoff, func(ctx context.Context) error {
		var err error
		started, err = s.opt.Store.StartRun(ctx, j.id)
		if err != nil && !store.Permanent(err) {
			log.Warn("start run failed, retrying", "err", err)
		}
		return err
	})
	if err != nil {
		log.Error("run not started", "err", err)
		return false
	}
	if !started {
		log.Warn("run is no longer queued, skipped")
	}
	return started
}

// resultAttrs are the log attributes of a finished run: each subtest's error or main value.
func resultAttrs(res measurement.Result, unwritten int) []any {
	attrs := []any{"unwritten_events", unwritten}
	for _, t := range res.Tests {
		switch {
		case t.Err != nil:
			attrs = append(attrs, string(t.Kind), t.Err.Error())
		case t.Kind == measurement.KindLatency:
			attrs = append(attrs, "latency_median", t.Latency.Median.String())
		default:
			attrs = append(attrs, string(t.Kind)+"_mbps", int64(t.Throughput.Bps()/1e6))
		}
	}
	return attrs
}

// closeUnwritten handles a run with events the DB did not take (rejected, or the drain deadline
// passed): the run would stay 'running' until the next sweep, so it is closed now; the events
// are in the log.
func (s *Service) closeUnwritten(drainCtx context.Context, j job, log *slog.Logger, attrs []any, unwritten int) {
	reason := fmt.Sprintf("%d result events not written to the database", unwritten)
	var interrupted bool
	err := store.Retry(drainCtx, s.opt.MinBackoff, s.opt.MaxBackoff, func(ctx context.Context) error {
		var err error
		interrupted, err = s.opt.Store.InterruptRun(ctx, j.id, reason)
		return err
	})
	switch {
	case err != nil:
		log.Error("run not closed: results not stored, the next sweep interrupts it", append(attrs, "interrupt_err", err)...)
	case interrupted:
		log.Error("run interrupted: results not stored", attrs...)
	default:
		// only Started events were lost: every result was written and the run is finished
		log.Warn("run finished, some start events not written", attrs...)
	}
}

// Sweep marks own unfinished runs interrupted.
func (s *Service) Sweep(ctx context.Context, reason string) error {
	n, err := s.opt.Store.Sweep(ctx, s.opt.Name, reason)
	if err != nil {
		return fmt.Errorf("sweep: %w", err)
	}
	if n > 0 {
		s.log.Warn("unfinished runs marked interrupted", "runs", n, "reason", reason)
	}
	return nil
}
