// Package clientsvc is the Client service: HTTP API for an API user (CLI) that runs one
// measurement at a time against allowlisted targets, synchronously, and stores it.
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
	CreateRun(ctx context.Context, r store.NewRun) (int64, error)
	StartRun(ctx context.Context, id int64) (bool, error)
	WriteEvent(ctx context.Context, runID int64, ev measurement.Event) error
	InterruptRun(ctx context.Context, id int64, reason string) (bool, error)
	GetRun(ctx context.Context, id int64) (store.Run, error)
	ListRuns(ctx context.Context, limit int) ([]store.Run, error)
	Analytics(ctx context.Context, q store.AnalyticsQuery) (store.Analytics, error)
	Sweep(ctx context.Context, clientName, reason string) (int64, error)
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
	Name    string // own mTLS identity, stored as client_name
	Store   Store
	Targets []Target
	Payload []byte // upload data
	Log     *slog.Logger

	// Into every run (measurement.RunConfig): 0 = DefaultGrace, 0 = DefaultDataTimeout.
	Grace       time.Duration
	DataTimeout time.Duration
}

type job struct {
	id     int64
	target Target
	cfg    measurement.RunConfig
	tests  []measurement.Kind
}

// Service runs one measurement at a time inside POST /runs. Create with New, serve Handler.
type Service struct {
	opt     Options
	targets map[string]Target
	log     *slog.Logger
	running sync.Mutex // held for a whole run: a second POST /runs gets 409
}

func New(opt Options) (*Service, error) {
	if opt.Name == "" || opt.Store == nil || len(opt.Targets) == 0 || len(opt.Payload) == 0 {
		return nil, errors.New("clientsvc: name, store, targets and payload are required")
	}
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	s := &Service{opt: opt, targets: map[string]Target{}, log: opt.Log}
	for _, t := range opt.Targets {
		s.targets[t.Name] = t
	}
	return s, nil
}

// dbTimeout bounds one database call of a run. The calls do not follow the request context:
// a caller that disconnects must not leave the run half written.
const dbTimeout = 10 * time.Second

// db is a context for one database call: not canceled with ctx, bounded by dbTimeout.
func db(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), dbTimeout)
}

// measure runs j and stores it. The run is 'running' in the DB before any traffic; the
// results are written after the measurement. ctx cancels the measurement (no new subtest).
func (s *Service) measure(ctx context.Context, j job) error {
	log := s.log.With("run_id", j.id, "target", j.target.Name)
	dctx, cancel := db(ctx)
	started, err := s.opt.Store.StartRun(dctx, j.id)
	cancel()
	if err != nil {
		// nothing else returns to this run: mark it now, the startup sweep only after a restart
		s.interrupt(ctx, j.id, "not started: "+err.Error())
		return fmt.Errorf("start run: %w", err)
	}
	if !started {
		return errors.New("start run: the run is not queued")
	}
	log.Info("run started", "tests", j.tests)
	res, runErr := measurement.Run(ctx, j.target.HTTP, j.cfg, s.opt.Payload, j.tests)
	attrs := resultAttrs(res)
	if err := s.store(ctx, j.id, res); err != nil {
		log.Error("results not stored", append(attrs, "err", err)...)
		s.interrupt(ctx, j.id, "results not written to the database")
		return err
	}
	if runErr != nil {
		log.Warn("run canceled", append(attrs, "err", runErr)...)
		s.interrupt(ctx, j.id, "canceled: "+runErr.Error())
		return nil
	}
	log.Info("run finished", attrs...)
	return nil
}

// store writes every subtest of res: its start, then its result (the last one finishes the run).
func (s *Service) store(ctx context.Context, id int64, res measurement.Result) error {
	for i := range res.Tests {
		sub := &res.Tests[i]
		at := sub.Meta.StartedAt
		if at.IsZero() { // failed before its first request
			at = sub.Meta.FinishedAt
		}
		for _, ev := range []measurement.Event{
			{Kind: sub.Kind, Phase: measurement.Started, At: at},
			{Kind: sub.Kind, Phase: measurement.Finished, At: time.Now(), Result: sub},
		} {
			dctx, cancel := db(ctx)
			err := s.opt.Store.WriteEvent(dctx, id, ev)
			cancel()
			if err != nil {
				return fmt.Errorf("%s: %w", sub.Kind, err)
			}
		}
	}
	return nil
}

// interrupt marks the run interrupted (subtests that did not run); on error the next sweep does.
func (s *Service) interrupt(ctx context.Context, id int64, reason string) {
	dctx, cancel := db(ctx)
	defer cancel()
	if _, err := s.opt.Store.InterruptRun(dctx, id, reason); err != nil {
		s.log.Error("run not closed, the next sweep interrupts it", "run_id", id, "err", err)
	}
}

// resultAttrs are the log attributes of a finished run: each subtest's error or main value.
func resultAttrs(res measurement.Result) []any {
	var attrs []any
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
