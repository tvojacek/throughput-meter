package store

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tvojacek/throughput-meter/internal/measurement"
)

// EventStore is what the Writer needs (Store, or a fake in tests).
type EventStore interface {
	WriteEvent(ctx context.Context, runID int64, ev measurement.Event) error
}

// Writer is the single goroutine that writes subtest events, in order.
//
// A failed write is retried with capped exponential backoff, forever, until it succeeds
// or ctx is done: events are never dropped while the Client runs. Every event is
// acknowledged after its write (Event.Reject with the write error, nil = stored), and
// measurement.Run waits for the ack of Started before any traffic of that subtest: an
// unavailable DB stops measuring, and a rejected write ends the run, instead of producing
// unrecorded traffic.
//
// ctx is the drain deadline: after it is done, the remaining events are logged in full
// (one JSON line each, level ERROR) and the channel is still read until closed, so Run
// never blocks on a dead writer.
type Writer struct {
	Store      EventStore
	Log        *slog.Logger
	MinBackoff time.Duration // default 100ms
	MaxBackoff time.Duration // default 5s
}

// Consume writes events of one run until events is closed. Returns how many were not written.
func (w *Writer) Consume(ctx context.Context, runID int64, events <-chan measurement.Event) int {
	unwritten := 0
	for ev := range events {
		err := w.write(ctx, runID, ev)
		if err != nil {
			unwritten++
			w.logger().Error("event not written", "run_id", runID, "err", err, "event", eventLog(ev))
		}
		// after the write: Run starts traffic only once Started is stored, and stops when it
		// could not be stored
		ev.Reject(err)
	}
	return unwritten
}

func (w *Writer) write(ctx context.Context, runID int64, ev measurement.Event) error {
	return Retry(ctx, w.MinBackoff, w.MaxBackoff, func(ctx context.Context) error {
		err := w.Store.WriteEvent(ctx, runID, ev)
		if err != nil && !Permanent(err) {
			w.logger().Warn("event write failed, retrying", "run_id", runID, "kind", ev.Kind, "phase", ev.Phase.String(), "err", err)
		}
		return err
	})
}

func (w *Writer) logger() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}

// AttemptTimeout bounds one attempt of Retry: a hung call (paused DB host, blackholed
// path) fails and is retried with backoff instead of blocking the caller for good.
const AttemptTimeout = 10 * time.Second

// Retry calls f until it returns nil or a Permanent error, or ctx is done. Each call gets
// a context bounded by AttemptTimeout. Backoff doubles from min to max (defaults 100ms, 5s).
func Retry(ctx context.Context, minWait, maxWait time.Duration, f func(ctx context.Context) error) error {
	if minWait <= 0 {
		minWait = 100 * time.Millisecond
	}
	if maxWait < minWait {
		maxWait = max(5*time.Second, minWait)
	}
	wait := minWait
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		actx, cancel := context.WithTimeout(ctx, AttemptTimeout)
		err := f(actx)
		cancel()
		if err == nil || Permanent(err) {
			return err
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return errors.Join(err, ctx.Err())
		case <-t.C:
		}
		wait = min(2*wait, maxWait)
	}
}

// Permanent reports errors that a retry cannot fix: the statement itself is wrong
// (integrity constraint, syntax, privileges). Connection errors are not permanent.
func Permanent(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || len(pg.Code) < 2 {
		return false
	}
	switch pg.Code[:2] {
	case "22", "23", "42": // data exception, integrity constraint, syntax/access rule
		return true
	}
	return false
}

// eventLogEntry is an event in a form that can be recovered from logs.
type eventLogEntry struct {
	Kind       measurement.Kind          `json:"kind"`
	Phase      string                    `json:"phase"`
	At         time.Time                 `json:"at"`
	Err        string                    `json:"err,omitempty"`
	Meta       *measurement.Meta         `json:"meta,omitempty"`
	Throughput *measurement.Throughput   `json:"throughput,omitempty"`
	Latency    *measurement.LatencyStats `json:"latency,omitempty"`
}

func eventLog(ev measurement.Event) eventLogEntry {
	e := eventLogEntry{Kind: ev.Kind, Phase: ev.Phase.String(), At: ev.At}
	if r := ev.Result; r != nil {
		e.Meta = &r.Meta
		if r.Err != nil {
			e.Err = r.Err.Error()
		}
		if r.Kind == measurement.KindLatency {
			e.Latency = &r.Latency
		} else {
			e.Throughput = &r.Throughput
		}
	}
	return e
}
