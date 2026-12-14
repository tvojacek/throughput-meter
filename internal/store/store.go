// Package store persists test runs and subtest results in PostgreSQL (schema in db/).
// Only the Client service uses it. database/sql + pgx driver, no ORM.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers driver "pgx"

	"github.com/tvojacek/throughput-meter/internal/measurement"
)

// ErrNotFound is returned for an unknown run id.
var ErrNotFound = errors.New("not found")

// Pool sizing: writing the running measurement must never wait behind API reports, so reads (GetRun,
// ListRuns, Analytics) hold at most maxReads of the maxConns connections, each for at most
// ReadTimeout.
const (
	maxConns = 4
	maxReads = 2
	// ReadTimeout bounds one API read query.
	ReadTimeout = 10 * time.Second
)

// Store wraps the connection pool.
type Store struct {
	db    *sql.DB
	reads chan struct{} // semaphore of read queries
}

// read admits one read query: it waits for a read slot (or ctx) and bounds the query by
// ReadTimeout. Call done when the rows are consumed.
func (s *Store) read(ctx context.Context) (rctx context.Context, done func(), err error) {
	select {
	case s.reads <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	rctx, cancel := context.WithTimeout(ctx, ReadTimeout)
	return rctx, func() { cancel(); <-s.reads }, nil
}

// Open connects and pings. dsn is a pgx connection string or URL.
func Open(ctx context.Context, dsn string) (*Store, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	// one run at a time + API requests; small pool is enough
	db.SetMaxOpenConns(maxConns)
	db.SetConnMaxIdleTime(time.Minute)
	if err := db.PingContext(ctx); err != nil {
		if cerr := db.Close(); cerr != nil {
			slog.Warn("close database", "err", cerr)
		}
		return nil, err
	}
	return &Store{db: db, reads: make(chan struct{}, maxReads)}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// NewRun is the request stored before anything is measured.
type NewRun struct {
	ClientName string
	TargetName string
	TargetURI  string
	Tests      []measurement.Kind // resolved, non-empty
	Duration   time.Duration
	Warmup     time.Duration
	Streams    int
	Pings      int
	// PingInterval is the gap between ping starts actually used (0 = back-to-back).
	PingInterval time.Duration
}

// CreateRun inserts a 'queued' run and returns its id. The id is taken from the sequence
// first, so after an insert error (id != 0) the caller can check whether the insert
// committed anyway (timeout or dropped connection around COMMIT) instead of guessing.
func (s *Store) CreateRun(ctx context.Context, r NewRun) (int64, error) {
	tests := make([]string, len(r.Tests))
	for i, k := range r.Tests {
		tests[i] = string(k)
	}
	var id int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT nextval(pg_get_serial_sequence('measurement.test_runs', 'id'))`).Scan(&id); err != nil {
		return 0, err
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO measurement.test_runs
			(id, client_name, target_name, target_uri, tests, req_duration_ns, req_warmup_ns, streams, pings, ping_interval_ns)
		OVERRIDING SYSTEM VALUE
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		id, r.ClientName, r.TargetName, r.TargetURI, tests, int64(r.Duration), int64(r.Warmup), r.Streams, r.Pings,
		int64(r.PingInterval),
	)
	return id, err
}

// StartRun moves a run from 'queued' to 'running'. ok=false when the run is neither queued
// nor running (e.g. swept), then it must not be measured.
// Idempotent: a retry after a commit whose acknowledgment was lost finds the run already
// 'running' and succeeds with the original started_at. Safe because one run at a time per Client
// starts runs and the startup sweep has already interrupted runs of a previous process.
func (s *Store) StartRun(ctx context.Context, id int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE measurement.test_runs SET status = 'running', started_at = COALESCE(started_at, now())
		WHERE id = $1 AND status IN ('queued', 'running')`, id)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// WriteEvent stores one subtest event. Started inserts a 'running' row (no-op when it
// exists). Finished upserts the result and calls finish_run in one transaction, so the
// last subtest and the run status commit together. Both are idempotent: retrying after a
// lost commit changes nothing.
func (s *Store) WriteEvent(ctx context.Context, runID int64, ev measurement.Event) error {
	if ev.Phase == measurement.Started {
		return s.subtestStarted(ctx, runID, ev.Kind, ev.At)
	}
	if ev.Result == nil {
		return errors.New("finished event without result")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := tx.Rollback(); cerr != nil && !errors.Is(cerr, sql.ErrTxDone) {
			slog.Warn("rollback", "err", cerr)
		}
	}()
	if ev.Kind == measurement.KindLatency {
		err = upsertLatency(ctx, tx, runID, ev.Result)
	} else {
		err = upsertThroughput(ctx, tx, runID, ev.Result)
	}
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT measurement.finish_run($1)`, runID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) subtestStarted(ctx context.Context, runID int64, k measurement.Kind, at time.Time) error {
	var err error
	if k == measurement.KindLatency {
		_, err = s.db.ExecContext(ctx, `
			INSERT INTO measurement.latency_results (run_id, started_at) VALUES ($1, $2)
			ON CONFLICT (run_id) DO NOTHING`, runID, at)
	} else {
		_, err = s.db.ExecContext(ctx, `
			INSERT INTO measurement.throughput_results (run_id, direction, started_at) VALUES ($1, $2, $3)
			ON CONFLICT (run_id, direction) DO NOTHING`, runID, string(k), at)
	}
	return err
}

// subtestStatus maps a result to (status, error text). A canceled subtest (client
// shutdown) is 'interrupted', so finish_run leaves the run for the shutdown sweep.
func subtestStatus(r *measurement.SubResult) (string, any) {
	switch {
	case r.Err == nil:
		return "succeeded", nil
	case errors.Is(r.Err, context.Canceled):
		return "interrupted", "interrupted: " + r.Err.Error()
	default:
		msg := r.Err.Error()
		if msg == "" {
			msg = "unknown error"
		}
		return "failed", msg
	}
}

// common metadata columns: started_at, finished_at, peer_ip, client_local_ip, target_cert_sha256
func metaArgs(m measurement.Meta) []any {
	return []any{nullTime(m.StartedAt), nullTime(m.FinishedAt), nullAddr(m.PeerAddr), nullAddr(m.LocalAddr), nullBytes(m.CertSHA256)}
}

func upsertThroughput(ctx context.Context, tx *sql.Tx, runID int64, r *measurement.SubResult) error {
	status, errText := subtestStatus(r)
	t := r.Throughput
	// metrics only when something was received (partial bytes are kept on failure)
	var warmupBytes, warmupNs, bytes, elapsedNs, sent any
	if status == "succeeded" || t.Bytes > 0 || t.WarmupBytes > 0 {
		warmupBytes, warmupNs, bytes, elapsedNs = t.WarmupBytes, int64(t.WarmupElapsed), t.Bytes, int64(t.Elapsed)
	}
	if t.HasSentBytes {
		sent = t.SentBytes
	}
	args := append([]any{runID, string(r.Kind), status, errText}, metaArgs(r.Meta)...)
	args = append(args, warmupBytes, warmupNs, bytes, elapsedNs, sent)
	_, err := tx.ExecContext(ctx, `
		INSERT INTO measurement.throughput_results AS t
			(run_id, direction, status, error, started_at, finished_at, peer_ip, client_local_ip,
			 target_cert_sha256, warmup_bytes, warmup_ns, bytes, elapsed_ns, sent_bytes)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (run_id, direction) DO UPDATE SET
			status = EXCLUDED.status, error = EXCLUDED.error,
			started_at = EXCLUDED.started_at, finished_at = EXCLUDED.finished_at,
			peer_ip = EXCLUDED.peer_ip, client_local_ip = EXCLUDED.client_local_ip,
			target_cert_sha256 = EXCLUDED.target_cert_sha256,
			warmup_bytes = EXCLUDED.warmup_bytes, warmup_ns = EXCLUDED.warmup_ns,
			bytes = EXCLUDED.bytes, elapsed_ns = EXCLUDED.elapsed_ns, sent_bytes = EXCLUDED.sent_bytes
		WHERE t.status = 'running'`, args...)
	return err
}

func upsertLatency(ctx context.Context, tx *sql.Tx, runID int64, r *measurement.SubResult) error {
	status, errText := subtestStatus(r)
	l := r.Latency
	var samples, minNs, avgNs, medianNs, maxNs, jitterNs, newConn any
	if len(l.Samples) > 0 {
		s := make([]int64, len(l.Samples))
		for i, v := range l.Samples {
			s[i] = int64(v)
		}
		nc := make([]int32, len(l.NewConn)) // '{}' = none flagged (NULL only without samples)
		for i, v := range l.NewConn {
			nc[i] = int32(v) //nolint:gosec // G115: an index into at most the API.s 100000 pings
		}
		samples, minNs, avgNs, medianNs, maxNs, jitterNs = s, int64(l.Min), int64(l.Avg), int64(l.Median), int64(l.Max), int64(l.Jitter)
		newConn = nc
	}
	args := append([]any{runID, status, errText}, metaArgs(r.Meta)...)
	args = append(args, samples, minNs, avgNs, medianNs, maxNs, jitterNs, newConn)
	_, err := tx.ExecContext(ctx, `
		INSERT INTO measurement.latency_results AS l
			(run_id, status, error, started_at, finished_at, peer_ip, client_local_ip, target_cert_sha256,
			 samples_ns, min_ns, avg_ns, median_ns, max_ns, jitter_ns, new_conn_samples)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
		ON CONFLICT (run_id) DO UPDATE SET
			status = EXCLUDED.status, error = EXCLUDED.error,
			started_at = EXCLUDED.started_at, finished_at = EXCLUDED.finished_at,
			peer_ip = EXCLUDED.peer_ip, client_local_ip = EXCLUDED.client_local_ip,
			target_cert_sha256 = EXCLUDED.target_cert_sha256,
			samples_ns = EXCLUDED.samples_ns, min_ns = EXCLUDED.min_ns, avg_ns = EXCLUDED.avg_ns,
			median_ns = EXCLUDED.median_ns, max_ns = EXCLUDED.max_ns, jitter_ns = EXCLUDED.jitter_ns,
			new_conn_samples = EXCLUDED.new_conn_samples
		WHERE l.status = 'running'`, args...)
	return err
}

// InterruptRun marks one unfinished run and its running subtests 'interrupted', e.g. when
// an event of it could not be written. No-op for a run that is already finished (e.g. only a
// Started write failed and finish_run completed it): changed reports whether it acted.
func (s *Store) InterruptRun(ctx context.Context, id int64, reason string) (changed bool, err error) {
	var n int64
	err = s.db.QueryRowContext(ctx, `
		WITH runs AS (
			UPDATE measurement.test_runs SET status = 'interrupted', error = $2
			WHERE id = $1 AND status IN ('queued', 'running')
			RETURNING id
		), t AS (
			UPDATE measurement.throughput_results SET status = 'interrupted', error = $2
			WHERE status = 'running' AND run_id IN (SELECT id FROM runs)
		), l AS (
			UPDATE measurement.latency_results SET status = 'interrupted', error = $2
			WHERE status = 'running' AND run_id IN (SELECT id FROM runs)
		)
		SELECT count(*) FROM runs`, id, reason).Scan(&n)
	return n > 0, err
}

// Sweep marks this client's unfinished runs and their running subtests 'interrupted'.
// Called on startup (after a crash) and at the end of a graceful shutdown.
// Assumes one process per client name (mTLS identity). Returns the number of runs.
func (s *Store) Sweep(ctx context.Context, clientName, reason string) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `
		WITH runs AS (
			UPDATE measurement.test_runs SET status = 'interrupted', error = $2
			WHERE client_name = $1 AND status IN ('queued', 'running')
			RETURNING id
		), t AS (
			UPDATE measurement.throughput_results SET status = 'interrupted', error = $2
			WHERE status = 'running' AND run_id IN (SELECT id FROM runs)
		), l AS (
			UPDATE measurement.latency_results SET status = 'interrupted', error = $2
			WHERE status = 'running' AND run_id IN (SELECT id FROM runs)
		)
		SELECT count(*) FROM runs`, clientName, reason).Scan(&n)
	return n, err
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func nullAddr(a netip.Addr) any {
	if !a.IsValid() {
		return nil
	}
	// inet has no zone: fe80::1%eth0 would be rejected (22P02) and the result lost
	return a.WithZone("").String()
}

func nullBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

// fmtErr adds context to query errors.
func fmtErr(what string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", what, err)
}
