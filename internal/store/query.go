package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

// Run is a test run with its subtests, as returned by the Client API.
// Speeds and times in ms come from the reporting views (one formula, shared with Grafana).
type Run struct {
	ID             int64        `json:"id"`
	Client         string       `json:"client"`
	Target         string       `json:"target"`
	TargetURI      string       `json:"target_uri"`
	Tests          []string     `json:"tests"`
	DurationNs     int64        `json:"duration_ns"`
	WarmupNs       int64        `json:"warmup_ns"`
	Streams        int          `json:"streams"`
	Pings          int          `json:"pings"`
	PingIntervalNs int64        `json:"ping_interval_ns"`
	Status         string       `json:"status"`
	Error          *string      `json:"error,omitempty"`
	QueuedAt       time.Time    `json:"queued_at"`
	StartedAt      *time.Time   `json:"started_at,omitempty"`
	FinishedAt     *time.Time   `json:"finished_at,omitempty"`
	Latency        *Latency     `json:"latency,omitempty"`
	Throughput     []Throughput `json:"throughput,omitempty"`
}

// Subtest columns common to latency and throughput.
type Subtest struct {
	Status     string     `json:"status"`
	Error      *string    `json:"error,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	PeerIP     *string    `json:"peer_ip,omitempty"`
	LocalIP    *string    `json:"client_local_ip,omitempty"`
	CertSHA256 *string    `json:"target_cert_sha256,omitempty"`
}

type Latency struct {
	Subtest
	Samples *int `json:"samples,omitempty"`
	// timed pings that opened a new connection (TCP + TLS handshake included): counted in
	// samples, left out of the stats
	NewConnSamples *int     `json:"new_conn_samples,omitempty"`
	MedianMs       *float64 `json:"median_ms,omitempty"`
	MinMs          *float64 `json:"min_ms,omitempty"`
	AvgMs          *float64 `json:"avg_ms,omitempty"`
	MaxMs          *float64 `json:"max_ms,omitempty"`
	JitterMs       *float64 `json:"jitter_ms,omitempty"`
}

type Throughput struct {
	Direction string `json:"direction"`
	Subtest
	WarmupBytes   *int64   `json:"warmup_bytes,omitempty"`
	WarmupNs      *int64   `json:"warmup_ns,omitempty"`
	Bytes         *int64   `json:"bytes,omitempty"`
	ElapsedNs     *int64   `json:"elapsed_ns,omitempty"`
	SentBytes     *int64   `json:"sent_bytes,omitempty"`
	SustainedMbps *float64 `json:"sustained_mbps,omitempty"`
	AvgMbps       *float64 `json:"avg_mbps,omitempty"`
}

// tests as text: database/sql cannot scan a PostgreSQL array into []string
const runColumns = `id, client_name, target_name, target_uri, array_to_string(tests, ','), req_duration_ns, req_warmup_ns,
	streams, pings, ping_interval_ns, status, error, queued_at, started_at, finished_at`

func scanRun(row interface{ Scan(...any) error }) (Run, error) {
	var r Run
	var tests string
	err := row.Scan(&r.ID, &r.Client, &r.Target, &r.TargetURI, &tests, &r.DurationNs, &r.WarmupNs,
		&r.Streams, &r.Pings, &r.PingIntervalNs, &r.Status, &r.Error, &r.QueuedAt, &r.StartedAt, &r.FinishedAt)
	r.Tests = strings.Split(tests, ",")
	return r, err
}

// GetRun returns one run with its subtests.
func (s *Store) GetRun(ctx context.Context, id int64) (Run, error) {
	ctx, done, err := s.read(ctx)
	if err != nil {
		return Run{}, err
	}
	defer done()
	r, err := scanRun(s.db.QueryRowContext(ctx, `SELECT `+runColumns+` FROM measurement.test_runs WHERE id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrNotFound
	}
	if err != nil {
		return Run{}, fmtErr("get run", err)
	}

	var l Latency
	err = s.db.QueryRowContext(ctx, `
		SELECT status, error, started_at, finished_at, host(peer_ip), host(client_local_ip), target_cert_sha256,
		       samples, new_conn_samples, median_ms::float8, min_ms::float8, avg_ms::float8, max_ms::float8, jitter_ms::float8
		FROM reporting.latency WHERE run_id = $1`, id).Scan(
		&l.Status, &l.Error, &l.StartedAt, &l.FinishedAt, &l.PeerIP, &l.LocalIP, &l.CertSHA256,
		&l.Samples, &l.NewConnSamples, &l.MedianMs, &l.MinMs, &l.AvgMs, &l.MaxMs, &l.JitterMs)
	switch {
	case err == nil:
		r.Latency = &l
	case !errors.Is(err, sql.ErrNoRows):
		return Run{}, fmtErr("get latency", err)
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT direction, status, error, started_at, finished_at, host(peer_ip), host(client_local_ip),
		       target_cert_sha256, warmup_bytes, warmup_ns, bytes, elapsed_ns, sent_bytes,
		       sustained_mbps::float8, avg_mbps::float8
		FROM reporting.throughput WHERE run_id = $1
		ORDER BY started_at`, id)
	if err != nil {
		return Run{}, fmtErr("get throughput", err)
	}
	defer rows.Close()
	for rows.Next() {
		var t Throughput
		if err := rows.Scan(&t.Direction, &t.Status, &t.Error, &t.StartedAt, &t.FinishedAt, &t.PeerIP, &t.LocalIP,
			&t.CertSHA256, &t.WarmupBytes, &t.WarmupNs, &t.Bytes, &t.ElapsedNs, &t.SentBytes,
			&t.SustainedMbps, &t.AvgMbps); err != nil {
			return Run{}, fmtErr("scan throughput", err)
		}
		r.Throughput = append(r.Throughput, t)
	}
	return r, fmtErr("get throughput", rows.Err())
}

// ListRuns returns the latest runs (without subtests), newest first.
func (s *Store) ListRuns(ctx context.Context, limit int) ([]Run, error) {
	ctx, done, err := s.read(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	rows, err := s.db.QueryContext(ctx, `SELECT `+runColumns+` FROM measurement.test_runs ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, fmtErr("list runs", err)
	}
	defer rows.Close()
	out := []Run{}
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, fmtErr("scan run", err)
		}
		out = append(out, r)
	}
	return out, fmtErr("list runs", rows.Err())
}
