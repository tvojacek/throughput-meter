package store

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"
)

// AnalyticsQuery selects the time window and grouping. Target "" = all targets.
type AnalyticsQuery struct {
	Since  time.Time
	Target string
	Bucket time.Duration // trend bucket size
	Top    int           // best/worst runs per target and direction
}

// Validate keeps queries cheap and well defined.
func (q AnalyticsQuery) Validate() error {
	switch {
	case q.Since.IsZero():
		return errors.New("since is required")
	case q.Bucket < time.Minute:
		return errors.New("bucket must be >= 1m")
	case q.Top < 1 || q.Top > 100:
		return errors.New("top must be 1..100")
	}
	return nil
}

// Analytics over the reporting views. Speeds are sustained Mbit/s (after warm-up) of
// succeeded subtests only; failures are counted separately.
type Analytics struct {
	Since      time.Time           `json:"since"`
	Target     string              `json:"target,omitempty"`
	Throughput []ThroughputStats   `json:"throughput"`
	Latency    []LatencyStats      `json:"latency"`
	Runs       []RunStats          `json:"runs"`
	Trend      []TrendPoint        `json:"trend"`
	Extremes   []ThroughputExtreme `json:"best_worst"`
}

type ThroughputStats struct {
	Target     string   `json:"target"`
	Direction  string   `json:"direction"`
	Subtests   int      `json:"subtests"`
	Succeeded  int      `json:"succeeded"`
	FailRate   float64  `json:"failure_rate"`
	AvgMbps    *float64 `json:"avg_mbps"`
	MedianMbps *float64 `json:"median_mbps"`
	P95Mbps    *float64 `json:"p95_mbps"`
	MinMbps    *float64 `json:"min_mbps"`
	MaxMbps    *float64 `json:"max_mbps"`
}

type LatencyStats struct {
	Target         string   `json:"target"`
	Subtests       int      `json:"subtests"`
	Succeeded      int      `json:"succeeded"`
	AvgMedianMs    *float64 `json:"avg_median_ms"`
	MedianMedianMs *float64 `json:"median_median_ms"`
	P95MedianMs    *float64 `json:"p95_median_ms"`
	AvgJitterMs    *float64 `json:"avg_jitter_ms"`
}

// RunStats: failure rate per target over finished runs (queued/running excluded).
type RunStats struct {
	Target      string   `json:"target"`
	Runs        int      `json:"runs"`
	Succeeded   int      `json:"succeeded"`
	Partial     int      `json:"partial"`
	Failed      int      `json:"failed"`
	Interrupted int      `json:"interrupted"`
	FailRate    *float64 `json:"failure_rate"` // share of finished runs that did not fully succeed
}

type TrendPoint struct {
	Bucket     time.Time `json:"bucket"`
	Target     string    `json:"target"`
	Direction  string    `json:"direction"`
	Succeeded  int       `json:"succeeded"`
	AvgMbps    float64   `json:"avg_mbps"`
	MedianMbps float64   `json:"median_mbps"`
}

type ThroughputExtreme struct {
	Rank      string    `json:"rank"` // best / worst
	Target    string    `json:"target"`
	Direction string    `json:"direction"`
	RunID     int64     `json:"run_id"`
	StartedAt time.Time `json:"started_at"`
	Mbps      float64   `json:"sustained_mbps"`
}

// Analytics runs a few aggregate queries over reporting views.
// Indexes: throughput_results(started_at), test_runs(target_name, queued_at).
func (s *Store) Analytics(ctx context.Context, q AnalyticsQuery) (Analytics, error) {
	if err := q.Validate(); err != nil {
		return Analytics{}, err
	}
	ctx, done, err := s.read(ctx)
	if err != nil {
		return Analytics{}, err
	}
	defer done()
	a := Analytics{Since: q.Since, Target: q.Target}

	if a.Throughput, err = scanAll(ctx, s.db, "throughput stats", `
		SELECT target_name, direction, count(*), count(*) FILTER (WHERE status = 'succeeded'),
		       avg((status <> 'succeeded')::int)::float8,
		       avg(sustained_mbps)::float8,
		       percentile_cont(0.5) WITHIN GROUP (ORDER BY sustained_mbps),
		       percentile_cont(0.95) WITHIN GROUP (ORDER BY sustained_mbps),
		       min(sustained_mbps)::float8, max(sustained_mbps)::float8
		FROM reporting.throughput
		WHERE started_at >= $1 AND ($2 = '' OR target_name = $2) AND status <> 'running'
		GROUP BY 1, 2 ORDER BY 1, 2`, []any{q.Since, q.Target}, func(rows *sql.Rows) (ThroughputStats, error) {
		var t ThroughputStats
		return t, rows.Scan(&t.Target, &t.Direction, &t.Subtests, &t.Succeeded, &t.FailRate,
			&t.AvgMbps, &t.MedianMbps, &t.P95Mbps, &t.MinMbps, &t.MaxMbps)
	}); err != nil {
		return a, err
	}

	if a.Latency, err = scanAll(ctx, s.db, "latency stats", `
		SELECT target_name, count(*), count(*) FILTER (WHERE status = 'succeeded'),
		       -- only succeeded subtests: a failed/interrupted one keeps its partial samples (diagnostics)
		       avg(median_ms) FILTER (WHERE status = 'succeeded')::float8,
		       percentile_cont(0.5) WITHIN GROUP (ORDER BY median_ms) FILTER (WHERE status = 'succeeded'),
		       percentile_cont(0.95) WITHIN GROUP (ORDER BY median_ms) FILTER (WHERE status = 'succeeded'),
		       avg(jitter_ms) FILTER (WHERE status = 'succeeded')::float8
		FROM reporting.latency
		WHERE started_at >= $1 AND ($2 = '' OR target_name = $2) AND status <> 'running'
		GROUP BY 1 ORDER BY 1`, []any{q.Since, q.Target}, func(rows *sql.Rows) (LatencyStats, error) {
		var l LatencyStats
		return l, rows.Scan(&l.Target, &l.Subtests, &l.Succeeded, &l.AvgMedianMs, &l.MedianMedianMs,
			&l.P95MedianMs, &l.AvgJitterMs)
	}); err != nil {
		return a, err
	}

	if a.Runs, err = scanAll(ctx, s.db, "run stats", `
		SELECT target_name, count(*),
		       count(*) FILTER (WHERE status = 'succeeded'), count(*) FILTER (WHERE status = 'partial'),
		       count(*) FILTER (WHERE status = 'failed'), count(*) FILTER (WHERE status = 'interrupted'),
		       avg((status <> 'succeeded')::int) FILTER (WHERE status NOT IN ('queued', 'running'))::float8
		FROM reporting.test_runs
		WHERE queued_at >= $1 AND ($2 = '' OR target_name = $2)
		GROUP BY 1 ORDER BY 1`, []any{q.Since, q.Target}, func(rows *sql.Rows) (RunStats, error) {
		var r RunStats
		return r, rows.Scan(&r.Target, &r.Runs, &r.Succeeded, &r.Partial, &r.Failed, &r.Interrupted, &r.FailRate)
	}); err != nil {
		return a, err
	}

	if a.Trend, err = scanAll(ctx, s.db, "trend", `
		SELECT date_bin(make_interval(secs => $3), started_at, TIMESTAMPTZ 'epoch') AS bucket,
		       target_name, direction, count(*),
		       avg(sustained_mbps)::float8, percentile_cont(0.5) WITHIN GROUP (ORDER BY sustained_mbps)
		FROM reporting.throughput
		WHERE started_at >= $1 AND ($2 = '' OR target_name = $2) AND status = 'succeeded'
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, []any{q.Since, q.Target, q.Bucket.Seconds()}, func(rows *sql.Rows) (TrendPoint, error) {
		var p TrendPoint
		return p, rows.Scan(&p.Bucket, &p.Target, &p.Direction, &p.Succeeded, &p.AvgMbps, &p.MedianMbps)
	}); err != nil {
		return a, err
	}

	if a.Extremes, err = scanAll(ctx, s.db, "best/worst", `
		WITH ranked AS (
			SELECT target_name, direction, run_id, started_at, sustained_mbps::float8 AS mbps,
			       row_number() OVER (PARTITION BY target_name, direction ORDER BY sustained_mbps DESC, run_id) AS best,
			       row_number() OVER (PARTITION BY target_name, direction ORDER BY sustained_mbps ASC, run_id) AS worst
			FROM reporting.throughput
			WHERE started_at >= $1 AND ($2 = '' OR target_name = $2) AND status = 'succeeded'
		)
		-- independent lists: with few runs one run can be in both
		SELECT 'best' AS rank, target_name, direction, run_id, started_at, mbps FROM ranked WHERE best <= $3
		UNION ALL
		SELECT 'worst', target_name, direction, run_id, started_at, mbps FROM ranked WHERE worst <= $3
		ORDER BY target_name, direction, rank, mbps DESC`, []any{q.Since, q.Target, q.Top}, func(rows *sql.Rows) (ThroughputExtreme, error) {
		var e ThroughputExtreme
		return e, rows.Scan(&e.Rank, &e.Target, &e.Direction, &e.RunID, &e.StartedAt, &e.Mbps)
	}); err != nil {
		return a, err
	}
	return a, nil
}

// scanAll runs query and collects one value per row; any error is wrapped with what.
func scanAll[T any](ctx context.Context, db *sql.DB, what, query string, args []any, scan func(*sql.Rows) (T, error)) ([]T, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmtErr(what, err)
	}
	defer closeRows(rows)
	out := []T{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, fmtErr(what, err)
		}
		out = append(out, v)
	}
	return out, fmtErr(what, rows.Err())
}

// closeRows closes rows after the result was read; a failure is only logged.
func closeRows(rows *sql.Rows) {
	if err := rows.Close(); err != nil {
		slog.Warn("close rows", "err", err)
	}
}
