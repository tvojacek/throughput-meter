-- Migration 001: test_runs + per-subtest results + reporting views.
-- Applied by init.sql inside its transaction; schemas measurement and reporting already exist.
-- Units: bytes and nanoseconds as bigint; Mbit/s and ms are computed only in views.
-- Design and reasoning: analysis/database.md

-- One test run = one request (config + overall status). Subtests are in the result tables.
CREATE TABLE measurement.test_runs (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    client_name     text   NOT NULL CHECK (client_name <> ''),  -- mTLS identity, unique per Client process
    target_name     text   NOT NULL CHECK (target_name <> ''),  -- name from targets.json
    target_uri      text   NOT NULL CHECK (target_uri <> ''),   -- snapshot, targets.json can change
    tests           text[] NOT NULL
                    CHECK (cardinality(tests) > 0 AND tests <@ ARRAY['latency', 'download', 'upload']),
    req_duration_ns bigint NOT NULL CHECK (req_duration_ns > 0),
    req_warmup_ns   bigint NOT NULL DEFAULT 0 CHECK (req_warmup_ns >= 0),
    streams         int    NOT NULL DEFAULT 1 CHECK (streams > 0),
    pings           int    NOT NULL CHECK (pings > 0),
    -- gap between ping starts actually used, 0 = back-to-back; latency samples are comparable
    -- only with the same interval. The Client always writes it; the default serves fixtures.
    ping_interval_ns bigint NOT NULL DEFAULT 0 CHECK (ping_interval_ns >= 0),
    status          text   NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued', 'running', 'succeeded', 'partial', 'failed', 'interrupted')),
    error           text   CHECK (error <> ''),                 -- run level only (restart, ...)
    queued_at       timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz,

    CHECK (status <> 'queued' OR (started_at IS NULL AND finished_at IS NULL)),
    CHECK (status <> 'running' OR (started_at IS NOT NULL AND finished_at IS NULL)),
    CHECK (status NOT IN ('succeeded', 'partial', 'failed') OR (started_at IS NOT NULL AND finished_at IS NOT NULL)),
    CHECK (status <> 'interrupted' OR error IS NOT NULL)        -- finished_at may stay NULL (unknown)
);

-- One row per direction. Row is inserted as 'running' before traffic, updated after.
CREATE TABLE measurement.throughput_results (
    run_id             bigint NOT NULL REFERENCES measurement.test_runs (id),
    direction          text   NOT NULL CHECK (direction IN ('download', 'upload')),
    status             text   NOT NULL DEFAULT 'running'
                       CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')),
    error              text   CHECK (error <> ''),
    started_at         timestamptz NOT NULL,                   -- Go wall clock, request sent
    finished_at        timestamptz,                            -- Go wall clock, transfer done; NULL if unknown
    peer_ip            inet,                                   -- NULL if no connection was made
    client_local_ip    inet,
    target_cert_sha256 bytea  CHECK (octet_length(target_cert_sha256) = 32),
    warmup_bytes       bigint CHECK (warmup_bytes >= 0),
    warmup_ns          bigint CHECK (warmup_ns >= 0),
    -- Received = measured by the receiver (Client for download, Target for upload), after warm-up.
    -- May be set on a failed subtest (partial, e.g. truncated download).
    bytes              bigint CHECK (bytes >= 0),
    elapsed_ns         bigint CHECK (elapsed_ns >= 0),         -- receiver monotonic clock
    -- Sent = counted by the sender, whole transfer incl. warm-up (download: Target, HTTP trailer
    -- X-Sent-Bytes; upload: Client). Expected on success; NULL if the sender's count was lost
    -- (download crash loses the trailer, upload crash loses the Target response).
    sent_bytes         bigint CHECK (sent_bytes >= 0),

    PRIMARY KEY (run_id, direction),
    CHECK ((status IN ('failed', 'interrupted')) = (error IS NOT NULL)),
    CHECK (status <> 'running' OR finished_at IS NULL),
    CHECK (status NOT IN ('succeeded', 'failed') OR finished_at IS NOT NULL),
    -- num_nonnulls first: a CHECK that evaluates to NULL passes, so NULLs must give false
    CHECK (status <> 'succeeded' OR (num_nonnulls(bytes, elapsed_ns, warmup_bytes, warmup_ns) = 4
                                     AND bytes > 0 AND elapsed_ns > 0))
);

-- At most one latency subtest per run.
CREATE TABLE measurement.latency_results (
    run_id             bigint PRIMARY KEY REFERENCES measurement.test_runs (id),
    status             text   NOT NULL DEFAULT 'running'
                       CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')),
    error              text   CHECK (error <> ''),
    started_at         timestamptz NOT NULL,
    finished_at        timestamptz,
    peer_ip            inet,
    client_local_ip    inet,
    target_cert_sha256 bytea  CHECK (octet_length(target_cert_sha256) = 32),
    samples_ns         bigint[],                               -- raw RTTs in send order
    min_ns             bigint CHECK (min_ns >= 0),             -- stats computed in Go
    avg_ns             bigint CHECK (avg_ns >= 0),
    median_ns          bigint CHECK (median_ns >= 0),
    max_ns             bigint CHECK (max_ns >= 0),
    jitter_ns          bigint CHECK (jitter_ns >= 0),          -- mean |s[i] - s[i-1]|
    -- 0-based indexes into samples_ns of pings that opened a new connection (keep-alive one
    -- closed by the Target or dropped on the path): they include TCP + TLS handshakes, so the
    -- stats above leave them out unless every sample is one. '{}' = none.
    new_conn_samples   int[]  CHECK (0 <= ALL (new_conn_samples)
                                     AND cardinality(new_conn_samples) <= coalesce(cardinality(samples_ns), 0)),

    CHECK ((status IN ('failed', 'interrupted')) = (error IS NOT NULL)),
    CHECK (status <> 'running' OR finished_at IS NULL),
    CHECK (status NOT IN ('succeeded', 'failed') OR finished_at IS NOT NULL),
    CHECK (status <> 'succeeded' OR (num_nonnulls(samples_ns, min_ns, avg_ns, median_ns, max_ns, jitter_ns) = 6
                                     AND cardinality(samples_ns) > 0
                                     AND min_ns <= median_ns AND median_ns <= max_ns
                                     AND min_ns <= avg_ns AND avg_ns <= max_ns))
);

CREATE INDEX test_runs_target_queued_idx ON measurement.test_runs (target_name, queued_at);
CREATE INDEX throughput_started_idx ON measurement.throughput_results (started_at);
CREATE INDEX latency_started_idx    ON measurement.latency_results (started_at);
-- Sweep (internal/store Sweep): WHERE client_name = $1 AND status IN ('queued', 'running').
-- Partial: holds only unfinished runs, so it stays tiny however long the history grows.
CREATE INDEX test_runs_unfinished_idx ON measurement.test_runs (client_name)
    WHERE status IN ('queued', 'running');

-- Called in the same transaction as every subtest "finished" write:
--   BEGIN; upsert subtest row; SELECT measurement.finish_run(id); COMMIT;
-- It ends the run only when every requested test (test_runs.tests) has a terminal row
-- (succeeded/failed), so Go needs no "is last subtest" flag. Status:
-- all succeeded -> succeeded, some -> partial, none -> failed.
-- Returns the new status, or NULL when nothing changed (subtests still missing/running,
-- or the run is no longer 'running'), so calling it on every event and retrying is harmless.
-- A run that never gets all its subtests is left 'running' for the sweep.
CREATE FUNCTION measurement.finish_run(run bigint) RETURNS text
LANGUAGE sql AS $$
    UPDATE measurement.test_runs r
    SET finished_at = now(),
        status = CASE WHEN s.ok = s.done THEN 'succeeded'
                      WHEN s.ok > 0 THEN 'partial'
                      ELSE 'failed' END
    FROM (SELECT count(*) FILTER (WHERE x.status IN ('succeeded', 'failed')) AS done,
                 count(*) FILTER (WHERE x.status = 'succeeded') AS ok
          FROM (SELECT status FROM measurement.throughput_results WHERE run_id = run
                UNION ALL
                SELECT status FROM measurement.latency_results WHERE run_id = run) x) s
    WHERE r.id = run AND r.status = 'running' AND s.done = cardinality(r.tests)
    RETURNING r.status;
$$;

-- Decimal Mbit/s: bytes * 8 / ns * 1000. Speeds only for succeeded subtests.
-- avg_mbps includes warm-up; its start differs per direction (download: request sent,
-- upload: first body byte on Target), so compare directions by sustained_mbps.
CREATE VIEW reporting.throughput AS
SELECT r.id AS run_id, r.client_name, r.target_name, r.req_duration_ns, r.req_warmup_ns, r.streams,
       t.direction, t.status, t.error, t.started_at, t.finished_at,
       t.peer_ip, t.client_local_ip, encode(t.target_cert_sha256, 'hex') AS target_cert_sha256,
       t.warmup_bytes, t.warmup_ns, t.bytes, t.elapsed_ns, t.sent_bytes,
       -- sender count minus everything received (warm-up + measured): data left in buffers / lost
       t.sent_bytes - (t.warmup_bytes + t.bytes) AS unreceived_bytes,
       CASE WHEN t.status = 'succeeded' THEN
           t.bytes::numeric * 8000 / NULLIF(t.elapsed_ns, 0)
       END AS sustained_mbps,
       CASE WHEN t.status = 'succeeded' THEN
           (t.bytes + t.warmup_bytes)::numeric * 8000 / NULLIF(t.elapsed_ns + t.warmup_ns, 0)
       END AS avg_mbps
FROM measurement.test_runs r
JOIN measurement.throughput_results t ON t.run_id = r.id;

CREATE VIEW reporting.latency AS
SELECT r.id AS run_id, r.client_name, r.target_name, r.pings, r.ping_interval_ns,
       l.status, l.error, l.started_at, l.finished_at,
       l.peer_ip, l.client_local_ip, encode(l.target_cert_sha256, 'hex') AS target_cert_sha256,
       cardinality(l.samples_ns) AS samples, cardinality(l.new_conn_samples) AS new_conn_samples,
       l.median_ns / 1e6 AS median_ms, l.min_ns / 1e6 AS min_ms, l.avg_ns / 1e6 AS avg_ms,
       l.max_ns / 1e6 AS max_ms, l.jitter_ns / 1e6 AS jitter_ms
FROM measurement.test_runs r
JOIN measurement.latency_results l ON l.run_id = r.id;

-- Per-run view for failure / partial rate per target.
CREATE VIEW reporting.test_runs AS
SELECT id AS run_id, client_name, target_name, target_uri, tests, req_duration_ns, req_warmup_ns,
       streams, pings, ping_interval_ns, status, error, queued_at, started_at, finished_at
FROM measurement.test_runs;
