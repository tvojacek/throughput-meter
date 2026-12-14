# Database design and persistence risks

Proposal with alternatives, like [measurement.md](measurement.md). Complexity: S = few lines, M = own function + tests,
L = new concept / shape change. Implemented since; the state of the code is in "Implementation notes" at the end.

Scope: what Day 2 (DB persistence) needs to decide before writing code.
Inputs: the assignment (Persistence + Analytics), analysis.md (robustness, one test at a time, no recovery of queued tests),
current `internal/measurement` (Run with `tests []Kind`, partial `Result`, upload measured on Target, optional warm-up),
the first draft generated with Codex: `db/001_runs.sql`, `db/init.sql`, `db/check.sql`, `compose.yaml`.

**Core vs branch `extensions`.** The schema, `finish_run`, the sweep and the views are the same on both branches.
The write path below (queue, worker, async writer with backpressure: sections 0, 5, 12, 15a) is implemented on
branch `extensions`. The core (branch `main`) is simpler:

* `POST /runs` is synchronous: `test_runs` INSERT (503 if the DB is down), the run, then 201 with the result;
  a second run while one is running gets 409. No queue, no worker.
* The run is `running` in the DB before any traffic; `measurement.Run` returns the whole result and the Client then
  writes each subtest (`Started`, then `Finished` in one tx with `finish_run`). A crash mid-run therefore loses
  the subtest rows, but the run row is there and the sweep marks it `interrupted`.
* Results that cannot be written: the run is marked `interrupted` (or left to the next sweep); no retry loop.
* The Target is held per transfer (429), not for the whole run.

## 0. Summary

| Topic | Decision / recommendation | Complexity |
|---|---|---|
| Schema | [DECIDED] `test_runs` + `throughput_results` (one row per direction) + `latency_results`; each subtest has its own `status`, `started_at`, `finished_at` | M |
| Run status | [DECIDED] stored on `test_runs` too, derived from subtests: all ok = `succeeded`, some failed = `partial`, all failed = `failed`; crash = `interrupted` | S |
| Connection metadata | [DECIDED] `peer_ip`, `client_local_ip`, `target_cert_sha256` per subtest | M (code change, see 3) |
| Warm-up | [DECIDED] actual `warmup_bytes`, `warmup_ns` per direction | S-M (code change, see 3) |
| Who writes | only the Client service (task requirement); Grafana reads views with a read-only role | S |
| Write pattern | [DECIDED] hybrid: `test_runs` insert synchronous before traffic, subtest events via one async writer goroutine with retry (15a); section 5 describes the synchronous variant | M |
| DB down | [DECIDED] **unavailable DB blocks the start of tests**: submit insert fails (503), writer retries forever, full channel blocks `Run`; nothing is dropped; only startup sweep for crashes (see 5) | S |
| Idempotency | `INSERT ... ON CONFLICT DO NOTHING`, `UPDATE ... WHERE status='running'` | S |
| Units | raw integers: bytes `bigint`, durations `bigint` ns; Mbit/s and ms computed in views | S |
| Timestamps | `timestamptz`; subtest times = Go wall clock at traffic start/end; speeds only from monotonic durations | S |
| Migrations | keep `migrate` compose job, add `schema_migrations` table (current `\if needs_schema` never applies a 2nd file) | S |
| Credentials | keep random passwords in volumes; remove old openssl CA part of bootstrap | S |
| Concurrency | single worker + bounded channel per Client, lease on Target in memory (429), startup sweep, no replay | S-M |
| Retention | none for PoC (~1 KB per run) | - |

## 1. Codex schema (`db/001_runs.sql`): what is kept and what is dropped

Codex = one row per direction including latency, with run-level and phase-level data mixed.
New design keeps its per-direction idea (`throughput_results`) and adds a `test_runs` parent and a separate `latency_results`.

| Codex item | New design | Why |
|---|---|---|
| `id uuid` | `test_runs.id bigint identity`, children keyed by `(run_id, direction)` | Go stdlib has no uuid; DB generates id via `RETURNING`; short ids in CLI. Uuid is fine too |
| `client_id`, `target_id` | `test_runs.client_name`, `target_name` + `target_uri` snapshot | targets.json can change between runs |
| `test_type` | `throughput_results.direction` + separate `latency_results` | latency has different metrics (samples, jitter) |
| `status`, `started_at`, `finished_at` | **kept per subtest**, plus on `test_runs` | a subtest can fail alone; per-direction start time correlates with other network traffic |
| `queued_at` | `test_runs.queued_at` | queue is per run |
| `error_code`, `error_message` | `error` text per subtest and run; `error_code` [DECIDED] postponed | code helps failure rate by cause, but needs error mapping in Go; can be added later as a nullable column |
| `peer_ip`, `client_local_ip`, `target_cert_sha256` | **kept per subtest** | which endpoint was really measured (LB, DNS change, cert renewal) |
| `test_limit_ns`, `warmup_limit_ns` | `test_runs.req_duration_ns`, `test_runs.req_warmup_ns` | config is per run (same for all subtests) |
| `test_limit_bytes`, `warmup_limit_bytes` | **dropped** | measurement is duration based only |
| `warmup_bytes`, `warmup_duration_ns` | **kept** as `warmup_bytes`, `warmup_ns` | allows avg (incl. warm-up) vs sustained speed |
| `measured_bytes`, `measured_duration_ns` | `bytes`, `elapsed_ns` | same meaning |
| `latency_ns` | `latency_results` (samples, min/avg/median/max/jitter) | richer latency |
| CHECK non-empty ids, `>= 0`, 32-byte hash | **kept** | cheap, catches bugs |
| CHECK status <-> error | **kept** per subtest | failure always has a reason |
| state machine CHECKs (queued/started/finished) | **simplified** (see 2) | readable, easy to migrate |
| CHECK `measured_duration_ns >= test_limit_ns`, `measured_bytes = limit` | **dropped** | our `meter` measures from end of warm-up to the last byte, so elapsed can be slightly below Duration -> valid results would be rejected |
| CHECK test_type vs metrics, max one limit | **dropped** | not needed with separate tables / no byte limits |
| index `runs(started_at)` | `throughput_results(started_at)`, `test_runs(target_name, queued_at)` | time-window analytics are per direction |
| view `reporting.run_results` | `reporting.throughput`, `reporting.latency`, `reporting.test_runs` | same principle: Mbit/s in view, `NULLIF` on zero |
| `init.sql` roles, `REVOKE ... FROM PUBLIC`, no DELETE, reader sees views only, advisory lock | **kept** | least privilege, append-only history |
| `init.sql` column-level UPDATE grant | **rewritten** for new tables | see 2 |
| `init.sql` `\if needs_schema` | **replaced** by `schema_migrations` | see 6 |
| `check.sql` | **kept**, fixtures rewritten | see 14 |

## 2. Schema

### Proposed DDL (sketch)

```sql
CREATE TABLE measurement.test_runs (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    client_name     text NOT NULL CHECK (client_name <> ''),  -- mTLS identity, unique per Client process
    target_name     text NOT NULL CHECK (target_name <> ''),  -- name from targets.json
    target_uri      text NOT NULL,                            -- snapshot of targets.json
    tests           text[] NOT NULL,                          -- requested kinds, e.g. {latency,download}
    req_duration_ns bigint NOT NULL CHECK (req_duration_ns > 0),
    req_warmup_ns   bigint NOT NULL DEFAULT 0 CHECK (req_warmup_ns >= 0),
    streams         int    NOT NULL DEFAULT 1,
    pings           int    NOT NULL,
    status          text   NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued','running','succeeded','partial','failed','interrupted')),
    error           text,                                     -- run level only (restart, invalid target)
    queued_at       timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz,
    CHECK (status <> 'queued' OR (started_at IS NULL AND finished_at IS NULL)),
    CHECK (status NOT IN ('succeeded','partial','failed') OR finished_at IS NOT NULL)
);

-- one row per direction
CREATE TABLE measurement.throughput_results (
    run_id             bigint NOT NULL REFERENCES measurement.test_runs(id),
    direction          text   NOT NULL CHECK (direction IN ('download','upload')),
    status             text   NOT NULL DEFAULT 'running'
                       CHECK (status IN ('running','succeeded','failed','interrupted')),
    error              text,
    started_at         timestamptz NOT NULL,   -- wall clock, request sent
    finished_at        timestamptz,            -- wall clock, last byte / response; NULL if unknown
    peer_ip            inet,
    client_local_ip    inet,
    target_cert_sha256 bytea CHECK (octet_length(target_cert_sha256) = 32),
    warmup_bytes       bigint CHECK (warmup_bytes >= 0),
    warmup_ns          bigint CHECK (warmup_ns >= 0),
    bytes              bigint CHECK (bytes >= 0),       -- after warm-up, receiver side
    sent_bytes         bigint CHECK (sent_bytes >= 0),  -- sender's count incl. warm-up (see db/001_runs.sql)
    elapsed_ns         bigint CHECK (elapsed_ns >= 0),  -- after warm-up, receiver monotonic clock
    PRIMARY KEY (run_id, direction),
    CHECK ((status IN ('failed','interrupted')) = (error IS NOT NULL)),
    CHECK (status <> 'running' OR finished_at IS NULL),            -- running has no end
    CHECK (status NOT IN ('succeeded','failed') OR finished_at IS NOT NULL),
    CHECK (status <> 'succeeded' OR (bytes > 0 AND elapsed_ns > 0
                                     AND warmup_bytes IS NOT NULL AND warmup_ns IS NOT NULL))
);

CREATE TABLE measurement.latency_results (
    run_id             bigint PRIMARY KEY REFERENCES measurement.test_runs(id),
    status             text NOT NULL DEFAULT 'running'
                       CHECK (status IN ('running','succeeded','failed','interrupted')),
    error              text,
    started_at         timestamptz NOT NULL,
    finished_at        timestamptz,
    peer_ip            inet,
    client_local_ip    inet,
    target_cert_sha256 bytea CHECK (octet_length(target_cert_sha256) = 32),
    samples_ns         bigint[],               -- raw RTTs in send order (10 by default)
    min_ns             bigint CHECK (min_ns >= 0),
    avg_ns             bigint CHECK (avg_ns >= 0),
    median_ns          bigint CHECK (median_ns >= 0),
    max_ns             bigint CHECK (max_ns >= 0),
    jitter_ns          bigint CHECK (jitter_ns >= 0),  -- mean |s[i] - s[i-1]|
    CHECK ((status IN ('failed','interrupted')) = (error IS NOT NULL)),
    CHECK (status <> 'running' OR finished_at IS NULL),
    CHECK (status NOT IN ('succeeded','failed') OR finished_at IS NOT NULL),
    CHECK (status <> 'succeeded' OR (cardinality(samples_ns) > 0
                                     AND min_ns <= median_ns AND median_ns <= max_ns))
);

CREATE INDEX test_runs_target_queued_idx      ON measurement.test_runs (target_name, queued_at);
CREATE INDEX throughput_started_idx      ON measurement.throughput_results (started_at);
```

### Reasoning

* **Per-subtest `status/started_at/finished_at`** [DECIDED]: Run continues after a failed subtest, so one run can mix outcomes. Exact per-direction time window is needed to correlate a slow result with other traffic on the network (backup, another speed test).
* **Received vs sent** [DECIDED]: `bytes`/`elapsed_ns` are what the **receiver** measured after warm-up (Client for download, Target for upload) - the only honest throughput. `sent_bytes` is the **sender's** count for the whole transfer incl. warm-up (download: Target via trailer `X-Sent-Bytes`; upload: Client). View column `unreceived_bytes = sent_bytes - (warmup_bytes + bytes)` shows data left in socket buffers or lost. On failure either side may be NULL: a download crash loses the trailer, an upload crash loses the Target response. Partial received bytes on a failed subtest are allowed (no speed computed). `sent_bytes` is nullable even on success, so the schema does not break before the trailer is implemented.
* **`finished_at` NULL for `interrupted`**: after a crash the real end is unknown; do not invent it from the restart time.
* **Failed subtest may still have `peer_ip` / cert hash** (TLS succeeded, then HTTP 429 or a broken stream) - useful for debugging, so no CHECK forbids it. Metrics are NULL when failed.
* **No cross-table CHECK** (run status vs subtests): PostgreSQL CHECK cannot look at other tables. The run status is derived by one SQL statement (below) and covered by `check.sql`.
* **`status` as `text + CHECK`**, not PG enum: enum values cannot be removed/renamed easily.
* **Config on `test_runs`** (`req_duration_ns`, `req_warmup_ns`, `pings`, `streams`): results are comparable only with the same config; analytics filter/group by it.
* **`tests text[]`**: "not requested" (kind not in array) vs "requested but no row" (crash before subtest started) stay distinguishable.
* **Latency: samples + computed stats**: stats are computed in Go (unit testable, one definition of jitter), `samples_ns` is the raw evidence (allows recomputing p95 later). Small duplication accepted; `samples_ns` can be dropped if it feels like too much.
* **No `targets`/`clients` tables**: static JSON is the source of truth (readme). Extension when endpoints are managed centrally.

### Run status derivation [DECIDED]

| Subtests | `test_runs.status` |
|---|---|
| all requested subtests `succeeded` | `succeeded` |
| at least one `succeeded`, at least one `failed` | `partial` |
| none `succeeded` | `failed` |
| process died / sweep | `interrupted` (run and its `running` subtests) |

[DECIDED] Derived by SQL function `measurement.finish_run(id)` (see `db/001_runs.sql`), called in the **same transaction as every subtest "finished" write**:

```sql
BEGIN;
INSERT INTO measurement.throughput_results AS t (...) VALUES (...)          -- upsert subtest result
ON CONFLICT (run_id, direction) DO UPDATE SET ... WHERE t.status = 'running';
SELECT measurement.finish_run($1);                                          -- NULL = run not complete yet
COMMIT;
```

* `finish_run` ends the run only when every requested test (`test_runs.tests`) has a terminal row (`succeeded`/`failed`); otherwise it is a no-op returning NULL. Go needs **no "is last subtest" flag** - SQL decides from data, so the order of events or a retried event cannot finish a run too early.
* The last subtest and the run status commit atomically: readers never see "all subtests done, run still running".
* A subtest row that is missing or still `running` blocks finishing. Events are never dropped while the Client runs (writer retries until the DB is back), so this happens only after a crash or a shutdown timeout; the **startup sweep** marks such runs `interrupted`. [DECIDED] no periodic sweep.

### Mapping from measurement results

| Go | column |
|---|---|
| `Throughput.Bytes`, `Elapsed` | `bytes`, `elapsed_ns` (`time.Duration` = int64 ns, lossless) |
| `Throughput.WarmupBytes`, `WarmupElapsed` (new) | `warmup_bytes`, `warmup_ns` |
| `StartedAt`, `FinishedAt` (new, wall clock) | `started_at`, `finished_at` |
| `PeerAddr`, `LocalAddr` (new) | `peer_ip`, `client_local_ip` (IP only, port dropped) |
| `CertSHA256` (new) | `target_cert_sha256` |
| error | `status='failed'`, `error=err.Error()` |
| latency samples (new) + stats | `samples_ns`, `min_ns`...`jitter_ns` |

## 3. Required code changes in `internal/measurement`

The schema needs data the current code does not return. Production code is Tomas's; this is only the list.

| Change | Where | How | Complexity |
|---|---|---|---|
| Warm-up totals | `meter.result()`, `Throughput` | `meter` already has `markBytes` and `markTime`; return `WarmupBytes = markBytes`, `WarmupElapsed = markTime - start` | S |
| Warm-up totals for upload | Target `uploadResult` JSON | add `warmup_bytes`, `warmup_ns` -> **contract change Client <-> Target** | S |
| Target lease | `Target` | core: per transfer (429). Branch `extensions`: replaced by sessions (`session.go`, see [session.md](session.md)): one run holds the Target for all its subtests, pings included; plan checked against Target limits; freed on DELETE after everything was received, else RST + drain | S-M |
| Peer / local IP | Download, Upload, Latency | `httptrace.ClientTrace{GotConn: ...}` on the request ctx, `info.Conn.RemoteAddr()/LocalAddr()`. With keep-alive the conn may be reused: `GotConn` still fires, `info.Reused` tells it | M |
| Cert hash | same | `sha256.Sum256(resp.TLS.PeerCertificates[0].Raw)`; no httptrace needed. For failures before a response (TLS error) it stays NULL | S |
| Wall clock start/end | same | `time.Now()` before request / after last byte; store with `.Round(0)`-free value is fine, pgx uses the wall part | S |
| Latency samples + stats | `Latency()` | return all samples; small pure function `stats(samples) (min, avg, median, max, jitter)` | S + tests |
| Metadata also on failure | `Result` shape | [DECIDED] keep per-subtest `Meta` (IP, cert hash, start/end time) also on error. Today a failed test is only `Errors[kind]`; change to per-kind struct `{Throughput; Meta; Err error}` | M (API change) |
| Sender count `sent_bytes` | Target download, Client upload | [DECIDED] download: Target counts written bytes and sends HTTP trailer `X-Sent-Bytes` (`w.Header().Set("Trailer", "X-Sent-Bytes")` before the first write, set the value after the loop); Client reads `resp.Trailer` after EOF. Upload: Client already counts `timedReader.sent` | S |
| Per-subtest events | `Run()` signature | [DECIDED] no hooks, no Client loop: `Run(..., events chan<- Event)`. `Run` sends `Started` right before a subtest's first request and `Finished` with the result after it. `nil` channel = no events (CLI, existing tests). Blocking send = backpressure (DB down -> writer stuck in retry -> channel full -> Run waits before the next subtest). Send happens outside the measured interval. Tests pass a buffered channel and check the event order | S-M |

Event shape [DECIDED] (sketch):

```go
type Phase int
const (Started Phase = iota; Finished)

type Event struct {
    Kind   Kind
    Phase  Phase
    At     time.Time  // wall clock
    Result *SubResult // only for Finished: metrics or Err, plus Meta
}
```

Meta shape (sketch):

```go
type Meta struct {
    StartedAt, FinishedAt time.Time
    PeerAddr, LocalAddr   netip.Addr  // zero if no connection
    CertSHA256            []byte      // nil if no TLS state
}
```

## 4. Who writes to the DB

| Option | Pros | Cons |
|---|---|---|
| **A. Client service writes directly** (recommended) | required by task ("Only the Client Service talks to it") | Client handles DB outages itself |
| B. Separate "results" service | DB isolated behind API | third service, against task |
| C. Target writes upload results | upload is measured on Target | Target would need DB credentials; Target returns JSON to Client instead (already so) |

Grafana reading `reporting` views is a documented exception (read only, Tomas's extension). Target has no DB access.
Driver: `database/sql` + `github.com/jackc/pgx/v5/stdlib` (common recommendation; handles `inet`, `bytea`, arrays, `timestamptz`). `lib/pq` would work too. No ORM.

## 5. Run lifecycle and DB unavailability

```
POST /runs -> INSERT test_runs (queued) RETURNING id -> enqueue id -> 202 {id}
worker     -> UPDATE test_runs SET status='running', started_at=now() WHERE id AND status='queued'
           for each requested kind (latency, download, upload):
              INSERT <kind>_results (status='running', started_at)        -- before traffic
              measure
              UPDATE <kind>_results SET status, finished_at, metrics... WHERE status='running'
           -> derive test_runs.status (statement in 2)
```

Rule: **no network traffic without a committed row** (runs for the whole run, subtest row for each direction). The test floods the network, so a measurement that cannot be recorded should not run.

[DECIDED] **An unavailable database blocks the start of tests.** No traffic is generated that could not be recorded, and nothing is silently dropped.

| When DB is down | Behaviour | Why |
|---|---|---|
| at submit | synchronous `test_runs` INSERT fails -> 503 to API user, nothing enqueued, no traffic | every run is stored before traffic |
| during a run | writer retries the current event with backoff (capped, e.g. 100 ms .. 5 s) **forever**, until the DB is back or the shutdown ctx ends. The channel fills, the blocking send in `Run` waits -> the next subtest does not start | results are never dropped; measurement pauses instead of producing unrecorded traffic |
| DB back | writer continues in order, `Run` unblocks, queued runs continue | no replay logic needed |
| shutdown | stop accepting runs, cancel/finish the current subtest, `close(events)`, writer drains with a timeout (`WaitGroup` + timer); events not written by then are **logged in full** (one JSON line each) | operator can recover them from logs |
| crash | in-memory events lost; **startup sweep** marks own `queued`/`running` runs and `running` subtests `interrupted` | DB stays consistent |
| at startup | Client exits non-zero, compose restart + `depends_on: migrate` | boring, visible failure |

Note: a subtest already in progress when the DB goes down still completes (its traffic is attributed by the `test_runs` row and its `Started` event waiting in the channel); only the next one is blocked.

| Alternative considered | Pros | Cons |
|---|---|---|
| Bounded retry, then log and continue | measurements keep running | results lost from DB during an outage; runs left `running` need a periodic sweep |
| Local disk buffer replayed later | no loss, no blocking | new persistent state, replay order, duplicates (M-L) |
| **Block (chosen)** | no loss, no unrecorded traffic, no periodic sweep | an outage stops measuring; API user sees queue full (409) / 503 |
| Single write at the end of the run | 1 transaction per run | no per-subtest status; crash loses everything measured |

Per-subtest writes cost 2 small statements per subtest (~ms) against a 5-30 s transfer: negligible. Keep them outside the measured interval (before `started_at` / after `finished_at`).

## 6. Idempotency and duplicates

* `INSERT <kind>_results ... ON CONFLICT (run_id[, direction]) DO NOTHING`: a retried insert after a lost COMMIT does nothing.
* `UPDATE ... WHERE run_id=$1 [AND direction=$2] AND status='running'`: retried result write is a no-op; `RowsAffected = 0` means "already written" or "swept meanwhile" (then log, do not overwrite).
* Run status derivation has `AND r.status='running'` -> idempotent too.
* Only non-idempotent write: submit INSERT. If the commit succeeds but the response is lost, the Client does not enqueue -> orphan `queued` row, swept to `interrupted`. **No double traffic**. `Idempotency-Key` from the API user is an extension.
* No automatic re-measurement: a retry is a new run, decided by the operator.

## 7. Migrations

Task: "Schema creation should happen automatically on startup".

| Option | Pros | Cons | Complexity |
|---|---|---|---|
| **A. `migrate` compose job (psql) + `schema_migrations(version)`** (recommended) | already in compose; app role has no DDL rights | tiny loop over `db/NNN_*.sql` | S |
| B. Client applies embedded SQL (`embed.FS`) | no extra container | Client needs DDL rights; parallel start needs `pg_advisory_lock` | M |
| C. `docker-entrypoint-initdb.d` | zero code | runs only on an empty volume | S, breaks at first change |
| D. golang-migrate / goose | mature | extra tool for 1-3 files | S-M |

Current `init.sql` applies `001` only when the table is missing (`\if needs_schema`), so `002` would never run on an existing volume. Replace with a version row per file inside the existing `pg_advisory_xact_lock` transaction. Forward only; during PoC `docker compose down -v` is acceptable but documented.

## 8. Timestamps and time zones

* `timestamptz` everywhere (UTC instant). Never `timestamp` without TZ.
* `test_runs.queued_at/started_at/finished_at`: DB `now()` (bookkeeping).
* Subtest `started_at/finished_at`: **Go wall clock** taken right at traffic start/end - closest to when traffic really hit the network, which is what correlation needs. DB `now()` would add the DB round trip and commit delay.
* Clock source: containers on one host share the host clock (no skew). Clients on different hosts need NTP; documented assumption.
* Speeds only from monotonic `elapsed_ns` (immune to NTP jumps). Never compute speed from `finished_at - started_at` (includes handshake, TTFB, upload response).
* Upload `elapsed_ns`/`warmup_ns` come from the Target's monotonic clock - fine, only durations.

## 9. Units and precision

* Store bytes and nanoseconds as `bigint` (no overflow risk). Never store float bps: rounding, bit/byte and 10^6/2^20 confusion, no recompute after a formula fix.
* Views compute decimal Mbit/s (`bytes*8000/ns`, `numeric`) and ms.
* `sustained_mbps = bytes*8000/elapsed_ns` (main phase), `avg_mbps = (bytes+warmup_bytes)*8000/(elapsed_ns+warmup_ns)`.
* Caveat: warm-up start differs per direction (download: request sent, so it includes handshake/TTFB; upload: first body byte on Target). `avg_mbps` is therefore not directly comparable between directions; `sustained_mbps` is.
* Latency: `median_ns` stays the headline (current `Latency()` semantics), min/avg/max/jitter for detail.

## 10. Views (reporting schema, Grafana + CLI analytics)

```sql
CREATE VIEW reporting.throughput AS
SELECT r.id AS run_id, r.client_name, r.target_name, r.req_duration_ns, r.req_warmup_ns,
       t.direction, t.status, t.error, t.started_at, t.finished_at,
       t.peer_ip, t.client_local_ip, encode(t.target_cert_sha256, 'hex') AS target_cert_sha256,
       CASE WHEN t.status = 'succeeded' THEN t.bytes::numeric * 8000 / NULLIF(t.elapsed_ns, 0) END AS sustained_mbps,
       CASE WHEN t.status = 'succeeded' THEN (t.bytes + t.warmup_bytes)::numeric * 8000
                                            / NULLIF(t.elapsed_ns + t.warmup_ns, 0) END AS avg_mbps
FROM measurement.test_runs r JOIN measurement.throughput_results t ON t.run_id = r.id;

CREATE VIEW reporting.latency AS
SELECT r.id AS run_id, r.client_name, r.target_name, l.status, l.error, l.started_at, l.finished_at,
       l.peer_ip, l.median_ns / 1e6 AS median_ms, l.min_ns / 1e6 AS min_ms, l.avg_ns / 1e6 AS avg_ms,
       l.max_ns / 1e6 AS max_ms, l.jitter_ns / 1e6 AS jitter_ms, cardinality(l.samples_ns) AS samples
FROM measurement.test_runs r JOIN measurement.latency_results l ON l.run_id = r.id;

CREATE VIEW reporting.test_runs AS            -- failure / partial rate per target
SELECT id AS run_id, client_name, target_name, tests, status, error, queued_at, started_at, finished_at
FROM measurement.test_runs;
```

Analytics: `avg`, `percentile_cont(0.5 / 0.95) WITHIN GROUP (ORDER BY sustained_mbps)` per target/direction/time bucket; failure rate `avg((status <> 'succeeded')::int)` from `reporting.throughput` (per direction) or `reporting.test_runs` (per run).

## 11. Grants (`init.sql`)

* `throughput_client`: `SELECT, INSERT` on all three tables; `UPDATE (status, started_at, finished_at, error)` on `test_runs`; `UPDATE (status, error, finished_at, peer_ip, client_local_ip, target_cert_sha256, <metrics>)` on result tables. No `UPDATE` of `run_id`, `direction`, `client_name`, `target_*`; no `DELETE`.
* `grafana_reader`: `USAGE` on `reporting`, `SELECT` on the three views only.
* Keep `REVOKE ALL ... FROM PUBLIC` and `pg_advisory_xact_lock`.

## 12. Concurrency, leases, restart

| Mechanism | Where | Recommendation |
|---|---|---|
| one test at a time per Client | single worker goroutine + bounded channel (full -> 409) | **MVP**, S |
| one test at a time per Target | in-memory session in `Target` for a whole run (implemented, see 3 and [session.md](session.md)), busy -> 429, retried up to 2 min, then every subtest `failed` with stage `lease` | **MVP**, S-M |
| queue in DB (`FOR UPDATE SKIP LOCKED`) | DB | not now: would replay queued tests after restart and flood the network (readme avoids it) |
| advisory lock per `client_name` | DB | extension if two processes could share a name |

Startup sweep (S), in one transaction:
`UPDATE <kind>_results SET status='interrupted', error='client restarted' WHERE status='running' AND run_id IN (own runs)`, then
`UPDATE test_runs SET status='interrupted', error='client restarted' WHERE client_name=$me AND status IN ('queued','running')`.
Never re-run them. `finished_at` stays NULL (unknown).
Risk: two processes with the same `client_name` would sweep each other's live runs -> one mTLS identity per process (documented assumption).
[DECIDED] No periodic sweep: the writer never drops events, so a `running` row without a live Client exists only after a crash and is handled by the startup sweep.

## 13. Credentials

Current `ops/bootstrap.sh` generates DB/Grafana passwords into volumes **and** still has the old openssl CA code replaced by `cmd/gencerts`.

| Option | Pros | Cons | Complexity |
|---|---|---|---|
| **A. Keep random passwords, strip CA code** [DECIDED, done] | "better broken than unsafe"; already works | one init container | S |
| B. Static defaults in compose | simplest | known password if deployed by mistake | S |
| C. Postgres cert auth with our CA | no passwords | pg_hba, db server cert, Grafana config | M |

* Done 2026-12-10: `ops/bootstrap.sh` generates only the 4 passwords; compose `issuer` service, `ca`/`client_tls`/`target_tls` volumes and `CA_VALIDITY_DAYS`/`LEAF_VALIDITY_DAYS` removed. Verified: `docker compose up` -> bootstrap, certs, migrate exit 0, `check.sql` passes, Grafana datasource OK and denied on `measurement.*`. Still stale: README (issuer/CA sections) and `.env.example`.
* Admin password is baked into `pgdata` at initdb; deleting secrets but keeping `pgdata` -> mismatch (app role passwords are re-set by `ALTER ROLE` on every migrate). `docker compose down -v` resets both.
* Password via file, not env var (env leaks into `docker inspect`).
* `sslmode=disable` inside the internal compose `database` network is acceptable for PoC; C is the upgrade path.

## 14. Retention and data growth

* Per run: test_runs ~250 B + 2 throughput rows ~200 B + latency row with 10 samples ~250 B + indexes ≈ 1-1.5 KB.
  1 run/minute non-stop ≈ 2 MB/day ≈ 0.7 GB/year. Not a problem; the real cost is network traffic.
* Indexes: `test_runs(target_name, queued_at)`, `throughput_results(started_at)`, PKs for joins. Check `EXPLAIN` before adding more.
* Growth changes only with per-interval throughput samples (measurement option C: 300 rows per test) -> separate table, monthly partitions, retention job.
* PoC: no retention, noted in README.

## 15. Open questions

1. `error_code`: [DECIDED] not now; only `error` text. Later a nullable column (`target_busy`, `timeout`, `tls`, ...) without breaking anything.
2. `samples_ns` array: [DECIDED] keep.
3. Writes: [DECIDED] hybrid - `test_runs` insert synchronous, subtest events from `Run(..., events chan<- Event)` through one async writer goroutine; every `Finished` = one tx (upsert + `finish_run`); see 2, 3, 15a.
5. Name: [DECIDED] `runs` renamed to `test_runs` (table and view); FK column `run_id` and function `finish_run` keep the short name. Migration file stays `db/001_runs.sql`.
4. Partial bytes: [DECIDED] allowed - a `failed` throughput row may carry `bytes`/`elapsed_ns`; views show no speed for it. Needs `Download()` to return partial `Throughput` with the error (code change).

## 15a. Per-subtest writes vs one write at the end

| | Per subtest (`running` row before traffic, update after) | One transaction at the end of the run |
|---|---|---|
| Crash / kill during run | finished subtests are kept, the running one is visibly `interrupted` with its start time | everything measured in that run is lost; only `test_runs` row (swept to `interrupted`) |
| Correlation with other traffic | start time of a running/interrupted subtest is in DB (useful exactly when something went wrong) | only for finished runs |
| Live status (`GET /runs/{id}`, Grafana) | shows which direction is running now | only queued/running/finished for the whole run |
| "No traffic without a record" | holds per direction | holds per run only |
| DB outage mid-run | stops before the next subtest (no unattributed traffic) | measurement continues, whole result depends on one final write |
| DB round trips | 2 per subtest (~ms vs 5-30 s transfer; outside measured interval) | 1 transaction |
| Code | Client calls Latency/Download/Upload itself (or Run gets a hook); more write paths to test | `Run()` stays as is; one mapping `Result` -> rows |
| Consistency | intermediate states visible (run `running` with some subtests done); `finish_run` derives final status | atomic: readers never see half a run |
| Idempotency | `ON CONFLICT DO NOTHING` + `WHERE status='running'` per row | one transaction, simpler retry |

Recommendation: per subtest, because the per-direction start time and the readme's "persist before traffic" matter most when a run crashes. If time is short, the end-of-run write works with the same schema (insert result rows directly in their final status, then `finish_run`) - no schema change, only the Client differs.

### [DECIDED] Hybrid

```
POST /runs  -> INSERT test_runs (queued) RETURNING id      -- synchronous: DB alive + "no traffic without a record"
            -> enqueue id -> 202
worker      -> UPDATE test_runs SET status='running'          -- or first event
               measurement.Run(ctx, ..., events)            -- Run sends per subtest:
                 Event{Kind, Started, At}                   --   -> upsert row 'running'
                 Event{Kind, Finished, At, Result}          --   -> tx: upsert result + finish_run(id)
writer      -> single goroutine: for ev := range events { write with retry }
               (worker wraps Run's events with the run id before they reach the writer)
```

* **Synchronous `test_runs` INSERT** before any traffic: proves the DB is reachable and gives the run an id. Failure -> 503, no traffic.
* **One writer goroutine** reading a buffered channel (e.g. cap 64; one run = at most 8 events). Single writer = events of one run are written in order (started before finished, subtests before `finish_run`), no locking.
* **Retry** in the writer (few attempts, backoff). Writes are idempotent (`ON CONFLICT DO NOTHING`, `WHERE status='running'`), so a retry after an unknown commit outcome is safe.
* **Robustness tweak**: write `subtestFinished` as an upsert (`INSERT ... ON CONFLICT (pk) DO UPDATE ... WHERE status='running'`). If the `started` event was lost, the result still lands.
* **Backpressure** [DECIDED]: `Run` sends with a blocking send. When the DB is down, the writer is stuck in retry, the channel fills, and `Run` blocks before the next subtest -> an unavailable DB blocks the start of tests. No send timeout.
* **No give up** [DECIDED]: the writer retries with capped backoff until success or until the shutdown ctx ends; only then are unwritten events logged in full.
* **Shutdown**: stop accepting runs, let the worker finish or cancel the current subtest, `close(events)`, wait for the writer with a timeout (`sync.WaitGroup` + `select` on a timer). Events still unwritten after the timeout are logged in full (one JSON line each).
* **Crash**: events still in memory are lost. The startup sweep marks the owner's `queued`/`running` runs and `running` subtests `interrupted` - the DB stays consistent, only detail is lost.
* **Why**: writes are outside the measured interval anyway, so the gain is **decoupling** (a slow or briefly unavailable DB does not stall or fail the measurement code; DB logic lives in one place), not speed.
* **Trade-off accepted**: "no traffic without a record" holds per run (synchronous insert), not strictly per direction - a subtest may start before its `running` row is committed.
* **Tests**: writer with a fake store (fail N times then succeed; order of events; drain on close with timeout); worker blocks when the channel is full.

## 15b. Transactions

Most writes are one statement, which PostgreSQL already runs atomically (autocommit). Default isolation READ COMMITTED is enough: one writer per Client, Clients write disjoint rows.

| Write | Transaction? | Why |
|---|---|---|
| `init.sql` (roles, migrations, grants) | **yes**, one tx with `pg_advisory_xact_lock` (already so) | parallel `migrate` runs serialize; a failed migration leaves nothing half-applied |
| submit `INSERT test_runs` | no | one statement |
| run `running`, subtest started / finished | no | one statement each, idempotent |
| `finish_run(id)` | no | one `UPDATE`; the function body is a single statement |
| every subtest finished + `finish_run` | [DECIDED] **yes**, one tx per `Finished` event (finish_run no-ops until the last one) | readers never see "all subtests done, run still running"; retry repeats the whole tx (both parts idempotent). The writer is serial, so at most one tx/connection per Client, held for ms: no DB load risk. Only cost: `BeginTx/Commit` + `defer tx.Rollback()` in the writer (a forgotten rollback would hold a connection and row locks) |
| startup sweep (subtests, then test_runs) | optional | both UPDATEs are idempotent; a crash between them is fixed by the next sweep. A tx is cheap and makes it read as one step |
| analytics / Grafana reads | no | a single SELECT sees one snapshot |

`database/sql` notes: a `*sql.Tx` pins one connection until `Commit`/`Rollback`; never use `db.Exec` inside an open tx for statements that belong to it; always `defer tx.Rollback()` (no-op after commit).

## 15c. Alternative names for `runs` ([DECIDED] `test_runs`)

| Name | Pros | Cons |
|---|---|---|
| `runs` (old) | short; matches Go `measurement.Run` / `RunConfig` | generic; "run" of what? |
| **`test_runs`** | task vocabulary ("what a test run is"); pairs with subtests | longer, "test" may sound like unit tests |
| `speed_tests` | product domain, self-explanatory in Grafana | `latency` is not a speed; plural of a compound noun |
| `measurements` | matches package and schema name | `measurement.measurements` stutters; results are measurements too |
| `jobs` / `requests` | fits queue semantics (`queued`, worker) | says nothing about the domain; "job" suggests retries/scheduler |
| `sessions` | one connection-ish unit | confusing with HTTP/TLS/DB sessions |

Decision: `test_runs` (task wording). Renamed in `db/*.sql` (table `measurement.test_runs`, view `reporting.test_runs`) before any Go code uses it.

## Implementation notes (`db/001_runs.sql`, `db/init.sql`, `db/check.sql`, verified on postgres:18-trixie)

* Run status derivation is a SQL function `measurement.finish_run(run_id) RETURNS text` (NULL = run was not `running`, so retry is a no-op). Client calls `SELECT measurement.finish_run($1)`.
* CHECK pitfall: a CHECK that evaluates to NULL passes. "Succeeded has metrics" therefore uses `num_nonnulls(...) = N` instead of `bytes > 0` alone (found by `check.sql`).
* `init.sql` keeps migrations in `measurement.schema_migrations`; each file has a 4-line `\if` block. An old development volume (has `measurement.test_runs`, no history) fails with "reset it with: docker compose down -v".
* `error_code` was tried and removed (decision 1). Instead the error text names the subtest and stage (`measurement.StageError`): `download: measure (3.88 GB received): unexpected EOF`, stages `config/dns/connect/tls/request/warmup/measure/response/ping/lease`. Still text only, no column; an `error_stage` column is the cheap next step if failures should be grouped by stage.
* Sweep runs at startup (`client restarted`) **and** at the end of a graceful shutdown (`client shutdown`); a cancelled subtest is `interrupted`.
* Indexes in 001: `test_runs(target_name, queued_at)`, `throughput_results(started_at)`, `latency_results(started_at)` and the partial `test_runs_unfinished_idx ON test_runs(client_name) WHERE status IN ('queued','running')` for the sweep (EXPLAIN on 200k runs: index scan 0.3 ms vs seq scan 25 ms; 16 kB).
* Grants differ from section 11: the Client may also `UPDATE (started_at)` on result tables (exact Go traffic start) and read the `reporting` views (API `GET /runs`, analytics).
* PostgreSQL 18 image keeps data in `/var/lib/postgresql` (compose volume mount); a volume from 17 needs `docker compose down -v`.
* `check.sql`: 6 fixture runs (partial, succeeded, failed, truncated download, missing subtest, swept), 9 constraint rejections, client and reader grant checks, migration history `[1]` and the sweep index; prints `check.sql: all checks passed`. `test/db.sh` applies `init.sql` twice (idempotence).

## 16. Tests (AI can generate) - `check.sql` + Go

`check.sql` (fixtures in a rolled back transaction, as Codex did):
* view math: warm-up 1 MB / 1 s + main 9 MB / 3 s -> `avg_mbps = 20`, `sustained_mbps = 24`; zero warm-up -> both equal; `elapsed_ns = 0` -> NULL.
* status derivation: all ok -> `succeeded`; latency ok + download failed -> `partial`; all failed -> `failed`; latency ok + missing download row -> not `succeeded`.
* constraints reject: `succeeded` without bytes, `failed` without error, `running` with `finished_at`, 31-byte cert hash, latency `min > max`.
* constraints accept: `failed` with `peer_ip` and cert hash, `interrupted` with NULL `finished_at`.
* grants: client cannot DELETE or change `direction`/`run_id`; reader cannot read `measurement.*`, can read `reporting.*`.

Go:
* unit: `meter` returns warm-up bytes/duration; latency `stats()` (min/avg/median/max/jitter on known samples); cert hash from `httptest.NewTLSServer`; peer/local addr captured.
* integration (real Postgres, build tag `integration`): full lifecycle; result write retried twice -> one row; sweep marks only own runs; partial run.
* migrations applied twice -> no error, each version once in `schema_migrations`.
