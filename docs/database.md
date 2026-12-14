# Database

Schema `measurement` (written by the Client), schema `reporting` (read-only views for Grafana and analytics).

| Table | One row per | Holds |
|---|---|---|
| `measurement.test_runs` | test run (one request) | client, target, requested tests and config (incl. `ping_interval_ns`), status, queued/started/finished time |
| `measurement.throughput_results` | run and direction (`download`, `upload`) | status, start/end time, peer and local IP, target certificate SHA-256, warm-up bytes/ns, received bytes/ns (receiver side), sent bytes (sender side), error |
| `measurement.latency_results` | run | status, start/end time, connection metadata, RTT samples, indexes of samples on a new connection (left out of the stats), min/avg/median/max/jitter, error |
| `measurement.schema_migrations` | applied migration | version, time |

```mermaid
erDiagram
    test_runs ||--o{ throughput_results : "download, upload"
    test_runs ||--o| latency_results : "latency"
    test_runs {
        bigint id PK
        text client_name
        text target_name
        text_array tests
        bigint req_duration_ns
        text status
        timestamptz queued_at
    }
    throughput_results {
        bigint run_id PK
        text direction PK
        text status
        bigint bytes
        bigint elapsed_ns
        bigint sent_bytes
    }
    latency_results {
        bigint run_id PK
        text status
        bigint_array samples_ns
        int_array new_conn_samples
        bigint median_ns
    }
```

Why this shape: one row per run keeps the request and its overall status; one row per subtest keeps each direction's
own status, time window and error, so failed and partial runs are explicit (a requested test without a row = never started).
Requested config is stored with the run, because results are comparable only with the same duration/warm-up.

Run status is derived from its subtests by `measurement.finish_run(id)`: all succeeded = `succeeded`, some = `partial`, none = `failed`.
A run cut short by a Client shutdown or crash is marked `interrupted` (at shutdown, or by the sweep at the next start). All sizes are stored as bytes and all durations as nanoseconds (`bigint`); Mbit/s and ms are computed in views.

| View | Content |
|---|---|
| `reporting.throughput` | per direction: `sustained_mbps` (after warm-up), `avg_mbps` (incl. warm-up), `unreceived_bytes`, connection metadata |
| `reporting.latency` | per run: median/min/avg/max/jitter in ms, `ping_interval_ns`, `new_conn_samples` (count) |
| `reporting.test_runs` | per run: status and config (incl. `ping_interval_ns`), for failure and partial rates |

| Login | Privileges | Used by |
|---|---|---|
| `postgres` | owner, migrations | `migrate` |
| `throughput_client` | SELECT and INSERT on `measurement` tables, UPDATE only on status/result columns, `finish_run`, SELECT on `reporting` views; no DELETE | Client |
| `grafana_reader` | SELECT on `reporting` views only | Grafana |

## Indexes and growth

* `test_runs(target_name, queued_at)`: failure rate and run lists per target and time window.
* `throughput_results(started_at)`, `latency_results(started_at)`: analytics over a time window.
* `test_runs(client_name) WHERE status IN ('queued', 'running')` (partial): the startup / shutdown sweep of one Client. It holds only unfinished runs, so it stays tiny as history grows.
* Primary keys `(run_id, direction)` / `run_id` serve the joins and make retried writes idempotent.
* About 1 to 1.5 KB per run: 1 run per minute is about 0.7 GB per year, no problem for PostgreSQL. More data would first
  need per-interval samples (a separate table, monthly partitions, retention); then precomputed daily aggregates.
  No retention in the PoC. Details: [analysis/database.md](../analysis/database.md).

## Migrations

`db/init.sql` runs on every startup. It re-applies roles and grants and applies each `db/NNN_*.sql` file once, recorded in `measurement.schema_migrations`.
`test_runs.ping_interval_ns` is part of `001_runs.sql`: a volume created before it has no such column, reset it with `docker compose down -v`.
To add a migration, create the next numbered file and add its block to `init.sql`.
A volume created by the earlier development schema is rejected with a clear error. Reset it with `docker compose down -v`.

## Self-test

`db/check.sql` checks constraints, status derivation, views and both application roles on fixtures, then rolls everything back:

```sh
docker compose run --rm --no-deps migrate 'export PGPASSWORD="$(cat /run/admin/password)"; exec psql -X -h db -U postgres -d speedtest -f /schema/check.sql'
```

It prints `check.sql: all checks passed`.
