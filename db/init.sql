-- Runs on every `docker compose up` (migrate service) as the admin login.
-- Idempotent: roles and grants are re-applied, each migration runs once (measurement.schema_migrations).
-- Adding a migration: create db/NNN_name.sql and add a block like the 001 one below.
\set ON_ERROR_STOP on
\getenv client_password CLIENT_PASSWORD
\getenv grafana_password GRAFANA_PASSWORD
BEGIN;
SELECT pg_advisory_xact_lock(480139401);

-- The admin login (postgres) owns the objects. Application logins have explicit grants.
SELECT 'CREATE ROLE throughput_client LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'throughput_client') \gexec
SELECT 'CREATE ROLE grafana_reader LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_reader') \gexec
ALTER ROLE throughput_client NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'client_password';
ALTER ROLE grafana_reader NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'grafana_password';

REVOKE ALL ON DATABASE speedtest FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE speedtest TO throughput_client, grafana_reader;
CREATE SCHEMA IF NOT EXISTS measurement;
CREATE SCHEMA IF NOT EXISTS reporting;

-- A volume initialized by the old Codex schema has measurement.runs (old name) but no
-- migration history. Fail loudly instead of guessing.
SELECT to_regclass('measurement.runs') IS NOT NULL
   AND to_regclass('measurement.schema_migrations') IS NULL AS old_schema \gset
\if :old_schema
DO $$ BEGIN RAISE EXCEPTION 'old development schema found; reset it with: docker compose down -v'; END $$;
\endif

CREATE TABLE IF NOT EXISTS measurement.schema_migrations (
    version    int PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

-- 001
SELECT NOT EXISTS (SELECT FROM measurement.schema_migrations WHERE version = 1) AS apply_001 \gset
\if :apply_001
\ir 001_runs.sql
INSERT INTO measurement.schema_migrations (version) VALUES (1);
\endif

-- Grants (re-applied every run; keep in sync with migrations).
-- Client: insert test runs and results, update only lifecycle and result columns, never delete.
GRANT USAGE ON SCHEMA measurement TO throughput_client;
GRANT SELECT, INSERT ON measurement.test_runs, measurement.throughput_results, measurement.latency_results
    TO throughput_client;
GRANT UPDATE (status, error, started_at, finished_at) ON measurement.test_runs TO throughput_client;
-- CreateRun takes the id first (nextval), so a lost commit can be checked by id.
GRANT USAGE ON SEQUENCE measurement.test_runs_id_seq TO throughput_client;
-- started_at: the "started" row has the time the event was queued; the result write
-- replaces it with the exact traffic start measured in Go.
GRANT UPDATE (status, error, started_at, finished_at, peer_ip, client_local_ip, target_cert_sha256,
              warmup_bytes, warmup_ns, bytes, elapsed_ns, sent_bytes)
    ON measurement.throughput_results TO throughput_client;
GRANT UPDATE (status, error, started_at, finished_at, peer_ip, client_local_ip, target_cert_sha256,
              samples_ns, min_ns, avg_ns, median_ns, max_ns, jitter_ns, new_conn_samples)
    ON measurement.latency_results TO throughput_client;
REVOKE ALL ON FUNCTION measurement.finish_run(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION measurement.finish_run(bigint) TO throughput_client;

-- Grafana: read-only, views only. Client: views for its API (GET /runs/{id}, /analytics).
GRANT USAGE ON SCHEMA reporting TO grafana_reader, throughput_client;
GRANT SELECT ON reporting.throughput, reporting.latency, reporting.test_runs TO grafana_reader, throughput_client;
COMMIT;
