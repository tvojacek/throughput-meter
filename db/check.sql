-- SQL self-test of schema, constraints, status derivation, views and grants.
-- Run as the admin login after init.sql; everything happens in one transaction and is rolled back.
--   docker compose run --rm --no-deps migrate 'export PGPASSWORD="$(cat /run/admin/password)"; exec psql -X -h db -U postgres -d speedtest -f /schema/check.sql'
-- Fixture ids are passed between blocks via transaction-local settings (check.*).
\set ON_ERROR_STOP on
BEGIN;

-- 1. Lifecycle as the client role.
SET LOCAL ROLE throughput_client;
DO $$
DECLARE
    rid bigint;
    n  int;
    cert bytea := decode(repeat('ab', 32), 'hex');
BEGIN
    -- Run A: latency ok, download ok (with warm-up), upload failed -> partial.
    INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, req_warmup_ns, pings)
    VALUES ('sql-check', 'target', 'https://target:8443', '{latency,download,upload}', 3e9, 1e9, 4)
    RETURNING id INTO rid;
    PERFORM set_config('check.run_a', rid::text, true);
    ASSERT (SELECT status = 'queued' AND started_at IS NULL FROM measurement.test_runs WHERE test_runs.id = rid), 'A queued';

    UPDATE measurement.test_runs SET status = 'running', started_at = now() WHERE test_runs.id = rid AND status = 'queued';

    INSERT INTO measurement.latency_results (run_id, started_at) VALUES (rid, now());
    UPDATE measurement.latency_results
    SET status = 'succeeded', finished_at = now(), peer_ip = '10.0.0.2', client_local_ip = '10.0.0.3',
        target_cert_sha256 = cert, samples_ns = '{2000000,1000000,4000000,3000000}',
        min_ns = 1e6, avg_ns = 2.5e6, median_ns = 3e6, max_ns = 4e6, jitter_ns = 1666667,
        new_conn_samples = '{}'
    WHERE run_id = rid AND status = 'running';
    ASSERT measurement.finish_run(rid) IS NULL, 'A: download/upload missing -> run not finished';

    INSERT INTO measurement.throughput_results (run_id, direction, started_at) VALUES (rid, 'download', now());
    UPDATE measurement.throughput_results
    SET status = 'succeeded', finished_at = now(), peer_ip = '10.0.0.2', client_local_ip = '10.0.0.3',
        target_cert_sha256 = cert, warmup_bytes = 1e6, warmup_ns = 1e9, bytes = 9e6, elapsed_ns = 3e9, sent_bytes = 10.5e6
    WHERE run_id = rid AND direction = 'download' AND status = 'running';
    ASSERT measurement.finish_run(rid) IS NULL, 'A: upload missing -> run not finished';

    -- "finished" write as an upsert: works even if the "started" event was lost (no row yet).
    -- A failed subtest may keep connection metadata and the sender count (Target response lost).
    FOR n IN 1..2 LOOP  -- second pass = writer retry, must change nothing
        INSERT INTO measurement.throughput_results AS t (run_id, direction, started_at, status, finished_at, error,
                                                         peer_ip, target_cert_sha256, sent_bytes)
        VALUES (rid, 'upload', now(), 'failed', now(), 'upload: bad response: unexpected EOF', '10.0.0.2', cert, 5e6)
        ON CONFLICT (run_id, direction) DO UPDATE
        SET status = EXCLUDED.status, finished_at = EXCLUDED.finished_at, error = EXCLUDED.error,
            peer_ip = EXCLUDED.peer_ip, target_cert_sha256 = EXCLUDED.target_cert_sha256,
            sent_bytes = EXCLUDED.sent_bytes
        WHERE t.status = 'running';
        IF n = 1 THEN
            ASSERT measurement.finish_run(rid) = 'partial', 'A partial after the last subtest';
        ELSE
            ASSERT measurement.finish_run(rid) IS NULL, 'finish_run retry is a no-op';
        END IF;
    END LOOP;

    -- retried writes are no-ops
    INSERT INTO measurement.throughput_results (run_id, direction, started_at) VALUES (rid, 'download', now())
    ON CONFLICT DO NOTHING;
    UPDATE measurement.throughput_results SET status = 'failed', error = 'late retry', finished_at = now()
    WHERE run_id = rid AND direction = 'download' AND status = 'running';
    GET DIAGNOSTICS n = ROW_COUNT;
    ASSERT n = 0, 'result update retry is a no-op';

    -- Run B: download only, no warm-up -> succeeded, avg = sustained.
    INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, pings, status, started_at)
    VALUES ('sql-check', 'target', 'https://target:8443', '{download}', 3e9, 10, 'running', now())
    RETURNING id INTO rid;
    PERFORM set_config('check.run_b', rid::text, true);
    INSERT INTO measurement.throughput_results (run_id, direction, started_at, status, finished_at,
                                                warmup_bytes, warmup_ns, bytes, elapsed_ns)
    VALUES (rid, 'download', now(), 'succeeded', now(), 0, 0, 9e6, 3e9);
    ASSERT measurement.finish_run(rid) = 'succeeded', 'B succeeded';

    -- Run C: everything failed -> failed (no connection: metadata NULL).
    INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, pings, status, started_at)
    VALUES ('sql-check', 'target', 'https://target:8443', '{latency,upload}', 3e9, 10, 'running', now())
    RETURNING id INTO rid;
    INSERT INTO measurement.latency_results (run_id, started_at, status, finished_at, error)
    VALUES (rid, now(), 'failed', now(), 'dial tcp: connection refused');
    INSERT INTO measurement.throughput_results (run_id, direction, started_at, status, finished_at, error)
    VALUES (rid, 'upload', now(), 'failed', now(), 'dial tcp: connection refused');
    ASSERT measurement.finish_run(rid) = 'failed', 'C failed';

    -- Run D: latency ok, download started but never finished -> run stays running (sweep later).
    INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, pings, status, started_at)
    VALUES ('sql-check', 'target', 'https://target:8443', '{latency,download}', 3e9, 1, 'running', now())
    RETURNING id INTO rid;
    INSERT INTO measurement.latency_results (run_id, started_at, status, finished_at, samples_ns,
                                             min_ns, avg_ns, median_ns, max_ns, jitter_ns)
    VALUES (rid, now(), 'succeeded', now(), '{1000000}', 1e6, 1e6, 1e6, 1e6, 0);
    INSERT INTO measurement.throughput_results (run_id, direction, started_at) VALUES (rid, 'download', now());
    ASSERT measurement.finish_run(rid) IS NULL, 'D running subtest -> not finished';
    ASSERT (SELECT status = 'running' FROM measurement.test_runs WHERE test_runs.id = rid), 'D still running';

    -- Run C2: truncated download keeps partial bytes on a failed subtest, but gets no speed.
    INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, pings, status, started_at)
    VALUES ('sql-check', 'target', 'https://target:8443', '{download}', 3e9, 10, 'running', now())
    RETURNING id INTO rid;
    PERFORM set_config('check.run_c2', rid::text, true);
    INSERT INTO measurement.throughput_results (run_id, direction, started_at, status, finished_at, error,
                                                warmup_bytes, warmup_ns, bytes, elapsed_ns)
    VALUES (rid, 'download', now(), 'failed', now(), 'unexpected EOF', 0, 0, 4e6, 2e9);
    ASSERT measurement.finish_run(rid) = 'failed', 'C2 failed';

    -- Run E: startup sweep of a crashed run; finish time stays unknown.
    INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, pings, status, started_at)
    VALUES ('sql-check', 'target', 'https://target:8443', '{upload}', 3e9, 10, 'running', now())
    RETURNING id INTO rid;
    INSERT INTO measurement.throughput_results (run_id, direction, started_at) VALUES (rid, 'upload', now());
    -- sweep = what the Client does at startup for its own client_name
    UPDATE measurement.throughput_results SET status = 'interrupted', error = 'client restarted'
    WHERE status = 'running' AND run_id IN (SELECT id FROM measurement.test_runs
                                            WHERE client_name = 'sql-check' AND status IN ('queued', 'running'));
    UPDATE measurement.test_runs SET status = 'interrupted', error = 'client restarted'
    WHERE client_name = 'sql-check' AND status IN ('queued', 'running');
    ASSERT (SELECT status = 'interrupted' AND finished_at IS NULL FROM measurement.test_runs WHERE test_runs.id = rid), 'E swept';
END $$;

-- 2. Constraints reject invalid rows.
DO $$
DECLARE
    a bigint := current_setting('check.run_a')::bigint;
    b bigint := current_setting('check.run_b')::bigint;
    stmt text;
BEGIN
    FOREACH stmt IN ARRAY ARRAY[
        -- succeeded without metrics
        format($q$UPDATE measurement.throughput_results SET bytes = NULL WHERE run_id = %s$q$, b),
        -- failed without error
        format($q$UPDATE measurement.throughput_results SET error = NULL WHERE run_id = %s AND direction = 'upload'$q$, a),
        -- running with end time
        format($q$INSERT INTO measurement.throughput_results (run_id, direction, started_at, finished_at) VALUES (%s, 'upload', now(), now())$q$, b),
        -- 31-byte certificate hash
        format($q$UPDATE measurement.throughput_results SET target_cert_sha256 = decode(repeat('ab', 31), 'hex') WHERE run_id = %s$q$, b),
        -- succeeded latency without samples
        format($q$UPDATE measurement.latency_results SET samples_ns = NULL WHERE run_id = %s$q$, a),
        -- negative sender count
        format($q$UPDATE measurement.throughput_results SET sent_bytes = -1 WHERE run_id = %s$q$, b),
        -- latency min > max
        format($q$UPDATE measurement.latency_results SET min_ns = 5e6 WHERE run_id = %s$q$, a),
        -- negative new-connection index, more flagged pings than samples
        format($q$UPDATE measurement.latency_results SET new_conn_samples = '{-1}' WHERE run_id = %s$q$, a),
        format($q$UPDATE measurement.latency_results SET new_conn_samples = '{0,1,2,3,4}' WHERE run_id = %s$q$, a),
        -- unknown test kind
        $q$INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, pings) VALUES ('x', 't', 'u', '{ping}', 1, 1)$q$,
        -- queued run with start time
        $q$INSERT INTO measurement.test_runs (client_name, target_name, target_uri, tests, req_duration_ns, pings, started_at) VALUES ('x', 't', 'u', '{upload}', 1, 1, now())$q$,
        -- finished run without end time
        format($q$UPDATE measurement.test_runs SET finished_at = NULL WHERE id = %s$q$, b)
    ] LOOP
        BEGIN
            EXECUTE stmt;
            RAISE EXCEPTION 'constraint did not reject: %', stmt;
        EXCEPTION WHEN check_violation OR not_null_violation THEN NULL;
        END;
    END LOOP;
END $$;

-- 3. Client grants: no delete, no rewriting identity columns.
DO $$
DECLARE stmt text;
BEGIN
    FOREACH stmt IN ARRAY ARRAY[
        'DELETE FROM measurement.test_runs WHERE false',
        'DELETE FROM measurement.throughput_results WHERE false',
        'UPDATE measurement.test_runs SET target_name = ''x'' WHERE false',
        'UPDATE measurement.throughput_results SET direction = ''upload'' WHERE false',
        'UPDATE measurement.latency_results SET run_id = 0 WHERE false'
    ] LOOP
        BEGIN
            EXECUTE stmt;
            RAISE EXCEPTION 'client should not be allowed: %', stmt;
        EXCEPTION WHEN insufficient_privilege THEN NULL;
        END;
    END LOOP;
END $$;
-- The Client reads the reporting views for its API.
DO $$ BEGIN
    PERFORM FROM reporting.throughput LIMIT 0;
    PERFORM FROM reporting.latency LIMIT 0;
    PERFORM FROM reporting.test_runs LIMIT 0;
END $$;
RESET ROLE;

-- 4. Views and reader grants.
SET LOCAL ROLE grafana_reader;
DO $$
DECLARE
    a bigint := current_setting('check.run_a')::bigint;
    b bigint := current_setting('check.run_b')::bigint;
    stmt text;
BEGIN
    -- warm-up 1 MB / 1 s + main 9 MB / 3 s -> avg 20, sustained 24 Mbit/s
    ASSERT (SELECT avg_mbps = 20 AND sustained_mbps = 24 AND target_cert_sha256 = repeat('ab', 32)
            FROM reporting.throughput WHERE run_id = a AND direction = 'download'), 'A download speeds';
    ASSERT (SELECT unreceived_bytes = 0.5e6 AND sent_bytes = 10.5e6
            FROM reporting.throughput WHERE run_id = a AND direction = 'download'), 'A download sent vs received';
    ASSERT (SELECT avg_mbps IS NULL AND sustained_mbps IS NULL AND bytes IS NULL AND sent_bytes = 5e6
               AND unreceived_bytes IS NULL
            FROM reporting.throughput WHERE run_id = a AND direction = 'upload'), 'failed has no speed';
    ASSERT (SELECT avg_mbps = sustained_mbps AND sustained_mbps = 24
            FROM reporting.throughput WHERE run_id = b), 'B no warm-up: avg = sustained';
    ASSERT (SELECT bytes = 4e6 AND sustained_mbps IS NULL AND error = 'unexpected EOF' AND sent_bytes IS NULL
            FROM reporting.throughput WHERE run_id = current_setting('check.run_c2')::bigint), 'C2 partial bytes, no speed';
    ASSERT (SELECT median_ms = 3 AND min_ms = 1 AND max_ms = 4 AND samples = 4 AND new_conn_samples = 0
            FROM reporting.latency WHERE run_id = a), 'A latency';
    ASSERT (SELECT count(*) FILTER (WHERE status = 'partial') = 1
               AND count(*) FILTER (WHERE status = 'succeeded') = 1
               AND count(*) FILTER (WHERE status = 'failed') = 2
               AND count(*) FILTER (WHERE status = 'interrupted') = 2
            FROM reporting.test_runs WHERE client_name = 'sql-check'), 'run statuses';

    FOREACH stmt IN ARRAY ARRAY[
        'SELECT 1 FROM measurement.test_runs LIMIT 0',
        'SELECT 1 FROM measurement.throughput_results LIMIT 0',
        'SELECT measurement.finish_run(0)',
        'DELETE FROM reporting.test_runs WHERE false'
    ] LOOP
        BEGIN
            EXECUTE stmt;
            RAISE EXCEPTION 'reader should not be allowed: %', stmt;
        EXCEPTION WHEN insufficient_privilege THEN NULL;
        END;
    END LOOP;
END $$;
RESET ROLE;

DO $$ BEGIN
    ASSERT (SELECT array_agg(version ORDER BY version) FROM measurement.schema_migrations) = ARRAY[1],
        'migration 1 applied once';
    PERFORM new_conn_samples FROM reporting.latency LIMIT 0;
    -- fixtures above write no interval: back-to-back
    ASSERT (SELECT bool_and(ping_interval_ns = 0) FROM measurement.test_runs WHERE client_name = 'sql-check'),
        'ping_interval_ns defaults to 0';
    PERFORM ping_interval_ns FROM reporting.latency LIMIT 0;
    PERFORM ping_interval_ns FROM reporting.test_runs LIMIT 0;
    ASSERT to_regclass('measurement.test_runs_unfinished_idx') IS NOT NULL, 'sweep index';
END $$;

\echo 'check.sql: all checks passed'
ROLLBACK;
