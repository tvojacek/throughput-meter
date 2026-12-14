#!/bin/sh
# Database tests against a throwaway PostgreSQL 18 container (not the compose database).
# Applies db/init.sql (+ db/check.sql), then runs `go test -tags integration`.
# Usage: test/db.sh [go test args]   (or: make test-db)
set -eu
cd "$(dirname "$0")/.."

name=throughput-meter-it-$$
port=${IT_PORT:-55432}
pw=integration

docker run -d --rm --name "$name" -p "127.0.0.1:$port:5432" \
    -e POSTGRES_DB=speedtest -e POSTGRES_PASSWORD="$pw" \
    -v "$PWD/db:/schema:ro" postgres:18-trixie >/dev/null
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT INT TERM

i=0
until docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres -d speedtest; do
    i=$((i + 1)); [ "$i" -lt 60 ] || { echo "postgres did not start" >&2; exit 1; }
    sleep 0.5
done
# initdb restarts the server once: wait until a real query works
i=0
until docker exec "$name" psql -qAtX -h 127.0.0.1 -U postgres -d speedtest -c 'select 1' >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -lt 60 ] || { echo "postgres query failed" >&2; exit 1; }
    sleep 0.5
done

psql_run() {
    docker exec -e PGPASSWORD="$pw" -e CLIENT_PASSWORD="$pw" -e GRAFANA_PASSWORD="$pw" "$name" \
        psql -qX -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d speedtest -f "$1"
}
psql_run /schema/init.sql
psql_run /schema/init.sql   # second run must be a no-op (idempotent migrations)
psql_run /schema/check.sql

[ "$#" -gt 0 ] || set -- ./...
TEST_DATABASE_URL="postgres://throughput_client:$pw@127.0.0.1:$port/speedtest?sslmode=disable" \
    go test -tags integration -race -count=1 "$@"
