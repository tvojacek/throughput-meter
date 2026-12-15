#!/bin/sh
# End-to-end smoke test of the compose stack: start everything, run one short measurement
# through the CLI and check that it succeeded and is visible in the analytics.
# Usage: test/e2e.sh   (or: make test-e2e). Leaves the stack running.
set -eu
cd "$(dirname "$0")/.."

docker compose run --rm --build certs   # creates certificates or keeps existing ones
docker compose up --build -d --wait
docker compose build cli

cli() { docker compose run --rm -q cli "$@"; }

i=0
until cli targets >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -lt 30 ] || { echo "client API not reachable" >&2; exit 1; }
    sleep 1
done

out=$(cli run -target target-1 -duration 1s -warmup 200ms -pings 3 -wait)
echo "$out"
status=$(printf '%s\n' "$out" | sed -n 's/^  "status": "\(.*\)",$/\1/p')
[ "$status" = succeeded ] || { echo "e2e: run status '$status', want succeeded" >&2; exit 1; }
cli stats -since 1h | grep -q '"direction": "download"' || { echo "e2e: no analytics" >&2; exit 1; }
echo "e2e: ok"
