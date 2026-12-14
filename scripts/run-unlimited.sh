#!/bin/sh
# One run without a simulated link. On one machine this measures CPU, kernel and TLS, not a network.
# Run from the repository root.
set -eu

docker compose run --rm --build certs
docker compose up --build -d --wait
scripts/remove-limits.sh

docker compose run --rm --build cli run -target target-1 -duration 5s -warmup 1s -pings 10 -wait
