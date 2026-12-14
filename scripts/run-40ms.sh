#!/bin/sh
# Latency only (20 pings, 100 ms apart) on a simulated link with 40 ms round trip, 5 ms jitter, no rate limit.
# NET_DELAY is added once per round trip, so 40ms here = 40 ms RTT; NET_JITTER varies it by up to +-5 ms.
# Expect latency median ~40-45 ms and jitter of a few ms; a single slow ping raises the jitter a lot.
# Run from the repository root. See docs/operations.md "Simulating a network".
set -eu

docker compose run --rm --build certs
docker compose up --build -d --wait

# --force-recreate: shaping is lost when target-1 or client-1 restarts, so set it again every time.
# Every value is set: one left out would come from the environment or .env.
# Not checked: if tc fails (e.g. no sch_netem, docs/operations.md), the sidecar exits and the link is not shaped;
# docker compose logs netem-target netem-client shows what was set.
NET_DELAY=40ms NET_JITTER=5ms NET_LOSS=0 NET_DOWN_RATE=0 NET_UP_RATE=0 \
    docker compose --profile shaped up -d --build --force-recreate netem-target netem-client

docker compose run --rm --build cli run -target target-1 -tests latency -pings 20 -ping-interval 100ms -wait
