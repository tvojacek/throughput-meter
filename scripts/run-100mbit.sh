#!/bin/sh
# One run on a simulated 100/100 Mbit/s link without delay.
# Expect ~95 Mbit/s both ways: the rest are TCP/IP and TLS headers.
# Run from the repository root. See docs/operations.md "Simulating a network".
set -eu

docker compose run --rm --build certs
docker compose up --build -d --wait

# --force-recreate: shaping is lost when target-1 or client-1 restarts, so set it again every time.
# Every value is set: one left out would come from the environment or .env.
# Not checked: if tc fails (e.g. no sch_netem, docs/operations.md), the sidecar exits and the link is not shaped;
# docker compose logs netem-target netem-client shows what was set.
NET_DOWN_RATE=100mbit NET_UP_RATE=100mbit NET_DELAY=0 NET_JITTER=0 NET_LOSS=0 \
    docker compose --profile shaped up -d --build --force-recreate netem-target netem-client

docker compose run --rm --build cli run -target target-1 -duration 5s -warmup 1s -pings 10 -wait
