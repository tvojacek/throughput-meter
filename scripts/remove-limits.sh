#!/bin/sh
# Turn the simulated link off: stopping a netem sidecar removes its tc qdisc.
# Run from the repository root. See docs/operations.md "Simulating a network".
set -eu

docker compose --profile shaped stop netem-target netem-client
docker compose --profile shaped rm -f netem-target netem-client
