#!/bin/sh
# Network shaping sidecar (compose profile "shaped", see docs/operations.md "Simulating a network").
# Shares the network namespace of target or client and shapes the egress of the interface
# that leads to PEER (or DEV):
#   DELAY/JITTER/LOSS set: one netem qdisc "delay DELAY JITTER loss LOSS rate RATE".
#     netem's own rate keeps packets in order: each packet is scheduled after the previous
#     one, so JITTER varies the delay without reordering (reordering makes TCP retransmit
#     and collapse). RATE 0 = 100gbit, i.e. only the ordering, no real limit.
#   only RATE set: tbf (token bucket, exact, no added delay).
# DELAY/JITTER/LOSS are meant for target egress only, so the RTT grows by DELAY once.
# Values are tc syntax: DELAY=20ms JITTER=5ms LOSS=0.5% RATE=100mbit; 0 or empty = off.
# Stopping the container removes the qdisc again.
set -eu

dev=${DEV:-}
if [ -z "$dev" ]; then
    ip=$(getent hosts "${PEER:?set PEER or DEV}" | awk '{print $1; exit}')
    [ -n "$ip" ] || { echo "netem: cannot resolve $PEER" >&2; exit 1; }
    dev=$(ip -o route get "$ip" | sed -n 's/.* dev \([^ ]*\).*/\1/p')
fi

off() { [ -z "${1:-}" ] || [ "$1" = 0 ]; }
clear() { tc qdisc del dev "$dev" root 2>/dev/null || true; }
clear

netem=""
off "${DELAY:-}" || netem="delay $DELAY ${JITTER:-}"
off "${LOSS:-}" || netem="$netem loss $LOSS"
if [ -n "$netem" ]; then
    rate=${RATE:-0}
    off "$rate" && rate=100gbit
    # limit in packets: large enough for rate x delay (BDP) plus queueing
    # shellcheck disable=SC2086  # word splitting of the netem options is intended
    tc qdisc add dev "$dev" root handle 1: netem $netem rate "$rate" limit 100000
elif ! off "${RATE:-}"; then
    tc qdisc add dev "$dev" root handle 10: tbf rate "$RATE" burst "${BURST:-128kb}" latency 200ms
fi
echo "netem: $dev egress: delay=${DELAY:-0} jitter=${JITTER:-0} loss=${LOSS:-0} rate=${RATE:-0}"
if [ -z "$netem" ] && off "${RATE:-}"; then
    echo "netem: no shaping on $dev"
fi
tc qdisc show dev "$dev"

trap 'clear; echo "netem: $dev shaping removed"; exit 0' TERM INT
tail -f /dev/null &
wait $!
