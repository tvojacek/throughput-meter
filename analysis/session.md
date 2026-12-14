# Target sessions: one run holds the Target

Implemented on branch `extensions` only. The core (branch `main`) keeps the per-transfer lease: a second
download/upload gets 429, pings are not leased. The section "Latency: spaced pings" applies to both branches.

Code (branch `extensions`): `internal/measurement/session.go` (Target side), `client_session.go` and `run.go` (Client side).

## Requirements

1. Latency must be protected: no other run may ping or transfer while ours measures latency.
2. A run holds the lease for its whole time (latency, download, upload), not per request.
3. The lease is released only when no data of the run can still be in flight.

The earlier design (`lease.go`, removed) leased each download/upload on its own, did not lease pings, and had a TTL
(35s) shorter than the server write timeout (40s): a stuck handler could still be sending when the next transfer
started, and another Client could take the Target between two subtests.

## Protocol

```
POST   /session  {tests, pings, ping_interval, warmup, duration, grace}
                 -> 201 {token, grace, max_latency, idle_timeout, max_until}
                 -> 400 plan outside the limits, 429 + Retry-After busy or draining
GET    /ping, GET /download, POST /upload   with X-Session: token
                 -> 423 no session / not the holder, 410 ended, 409 outside the plan, 429 pings too fast
DELETE /session  -> 204 (idempotent)
```

* The token (128 random bits) is bound to the CN of the client certificate that opened it.
* One request of a session at a time.
* The plan is enforced: at most `pings + 1` pings (the first is untimed), one download, one upload, download
  duration not above the plan, upload cut at first byte + warm-up + duration + grace.

## Limits: one unit (time), one enforcer (the Target)

Transfers were limited by time on the Target, pings only by count in the Client API. Once pings hold the lease they
cost lease time like transfers, so every limit is in time and enforced by the Target (flags, env defaults):

| Limit | Default | Why |
|---|---|---|
| warm-up + duration | 30s (`-max-duration`, at most 1h) | one transfer |
| grace | 3s, client may ask up to 10s | setup, last 1 MB write, response; the Target clamps and returns the value |
| max latency | 20s, max 1000 pings | `pings x ping_interval` must fit; the phase from the first ping may run the grace longer, because pings take max(interval, RTT) |
| min ping interval | 10ms; 0 allows back-to-back | stops a ping flood by a client with a valid certificate; lab targets may allow 0 |
| ping interval <= max latency | | while pings are due, idle = idle timeout + ping interval, so a long interval does not end the session |
| max lifetime | 5s + max latency + grace + per transfer (warm-up + duration + grace) | hard bound, also for a live but stuck client (DB stall between subtests) |
| idle timeout | 10s, only while no request is in progress | frees the Target from a crashed client quickly |
| drain | 2s | wait after an abnormal end |

Why the grace sits on the Target: it limits how long one run keeps everyone else out. Only the owner of the resource
can enforce that; a timer in the Client does nothing when the Client crashed, hangs or is buggy. The Client keeps its
own, shorter deadlines for a different reason: a hanging subtest would block its single worker and queue.
Order: client deadline < Target limit, so a live client aborts first and cleanly.

No heartbeat: the plan is the promise, the max lifetime its bound.

A new request of the session holder while another is in progress means the client gave up the old one (it runs one
at a time) before the Target noticed. The Target resets the old connection, marks the session dirty (DELETE then
drains) and admits the new request, instead of refusing it with 409. It does not drain between the two: a drain
would eat the next subtest's own deadline, and the reset stops the old sender at once.

## Release only when nothing is in flight

The Target cannot see delivery: a handler returning means the bytes reached its send buffer, not the client.

* **Normal end**: the Client sends DELETE only after `Run` received everything (download to EOF incl. trailer, upload
  result; on upload the Target read the body to EOF). The receiver has confirmed, so the lease is freed at once.
* **Abnormal end** (a request failed = dirty session, DELETE during a request, idle timeout, max lifetime): reset
  every connection of the session (`SetLinger(0)` + `Close` = RST, which discards the send buffer, unlike FIN), then
  keep the lease for the drain period so packets on the wire die out and a still-sending client receives RSTs.
  Connections are found through `http.Server.ConnContext`. The DELETE's own connection is kept to deliver the 204.
* **Client side**: a normal close (FIN) flushes the send buffer, so an aborted upload would keep sending after the
  subtest failed. The Client's dialer sets linger 0: an aborted connection is reset instead.

| End | Gap between transfer stop and release |
|---|---|
| clean DELETE | none |
| dirty DELETE (or `?aborted=1`: a subtest failed on the client), idle timeout, max lifetime | drain (after RST) |
| Target restart | sessions are lost with their connections; clients get 423/410, no overlap |

## Latency: spaced pings

Pings used to go back-to-back (rate 1/RTT): 10 pings on a LAN covered ~3ms, so median and jitter described one
burst, samples were correlated, and with many pings it was a flood. Now ping `i` starts `ping_interval` after ping
`i-1` (default 100ms), or right after its answer when the round trip took longer; one in flight at most.
Duration is predictable: `pings x max(interval, RTT)`.

`ping_interval` must not mean two things: in the API `""` = default, `"0s"` = back-to-back (string fields, also in the
CLI); `RunConfig.PingInterval` takes 0 literally, the API resolves "unset" before. The value used is stored in
`test_runs.ping_interval_ns` (in migration 001; volumes created before need `docker compose down -v`).

## Trade-offs and left out

* Clients sharing a Target now wait whole runs for each other (intended). Waiting is polling with `Retry-After`
  (up to 2 min), not a fair queue: a FIFO or a per-CN cooldown is a next step, as is a connection limit per CN.
* The Target keeps state (the current session, in memory). A restart loses it safely.
* Two extra round trips per run (open, close), outside the measured time.
* Max transfer duration is a Target setting (`-max-duration`); the Client API checks only sanity bounds (1h) and the
  Target decides. A refused plan fails the whole run, as the Client does not know the Target's limits in advance
  (a `GET /limits` on the Target would allow a clearer error at `POST /runs`). Long runs need a longer `lease_wait`
  on the other runs.
