# Client <-> Target contract and Client API

Short overview in the [README](../README.md#architecture).

## Client <-> Target contract (HTTP/1.1 over mTLS, TLS 1.3)

| Request | Response |
|---|---|
| `POST /session` `{"tests","pings","ping_interval","warmup","duration","grace"}` | 201 `{"token","grace","max_latency","idle_timeout","max_until"}`; 400 plan outside the Target limits; 429 + `Retry-After` while another session holds or drains the Target |
| `GET /ping` | 200, empty body |
| `GET /download?duration=6s` | random payload streamed for the duration; trailer `X-Sent-Bytes` = bytes written; the Client measures from its first received byte (as the Target does for upload). 400 bad duration (over the Target max, default 30s), 409 longer than the plan |
| `POST /upload?warmup=1s` (chunked body) | `{"bytes","elapsed_ns","warmup_bytes","warmup_ns"}` measured by the Target from its first received byte. 400 when the body runs over warmup + duration + grace |
| `DELETE /session` (`?aborted=1` after a subtest failed on the client) | 204 (also when the session already ended) |

`/ping`, `/download` and `/upload` need the header `X-Session: <token>`; without it, or with another client's token, they answer 423, after the session ended 410, outside the plan 409, a ping sooner than the Target's minimum interval 429.

The receiver measures (Client for download, Target for upload). The first `warmup` of the transfer is not counted.
One run executes latency, download, upload in this order (or the requested subset).

### Sessions: one run holds the Target

A run opens a session before its first subtest and closes it after the last, so nobody else can ping or transfer
in between: latency is protected like the transfers, and no other client gets between download and upload.
The Target checks the plan when the session opens and enforces it while it runs (pings, one download, one upload,
durations). All limits are the Target's own and are counted in time:

| Limit | Default (flag) | Meaning |
|---|---|---|
| warm-up + duration | 30s (`-max-duration`, at most 1h) | one transfer; the server read/write timeouts follow it |
| grace | 3s (`-grace`), up to 30s (`-max-grace`, at most the max duration) | extra time per transfer for connection setup, the last write, draining the socket buffers on a slow link, and the response; a client may ask for more (`grace` in the plan) within the range, the Target answers with the value it applies. The Client asks for 10s by default |
| latency phase | 20s (`-max-latency`, at most 1h), max 1000 pings (`-max-pings`, at most 1000000) | `pings x ping_interval` must fit; the phase itself may run the grace longer (RTT, server time, jitter), pings after that are refused |
| ping interval | min 10ms (`-min-ping-interval`), at most the latency phase | `0` allows back-to-back pings (lab use); checked as a rate with one interval of credit, so a ping sent right after a slow one is not refused, but a pause never buys a burst |
| session lifetime | 5s + latency phase + grace + per transfer warm-up + duration + grace | hard limit, even for a client that is alive but stuck |
| idle | 10s (`-idle-timeout`) | ends the session of a crashed client; counted only while no request is in progress, and while pings are still due it is extended by the ping interval (an interval may be longer than the idle timeout) |

The client gives up first: its own deadline per subtest is shorter than the Target's (max latency, or warm-up +
duration for transfers, plus grace minus 1s). A client runs one request at a time, so when it starts the next subtest
before the Target noticed the abandoned one, the Target resets the old request's connection, marks the session dirty
and admits the new request (no 409). If no session can be opened within the lease wait (2 minutes, `lease_wait` per run) while the Target is busy, or the plan is
refused, every requested subtest fails with stage `lease` and the run ends `failed`. A Target that does not answer at all
fails them with the stage where opening the session stopped (`dns`, `connect`, `tls`, `request`).

A session is freed only when no data can be in flight:

* Normal end: the Client sends `DELETE /session` after it has received everything (download body and trailer, upload
  result); the Target frees the lease at once.
* After an aborted request (dirty session, or `DELETE ?aborted=1`: a subtest failed on the client, so a download the
  Target finished cleanly may still have data in its send buffer), idle timeout or max lifetime: the Target resets every connection of the
  session (TCP RST discards its send buffer) and keeps the lease for 2s (`-drain`) until packets on the wire die out.
  The Client also closes aborted connections with RST, so an aborted upload does not keep flushing its buffer.
* The reset is not guaranteed to arrive: a TCP RST is never retransmitted, and a receiver may drop it (packet loss,
  or an RST that does not match the expected sequence number while data is still in flight; seen on macOS loopback in
  up to a third of test runs). The Client then sees neither an error nor more data and would wait in `Read`. It does
  not rely on the reset: its per-transfer deadline (above) ends the transfer at the latest, and the data timeout
  (`DATA_TIMEOUT`, 3s without data moving) ends it sooner, in both directions:
  * Download: 3s with nothing received.
  * Upload: 3s in which the connection takes no more of the body (socket buffer full, nothing acknowledged). A lost
    reset alone mostly heals here: every further segment the Client sends hits the closed socket and the Target's
    kernel answers it with a new RST. The timeout covers what that does not: a path that drops everything, or a Target
    that stops reading without resetting. Once the whole body is sent the timeout is off: the Target still has to read
    what sits in the socket buffers (seconds on a slow link) before it answers, so the wait for the result is bounded
    by the per-transfer deadline only. Then the Client sends nothing more, but a lost answer is retransmitted (it is
    data, not a reset).
  The Target is not affected: its handler ends and the lease drains as usual, and a stuck Client sends nothing,
  so two transfers never overlap.

Latency pings are spaced: each ping starts `ping_interval` after the previous one (default 100ms), or right after
the previous answer when the round trip took longer; there is never more than one in flight. The interval used is
stored with the run (`ping_interval_ns`), because samples are comparable only with the same interval. A timed ping
that had to open a new connection (the keep-alive one was closed by the Target or dropped by a NAT on the path) includes
the TCP and TLS handshakes: it is kept in the samples and flagged (`new_conn_samples`), and min/avg/median/max/jitter
leave it out (unless every ping is one). It is not a failure.

## API user <-> Client API (mTLS, API user certificates of the API CA only)

| Request | Response |
|---|---|
| `POST /runs` `{"target","tests","duration","warmup","pings","ping_interval","lease_wait"}` | runs the test and answers when it is done: 201 run with subtests; 400 invalid, unknown target or planned longer than 10 minutes, 409 another run in progress, 503 database down |
| `GET /runs/{id}`, `GET /runs?limit=` | run with subtests (speeds from the reporting views) |
| `GET /targets` | allowlist from `config/targets.json` |
| `GET /analytics?since=24h&target=&bucket=1h&top=3` | see Analytics; `since` at most 2160h (90 days), each API read at most 10s |

`ping_interval`: missing = 100ms, `"0s"` = back-to-back (accepted only by a Target started with `-min-ping-interval 0`).
`lease_wait`: how long the run waits for a busy Target, missing = 2m (CLI `-lease-wait`); raise it when other runs on the
Target are long.
The API checks only sanity bounds (warm-up + duration, `ping_interval` and `lease_wait` at most 1h, at most 100000 pings,
the whole run planned at most 10 minutes). The Target's own limits are checked when the run opens its session: a plan
outside them fails the whole run with stage `lease` and the Target's reason (`session refused: 400 ...`).

## Run lifecycle and failures

* `POST /runs` inserts the run (`queued`) and marks it `running` before any traffic, then measures inside the request.
  One run at a time per Client: a second `POST /runs` meanwhile gets 409.
* The run opens a session on the Target (waits up to `lease_wait`, default 2 min, while it is busy) and closes it
  after the last subtest.
* After the measurement it writes each subtest (start, then result; `finish_run` derives the run status in the same
  transaction as the last result) and answers with the stored run. The database calls do not follow the request:
  a CLI that disconnects cancels the measurement, but what was measured is still written.
* A database error after the measurement answers 503 and marks the run `interrupted` (the measured values are in the log).
* Shutdown: the running measurement is cancelled (no new subtest), its results are written, and unfinished runs are
  marked `interrupted`. The same sweep runs at startup after a crash. Interrupted runs are never re-run.

## Configuration

Each binary takes flags whose defaults come from env variables (`-h` lists them); an invalid env value stops the start.
Compose sets only `CLIENT_API` for the cli; the other defaults match the compose layout (`/certs`, `/config`, `/run/client/password`).

| Binary | Env (flag) |
|---|---|
| client | `LISTEN_ADDR`, `TLS_CA/CERT/KEY` (measurement), `API_TLS_CA/CERT/KEY` (API), `TARGETS_FILE`, `DB_HOST/PORT/NAME/USER`, `DB_PASSWORD_FILE`, `RANDOM_BUFFER_SIZE` (1 MiB, random data repeated during transfers), `START_TIMEOUT` (30s), `GRACE` (10s asked from the Target, 0 = the Target's default; enough down to ~3 Mbit/s, see [evaluation.md](evaluation.md#findings)), `DATA_TIMEOUT` (3s, a transfer that moves no data this long fails) |
| target | `LISTEN_ADDR`, `TLS_CA/CERT/KEY`, `RANDOM_BUFFER_SIZE` (1 MiB, random data repeated during transfers), `SHUTDOWN_TIMEOUT` (5s); session limits: `MIN_PING_INTERVAL` (10ms), `MAX_PINGS` (1000), `MAX_LATENCY` (20s), `MAX_DURATION` (30s), `GRACE` (3s), `MAX_GRACE` (30s), `SESSION_IDLE_TIMEOUT` (10s), `SESSION_DRAIN` (2s) |
| cli | `CLIENT_API` (required, no default; compose sets `https://client-1:8443`), `TLS_CA/CERT/KEY` (API CA, API user cert), `TIMEOUT` (10s per request; `run` waits up to 12 minutes plus the lease wait) |

The client name stored in the DB is the CN of its measurement certificate.
