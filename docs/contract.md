# Client <-> Target contract and Client API

Short overview in the [README](../README.md#architecture).

## Client <-> Target contract (HTTP/1.1 over mTLS, TLS 1.3)

| Request | Response |
|---|---|
| `GET /ping` | 200, empty body |
| `GET /download?duration=6s` | random payload streamed for the duration; trailer `X-Sent-Bytes` = bytes written; the Client measures from its first received byte (as the Target does for upload). 400 bad duration (over the Target max, default 30s), 429 another transfer is running |
| `POST /upload?warmup=1s` (chunked body) | `{"bytes","elapsed_ns","warmup_bytes","warmup_ns"}` measured by the Target from its first received byte. 400 when the body runs over the Target max + 10s, 429 another transfer is running |

The receiver measures (Client for download, Target for upload). The first `warmup` of the transfer is not counted.
One run executes latency, download, upload in this order (or the requested subset).

### One transfer at a time

The Target runs one download or upload at a time; another one that arrives meanwhile gets 429 at once, so two
measurements never share the link. The Client does not retry: the subtest fails with stage `lease` ("target busy")
and the run ends `partial` or `failed`. Pings are not limited. The protection is per request, not per run: another
Client can still ping during our download or transfer between our download and upload. A lease that holds the Target
for a whole run is a next step.

Each subtest has a deadline on the Client: its plan (`pings x ping_interval`, at least 20ms per ping, or warm-up +
duration) plus a grace (`GRACE`, default 10s, at most 2m) for connection setup, the last write, the response, and on
a slow link the data still in the socket buffers (about 1-2 MB, so 10s holds down to ~3 Mbit/s, see
[evaluation.md](evaluation.md#findings)).

The Client also gives up on a transfer that stops moving data: the data timeout (`DATA_TIMEOUT`, 3s) ends a download
with nothing received for 3s, and an upload whose connection takes no more of the body for 3s (socket buffer full,
nothing acknowledged), e.g. a path that drops everything. Once the whole upload body is sent the timeout is off: the
Target still has to read what sits in the socket buffers before it answers, so the wait for the result is bounded by
the deadline only.

Latency pings are spaced: each ping starts `ping_interval` after the previous one (default 100ms), or right after
the previous answer when the round trip took longer; there is never more than one in flight. The interval used is
stored with the run (`ping_interval_ns`), because samples are comparable only with the same interval. A timed ping
that had to open a new connection (the keep-alive one was closed by the Target or dropped by a NAT on the path) includes
the TCP and TLS handshakes: it is kept in the samples and flagged (`new_conn_samples`), and min/avg/median/max/jitter
leave it out (unless every ping is one). It is not a failure.

## API user <-> Client API (mTLS, API user certificates of the API CA only)

| Request | Response |
|---|---|
| `POST /runs` `{"target","tests","duration","warmup","pings","ping_interval"}` | runs the test and answers when it is done: 201 run with subtests; 400 invalid, unknown target or planned longer than 10 minutes, 409 another run in progress, 503 database down |
| `GET /runs/{id}`, `GET /runs?limit=` | run with subtests (speeds from the reporting views) |
| `GET /targets` | allowlist from `config/targets.json` |
| `GET /analytics?since=24h&target=&bucket=1h&top=3` | see Analytics; `since` at most 2160h (90 days), each API read at most 10s |

`ping_interval`: missing = 100ms, `"0s"` = back-to-back.
The API checks sanity bounds (warm-up + duration and `ping_interval` at most 1h, at most 100000 pings, the whole run
planned at most 10 minutes). The Target refuses a download longer than `MAX_DURATION` (400, stage `request`). An upload carries no
duration: the Target cuts its body (400) `MAX_DURATION` + 10s after it starts.

## Run lifecycle and failures

* `POST /runs` inserts the run (`queued`) and marks it `running` before any traffic, then measures inside the request.
  One run at a time per Client: a second `POST /runs` meanwhile gets 409.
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
| client | `LISTEN_ADDR`, `TLS_CA/CERT/KEY` (measurement), `API_TLS_CA/CERT/KEY` (API), `TARGETS_FILE`, `DB_HOST/PORT/NAME/USER`, `DB_PASSWORD_FILE`, `RANDOM_BUFFER_SIZE` (1 MiB, random data repeated during transfers), `START_TIMEOUT` (30s), `GRACE` (10s per subtest), `DATA_TIMEOUT` (3s, a transfer that moves no data this long fails) |
| target | `LISTEN_ADDR`, `TLS_CA/CERT/KEY`, `RANDOM_BUFFER_SIZE` (1 MiB, random data repeated during transfers), `SHUTDOWN_TIMEOUT` (5s), `MAX_DURATION` (30s, warm-up + duration of one transfer) |
| cli | `CLIENT_API` (required, no default; compose sets `https://client-1:8443`), `TLS_CA/CERT/KEY` (API CA, API user cert), `TIMEOUT` (10s per request; `run` waits up to 12 minutes) |

The client name stored in the DB is the CN of its measurement certificate.
