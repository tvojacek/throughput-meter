# Speed Test PoC

Two Go services measure throughput and latency between them: the **Client** runs tests against a **Target**
and stores every run in PostgreSQL; a **CLI** controls the Client. Client and target talk over mutual TLS.
Optional Grafana shows the stored results, and allows easy extension of analytics without changing code.

**Extensions.** This branch is the core that covers the brief: one run at a time inside `POST /runs`, one transfer
at a time on the Target. Three extensions are in the branch `extensions` (and its pull request), each a self-contained
commit on top of this one: a session lease that holds the Target for a whole run, a run queue with a background
writer, and a second Target.

## How to run

Prerequisites: Docker with Compose v2, `make` optional. Go 1.27 only for local development and tests.

```sh
docker compose run --rm --build certs   # once: mTLS certificates (kept if they exist)
docker compose up --build -d --wait     # db, migrations, target-1, client-1, grafana
```

`make up` does both. Then control it with the CLI (a one-shot container with an API user certificate):

```sh
docker compose run --rm --build cli targets                                      # allowlist of targets (it is not guaranteed that they are accessible and running)
docker compose run --rm cli run -target target-1 -duration 5s -warmup 1s         # run a test, wait, print the result
docker compose run --rm cli run -target target-1 -tests upload                   # only some tests: latency,download,upload
docker compose run --rm cli list -limit 10                                       # latest runs
docker compose run --rm cli get 1                                                # get measurement of finished test set with id 1
docker compose run --rm cli stats -since 24h -bucket 1h                          # analytics
```

`run` needs `-target`; `cli targets` lists the names.

Ready-made runs, a few plain commands each (read them as examples):

```sh
scripts/run-unlimited.sh    # no simulated link: on one machine measures CPU, kernel and TLS
scripts/run-100mbit.sh      # simulated 100/100 Mbit/s link
scripts/run-40ms.sh         # latency only, simulated 40 ms round trip with 5 ms jitter
scripts/remove-limits.sh    # turn the simulated link off
```

Grafana: <http://127.0.0.1:3000>, dashboards open without a login (anonymous read-only, for an easy review).
To require a login, set `GF_AUTH_ANONYMOUS_ENABLED: "false"` in `compose.yaml`: then log in as `viewer`, password from
`docker compose exec grafana cat /run/viewer/password`.

Stop with `docker compose down`; `docker compose down -v` also deletes the database, passwords and certificates.

## Architecture

```
cli --mTLS--> client (API, one run at a time) --mTLS--> target
                  |
                  +--> PostgreSQL <-- grafana (read-only views)
```

| Component | Code | Role |
|---|---|---|
| Target | `cmd/target` | serves ping, download and upload; one run at a time holds it through a session (others 429); no DB |
| Client | `cmd/client`, `internal/clientsvc`, `internal/store` | API that runs one test at a time inside the request and stores it; the only DB writer |
| CLI | `cmd/cli` | API user, prints API JSON |
| Library | `internal/measurement` | download/upload/latency, warm-up meter, measurement HTTP client, Target handlers and sessions |
| Library | `internal/mtls` | shared mTLS setup (TLS 1.3, only our CA, client certificate required) for measurement and the Client API |
| Inventory | `internal/inventory` | loads `config/targets.json`, `clients.json`, `api-users.json` |
| Certificates | `cmd/gencerts`, `internal/pki` | CAs and mTLS certificates for the inventory |

### Client <-> Target contract (HTTP/1.1 over mTLS, TLS 1.3)

| Request | Response |
|---|---|
| `POST /session` `{"tests","pings","ping_interval","warmup","duration","grace"}` | 201 `{"token",...}`; 400 plan outside the Target limits; 429 + `Retry-After` while another run holds the Target |
| `GET /ping` | 200, empty body |
| `GET /download?duration=6s` | random payload streamed for the duration; trailer `X-Sent-Bytes` |
| `POST /upload?warmup=1s` (chunked body) | `{"bytes","elapsed_ns","warmup_bytes","warmup_ns"}` measured by the Target |
| `DELETE /session` | 204 |

The receiver measures (Client for download, Target for upload); the first `warmup` of a transfer is not counted.
One run executes latency, download, upload in this order (or the requested subset) inside one session, so no other
client's traffic gets in between. The Client API (`POST /runs`, `GET /runs`, `GET /analytics`, `GET /targets`),
session limits, the run lifecycle and configuration are in [docs/contract.md](docs/contract.md).

### Auth: mutual TLS

The code exists to flood the network, so a forgotten deployment must not be usable by anyone else.
mTLS authenticates both sides with a standard mechanism, needs no secret in requests or the DB, and short-lived
certificates (7 days, CA key never stored) make leftover deployments expire on their own. Two CAs keep two trust domains apart:
**measurement** (Client <-> Target) and **API** (CLI <-> Client API), so an API user certificate cannot generate traffic
and a Target certificate cannot call the API. A shared token would be simpler but leaks easily and does not authenticate the Target.
Details: [docs/gencerts.md](docs/gencerts.md), reasoning in [analysis.md](analysis.md).

## Database

Created automatically on startup (`migrate` runs `db/init.sql`). Schema `measurement` is written only by the Client,
schema `reporting` holds read-only views for analytics and Grafana.

| Table | One row per | Holds |
|---|---|---|
| `measurement.test_runs` | test run | client, target, requested tests and config, status, queued/started/finished time |
| `measurement.throughput_results` | run and direction | status, time window, received bytes/ns, sent bytes, warm-up, connection metadata, error |
| `measurement.latency_results` | run | status, time window, RTT samples, min/avg/median/max/jitter, error |

```mermaid
erDiagram
    test_runs ||--o{ throughput_results : "download, upload"
    test_runs ||--o| latency_results : "latency"
```

One row per subtest keeps each direction's own status, time window and error, so failed and partial runs are explicit.
Run status is derived from its subtests: all succeeded = `succeeded`, some = `partial`, none = `failed`;
a run cut short by a Client shutdown or crash is `interrupted`. Sizes are stored as bytes and durations as nanoseconds;
Mbit/s and ms are computed in the views. Indexes cover per-target time windows and the startup sweep;
about 1 to 1.5 KB per run, so growth is not a concern for the PoC.
Columns, views, DB logins, indexes, migrations and the SQL self-test: [docs/database.md](docs/database.md).

## Analytics

`cli stats` (or `GET /analytics?since=24h&target=&bucket=1h&top=3`) for a time window and optionally one target:

* throughput per target and direction: count, failure rate, avg / median / p95 / min / max Mbit/s
* latency per target: avg / median / p95 of the run medians, average jitter
* runs per target by status and failure rate
* trend per time bucket, best and worst runs

Grafana has three provisioned dashboards (Overview, Performance, Reliability) over the same views.
Example output and dashboard contents: [docs/analytics.md](docs/analytics.md).

## Tests

```sh
make test              # unit tests with -race (incl. in-process end-to-end over mTLS)
make test-db           # store, sweep, finish_run, analytics on a throwaway PostgreSQL 18
make test-e2e          # compose stack + one run through the CLI
```

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs `make check`, `make test-db` and
`make test-e2e` on every push to `main` and on every pull request.

## Assumptions

* Expected use is a local review: on localhost or docker the numbers measure CPU, kernel and TLS, not a physical network.
  The compose profile `shaped` simulates a real link with `tc` ([docs/operations.md](docs/operations.md#simulating-a-network)).
* One Client process per client name (mTLS identity); the startup sweep would otherwise interrupt the other's runs.
* Clients on different hosts have clocks synced by NTP (wall times are used for correlation only; speeds use monotonic time).
* One test at a time per Client and per Target makes results repeatable; parallel tests are out of scope.
* Targets and clients are static configuration, changed by editing JSON and regenerating certificates.

## Simplified or left out

* Not lab-grade: one HTTP/1.1 stream for a fixed duration, receiver-side counting, optional fixed warm-up
  (no adaptive warm-up, no per-interval samples). Payload is random and compression is off.
* One run at a time per Client, inside `POST /runs` (no queue, no background worker): the CLI waits for the result,
  a second run meanwhile gets 409, and a Client restart marks an unfinished run `interrupted`.
* One measurement at a time per Target; Clients sharing a Target wait (429, retry up to 2 min), no fair queue.
* An aborted transfer is stopped with a TCP reset, which is not guaranteed to arrive: the Client bounds the wait
  with its own deadline and data timeout ([docs/contract.md](docs/contract.md#sessions-one-run-holds-the-target)).
* Database connection without TLS on the private compose network.
* No service metrics (Prometheus) yet.
* No certificate renewal or revocation: short validity and `make certs-regen` instead.

## Next steps

1. Service metrics (Prometheus) and a Grafana dashboard for them; alerting on failure rate.
2. Multiple parallel streams (needed to saturate high-latency links) and per-interval samples for stability.
3. Adaptive warm-up (wait until throughput is stable) and loaded latency (ping during transfer).
4. `Idempotency-Key` on `POST /runs`; error codes next to error texts.
5. TLS to PostgreSQL (or client certificate auth with our CA); a DB login per Client (today all Clients share `throughput_client`).
6. Retention and partitioning once per-interval samples are stored.
7. Fair turn-taking between Clients sharing a Target (FIFO of waiting sessions or a cooldown per client), and a limit on connections per client certificate; a queue and a background worker on the Client so `POST /runs` returns at once.
8. Chaos tests (e.g. [Pumba](https://github.com/alexei-led/pumba): netem on running containers, killing and pausing them on a schedule) instead of the static `shaped` sidecars.

## More documentation

* [docs/contract.md](docs/contract.md): Client <-> Target contract, sessions, Client API, run lifecycle, configuration
* [docs/database.md](docs/database.md): schema, views, logins, indexes and growth, migrations, self-test
* [docs/analytics.md](docs/analytics.md): analytics output and Grafana dashboards
* [docs/gencerts.md](docs/gencerts.md): certificates, TLS settings, adding targets and clients
* [docs/operations.md](docs/operations.md): passwords, network simulation, stop and reset
* [docs/evaluation.md](docs/evaluation.md): measured accuracy, repeatability, CPU and memory use
* [analysis.md](analysis.md): assumptions and design, written before the code
* [analysis/](analysis/): design proposals and decisions
