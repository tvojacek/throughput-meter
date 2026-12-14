# Measurement design

Proposal with alternatives, written before the code; decisions are marked [DECIDED], what was built [IMPLEMENTED].
Complexity: S = few lines, M = own function + tests, L = new concept / shape change.

One test run = `latency -> download -> upload`, sequential. The core (branch `main`) holds the Target per transfer
(a second download/upload gets 429); branch `extensions` holds it for the whole run (see [session.md](session.md)).
Everything measured on the Client side (Client is the one who persists results, Target stays dumb).

## 1. Throughput: when to stop transfer

| Option | How | Pros | Cons | Complexity |
|---|---|---|---|---|
| **A. Fixed duration** (recommended) | client reads/writes until `context.WithTimeout(5s)`, counts bytes | test length predictable, works on 1 Mbit and 10 Gbit link | target must stream "endless" data | S |
| B. Fixed size | `GET /download?bytes=100MB` | simplest to reason about, Content-Length known | too short on loopback (ms), too long on slow link | S |
| C. Adaptive (Ookla-like) | small probe, then pick size/duration | good on any link | logic + more tests, overkill for PoC | L |

* Duration as query param, target caps it (e.g. max 30s) -> hard to misuse.
* Result: `bps = bytes * 8 / elapsed`, elapsed from monotonic `time.Now()`/`time.Since()`.

## 2. Warm-up (TCP slow start, TLS handshake)

| Option | How | Complexity |
|---|---|---|
| **A. Ignore, note it** (MVP) | handshake excluded by doing latency first on same keep-alive connection | S |
| B. Skip first N ms | count bytes only after e.g. 500ms | S (but needs test with time) |
| C. Per-interval samples | count bytes per 100ms bucket, report median/max of buckets | M, gives stability info, more data to store |

* Recommendation: A today, B is one `if`, C only if time remains (would add `samples` table or JSON column -> schema change).

### [DECIDED] Optional warm-up (option B as a parameter)
* `RunConfig.Warmup time.Duration`, default `0` = current behaviour (nothing changes for existing tests).
* Validation: `Warmup >= 0` and `Warmup + Duration <= MaxDuration` (total transfer time stays capped -> still hard to misuse).
* Shared helper `meter` (used by download reader and by target upload handler), on every Read/Write:
  * check time; at first crossing of `start + Warmup` remember `markTime`, `markBytes`
  * result = `(bytes - markBytes) / (end - markTime)`
* Why: slow start and handshake distort short tests; a fixed skip is one `if` in one helper, used on both sides,
  so the rule is identical for download and upload. Warmup 0 keeps the old numbers comparable.
* Why not adaptive (wait until throughput is stable): needs sampling + stability criterion + more tests (M-L) -> next steps.

## 3. Number of streams

| Option | How | Complexity |
|---|---|---|
| **A. Single stream** (MVP) | one HTTP request | S |
| B. N parallel streams | N goroutines, sum bytes (atomic counter), same deadline | M |

* Real links (high latency, AWS) often need N>1 to saturate; loopback does not.
* Keep `streams int` in function signature / config now, implement 1 -> extension without API change.

## 4. Upload: who counts bytes

| Option | How | Complexity |
|---|---|---|
| **A. Client counts written bytes** (MVP) | body = reader over random buffer with counter, stops at deadline | S |
| B. Target counts received bytes, returns them | response `{ "bytes": N }`, client compares | S-M, protects against buffered-but-not-sent bytes |

* A overestimates slightly (bytes in socket buffers at deadline); for duration >= 5s negligible. B is cheap cross-check -> nice to have.
* Upload with deadline: request body reader returns `io.EOF` at deadline (clean end), not context cancel (would look like error).

### [DECIDED] Receiver measures (both directions)
* **Download:** Client requests `duration = Warmup + Duration`, target unchanged, Client (receiver) counts received bytes via `meter`.
* **Upload:** measured on the **target** (receiver), not on the Client (sender).
  * Why: sender's `Write` returns as soon as data is in the kernel socket buffer, not when it arrived.
    On a short test the buffered tail (can be MBs) is counted as transferred -> upload looks faster than it is.
    This replaces the "negligible" note above: on fast links / short tests it is not negligible.
  * Client sends `POST /upload?warmup=1s` and streams for `Warmup + Duration`.
  * Target starts the clock at the **first received body byte** (excludes TLS handshake and headers),
    discards bytes until `start + warmup`, then counts.
  * On EOF target responds JSON `{"bytes": N, "elapsed_ns": T}` measured from `markTime` to the last byte.
  * Client stores these values; its own written-bytes count is only logged as a sanity check.
  * Body ends before warm-up is over -> `bytes = 0` -> Client treats as error / partial.
  * Why symmetric: the receiver is always the one who knows what really arrived; same `meter` code, same rule.
  * Cost: ~+30 min (JSON response + query param + one test), contract change only on `/upload`.

## 4b. [DECIDED] Running tests separately
* `Download`, `Upload`, `Latency` are already separate functions -> nothing changes in `measurement`.
* One run = one DB row (on branch `extensions` also one Target lease). Run request gets optional `Tests []string`
  (`latency`, `download`, `upload`; empty = all).
* Metrics stay nullable: not requested = NULL, same as failed phase -> no schema change.
  [IMPLEMENTED] a test not requested has no subtest row; `finish_run` counts only the requested tests (`test_runs.tests`),
  so the run is `partial` only if a requested subtest failed.
* Why: useful for debugging (e.g. only upload), cheap because measurement is already split;
  one run / one row keeps analytics queries simple.
* Why not one run per test type: more rows and leases per measurement, analytics would need to join them back.
* Cost: S (~1 h, mostly validation + runner loop + tests).

## 5. Latency

| Option | How | Complexity |
|---|---|---|
| **A. HTTP RTT** (MVP) | N x `GET /ping` on keep-alive connection, median | S |
| B. TCP connect time | `net.Dial` timing or `httptrace` ConnectDone | S-M, includes handshake noise |
| C. Loaded latency (bufferbloat) | ping during download | M-L, needs concurrency |
| D. ICMP | raw sockets / privileges | L, out of scope |

* Store median; min/max/jitter optional (more columns, no other change).

## 6. Data source (from readme)
* 1MB pseudo-random buffer generated once at target start, repeated (`math/rand` seeded, not crypto - speed).
  [IMPLEMENTED] `crypto/rand`: the buffer is generated once at start, so its speed does not matter.
  Size `RANDOM_BUFFER_SIZE`, default 1 MiB (far above gzip's 32 kB window).
* Client upload uses its own buffer the same way.
* HTTP client `DisableCompression: true`, TLS 1.3 has no compression.
* [IMPLEMENTED] `data_test.go` checks that the repeated buffer does not compress with gzip.

## 7. Failures and partial results

| Situation | Result |
|---|---|
| target busy | [IMPLEMENTED] core: Target answers 429 to a second download/upload, that subtest is `failed` with stage `lease`, no retry. Branch `extensions`: the Client retries the session for up to 2 min, then every subtest is `failed` with stage `lease` (see [session.md](session.md)) |
| latency ok, download fails | `partial`; the failed subtest has no speed |
| connection drop mid-transfer | [DECIDED] bytes received so far are kept on the `failed` row (no speed); error names the stage, e.g. `download: measure (3.88 GB received): unexpected EOF` |
| client restart / shutdown | run and running subtests `interrupted` by the sweep (startup and graceful shutdown) |

* Measurement functions return `(result, Meta, error)` per subtest; errors are `*StageError` (kind + stage); runner decides status -> measurement code has no DB knowledge.

## 8. Function shape
First proposal: `Latency(ctx, client, baseURL, n) (time.Duration, error)`, `Download/Upload(ctx, client, baseURL, d, streams) (Throughput, error)`.
[IMPLEMENTED] (`internal/measurement`):
```
Latency(ctx, client, baseURL string, n int) (LatencyStats, Meta, error)     // min/avg/median/max/jitter + samples
Download(ctx, client, cfg RunConfig) (Throughput, Meta, error)
Upload(ctx, client, cfg RunConfig, payload []byte) (Throughput, Meta, error)
Run(ctx, client, cfg RunConfig, payload []byte, tests []Kind) (Result, error)  // extensions: + events chan<- Event
type Throughput struct { Bytes, WarmupBytes, SentBytes int64; Elapsed, WarmupElapsed time.Duration; HasSentBytes bool }
```
Meta = start/finish wall time, peer/local IP, target cert SHA-256 (filled also on failure).
* [DECIDED] `RunConfig` gets `Warmup time.Duration` (default 0).
* [DECIDED] `Upload` returns values reported by the target (`{bytes, elapsed_ns}`), not client-side written bytes.
* [IMPLEMENTED] runner-level request `RunRequest{target, tests, duration, warmup, pings, ping_interval}` in `internal/clientsvc` (body of `POST /runs`), not in `measurement`.
* `client *http.Client` injected -> tests use `httptest.NewServer` / `NewTLSServer`, prod uses mTLS client, no change.

## 9. Recommended MVP (today)
[UPDATED] 1A + 2B as optional `Warmup` (default 0) + 3A (param kept) + **4B receiver measures upload** + 5A + 6 + 7
+ optional `Tests []string` (4b).
* Changed from first draft: 4A -> 4B because sender-side counting is biased by socket buffers;
  warm-up became a parameter because with a shared `meter` it costs almost nothing.
Estimated: a few hours incl. tests (+~30 min upload on target, +~1 h separate tests).
Extensions in order of value/cost: 3B (streams), 2C (interval samples), adaptive warm-up, 5C (loaded latency).

## 10. Expected accuracy (for README)
* loopback/docker: measures CPU + kernel + TLS, numbers high and unstable; measured values in [docs/evaluation.md](../docs/evaluation.md)
* TLS penalty: `BenchmarkDownloadHTTP` vs `BenchmarkDownloadHTTPS`; not documented as a number
* not lab-grade, one stream; warm-up is excluded when requested (`-warmup`)
* realistic links: compose profile `shaped` (tc netem/tbf), see README "Simulating a network"
