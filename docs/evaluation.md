# Evaluation

How accurate the numbers are, how repeatable they are, and what the services cost in CPU and memory.
Measured on 2026-12-14 at commit `8362af6`. All numbers are from real runs; the commands to repeat them
are at the end.

**Summary**

* With a shaped link the meter reports **95–96 % of the set rate** from 5 Mbit/s to 1 Gbit/s. That is the
  expected goodput: TCP/IP and Ethernet headers take about 4.4 % (see [Accuracy](#throughput-accuracy)).
* Repeated runs on a shaped link differ by **less than 0.5 %** (one outlier in 15 runs, −5 %).
* Latency adds **0.5–1 ms** to the set delay on an unshaped link and **2.5–3.5 ms** with netem, mostly
  from the VM's timers (Docker runs in a VM on macOS), not from the meter.
* On loopback (no shaping) a single TLS stream reaches **~20 Gbit/s down, 11–15 Gbit/s up**, with one
  CPU core busy on each side: it measures CPU and TLS, not a network.
* Each Go service uses **8–17 MiB of RAM** and almost no CPU when idle or on a 100 Mbit/s link.
* One weakness found: with the Target's 3 s grace, transfers on links slower than ~10 Mbit/s failed.
  The Client now asks for 10 s by default, enough down to ~3 Mbit/s ([Findings](#findings)).

## Setup

| | |
|---|---|
| Host | Apple M2 Pro, 10 cores, 16 GB RAM |
| Docker | OrbStack, Linux VM with 10 CPUs and 8 GB, kernel 7.2.12 |
| Stack | `compose.yaml` as shipped (one Client, one Target, PostgreSQL), no Grafana |
| Shaping | compose profile `shaped`: `tbf` for rate, `netem` for delay ([operations.md](operations.md#simulating-a-network)) |
| Run | 1 s warm-up + 5 s measured, 10–20 pings, unless stated |
| Metric | `sustained_mbps` (bytes after warm-up / time after warm-up), measured by the receiver |
| Resources | `docker stats`, one sample every ~2 s; median of the samples during the transfer |

## Throughput accuracy

Rate set with `NET_DOWN_RATE` / `NET_UP_RATE`, 3 runs each, no delay, no loss.

| Set (down / up) | Download measured | % of set | Upload measured | % of set |
|---|---|---|---|---|
| 10 / 5 Mbit/s ¹ | 9.58–9.60 | 95.9 % | 4.82–4.83 | 96.4 % |
| 50 / 20 Mbit/s | 47.74–47.83 | 95.6 % | 19.12–19.15 | 95.7 % |
| 100 / 100 Mbit/s | 95.26 | 95.3 % | 95.03 | 95.0 % |
| 200 / 100 Mbit/s | 177.9–188.0 ² | 94.0 % (median) | 95.27–95.45 | 95.4 % |
| 1000 / 500 Mbit/s ³ | 954.7–954.9 | 95.5 % | 476.9–477.1 | 95.4 % |

¹ with 10 s grace, today's Client default, see [Findings](#findings). ² one run of three at 177.9, the other two 187.9 and 188.0.
³ with `NET_BURST=1mb`. With the default 128 kb burst the same setting gave only 345–357 / 337–339 Mbit/s:
`tbf` cannot refill a small bucket often enough on the VM's timers. That is a limit of the shaper, not of the meter.

**Why 95–96 % and not 100 %.** `tbf` counts whole Ethernet frames, while the meter counts the payload the
application gets. One full frame carries 1448 bytes of TCP payload: 1500 bytes MTU, minus 20 IP, 20 TCP and
12 bytes of TCP timestamps. On the wire it takes 1514 bytes with the 14-byte Ethernet header, so the best
possible result is 1448 / 1514 = **95.6 %**. TLS records add another ~0.15 % (about 22 bytes per 16 KB).
The results match this within half a percent, so the meter itself loses nothing that can be measured.

## Latency accuracy

Delay set with `NET_DELAY` on the Target side (adds to every round trip once), 20 pings, 3 runs each.

| Set delay | Median | Min–max over 3 runs | Jitter |
|---|---|---|---|
| none | 0.53–0.95 ms | 0.07–19.9 ms | 0.2–1.2 ms |
| 10 ms | 12.5–12.7 ms | 10.7–14.3 ms | 0.8–1.0 ms |
| 50 ms | 53.3–53.9 ms | 51.0–56.8 ms | 2.0–2.1 ms |
| 20 ms with 100 / 20 Mbit/s | 22.4–25.2 ms | 21.1–25.9 ms | 0.7–2.1 ms |

The minimum is always just above the set delay, so the meter adds well under a millisecond. The 2.5–3.5 ms on top of
`NET_DELAY` in the median comes from `netem` releasing packets on the VM's host timers (also described in
operations.md). Single outliers up to 20 ms show up without shaping; the median and the jitter stay low.
None of the samples needed a new connection (`new_conn_samples` = 0 in all runs).

On the shaped 100 / 20 Mbit/s line with 20 ms the throughput stays at 95.2 / 19.1 Mbit/s: a 2 s warm-up
is enough for TCP slow start at this RTT.

## Loopback ceiling and repeatability

Without shaping the traffic stays inside the VM, so the result is how fast one TLS 1.3 stream can be
encrypted, copied and decrypted.

| Runs | Download | Upload | Latency median |
|---|---|---|---|
| 5 × 5 s | 19.3–20.1 Gbit/s | 10.6–15.4 Gbit/s | 0.78–0.95 ms |
| 1 × 20 s | 21.0 Gbit/s | 12.1 Gbit/s | – |

Download repeats within ±2 %. Upload varies more (one run of five at 10.6, the others 14.7–15.4): both
sides run at about one core, so anything else on the host shows in the result. These numbers say nothing about a
network. They are the upper bound of what one Client and one Target can measure on this machine.

## CPU and memory

Median of `docker stats` samples during a 20 s transfer, 100 % = one CPU core.

| Phase | Target CPU | Client CPU | Target RAM | Client RAM | PostgreSQL |
|---|---|---|---|---|---|
| idle | 0 % | 0 % | 8.8 MiB | 11.7 MiB | 0 %, 32 MiB |
| loopback download, 21 Gbit/s | 93 % | 83 % | 3–9 MiB | 8–9 MiB | < 1 %, 32–35 MiB |
| loopback upload, 12 Gbit/s | 60 % | 89 % | 9 MiB | 9–11 MiB | < 1 %, 35–39 MiB |
| 1000 pings, 10 ms apart | 4 % | 6 % | 8–9 MiB | 10 MiB | < 1 % |
| 100 Mbit/s download | 2 % | 5 % | 7–8 MiB | 9–10 MiB | < 1 % |
| 100 Mbit/s upload | 4 % | 2 % | 8 MiB | 10 MiB | < 1 % |

* **The CPU cost scales with the rate.** On loopback each side keeps about one core busy and
  that is the limit; a real 100 Mbit/s link costs a few percent of a core. A Target on a small cloud
  instance can therefore measure links of several Gbit/s per core.
* **The memory is flat.** Transfers stream through a fixed 1 MiB random buffer (`RANDOM_BUFFER_SIZE`) and
  socket buffers, with nothing kept per byte. The highest value seen was 17 MiB (Client, with
  a run in its queue).
* **The database is not on the hot path.** The Client writes a few rows per subtest, after the transfer.
* Image sizes: Target 9.9 MB, Client 16.8 MB, CLI 9.5 MB (static binaries on `scratch`).

## Findings

* **Slow links need a longer grace.** At 10 / 5 Mbit/s with the default grace (3 s), 4 of 6 transfers
  failed with `context deadline exceeded`. The sender keeps writing for the whole duration, and the
  data still in its socket buffers then needs seconds to drain through the slow link; the receiver
  waits only grace for it. With 10 s grace all transfers succeeded and the rate is exact.
  **Changed after this measurement:** the Client asks for 10 s by default (`GRACE`), and the Target
  allows up to 30 s (`MAX_GRACE`). About 1–2 MB is left in the buffers, so 10 s is enough down to
  about 3 Mbit/s. For slower links, raise `GRACE` on the Client. The real fix is a next step:
  derive grace from the rate measured during the warm-up, or limit the send buffer on slow links.
  The cost of a longer grace: a client that is alive but stuck holds the Target longer. A dead
  connection still fails after `DATA_TIMEOUT` (3 s without data).
* **The shaper has to be set up for high rates.** At 1 Gbit/s `tbf` needs a burst of about 1 MB
  (`NET_BURST=1mb`) on a VM. Otherwise it caps the link at ~350 Mbit/s, and the meter reports that cap correctly.
* **Single-stream limit.** One TCP stream fills a link only up to window / RTT; long fat links
  need more streams (in the README's next steps).

## How to repeat

Use a separate compose project name so the runs do not touch your own data. The project name decides
the volume names. Then use the CLI as in the README:

```sh
P="docker compose -p tm-eval"
$P run --rm --build certs
$P up --build -d --wait db migrate target-1 client-1

# shaped link (any values from the tables above)
NET_DOWN_RATE=50mbit NET_UP_RATE=20mbit $P --profile shaped up -d --build netem-target netem-client
$P run --rm cli run -target target-1 -duration 5s -warmup 1s -pings 10 -wait

# resources in another terminal, while a run is going
docker stats tm-eval-target-1-1 tm-eval-client-1-1 tm-eval-db-1

$P --profile shaped down -v   # deletes only the tm-eval volumes
```

For links below ~3 Mbit/s raise `GRACE` on `client-1` (a compose override file). For 1 Gbit/s and more, use `NET_BURST=1mb`.
The Grafana and Client ports collide with a running main stack: stop it first, or leave out `grafana`
and override the `client-1` port.
