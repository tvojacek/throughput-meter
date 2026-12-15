# Operations

## Second Target (target-compose.yml)

`target-compose.yml` runs one more Target, `target-2`, as its own compose project (`throughput-target`) next to the
main stack: no database, Grafana or Client, only the Target. It joins the main stack's `measurement` network, so the
Client reaches it by its service name, and mounts only `target/target-2/` of the main stack's `certs` volume.
The container is read-only, runs as uid 10001 without capabilities and publishes no port.

1. `config/targets.json` has the entry from the start, so the certificates made by the first `up` already include
   `target-2`; the host in `uri` is the service name and the certificate SAN:
   ```json
   {"name": "target-2", "uri": "https://target-2:8443", "description": "second target, started separately by target-compose.yml (branch extensions)"}
   ```
2. Start it (the main stack must exist: the network and the volume are `external`):
   ```sh
   docker compose -f target-compose.yml up -d --build
   docker compose -f target-compose.yml logs    # "target listening addr=:8443 name=target-2"
   docker compose run --rm --build cli run -target target-2 -wait
   ```
   `STACK` (default `throughput-meter`, the main stack's project name pinned by `name:` in `compose.yaml`) selects
   `<STACK>_measurement` and `<STACK>_certs`.

After every `make certs-regen` restart it too: `docker compose -f target-compose.yml restart`.
The certificates expire with the CA (7 days by default), so a forgotten Target stops accepting Clients on its own.

**On another machine** (closer to production) the same service needs its own network and a copy of the directory
instead of the volume: put the machine's DNS name or IP into `uri` (it becomes the SAN), copy `target/target-2/`
from the volume (`docker run --rm -v throughput-meter_certs:/certs:ro alpine:3.25.0 tar -C /certs/target/target-2 -cf - . > target-2-certs.tar`),
on the machine mount it with `- ./certs:/certs:ro` (owned by uid 10001, the key is 0600), drop the `external` network
and volume and publish `8443:8443`.

## Passwords

`ops/passwords.sh` (compose service `passwords`) generates five independent passwords (32 random bytes, hex) into the volumes `admin_secret`, `client_secret`, `grafana_secret`, `grafana_admin` and `grafana_viewer`, as a file `password` with mode 0400.
Restarts reuse existing passwords. Services read them from read-only file mounts, not from environment variables.
PostgreSQL uses SCRAM authentication on the private Compose network `database`; only `db`, `migrate`, `grafana` and `client-1` join it.

Grafana (<http://127.0.0.1:3000>, bound to localhost only) shows the dashboards to anonymous visitors with the Viewer
role (read only). To require a login, set `GF_AUTH_ANONYMOUS_ENABLED: "false"` in `compose.yaml`. Two users exist either way:

| User | Role | Password |
|---|---|---|
| `admin` | Admin (dashboards, data sources, users) | `docker compose exec grafana cat /run/admin/password` |
| `viewer` | Viewer (read only) | `docker compose exec grafana cat /run/viewer/password` |

`viewer` is created, or its password reset to the volume's, on every start of `grafana` by `grafana/users.sh` (a compose `post_start` hook, needs Docker Compose 2.30+; Grafana has no file provisioning for users).

## Simulating a network

On localhost the measurement only shows CPU and kernel speed. The optional compose profile `shaped` adds two sidecars that set Linux traffic control (`tc`) in the network namespace of `target-1` and `client` (their images are `scratch`, without `tc`):

| Sidecar | Interface | Qdiscs | Variables |
|---|---|---|---|
| `netem-target` | target egress (`eth0`) | with delay / jitter / loss: one `netem` (incl. its `rate`); rate only: `tbf` | `NET_DELAY`, `NET_JITTER`, `NET_LOSS`, `NET_DOWN_RATE` |
| `netem-client` | client egress towards `target-1` | `tbf` rate | `NET_UP_RATE` |

Delay is only on the target side, so every round trip (latency ping, TCP ACK) grows by `NET_DELAY` exactly once. With delay, jitter or loss the target uses a single `netem` with its own `rate` (100gbit when `NET_DOWN_RATE` is 0): netem then schedules every packet after the previous one, so `NET_JITTER` varies the delay but does not reorder packets. Without them it uses `tbf`. All values are in `tc` syntax, and `0` turns the option off. Measured speed is goodput: about 95 % of the link rate because of TCP/IP and TLS headers.

Complete example, a 100/20 Mbit/s line with 20 ms RTT:

```sh
make up                                           # stack without shaping

# turn shaping on (values can also go to .env)
NET_DELAY=20ms NET_JITTER=2ms NET_DOWN_RATE=100mbit NET_UP_RATE=20mbit \
  docker compose --profile shaped up -d --build netem-target netem-client
docker compose logs netem-target netem-client     # shows the qdiscs that were set

# measure (3 s after 1 s warm-up, 10 pings)
docker compose run --rm cli run -target target-1 -duration 3s -warmup 1s -pings 10 -wait
#   latency  median_ms      ~ 20      (min..max within 20 +- 2 ms)
#   download sustained_mbps ~ 95
#   upload   sustained_mbps ~ 19
docker compose run --rm cli stats -since 1h        # same numbers in the analytics
# Grafana: Speed test / Performance, "Throughput per run" and "Latency per run"

# change the values: run the same `up` with new values (the sidecar is recreated)
NET_DELAY=50ms NET_LOSS=1% NET_DOWN_RATE=10mbit NET_UP_RATE=2mbit \
  docker compose --profile shaped up -d netem-target netem-client

# turn shaping off: stopping a sidecar removes its qdisc
docker compose --profile shaped stop netem-target netem-client
docker compose --profile shaped rm -f netem-target netem-client
```

Notes:

* Shaping lives in the namespace of the container. After `target-1` or `client-1` is recreated or restarted, run the `up` command again.
* Jitter does not reorder packets (see above): reordering made TCP see false losses and the download dropped far below the set rate. `NET_LOSS` is real loss and lowers TCP throughput a lot (roughly MSS / (RTT * sqrt(loss))).
* One TCP stream cannot fill a long fat pipe: its window is capped by the socket buffers (Linux `tcp_rmem` max ~6 MB), so the speed is at most window / RTT, e.g. ~6 MB / 50 ms ~ 1 Gbit/s even with `NET_DOWN_RATE=10gbit`. More streams are a next step.
* `netem` needs the `sch_netem` kernel module. Docker Desktop and common Linux distributions have it. If it is missing, `netem-target` exits with `Specified qdisc kind is unknown`. Rate shaping alone (`tbf`, without `NET_DELAY`/`NET_LOSS`) works without it.
* With several targets, `netem-target` shapes only the `target-1` service. Copy the service for others.
* Accuracy: inside a VM (Docker Desktop) `netem` releases packets on host timers, so expect a few ms more than `NET_DELAY` and about 1–2 ms jitter even with `NET_JITTER=0`. `tbf` adds no delay on an idle link.
* High RTT slows TCP slow start: with RTT above ~20 ms use `-warmup 2s -duration 5s`, otherwise the sustained speed still contains the ramp-up.
* With a rate limit the upload `elapsed_ns` can be longer than `-duration`: the Client stops writing on time, but data already in its socket buffer still drains through the bottleneck. Bytes and time are both measured by the receiver, so the speed stays correct.
* Each sidecar logs what it set (`docker compose logs netem-target netem-client`), or `no shaping`. Variables left in `.env` or exported in the shell apply too.

Calibration, one step at a time (always pass every value):

```sh
S="docker compose --profile shaped up -d --build netem-target netem-client"
R="docker compose run --rm cli run -target target-1 -duration 5s -warmup 2s -pings 20 -wait"
docker compose --profile shaped stop netem-target netem-client && $R          # 1) baseline: ~0.15 ms, Gbit/s
NET_DELAY=50ms NET_DOWN_RATE=0 NET_UP_RATE=0 sh -c "$S" && $R                  # 2) delay only: median 50-55 ms
NET_DELAY=0 NET_DOWN_RATE=100mbit NET_UP_RATE=20mbit sh -c "$S" && $R         # 3) rate only: ~95 / ~19 Mbit/s
NET_DELAY=50ms NET_DOWN_RATE=100mbit NET_UP_RATE=20mbit sh -c "$S" && $R      # 4) both
```

## Stop and reset

`docker compose down` stops the services. `docker compose down -v` also deletes the volumes: database, passwords and certificates.

Images are pinned (`postgres:18-trixie`, `grafana/grafana:13.4.0`, `golang:1.27.5`, `alpine:3.25.0`; Go binaries run on `scratch`). A volume created by an older PostgreSQL major (e.g. 17, mounted at `/var/lib/postgresql/data`) does not start on 18: run `docker compose down -v` once after such an upgrade.
