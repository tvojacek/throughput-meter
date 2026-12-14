# gencerts

Creates two short-lived self-signed CAs and mTLS certificates for all targets, clients and API users.

* **measurement CA** (`ca-measurement.crt`): targets and clients. Client -> Target traffic.
* **API CA** (`ca-api.crt`): Client API servers and API users (CLI). API user -> Client API.

Separate CAs keep the two trust domains apart: an API user certificate is useless against a target,
and a measurement certificate (client or target) cannot call the Client API.

## Quick start

```sh
go run ./cmd/gencerts
```

Reads `config/targets.json`, `config/clients.json` and `config/api-users.json` (`internal/inventory`), writes into `certs/`
one directory per identity (layout below).

## Layout

Each directory holds exactly what one service needs: its own key and certificate and the CA(s) it verifies
peers with. A service mounts only its own directory as `/certs` (compose volume `subpath`), so no container
can read another one's key, and a compromised Target cannot act as a Client or as an API user.

```
certs/ca-measurement.crt, certs/ca-api.crt   both CA certificates (public, informational; mounted by nobody)
certs/target/<name>/     ca-measurement.crt, measurement.crt, measurement.key
certs/client/<name>/     ca-measurement.crt, measurement.crt, measurement.key   measurement (-> targets)
                         ca-api.crt, api.crt, api.key                          its API server
certs/api-user/<name>/   ca-api.crt, api.crt, api.key
```

File names are named after the trust domain, never after the identity, and they are the services' fixed default
paths (`/certs/ca-measurement.crt`, `/certs/measurement.crt`, `/certs/ca-api.crt`, `/certs/api.crt`, ...).
So no service needs TLS settings: which identity it is depends only on the directory mounted as `/certs`,
the one `subpath` line in compose. The name is in the certificate (CN), and services log it at start.

Every run that writes (first run, or `-force`) first issues all certificates in memory (a config error leaves the
output directory untouched), then deletes the role directories in the output directory (`target/`, `client/`,
`api-user/`) with everything in them, also identities no longer in the config and files gencerts did not write, then
writes the whole set again. The role directories belong to gencerts: keep nothing else in them. Nothing old is left;
files outside them are kept. Renaming an identity therefore makes `up` fail on the old `subpath`
(`cannot access path .../target/target-1`) until compose is updated, instead of mounting stale certificates.

Output ends with `valid until <time>`. Add `certs/` to `.gitignore`.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `-targets` | `config/targets.json` | targets definition, also the Client service allowlist |
| `-clients` | `config/clients.json` | clients definition (Client services) |
| `-api-users` | `config/api-users.json` | API users definition (callers of the Client API) |
| `-out` | `certs` | dedicated output directory, created if missing; its `target/`, `client/` and `api-user/` are replaced when certificates are generated |
| `-validity` | `168h` | validity of the CA and all certificates (Go duration: `1h`, `72h`, ...) |
| `-force` | `false` | regenerate everything (new CAs) even if certificates exist |

Existing certificates are never overwritten without `-force`: a complete set with a valid CA -> exit 0, nothing written;
a partial set (e.g. new target/client/API user in config), an invalid pair (unreadable or mismatched key, certificate or
CA copy from another run, target certificate not valid for the host in its `uri`) or an expired CA -> exit 1 with a hint to use `-force`.

Exit code 1 and a message on stderr on any error (invalid config, validity <= 0, write error).

## Configuration

`config/targets.json`
```json
[
  { "name": "target-1", "uri": "https://target-1:8443", "description": "target service from docker compose" }
]
```

`config/clients.json`
```json
[
  { "name": "client-1", "description": "client service from docker compose" }
]
```

`config/api-users.json` (same format)
```json
[
  { "name": "user1", "description": "CLI API user (docker compose run cli)" }
]
```

Rules:
* `name`: lowercase letters, digits, `-` (DNS label), unique within the file. Used in directory and file names and as CN.
* `uri`: must be `https://host[:port]`. Host can be a DNS name or an IP.
* Unknown fields are an error (typo protection).
* `description`: free text, not used in certificates.

## What is in the certificates

| | target | client | api | API user |
|---|---|---|---|---|
| signed by | measurement CA | measurement CA | API CA | API CA |
| CN | name | name | client name | name |
| OU | `target` | `client` | `api` | `api-user` |
| Extended key usage | ServerAuth | ClientAuth | ServerAuth | ClientAuth |
| SAN | host from `uri` only | - | DNS: client name | - |

CAs: CN `throughput-meter measurement CA` / `throughput-meter API CA`, can sign only leaves.

* Key: ECDSA P-256. Serial: random 128-bit.
* Both CAs and all certificates have the same NotAfter (now + validity). NotBefore is now - 5 min (clock skew).
* CA private keys are **not written**. Nobody can issue more certificates for these CAs after gencerts exits.

Example: `{"name": "lab-1", "uri": "https://10.0.0.5:8443"}` gives CN `lab-1` and SAN `IP:10.0.0.5` only.
The target name is never a SAN: it would make the certificate valid for whatever host that name resolves to
(another target, or any machine named so later). Clients verify the target by the host of its `uri`.

## Docker compose

Service `certs` in `compose.yaml` (image from `ops/gencerts.Dockerfile`, config baked in from `config/`)
writes into the named volume `certs`. It is in profile `certs`, so `docker compose up` does not run it:
`docker compose run --rm certs` (or `make certs`, part of `make up`).

* Runs as uid `10001`, files are owned by `10001:10001`, keys `0600`.
  Services must run as the same uid to read their key.
* Services that need certs mount only their own directory:

```yaml
  target:
    user: "10001:10001"   # the image default
    volumes:
      - {type: volume, source: certs, target: /certs, read_only: true, volume: {subpath: target/target-1}}
```

  `subpath` needs Docker Engine 26+ and the directory must exist (run `certs` before `up`, `make up` does).

* Override validity without editing files: `make certs-regen CERT_VALIDITY=24h`, or on the first start
  `CERT_VALIDITY=24h make up` (see "Certificates in the compose stack" below).
* Regenerate (new CA): `make certs-regen` = `docker compose run --rm --build certs -validity ... -force` + restart `target-1 client-1`.
* Config is part of the image: `--build` picks up changes.

## Common situations

| Situation | What to do |
|---|---|
| certificates expired (handshake error `certificate has expired`) | `make certs-regen` (gencerts without `-force` reports the expired CA) |
| added / changed a target, client or API user | edit json, `make certs-regen`; all certs are regenerated (new CAs) |
| removed or renamed a target, client or API user | `make certs-regen`: its old directory is deleted; update the `subpath` in compose |
| `up` fails: `cannot access path .../target/target-1` (subpath) | no certificates for that name: not generated yet (`make certs`), or renamed in the config (fix the `subpath`) |
| service cannot read `.key` (permission denied) | run the service as uid `10001` (`user: "10001:10001"`) |
| one service restarted, others not | works, files did not change |
| gencerts ran again without `-force` | nothing written, prints `certificates exist` |
| gencerts failed while writing (disk full, permissions) | the partial set is left as is for diagnosis; running services keep their certificates in memory, `certs-regen` does not restart them. Fix the cause, run `make certs-regen` again |
| gencerts ran with `-force`, services not restarted | running services still have the old CA in memory -> restart them (`certs-regen` does it) |

## Limitations (by design)

* No renewal and no revocation: short validity instead.
* All certificates live in one volume; separation is by mount (`subpath`), not by file ownership: every
  service runs as uid `10001`. Anyone who can run containers on the host can read every key.
* Certificates without SAN / legacy CN verification: not generated (see analysis/gencerts.md, Left out).

## More targets or clients

Example: a third Target `target-3` and a second Client `client-2` in the same compose project.

1. Add them to the config (`config/targets.json` is also every Client's allowlist):

   ```json
   { "name": "target-3", "uri": "https://target-3:8443", "description": "third target" }
   ```
   ```json
   { "name": "client-2", "description": "second client" }
   ```

2. `make certs-regen` (a new name makes the set partial, so all certificates are regenerated).

3. Add the services, e.g. in `compose.override.yaml` (compose reads it automatically next to `compose.yaml`):

   ```yaml
   services:
     target-3:
       build: {context: ., args: {CMD: target}}
       networks: [measurement]
       volumes:
         - {type: volume, source: certs, target: /certs, read_only: true, volume: {subpath: target/target-3}}
       restart: unless-stopped

     client-2:
       build: {context: ., args: {CMD: client}}
       networks: [database, measurement, api]
       ports: ["127.0.0.1:8444:8443"]
       volumes:
         - {type: volume, source: certs, target: /certs, read_only: true, volume: {subpath: client/client-2}}
         - client_secret:/run/client:ro
         - ./config:/config:ro
       depends_on:
         migrate: {condition: service_completed_successfully}
       restart: unless-stopped
   ```

4. `docker compose up -d --build`, then `docker compose run --rm cli -api https://client-2:8443 run -target target-3`.

Each one sees only its own key: `target-3` cannot read `target-1`'s key, and `client-2` cannot use `client-1`'s identity.
Both Clients share the database login `throughput_client`; their runs differ by `client_name` (the CN).

## Certificates in the compose stack


Why mutual TLS (details in [analysis/readme.md](../analysis/readme.md)): the code exists to flood the network, so a forgotten
deployment must not be usable by anyone else ("better broken than unsafe"). mTLS authenticates and authorizes both sides
with a proven standard mechanism, needs no secret in requests or the DB, and the short validity (7 days, no CA key kept)
makes leftover deployments expire on their own. Targets are a static, reviewable allowlist (`config/targets.json`).
Alternatives: a shared token or API key is simpler but leaks easily and does not authenticate the Target; plain HTTP
would measure slightly higher on loopback but is out of scope. Cost: TLS lowers the maximum measurable speed
(relevant only on loopback) and does not pass TLS-breaking proxies (intended).

`cmd/gencerts` reads `config/targets.json`, `config/clients.json` and `config/api-users.json` and creates two self-signed CAs, one per trust domain, so a certificate taken from one side cannot be used on the other:

| CA | File | Certificates | Trusted by |
|---|---|---|---|
| measurement | `ca-measurement.crt` | target `<name>` (ServerAuth, SAN host from `uri`), client `<name>` (ClientAuth) | targets (for clients), clients (for targets) |
| API | `ca-api.crt` | API server of client `<name>` (ServerAuth, SAN client name), API user `<name>` (ClientAuth, e.g. `user1`) | Client API (for API users), CLI (for the API) |

An API user certificate cannot generate traffic against a target, and a Client's measurement certificate (or a target certificate) cannot call any Client API.

Every identity gets its own directory in the `certs` volume (`target/<name>/`, `client/<name>/`, `api-user/<name>/`) with only its key, its certificate and the CA(s) it needs, and each service mounts only its directory as `/certs` (compose volume `subpath`, Docker Engine 26+). A compromised Target therefore holds no Client or API user key. Layout and adding more targets or clients to compose: [Layout](#layout).

Existing certificates are kept: a complete valid set is left as is, a partial set (e.g. a new client in the config), an invalid pair (e.g. a damaged key) or an expired CA stops gencerts with an error. `-force` (`make certs-regen`) writes new CAs and all certificates; restart `target-1` and `client-1` afterwards. CA keys are never written to disk.
Validity defaults to 7 days (`168h`). It is set only when certificates are created, as a Go duration:

```sh
make certs-regen CERT_VALIDITY=24h               # new CAs and certificates valid for 24 h (+ restart target-1, client-1)
CERT_VALIDITY=24h make up                        # first start: certificates created with 24 h (existing ones are kept)
docker compose run --rm certs -validity 24h      # without make; add -force to replace existing certificates
```

`make certs-regen` passes it as the gencerts flag `-validity`; `make certs` / `make up` go through compose
(`${CERT_VALIDITY:-168h}` in `compose.yaml`), which reads only the shell environment, so there it must be set before `make`.
Existing certificates keep their validity until the next `make certs-regen`.
To add a target, client or API user, edit the JSON config and run `make certs-regen`; a second Target or Client in compose: [More targets or clients](#more-targets-or-clients). A second Target as its own compose project, or on its own machine: [Second Target](operations.md#second-target-target-composeyml).


## Certificates and TLS in detail

Certificates (`internal/pki`), the same for both CAs:

| Property | Value |
|---|---|
| Keys | ECDSA P-256, a new key for the CA and for every certificate; PKCS#8 PEM, files `0600` (certificates `0644`). Not Ed25519: e.g. the default macOS curl cannot use it, see [analysis/gencerts.md](../analysis/gencerts.md) |
| Signature | ECDSA with SHA-256 |
| CA | self-signed, `IsCA`, `MaxPathLen 0` (signs only leaves, no intermediates), KeyUsage CertSign + CRLSign (no CRL is issued); its key is never written to disk |
| Leaves | KeyUsage DigitalSignature; role by EKU (`ServerAuth` or `ClientAuth`), OU (`target`, `client`, `api`, `api-user`) only informational |
| Identity | CN = name from the JSON config; target SAN = only the host from its `uri` (DNS or IP), the name is in CN only (as a SAN it would make the certificate valid for any host of that name); API server SAN = client name |
| Validity | 7 days (`CERT_VALIDITY`), all certificates end with their CA; NotBefore 5 min back (clock skew) |
| Serial | random 128 bits |
| Revocation | none (no CRL, no OCSP): short validity and `make certs-regen` instead |

TLS (`internal/mtls`), on every connection: Client <-> Target and CLI <-> Client API:

| Property | Value |
|---|---|
| Version | TLS 1.3 only, on both sides |
| Authentication | mutual: servers use `RequireAndVerifyClientCert`; each side trusts only its own CA, never the system roots |
| Server check | standard chain and host name check, `ServerName` = host from the target URI (`InsecureSkipVerify` is never used) |
| Cipher suites | Go's fixed TLS 1.3 set, not configurable: `TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA384`, `TLS_CHACHA20_POLY1305_SHA256` (AES-GCM preferred with hardware AES, otherwise ChaCha20) |
| Key exchange | Go defaults (`CurvePreferences` not set): hybrid post-quantum `X25519MLKEM768` preferred, `X25519` / `P-256` as fallback. Both sides are Go, so the hybrid one is used. The set follows the Go version |
| Handshake signature | `ecdsa_secp256r1_sha256` (from the P-256 keys) |
| ALPN | `http/1.1` only: HTTP/2 is off on purpose, one stream without h2 flow-control windows is easier to measure |
| Compression | off in the measurement client (`DisableCompression` in `internal/measurement/httpclient.go`; the payload is random anyway) |

Not covered by TLS: the database connection (`sslmode=disable` on the private compose network, see [Next steps](../README.md#next-steps)).
