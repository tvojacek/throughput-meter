# gencerts - solution description

## Problem
Services talk over mutual TLS. For `docker compose up` to work without manual steps, a CA and certificates
for every target and client must exist before the services start. Leftover deployments should become
harmless on their own (security frame in [analysis.md](../analysis.md)).

## Decisions and why

**Own Go command (`cmd/gencerts` + `internal/pki`), not openssl / step-cli / mkcert.**
No extra image or tool, same language as the services, the logic is covered by unit tests,
and defaults (7 days, P-256, EKU) are in code, not in shell flags. Cost ~150 lines.
`cmd/gencerts` only parses flags, all logic is in `internal/pki` (config files: `internal/inventory`) so it can be tested and later reused
(e.g. issuing certs from the client service, or replaced by real cert management).

**Configuration in `config/targets.json`, `config/clients.json` and `config/api-users.json`, fields `name`, `uri` (targets only), `description`.**
JSON is in the standard library, easy to review in a PR, and the same `targets.json` is the Client service
allowlist: one file defines where tests can go and who gets a certificate. Static file = changes go through review.
Strict decoding (unknown field = error) because a typo in a security config should fail, not be ignored.

**`name` is a DNS label.** It is used in directory names (`target/<name>/`) and as DNS SAN.
The regexp prevents path traversal and invalid SANs in one check.

**SAN = host from `uri`, plus `name` if it differs.** `url.Parse` + `Hostname()` drops port and brackets,
`net.ParseIP` decides IP SAN vs DNS SAN. The client connects to the URI and standard Go verification
checks the host, so it must be in the SAN. Adding `name` allows addressing a target by its logical name later.
A separate `server_name` field was left out (follow-up, see Left out).

**Only `https` URIs.** Targets always use mTLS, `http://` in the allowlist would be a misconfiguration.

**One validity for CA and all certificates, flag `-validity`, default 168h.**
Everything expires at the same moment, so there is no state where the CA is valid but leaves are not (or the
opposite). One knob is easy to explain. Compose can override it with an env variable without editing files.
NotBefore = now - 5 min tolerates small clock differences between containers.

**CA private key is not written to disk.**
The CA exists only in gencerts memory. Nobody can issue another certificate for a running deployment, so
leaked access to the volume cannot create a new trusted identity, and the whole deployment stops working after
the validity. Trade-off: adding a service means regenerating everything and restarting all services
(`make certs-regen`).

**ECDSA P-256.** Fast handshakes and key generation, small certificates, supported everywhere in TLS 1.3.
RSA is slower without benefit here; Ed25519 is fine in Go but has weaker support in other tools.
Example: the system `/usr/bin/curl` on macOS (curl 8.7.1, SecureTransport/LibreSSL 3.3.6) cannot complete a TLS
handshake with an Ed25519 certificate, so manual debugging of the APIs with the default curl would fail
([Apple forum](https://developer.apple.com/forums/thread/674462)); curl built with OpenSSL 3 (Homebrew, `curlimages/curl`)
works. With P-256 any TLS client works.

**Two CAs, one per trust domain** (decided 2026-12-11, to prevent misuse of a certificate on the other side):

| CA | File | Leaf certificates |
|---|---|---|
| measurement | `ca-measurement.crt` | target `<name>` (ServerAuth, SAN from `uri`), client `<name>` (ClientAuth only) |
| API | `ca-api.crt` | API server of client `<name>` (ServerAuth, DNS SAN = client name), API user `<name>` (ClientAuth) |

An API user certificate cannot talk to a Target and a client certificate cannot call another Client's API.
Both CA keys stay in memory only.

**Role by EKU, OU only informational.** Server certs have `ServerAuth`, client and API user certs only `ClientAuth`.
Go's TLS stack enforces EKU, so a client cert cannot act as a target and vice versa (tested).
OU `target` / `client` / `api` / `api-user` makes `openssl x509 -text` output readable but nothing depends on it.
Client CN = name, so a target can log who is measuring (and later authorize by name).

**Random 128-bit serial numbers**, unique per certificate as required by X.509, no state to keep.

**File permissions:** keys `0600`, certificates `0644`, enforced also when overwriting an existing file
(`os.WriteFile` keeps old permissions).

**Never overwrite without `-force`** (changed 2026-12-11; the first version regenerated on every `up`, and running
services kept trusting the old CA). `pki.VerifyExisting`: a complete, valid set (every key matches its certificate, chains to its CA, right usage and host) is a no-op
("certificates exist, nothing written; valid until ..."), a partial set or an expired CA is an error with a `-force`
hint. `-force` writes a new CA and all certificates; then the services must restart (`make certs-regen`).
Compose runs gencerts only in profile `certs` (`make certs`, `make up` runs it first), never on a plain `up`.
Services load certs at start only.

## Contract with the services
Services read from the mounted directory:
Each service mounts only its own identity directory (compose `subpath`), so the file names are fixed:
* target (`target/<name>/`): `ca-measurement.crt`, `measurement.crt`, `measurement.key` -> `mtls.ServerConfig`
* client towards targets (`client/<name>/`): `ca-measurement.crt`, `measurement.crt`, `measurement.key`, ServerName = host from target `uri` -> `mtls.ClientConfig`
* client API server (`client/<name>/`): `ca-api.crt`, `api.crt`, `api.key` (accepts only API user certificates)
* CLI (`api-user/<name>/`): `ca-api.crt`, `api.crt`, `api.key`

Loading is `tls.LoadX509KeyPair` + `x509.CertPool.AppendCertsFromPEM` (example in `internal/pki/generate_test.go`, `loadTLS`).

## Tests
* config: valid files, unknown field, invalid / duplicate name, non-https URI, missing host, default config files
* SAN: DNS host, host != name, no port, IPv4, IPv6
* generated files: names, permissions, no CA key, CN / OU / EKU, same NotAfter, P-256, signed by CA, unique serials
* trust domains separated (`TestTrustDomainsSeparated`); existing set kept, partial / expired set refused, `-force` (`existing_test.go`)
* end to end with `measurement` TLS configs: handshake works for every client; fails for client cert as server,
  target cert as client, wrong server name, client from a previous run (other CA), expired certificates
* `cmd/gencerts`: run with default config, error cases

## Left out
* renewal, revocation (short validity instead)
* per-service volumes (every service can read all keys)
* `server_name` separate from `uri`, legacy CN verification
* removing files of deleted targets / clients
* real cert management (step-ca, Vault, ACME) - code in services does not need to change, only how files appear
