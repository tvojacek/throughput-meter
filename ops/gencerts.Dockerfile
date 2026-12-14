# gencerts: one-shot init container that writes mTLS certificates into the "certs" volume.
# Build context = repository root (needs go.mod, internal/, cmd/, config/).
FROM golang:1.27.5 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY internal ./internal
COPY cmd/gencerts ./cmd/gencerts
RUN CGO_ENABLED=0 go build -trimpath -o /out/gencerts ./cmd/gencerts \
 && mkdir -p /out/certs

FROM scratch
COPY --from=build /out/gencerts /gencerts
COPY --chown=10001:10001 config /config
# /certs owned by the service user: a fresh named volume mounted here inherits this ownership,
# so gencerts can write and services running as the same uid can read the 0600 keys.
COPY --from=build --chown=10001:10001 /out/certs /certs
USER 10001:10001
ENTRYPOINT ["/gencerts", "-targets", "/config/targets.json", "-clients", "/config/clients.json", "-api-users", "/config/api-users.json", "-out", "/certs"]
