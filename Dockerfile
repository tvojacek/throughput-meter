# One Dockerfile for every binary in cmd/. Pick the binary with --build-arg CMD=<name>,
# e.g. `docker build --build-arg CMD=target .` or `make docker-target`.
# Build context = repository root.
ARG GO_VERSION=1.27.5

FROM golang:${GO_VERSION} AS build
ARG CMD
RUN test -n "$CMD" || { echo "set --build-arg CMD=<name of a directory in cmd/>" >&2; exit 1; }
WORKDIR /src
# Dependencies first (cached layer), then sources.
COPY go.mod go.sum ./
RUN go mod download
COPY internal ./internal
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -trimpath -o /out/app ./cmd/${CMD}

FROM scratch
COPY --from=build /out/app /app
USER 10001:10001
ENTRYPOINT ["/app"]
