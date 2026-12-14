-include .env
# Build, test and package the services in cmd/*.
# Every directory in cmd/ is one binary and one Docker image (gencerts, target, client, ...).

BINS      := $(notdir $(wildcard cmd/*))
BUILD_DIR ?= build
IMAGE     ?= throughput-meter
TAG       ?= dev
GO        ?= go
CERT_VALIDITY ?= 168h

.PHONY: all build test test-norace test-db test-e2e vet fmt fmt-check check clean certs certs-local certs-regen docker up down help \
        $(BINS) $(addprefix docker-,$(BINS))

all: check build ## fmt-check + vet + test, then build all binaries

help: ## list targets
	@grep -E '^[a-zA-Z_%-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'
	@echo "  <bin>        build one binary, one of: $(BINS)"
	@echo "  docker-<bin> build one image, e.g. make docker-gencerts"

## --- Go ---

build: $(BINS) ## build all binaries into $(BUILD_DIR)/

$(BINS):
	CGO_ENABLED=0 $(GO) build -trimpath -o $(BUILD_DIR)/$@ ./cmd/$@

test: ## run all tests with the race detector (needs cgo)
	$(GO) test -race -count=1 ./...

test-norace: ## run all tests without the race detector
	$(GO) test -count=1 ./...

test-db: ## DB tests against a throwaway PostgreSQL container (needs docker)
	sh test/db.sh

test-e2e: ## compose smoke test: up, one run through the CLI, check result (needs docker)
	sh test/e2e.sh

vet: ## go vet
	$(GO) vet ./...

fmt: ## format all Go files in place
	gofmt -s -w .

fmt-check: ## gofmt check and golangci-lint, fail on any finding
	@out="$$(gofmt -s -l .)"; \
	if [ -n "$$out" ]; then echo "gofmt needed (run 'make fmt'):"; echo "$$out"; exit 1; fi
	golangci-lint run ./...

check: fmt-check vet test ## everything CI would run

clean: ## remove build output and locally generated certificates
	rm -rf $(BUILD_DIR) certs

certs-local: ## generate local mTLS certificates into certs/ (kept if they exist)
	$(GO) run ./cmd/gencerts

## --- Docker ---

docker: $(addprefix docker-,$(BINS)) ## build an image for every binary

# Static pattern rule: plain pattern rules are skipped for .PHONY targets.
$(addprefix docker-,$(BINS)): docker-%:
	docker build --build-arg CMD=$* -t $(IMAGE)-$*:$(TAG) .

certs: ## create certificates in the compose volume; existing ones are kept
	docker compose run --rm --build certs

certs-regen: ## new CA and certificates (overwrites), then restart services to load them
	docker compose run --rm --build certs -validity $(CERT_VALIDITY) -force
	docker compose restart target-1 client-1

up: certs ## start the whole stack (certificates first)
	docker compose up --build -d --wait

down: ## stop the stack (volumes are kept)
	docker compose down
