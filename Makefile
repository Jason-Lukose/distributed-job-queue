SHELL := /bin/bash
.DEFAULT_GOAL := help

# Tool versions. Each tool is installed into ./bin so nothing global is touched.
BUF_VERSION            := v1.76.0
PROTOC_GEN_GO_VERSION  := v1.36.12
PROTOC_GEN_GRPC_VERSION := v1.6.2
GOLANGCI_VERSION       := v2.16.0
GITLEAKS_VERSION       := v8.30.1
GOVULNCHECK_VERSION    := v1.11.0

TOOLS := \
	github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION) \
	google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION) \
	google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GRPC_VERSION) \
	github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION) \
	github.com/zricethezav/gitleaks/v8@$(GITLEAKS_VERSION) \
	golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

# Works with the GNU Make 3.81 that ships with macOS: tools are called by path
# because 3.81 ignores an exported PATH for simple commands.

.PHONY: help
help: ## List the available commands
	@grep -hE '^[a-z-]+:.*##' Makefile | awk -F ':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

.PHONY: setup
setup: ## Install pinned development tools into ./bin
	@export GOBIN="$$PWD/bin"; printf '%s\n' $(TOOLS) | xargs -n 1 -P 3 go install
	go mod download

.PHONY: fmt
fmt: ## Format all Go code
	bin/golangci-lint fmt ./...

.PHONY: lint
lint: ## Check formatting and run static analysis
	bin/golangci-lint fmt --diff ./...
	bin/golangci-lint run ./...

.PHONY: test
test: ## Run every test with the race detector (needs Docker)
	go test -race -count=1 ./...

.PHONY: generate
generate: ## Regenerate Go code from the .proto files
	PATH="$$PWD/bin:$$PATH" buf generate

# Generates into a temporary folder so it is safe to run beside other targets.
.PHONY: check-generated
check-generated: ## Fail if the .proto files are invalid or generated code is stale
	bin/buf lint
	bin/buf format --diff --exit-code
	@tmp="$$(mktemp -d)"; trap 'rm -rf "$$tmp"' EXIT; \
	PATH="$$PWD/bin:$$PATH" buf generate -o "$$tmp" && diff -r gen "$$tmp/gen" \
	|| { echo "gen/ is stale: run make generate"; exit 1; }

.PHONY: vuln
vuln: ## Check dependencies for known vulnerabilities
	bin/govulncheck ./...

.PHONY: secrets
secrets: ## Scan the Git history for secrets
	bin/gitleaks git --redact --no-banner .

.PHONY: verify
verify: ## Run everything CI runs, in parallel
	$(MAKE) -j 5 check-generated lint vuln secrets test

.PHONY: up
up: ## Build and start the whole system (needs only Docker)
	docker compose up --build --detach

.PHONY: smoke
smoke: ## Run one job of each type through the running system
	docker compose run --build --rm check smoke

.PHONY: down
down: ## Stop the system and delete its local data
	docker compose --profile tools down --volumes

.PHONY: images
images:
	docker compose --profile tools build

RUNS ?= 3

.PHONY: failure-check
failure-check: images ## Break each part of the system under load; no job may be lost
	@for run in $$(seq 1 $(RUNS)); do \
		$(MAKE) --no-print-directory -j 2 RUN=$$run fail-workers fail-kafka fail-kafka-wipe fail-scheduler fail-publisher || exit 1; \
	done

# Output is held and printed whole, so parallel checks do not mix.
fail-%:
	@out="$$(scripts/failure-check.sh $* $(RUN) 2>&1)"; code=$$?; printf '\n== %s, run %s ==\n%s\n' "$*" "$(RUN)" "$$out"; exit $$code
