SHELL := /bin/bash
.DEFAULT_GOAL := help

# Tool versions. Each tool is installed into ./bin so nothing global is touched.
BUF_VERSION            := v1.76.0
PROTOC_GEN_GO_VERSION  := v1.36.12
PROTOC_GEN_GRPC_VERSION := v1.6.2
GOLANGCI_VERSION       := v2.16.0
GITLEAKS_VERSION       := v8.30.1
GOVULNCHECK_VERSION    := v1.11.0
KIND_VERSION           := v0.33.0
HELM_VERSION           := v4.3.3
KUBECONFORM_VERSION    := v0.8.0
PROMTOOL_VERSION       := v0.317.0

TOOLS := \
	github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION) \
	google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION) \
	google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GRPC_VERSION) \
	github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION) \
	github.com/zricethezav/gitleaks/v8@$(GITLEAKS_VERSION) \
	golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) \
	sigs.k8s.io/kind@$(KIND_VERSION) \
	helm.sh/helm/v4/cmd/helm@$(HELM_VERSION) \
	github.com/yannh/kubeconform/cmd/kubeconform@$(KUBECONFORM_VERSION) \
	github.com/prometheus/prometheus/cmd/promtool@$(PROMTOOL_VERSION)

# Works with the GNU Make 3.81 that ships with macOS: tools are called by path
# because 3.81 ignores an exported PATH for simple commands.

.PHONY: help
help: ## List the available commands
	@grep -hE '^[a-z0-9-]+:.*##' Makefile | awk -F ':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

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

.PHONY: k8s-lint
k8s-lint: ## Check the Helm chart and Kubernetes manifests
	scripts/k8s.sh lint

.PHONY: alerts
alerts: ## Test the alert rules
	bin/promtool check rules deploy/chart/jobqueue/files/alerts.yaml
	bin/promtool test rules deploy/monitoring/alerts_test.yaml

.PHONY: verify
verify: ## Run everything CI runs, in parallel
	$(MAKE) -j 7 check-generated lint vuln secrets k8s-lint alerts test

.PHONY: up
up: ## Build and start the whole system (needs only Docker)
	docker compose up --build --detach

.PHONY: smoke
smoke: ## Run one job of each type through the running system
	docker compose run --build --rm check smoke

# API keys. These need the system to be running.
TOOL = docker compose --progress quiet run --build --rm --no-deps -T

.PHONY: key
key: ## Make an API key: make key TENANT=demo
	@echo 'Sign in at http://localhost:$(or $(WEB_PORT),8081) with this key. gRPC clients send it as metadata "authorization: Bearer <key>".'
	@$(TOOL) keys create '$(or $(TENANT),demo)'

.PHONY: keys
keys: ## List API keys, never the keys themselves (TENANT=demo for one tenant)
	@$(TOOL) keys list $(if $(TENANT),'$(TENANT)')

.PHONY: revoke
revoke: ## End an API key within 30 seconds: make revoke ID=... (from make keys)
	@test -n '$(ID)' || { echo 'use: make revoke ID=<id from make keys>'; exit 2; }
	@$(TOOL) keys revoke '$(ID)'

.PHONY: demo
demo: ## Submit some jobs and one dead job for tenant demo, to look at
	$(TOOL) check load -n 60 -tenant demo
	$(TOOL) check dead -n 1 -tenant demo

.PHONY: tls-check
tls-check: images ## Prove that the running system refuses unencrypted and unknown callers
	scripts/tls-check.sh

.PHONY: down
down: ## Stop the system and delete its local data
	docker compose --profile tools down --volumes

.PHONY: images
images:
	docker compose --profile tools build

.PHONY: k8s-up
k8s-up: images ## Run the system on a local Kubernetes cluster, or update it
	scripts/k8s.sh up

.PHONY: k8s-smoke
k8s-smoke: ## Run one job of each type inside the cluster
	scripts/k8s.sh smoke

.PHONY: k8s-key
k8s-key: ## Make an API key in the cluster: make k8s-key TENANT=demo
	@scripts/k8s.sh key '$(TENANT)'

.PHONY: k8s-open
k8s-open: ## Show the status page, dashboard, alerts, and traces on this machine
	scripts/k8s.sh open

.PHONY: k8s-scale-check
k8s-scale-check: ## A burst of jobs must add workers, then remove them
	scripts/k8s-check.sh scale

.PHONY: k8s-alert-check
k8s-alert-check: ## Stop the workers and create a dead job; alerts must arrive
	scripts/k8s-check.sh alert

.PHONY: k8s-network-check
k8s-network-check: ## Strangers must be refused, and our own pods let in
	scripts/k8s-check.sh network

.PHONY: k8s-upgrade-check
k8s-upgrade-check: ## Upgrade and drain a node under load; no job may be lost
	scripts/k8s-check.sh upgrade

.PHONY: k8s-down
k8s-down: ## Delete the local cluster and its data
	scripts/k8s.sh down

.PHONY: fairness-check
fairness-check: images ## Flood the queue as one tenant; others and low priorities must go on
	scripts/fairness-check.sh

RATE ?= 1000
FOR ?= 60s

.PHONY: bench
bench: images ## Measure speed at RATE submissions a second FOR some time
	scripts/bench.sh $(RATE) $(FOR)

RUNS ?= 3

.PHONY: failure-check
failure-check: images ## Break each part of the system under load; no job may be lost
	@for run in $$(seq 1 $(RUNS)); do \
		$(MAKE) --no-print-directory -j 4 RUN=$$run fail-workers fail-kafka fail-postgres fail-pause \
		  fail-duplicates fail-kafka-wipe fail-scheduler fail-publisher || exit 1; \
	done

# Output is held and printed whole, so parallel checks do not mix.
fail-%:
	@out="$$(scripts/failure-check.sh $* $(RUN) 2>&1)"; code=$$?; printf '\n== %s, run %s ==\n%s\n' "$*" "$(RUN)" "$$out"; exit $$code
