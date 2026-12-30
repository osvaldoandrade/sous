SHELL := /bin/bash

GO ?= go
BIN_DIR := bin

CMDS := cs-server cs-cli

.PHONY: test lint fmt build clean integration test-contract slo-validate dashboards-validate test-parity

test:
	$(GO) test ./...

GOLANGCI_LINT ?= $(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0

lint:
	$(GO) vet ./...
	$(GOLANGCI_LINT) run ./...

fmt:
	$(GOLANGCI_LINT) fmt ./...

build:
	mkdir -p $(BIN_DIR)
	$(GO) build -o $(BIN_DIR)/cs-server ./cmd/cs-server
	$(GO) build -o $(BIN_DIR)/cs ./cmd/cs-cli

integration:
	$(GO) test -tags=integration ./test/integration/...

# test-contract runs the lifecycle contract suite (E1.01) that locks
# the function lifecycle CRUD semantics against cs-control. It is a
# subset of `make test` but is exposed as its own target so CI can
# surface contract regressions independently of unit failures.
test-contract:
	$(GO) test -run TestLifecycle -count=1 ./internal/roles/control/...

clean:
	rm -rf $(BIN_DIR)

# slo-validate parses deploy/observability/slo.yaml and
# deploy/observability/alerts.rules.yaml as YAML and, when promtool is
# available on PATH, runs `promtool check rules` against the alert file.
# This target is intentionally dependency-free (python3 stdlib only) so it
# can run in any CI container without extra installs.
slo-validate:
	@python3 -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))" deploy/observability/slo.yaml
	@python3 -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))" deploy/observability/alerts.rules.yaml
	@if command -v promtool >/dev/null 2>&1; then \
		promtool check rules deploy/observability/alerts.rules.yaml; \
	else \
		echo "promtool not installed; YAML parse only"; \
	fi

# dashboards-validate parses every Grafana dashboard JSON shipped under
# deploy/observability/ with python3 to catch syntax regressions. The check
# is intentionally tool-free (no Grafana, no jq) so CI runners only need a
# stock Python 3 interpreter.
dashboards-validate:
	@set -e; \
	files=$$(ls deploy/observability/*.json 2>/dev/null || true); \
	if [ -z "$$files" ]; then \
		echo "dashboards-validate: no JSON files under deploy/observability/"; \
		exit 1; \
	fi; \
	for f in $$files; do \
		echo "validate $$f"; \
		python3 -c "import json,sys; json.load(open(sys.argv[1]))" "$$f"; \
	done

# test-parity drives the cross-runtime parity harness (E3.04). It loads
# every fixture under test/parity/fixtures, runs the function of each
# runtime through its real runner (cs-python when python3 is installed),
# and holds the runtimes that ran a fixture to the same outcome. See
# wiki/Development-Tools-Parity-Harness.md.
test-parity:
	$(GO) test ./internal/runtime/parity/...

# proto regenerates the CefasDB client from the part of its gRPC API that Sous
# uses, and the Cadence API (uber.cadence.api.v1) from the IDL vendored in
# internal/cadence/apiv1/idl. It needs protoc; the Go plugins are the versions
# pinned here.
.PHONY: proto
PROTO_DIR := internal/plugins/persistence/cefasdb/cefaspb
CADENCE_PROTO_DIR := internal/cadence/apiv1/idl
CADENCE_PROTO_FILES := $(sort $(notdir $(wildcard $(CADENCE_PROTO_DIR)/uber/cadence/api/v1/*.proto)))
# The vendored files name the Go package of the IDL repository; these options
# put the generated code in internal/cadence/apiv1 instead, leaving the files
# as they came.
CADENCE_GO_PACKAGE := $(foreach f,$(CADENCE_PROTO_FILES),Muber/cadence/api/v1/$(f)=github.com/osvaldoandrade/sous/internal/cadence/apiv1)
proto:
	GOBIN=$(CURDIR)/$(BIN_DIR)/proto $(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	GOBIN=$(CURDIR)/$(BIN_DIR)/proto $(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	PATH="$(CURDIR)/$(BIN_DIR)/proto:$$PATH" protoc -I $(PROTO_DIR) --go_out=$(PROTO_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_DIR) --go-grpc_opt=paths=source_relative cefas.proto
	PATH="$(CURDIR)/$(BIN_DIR)/proto:$$PATH" protoc -I $(CADENCE_PROTO_DIR) \
		--go_out=. --go_opt=module=github.com/osvaldoandrade/sous $(addprefix --go_opt=,$(CADENCE_GO_PACKAGE)) \
		--go-grpc_out=. --go-grpc_opt=module=github.com/osvaldoandrade/sous $(addprefix --go-grpc_opt=,$(CADENCE_GO_PACKAGE)) \
		$(addprefix uber/cadence/api/v1/,$(CADENCE_PROTO_FILES))

# The real services Sous runs with (Tikti, CefasDB and codeQ), built from the
# releases pinned in hack/stack/versions.env and run as local processes. See
# hack/stack/stack.sh.
.PHONY: stack-up stack-down stack-reset stack-token stack-config test-stack test-stack-long bench-sync
stack-up:
	hack/stack/stack.sh up

stack-down:
	hack/stack/stack.sh down

# Stops the stack and deletes what its services stored.
stack-reset:
	hack/stack/stack.sh reset

stack-token:
	@hack/stack/stack.sh token

# A configuration for the Sous services that uses the running stack.
stack-config:
	@hack/stack/stack.sh config

# Tests against the running stack. They fail, rather than skip, when the
# stack is not up: a stack test that did not run proves nothing. The suite
# takes about a quarter of an hour: Tikti signs in five accounts a minute
# from one address, every installation of the tests signs its consumers in,
# and a test that needs them waits for that.
test-stack:
	env $$(hack/stack/stack.sh env | xargs) go test -tags stack -count=1 -timeout 40m ./test/stack/... ./internal/plugins/messaging/codeq/ ./internal/plugins/persistence/cefasdb/

# The two acceptance tests that take minutes: a function that runs for 400 s
# and a schedule that ticks every minute for ten, with a restart in between.
test-stack-long:
	env $$(hack/stack/stack.sh env | xargs) SOUS_STACK_LONG=1 go test -tags stack -count=1 -timeout 30m -v \
		-run 'TestALongFunctionRunsOnce|TestAScheduleTicksAcrossARestart' ./test/stack/

# The conformance suite of the SDKs (sdk/conformance): a Sous of its own on the
# running stack, with the configuration that stack.sh writes for the suite,
# and the runner of each SDK against it, one after the other: Go, then
# TypeScript, then Rust. CARGO is the cargo of the Rust runner, such as
# CARGO="cargo +1.94.0"; SOUS_CONFORMANCE_RUNNERS chooses the runners and
# SOUS_CONFORMANCE_RUN the scenarios.
CARGO ?= cargo
.PHONY: test-conformance
test-conformance:
	env $$(hack/stack/stack.sh env | xargs) CARGO="$(CARGO)" sdk/conformance/run.sh

# Measures the latency of a synchronous invocation through the gateway on the
# running stack, also of a function whose durability is async, and prints p50,
# p95 and p99. SOUS_BENCH_MAX_P95_MS and SOUS_BENCH_MAX_ASYNC_P95_MS make it
# fail above a limit.
bench-sync:
	@env $$(hack/stack/stack.sh env | xargs) SOUS_STACK_BENCH=1 go test -tags stack -count=1 -v -run TestBenchSyncInvocation ./test/stack/ \
		| grep -E 'bench:|^(ok|FAIL|---)'

# The same measurement, written to test/stack/results/sync.json. The site's
# numbers come from that file, and a test keeps the two equal.
.PHONY: bench-sync-record
bench-sync-record:
	@set -o pipefail; env $$(hack/stack/stack.sh env | xargs) SOUS_STACK_BENCH=1 SOUS_BENCH_RESULT=$(CURDIR)/test/stack/results/sync.json \
		go test -tags stack -count=1 -v -run TestBenchSyncInvocation ./test/stack/ | grep -E 'bench:|^(ok|FAIL|---)'
	$(GO) test -count=1 ./internal/doccheck -run TestTheSiteShowsTheRecordedBenchmark -update-site

# The same services and Sous itself as containers. See deploy/compose/compose.yaml.
COMPOSE := docker compose --env-file hack/stack/versions.env -f deploy/compose/compose.yaml

.PHONY: compose-up compose-down compose-reset compose-credential compose-login test-compose
compose-up:
	$(COMPOSE) up --build --detach --wait

compose-down:
	$(COMPOSE) down

# Stops the containers and deletes their volumes: identities, keys, queues
# and the database.
compose-reset:
	$(COMPOSE) down --volumes

# Prints the API key of the development tenant.
compose-credential:
	@$(COMPOSE) run --rm --no-deps -T setup credential

# Logs the CLI in as the development tenant. The key goes from the container
# to the CLI without touching a file.
compose-login:
	$(GO) build -o $(BIN_DIR)/cs ./cmd/cs-cli
	@set -o pipefail; $(COMPOSE) run --rm --no-deps -T setup credential | \
		$(BIN_DIR)/cs auth login --api-url "http://127.0.0.1:$${SOUS_CONTROL_PORT:-8080}"

# Uses the running Compose stack as a user would: login, publish, invoke.
test-compose:
	deploy/compose/smoke.sh

# A Cadence server for the tests of the Cadence integration: the official
# image on Postgres, with its schema set up and the domain sous-test
# registered. See deploy/compose/cadence.yaml. The stacks above run without
# Cadence.
CADENCE_COMPOSE := docker compose -f deploy/compose/cadence.yaml

.PHONY: cadence-up cadence-down test-cadence
# Waits for the server alone: cadence-domain exits once the domain is
# registered, which up --wait takes for a failure, and the server is healthy
# only when the domain is there.
cadence-up:
	$(CADENCE_COMPOSE) up --detach
	$(CADENCE_COMPOSE) up --detach --wait cadence

# Stops Cadence and deletes its database.
cadence-down:
	$(CADENCE_COMPOSE) down --volumes

# Runs Sous, on the running process stack (make stack-up), against the
# Cadence of make cadence-up: activities, heartbeats, cancellation, retries
# and workflows, end to end. They fail, rather than skip, when either is not
# up.
test-cadence:
	env $$(hack/stack/stack.sh env | xargs) SOUS_CADENCE_ADDR=127.0.0.1:$${SOUS_CADENCE_PORT:-7833} \
		go test -tags stack,cadence -count=1 -timeout 20m -v -run 'TestCadence' ./test/stack/

# From a clone to a function answering: starts the Compose stack, logs bin/cs
# in and publishes and invokes examples/hello. See CONTRIBUTING.md.
.PHONY: quickstart
quickstart:
	hack/quickstart.sh

# Builds the files of a release into dist/ (binaries, SBOMs, checksums) as
# the release workflow does for a tag: make release-build VERSION=v1.2.3
.PHONY: release-build
release-build:
	hack/release/build.sh $(or $(VERSION),v0.0.0-local)
