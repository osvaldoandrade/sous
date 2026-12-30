# Project structure

Sous lives in a single Git repository at `github.com/osvaldoandrade/sous`.
It ships as a single Go module declared in `go.mod`.
Every binary, library, schema, deployment artifact, and roadmap document sits inside that one module.
The single-module layout keeps imports flat, refactors atomic, and the build graph small enough to fit in one `go build ./...` invocation.

The repository follows a deliberately narrow shape.
The top level holds the `go.mod` / `go.sum` pair, a `Makefile` that pins the canonical build, test, and lint targets, an `install.sh` script for one-shot CLI installs, and an `index.html` redirect for the project landing page.
Every other concern — binaries, internal packages, schemas, deployment manifests, product planning, integration tests, and the npm wrapper — sits under a dedicated top-level directory.
New contributors who learn this map can usually predict where a given change belongs before they open an editor.

The rest of this page walks each top-level directory in turn.
Cross-links point at the per-area wiki pages that go deeper.

## `cmd/` — the server and the CLI

Sous builds two Go binaries.
Each has its own `main.go` under `cmd/`.

- **`cmd/cs-server`** is the Sous server.
  One binary does every job of the platform, and the `--roles` flag chooses which of them a process does: `control` (the control-plane API), `gateway` (the HTTP gateway), `invoker` (runs the functions) and `cadence` (polls Cadence).
  The default, `control,gateway,invoker`, is a whole installation in one process.
  The `cadence` role starts only when it is named, and an unknown role name is refused before anything starts.
  `main.go` first calls `worker.RunIfChild()`: a `cs-server` that an invoker started to run a function (`SOUS_FUNCTION_PROCESS=1`) does that and nothing else.
  Otherwise it loads the configuration, builds what the roles share (persistence, messaging, secrets, authentication and metrics), and runs the chosen roles until the process is told to stop.
  When one role fails, the process exits.
  The code of the roles is not here; it lives in `internal/roles/`, described below.

- **`cmd/cs-cli`** is the CLI (`cs`).
  It owns the developer-facing surface: `cs auth login`, `cs fn init`, `cs publish`, `cs invoke`, `cs logs`, `cs schedule create`, `cs doctor`, and the typed error model documented in [Error Codes](Reference-Error-Codes).
  The CLI is the same binary distributed via the npm wrapper.
  `main.go` builds the CLI of `internal/cli` from what the operating system gives the process, and wires the runtimes of `cs fn test`. `stack.go` gives `cs fn test --stack` the services of an installation: it loads the configuration of a server and builds the CefasDB, codeQ and secrets adapters that file names, as `cmd/cs-server/plugins.go` does for the server.

`make build` builds both, as `bin/cs-server` and `bin/cs`, and so does the build step in `.github/workflows/ci.yml`.

The split of the server into roles follows the [Architecture](Operators-Architecture) decomposition into a control plane and a data plane.
The control plane owns lifecycle state and policy.
The data plane owns execution.
An installation that keeps the two apart starts one kind of process with `--roles invoker` and another with `--roles control,gateway`, with the same configuration, in which `cs_invoker_pool.url` tells the second where the first is.

## `internal/` — shared libraries

Everything but the two `main` packages lives under `internal/`.
Go's `internal` rule keeps these packages closed to external consumers.
Third-party code cannot depend on them, so the contract surface stays at the binary level.
Each subdirectory groups a single concern.

### Roles

- **`internal/roles`** holds what the roles share, in `roles.go`: the role names that `--roles` takes, the `Deps` struct with the configuration and the providers of one process, `Serve`, which runs an HTTP listener and lets requests in flight finish for up to 10 seconds when the role stops, and `Ready`, which reports whether the storage and the queue answer.

- **`internal/roles/control`** is the control-plane API.
  It owns publish, lifecycle, audit, signing keys, the subscription API, egress policy, SBOMs, and the workflow determinism linter.
  Every state-changing route lands here and writes to CefasDB.
  A synchronous `:invoke` call runs the function through `invoke.Invoker`; an asynchronous one is published to codeQ.
  `schedules.go` keeps the schedules on codeQ in line with the schedule records, once a minute.
  The package is the largest of the roles and contains the lifecycle contract tests that lock the public CRUD surface.

- **`internal/roles/gateway`** is the public ingress for synchronous invokes.
  It terminates HTTP, checks the caller, applies the tenant rate limit, deduplicates by idempotency key, and then runs the function through `invoke.Invoker`.
  It is intentionally thin — no business logic, just middleware and one call to the invoker.

- **`internal/roles/invoker`** runs the functions.
  Its `Executor` admits an invocation, loads and verifies the bundle, resolves the runtime adapter, applies egress and secrets policy, runs the function, and records the activation.
  It serves two kinds of caller: the roles that have somebody waiting for the answer, which call `Invoke` in the same process or through `POST /internal/v1/invoke`, and its own consumers, which take from codeQ the work that nobody waits for (`queued.go`), the ticks of schedules (`schedules.go`) and the messages of subscriptions (`subscriptions.go`).
  The limits on work in flight, retries and dead letters, sampling, signature verification, and the per-activation parent / root link all live here.

- **`internal/roles/poller`** is the `cadence` role, which bridges Sous activities into a Cadence cluster.
  It polls task lists, decodes payloads through the per-tasklist codec, dispatches DecisionTasks and ActivityTasks, and writes back results with deduplication.
  An activity runs its function through `invoke.Invoker`; workflow handlers run in the poller itself.

- **`internal/invoke`** is how the roles ask for a function to run.
  `Invoker` is the interface, implemented by the invoker's `Executor` when the invoker role is in the same process.
  `Remote` is the client and `Handler` the server of `POST /internal/v1/invoke`, used when the invoker is another process.
  `Installation` is how the processes of one installation recognize each other on that endpoint: by a Tikti access token of the installation's codeQ API key.

Tests live next to the package they test — for example, `internal/roles/control/lifecycle_contract_test.go`.

### Runtime layer

- **`internal/runtime`** is the runtime execution layer.
  `runtime/registry.go` declares the `Handler` and `Executor` interfaces and the `Registry` that holds the runtimes of a program by name, with `Placeholders` for a slot of every runtime the manifest accepts.
  No runtime registers itself: `runtime/wiring.go` declares the `Wiring` every runtime is built from and the `Assembler` that builds a registry from one, and the composition root of each program provides the Assembler (`cmd/cs-server/runtimes.go`) or builds the registry (`cs fn test` in `cmd/cs-cli`).
  The cs-js path is implemented directly on `*Runner` in `runtime/runner.go` and uses Goja for in-process JS evaluation; `runtime.New` wires it with the registry it hands the functions of other runtimes to.
  Egress policy, environment binding, and the import-map enforcement helpers all live here.
  `runtime/limits.go` holds the error types of the limits (`MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed`), the call depth of cs-js, and the hooks through which a runtime learns its memory limit, arms the memory guard of its process and streams its log lines.

- **`internal/runtime/python`** is the cs-python adapter.
  It runs the user's `function.py` as a `python3` subprocess in a per-activation scratch directory.
  The adapter talks to the interpreter over a bridge of two pipes (`bridge.go`, `frame.go`, `protocol.go`): it sends the request, serves the host calls of the module `cs` with the invocation's `runtime.Host` (`dispatch.go`), takes the value of `handler(event, ctx)` as the answer, and reports the outcome back through the standard `ExecutionOutput` shape. The Python side of the bridge is `cs_runtime.py`, and the module `cs` is `cs_module.py`. On Linux the interpreter runs in namespaces of its own (see [Security](Operators-Security#the-runtimes)).

- **`internal/runtime/wasm`** is the cs-wasm adapter.
  It executes wasm bundles through wazero.
  The adapter validates the imported ABI against a stable allowlist (WASI is not registered) and threads the same KV and CodeQ providers that cs-js uses, so key-value and codeQ capabilities behave as in cs-js; it has no host calls for secrets or Cadence.

- **`internal/hostservices`** serves the `cs.kv` and `cs.codeq` calls of functions from the storage and the queue of the platform: the adapters between `persistence.Provider` and `messaging.Provider` and the ports of the runtimes, which hold a function to the keys and the topics of its tenant and refuse the platform's own topics. It also turns the egress policy a tenant stored into what the runtimes hold `cs.http` to.
  The invoker wires its runtimes with them, and so does `cs fn test --stack`, which runs a function on a developer's machine against a real installation: the package exists so that both do it with the same code, and the CLI does not link the invoker role for it (`internal/archtest` refuses a role among what `cmd/cs-cli` links).

- **`internal/worker`** runs functions in processes of their own.
  The invoker's `Executor` uses its `Pool` when `cs_invoker_pool.isolation.mode` is `process`: it keeps spare processes ready, keeps processes that ran a function for the next invocation of the same version, and serves the `cs.kv` and `cs.codeq` calls of the function as the tenant of the invocation.
  `child_unix.go` is the side that runs in the function process, `runtimes_unix.go` the runtimes it builds once, for its first invocation, with the Assembler the program passed to `RunIfChild`, `guard_unix.go` its memory guard, and `limits_unix.go` its limit of processor time; the two sides talk in frames over two pipes (`protocol.go`).
  On systems other than Unix the package reports that it is not supported.

- **`internal/runtime/parity`** is the cross-runtime parity harness.
  It loads JSON fixtures from `test/parity/fixtures/`, dispatches each fixture against every runtime the manifest accepts for which the fixture carries code, through the real runner of that runtime, and fails the build if a runtime drifts from the expected result or from the outcome of the other runtimes. The fixtures carry code for cs-js, cs-python and, for most, cs-wasm.
  See [Parity Harness](Development-Tools-Parity-Harness) for the fixture format.

### Cadence layer

- **`internal/cadence`** holds what the poller and the invoker share about Cadence.
  `cadence/frontend.go` is the port, `cadence.Frontend`: the long polls, the answers and the heartbeats.
  `cadence/codec.go` implements the per-binding payload codecs (JSON, msgpack, raw), and `cadence/heartbeats.go` the per-task rate limit of heartbeats.

- **`internal/cadence/frontend`** is the gRPC client of the Cadence frontend, which implements `cadence.Frontend`.

- **`internal/cadence/apiv1`** is the Go code of the Cadence API (`uber.cadence.api.v1`), generated by `make proto` from the IDL vendored in `internal/cadence/apiv1/idl`.

- **`internal/cadence/workflow`** holds the workflow executor: the workflow API `cs.workflow` and the replay of a run's history for each decision task the poller hands it.

- **`internal/cadence/determinism`** holds the publish-time determinism linter.
  It scans workflow handlers for non-deterministic constructs (random, time, network) and rejects publishes that would replay incorrectly.

### Plugin layer

- **`internal/plugins/authn`** and the Tikti adapter under it implement the principal authentication contract.
  The control plane and gateway consume the resolved principal.
  The plugin layer keeps the wiring swappable.

- **`internal/plugins/persistence`** holds the persistence interface, and `persistence/cefasdb` under it the CefasDB driver.
  The interface describes what every method guarantees; the driver is the only code that knows how records are laid out in tables.
  See [CefasDB](Enabled-Services-CefasDB).

- **`internal/plugins/messaging`** holds the queue interface, and `messaging/codeq` under it the codeQ driver: the provider, built on codeQ's own Go clients (`pkg/producerclient`, `pkg/workerclient` and `pkg/adminclient` of the codeQ module in `go.mod`), and the Tikti token source. Its tests run against a codeQ in the process of the test.
  The work that nobody waits for, the ticks of schedules, the messages of subscriptions, dead letters and audit events all flow through it.
  An invocation whose caller waits does not: it goes straight to an invoker.

- **`internal/plugins/secrets`** ships an in-memory implementation for tests and a Vault adapter for production.
  The secrets resolver is invoked from the invoker before the runtime starts.

- **`cmd/cs-server/plugins.go`** builds the adapter that each `plugins.*.driver` setting names; no package registers itself, and `internal/archtest` holds every import of a concrete adapter to the commands.
  **`cmd/cs-cli/stack.go`** builds the storage, the queue and the secrets driver the same way, for `cs fn test --stack`.
  **`cmd/cs-server/runtimes.go`** does the same for the runtimes: it wires the cs-wasm and cs-python adapters for the invoker role and for the function processes.

### Cross-cutting concerns

- **`internal/signing`** implements ed25519 bundle signing.
  It carries tenant keys, signed payload framing, and signature verification on the publish path.

- **`internal/audit`** is the append-only audit log.
  It defines event types, the recorder, and the persistent sink consumed by the control-plane audit endpoints.

- **`internal/observability`** holds the cross-cutting logging, metrics, tracing, and activation-sampling helpers that every role uses.
  `metrics.go` defines the one set of measurements that a process serves at `/metrics` on each of its listeners.

### Smaller helpers

Other packages under `internal/` follow the same one-concern rule.
`internal/domain` holds the records of the domain (functions, versions, aliases, activations, schedules, bindings), the manifest and its validation, with no dependency outside the standard library and `internal/errors`.
`internal/httpx` holds the error envelope, the HTTP status of each error code and the JSON helpers of the handlers.
`internal/bundle` handles tar extraction and the frozen import map.
`internal/idempotency` carries the dedup machinery.
`internal/limits` holds the per-tenant rate-limit and inflight-semaphore primitives.
`internal/sbom` writes CycloneDX 1.5 documents.
`internal/codeq` holds the filter and the dispatch loop of codeQ subscriptions.
`internal/cli` hosts CLI shared types.
`internal/config` parses the YAML configuration.
`internal/errors` defines the typed `CSError` and the canonical code table.
`internal/scheduler` carries the cron parser that validates schedule expressions, and `queue.go`, which turns a schedule record into the rule by which codeQ produces its ticks; it depends on the domain alone, and the control plane turns the rule into a schedule of the broker. There is no scheduler loop in Sous.
`internal/tikti` gets the access tokens with which Sous calls CefasDB and codeQ.
`internal/testutil` collects shared test helpers.

## `api/` — the public wire contract

`api/` is the v1 contract of the HTTP API, a public package that the SDKs and the CLI import.
It depends on the standard library alone, which `internal/archtest` enforces.
It holds a type for the body of every request and answer of the control plane and the gateway, `api.ErrorCode` with the error codes, the error envelope and `api.List`.
The records of the domain stay internal: the handlers map them to these types in the `wire*.go` files of `internal/roles/control`.
Within v1 the package changes additively only.

`api/openapi` holds `openapi.yaml`, the OpenAPI document of the same contract, its JSON form, and the handler that serves both.
Its tests, with `internal/openapitest`, check every schema against its Go type, every answer of every operation against the type and the statuses its handler answers, every `operationId`, and, in the roles, the routes and the query parameters the handlers read.

## `spec/` — the JSON Schema of the manifest

`spec/cs.function.script.v1.json` is the JSON Schema of `manifest.json`, for authors and their editors.
`spec/spec_test.go` validates the manifests of `examples/` and of the `cs fn init` scaffolds against it, checks that it and `Manifest.Validate` accept and refuse the same variants of them, and that it has every field of `domain.Manifest`.
See [Schemas](Reference-Schemas) for the rendered view.

`spec/wasm/cs_host.h` is the C header of the host ABI of cs-wasm: the imports of `env` with their types, the exports a module provides, the statuses and the constants. The tests of `internal/runtime/wasm` compare it with the host module of the runtime and compile the C function of [Creating Functions: WebAssembly](Creating-Functions-WebAssembly) against it.

## `deploy/` — deployment artifacts

`deploy/` collects everything an operator needs to run Sous in a real environment.

`deploy/helm/code-sous` is the Helm chart used by the Kubernetes path documented in [Deployment: Kubernetes](Operators-Deployment-Kubernetes).
The chart ships one Deployment per role (`cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-cadence-poller`), each running the `cs-server` image with `--roles` set to its role, plus the supporting `ConfigMap`, `NetworkPolicy`, `HorizontalPodAutoscaler`, and `PodDisruptionBudget` templates under `deploy/helm/code-sous/templates/`.

`deploy/codecloud-local.Dockerfile` builds the server image.
The image contains only `/app/cs-server`; the roles of a container are chosen by its arguments.

`deploy/compose` runs Sous and the services it depends on (Tikti, CefasDB and codeQ) as containers, for development.
`compose.yaml` starts one `sous` container with the default roles, and `smoke.sh` is the check behind `make test-compose`.

`deploy/observability` ships the bundled Grafana dashboards, the SLO definitions, and the Prometheus alert rules referenced from [Observability](Operators-Observability).
The two dashboard JSON files (`control-plane.json` and `execution.json`) match the two-plane decomposition.
The `slo.yaml` and `alerts.rules.yaml` files define the burn-rate alerts validated by `make slo-validate` and `make dashboards-validate`.

`deploy/sous-deploy-template` is the reference template for the `sous-deploy` companion repository.
It documents the expected GitHub Actions workflow that builds container images from a pinned `sous` ref and runs `helm upgrade --install` against the chart under `deploy/helm/code-sous`.

## `roadmap/` — product planning

`roadmap/README.md` is the live product roadmap.
It organises work into eight epics (E1 through E8) across three phases (Now, Next, Later).
Each epic has an `epic.md` plus per-task `task-NN.md` files under `e1-v01-hardening/`, `e2-dx-cli/`, `e3-runtimes/`, `e4-triggers/`, `e5-packaging/`, `e6-security/`, `e7-observability/`, and `e8-cadence/`.

The Markdown files are written-once specifications.
GitHub issues are the source of truth for status.
See [Roadmap](Reference-Roadmap) for the rendered view and [Contributors: What to Contribute](Contributors-What-to-Contribute) for entry points.

## `test/` — integration and parity corpora

`test/integration` holds the build-tagged integration suite invoked by `make integration`.
The suite runs only under `-tags=integration`, so the default `go test ./...` stays fast and dependency-free.

`test/parity/fixtures` carries the JSON fixtures consumed by the runtime parity harness, and next to each, in a directory of its name, its function in Python and its module of WebAssembly.
`make test-parity` exercises every runtime against every fixture that carries code for it: cs-js, cs-python when `python3` is installed, and cs-wasm.
See [Parity Harness](Development-Tools-Parity-Harness) for the fixture format.

`test/stack` holds the tests that need the real Tikti, CefasDB and codeQ.
They run under `-tags stack` through `make test-stack`, together with the stack tests of the CefasDB driver, against the services that `make stack-up` builds and starts with `hack/stack/stack.sh`. The same command runs the tests of the codeQ driver, which bring a codeQ of their own and need no stack.
The tests start the server themselves.
Besides the end-to-end path of a user, they cover the roles in separate processes (a refusal with 429 at once, a client that hangs up, 503 without an invoker), retries (a function that fails once with three attempts allowed runs twice and succeeds), a codeQ task created by another producer and answered with the function's result, and a schedule that keeps ticking across a restart. The tests that queue work do not pass in this version: the codeQ of `go.mod` refuses its consumers ([codeQ](Enabled-Services-codeQ#the-consumers-are-refused)).

Two more targets use the same directory and the same running stack.
`make test-stack-long` runs the two acceptance tests that take minutes: a function that runs for 400 seconds and must run once, and a schedule that ticks every minute for ten minutes with a restart in the middle.
`make bench-sync` measures the latency of a synchronous call through the gateway, with functions in processes of their own, with functions inside the invoker, with the invoker apart from the gateway, and with a function whose durability is `async`, and what one durable write of an activation costs; it prints p50, p95 and p99, and setting `SOUS_BENCH_MAX_P95_MS` makes it fail when the p95 of one caller, with functions in processes of their own, is above that limit (`SOUS_BENCH_MAX_ASYNC_P95_MS` for the function whose durability is `async`).

## `npm/cs/` — npm wrapper

`npm/cs` packages the `cs` CLI as an npm module.
It is a thin postinstall shim that downloads the matching prebuilt binary from the GitHub release artifacts and drops it onto `PATH`.

The `package.json` publishes as `@osvaldoandrade/cs`.
The release workflow at `.github/workflows/release.yml` keeps the wrapper version aligned with the Go binary.
A user who runs `npm install -g @osvaldoandrade/cs` ends up with the same binary that a user who runs `install.sh` from the GitHub Release page gets.

## How the pieces fit

The repository's shape mirrors the runtime architecture.
The two-plane split between control and execution shows up as the roles under `internal/roles/`, which one server binary under `cmd/` runs together or apart.
The plugin layer shows up as the swappable namespaces under `internal/plugins/`.
The capability-and-isolation contract shows up as the runtime registry and adapter packages under `internal/runtime/`.
The supply-chain story shows up as `internal/signing`, `internal/sbom`, and the SBOM endpoint on the control plane.

A contributor who needs to make a change does not usually need to touch more than one or two directories.
The exception is a change that crosses the wire — adding a manifest field, changing an envelope schema, introducing a new error code.
Those changes touch `internal/domain`, `internal/errors`, the relevant role, the parity fixtures, and the corresponding wiki page.
The single-module layout makes that fan-out cheap.

For the day-to-day flow — branches, tests, CI, releases — see [Contributors: Resources](Contributors-Resources).
For the bar a new runtime must meet, see [Contributors: Adding a Runtime](Contributors-Adding-a-Runtime).
