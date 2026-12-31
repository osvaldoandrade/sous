# Project structure

This page shows where things are in the Sous repository, so that you can find the code to read or change. The repository is [github.com/osvaldoandrade/sous](https://github.com/osvaldoandrade/sous). The Go code is one module, declared in `go.mod`.

## Where a change goes

Most changes touch one or two directories. Start here:

| You want to change | Look in |
|---|---|
| A rule of publishing, aliases, schedules, bindings or signing keys | The use case in `internal/app/` |
| An API route | `internal/roles/control` or `internal/roles/gateway`, with its types in `api/` and its operation in `api/openapi/openapi.yaml` |
| How a function is admitted, run, retried or recorded | `internal/roles/invoker`, with the rules in `internal/app/invocation` |
| What `cs.*` gives a function | `internal/runtime`, with the contract in `spec/cs.host.v1.json` |
| A manifest field | `internal/domain/manifest.go` and `spec/cs.function.script.v1.json` |
| An error code | `internal/errors/errors.go`, its HTTP status in `internal/httpx/status.go`, and `api/errors.go` |
| A setting | `internal/config` and `config.example.yaml` |
| A `cs` command | `internal/cli` |
| How Sous stores data or uses codeQ | `internal/plugins/persistence/cefasdb` or `internal/plugins/messaging/codeq` |
| Cadence activities or workflows | `internal/roles/poller` and `internal/cadence` |
| Kubernetes deployment | `deploy/helm/code-sous` |
| This wiki | `wiki/` |

A change that callers can see touches more: the code, the contract that describes it (`api/` or `spec/`), often the [parity fixtures](Development-Tools-Parity-Harness), and the wiki page. Tests compare these with each other, so a missing part fails `make test`.

## Top-level directories

| Directory | Content |
|---|---|
| `cmd/` | The two programs: the server and the CLI |
| `internal/` | The code of both, closed to other modules |
| `api/` | The types and the OpenAPI document of the HTTP API |
| `client/` | The Go SDK. The CLI is built on it |
| `sdk/` | The TypeScript and Rust SDKs, the packages for function authors, and the conformance suite |
| `spec/` | The contracts of functions: manifest schema, host contract, WebAssembly ABI |
| `examples/` | Functions that you can publish |
| `test/` | Integration, stack and parity tests |
| `deploy/` | Helm chart, container image, Compose stack, dashboards and alerts |
| `hack/` | Scripts: the local stack, the quickstart and the release build |
| `npm/cs/` | The npm package of the CLI |
| `roadmap/` | The product roadmap |
| `wiki/` | The source of these pages |

At the root, the `Makefile` has the build, test and lint targets. `install.sh` builds the CLI from source and installs it. `index.html` is the project's site.

## `cmd/`: the server and the CLI

`make build` builds both programs, as `bin/cs-server` and `bin/cs`.

### `cmd/cs-server`

One binary does every job of the platform. The `--roles` flag chooses which **roles** a process has: `control`, `gateway`, `invoker` and `cadence`. The default is `control,gateway,invoker`. An unknown role name stops the process before anything starts. [Architecture](Operators-Architecture) explains the roles and how to run them in separate processes.

| File | What it does |
|---|---|
| `main.go` | Loads the configuration, builds what the roles share and runs the roles. If one role fails, the process exits |
| `plugins.go` | Builds the adapter that each `plugins.*.driver` setting names |
| `runtimes.go` | Builds the cs-python and cs-wasm runtimes |

The server also starts itself as a child process, to run a function or to isolate a Python interpreter. `main` checks for these two cases first (`python.RunIfSandbox`, `worker.RunIfChild`). Such a process does that one job and never reads the configuration.

### `cmd/cs-cli`

The `cs` CLI. `main.go` connects `internal/cli` to the operating system and builds the runtimes of `cs fn test`. `stack.go` builds the storage, queue and secrets adapters for `cs fn test --stack`, from a server's configuration file.

## `internal/`: the shared code

### How dependencies point

Dependencies point inwards: adapters depend on use cases, and use cases depend on the domain. `internal/archtest` fails the tests when an import breaks one of these rules:

| Package | May depend on |
|---|---|
| `internal/domain` | The standard library and `internal/errors`. Nothing of HTTP |
| `internal/app` | The domain, other use cases, and packages without I/O such as `internal/bundle` and `internal/signing`. Nothing of HTTP |
| `api`, `client` | The standard library and `api` |
| `internal/cli` | `api`, `client`, the cs-js runtime and packages without I/O. No server role |
| A role | Not on another role |
| Concrete adapters (CefasDB, codeQ, Tikti, Vault) and the cs-python and cs-wasm runtimes | Only a program under `cmd/` puts them together |

No adapter or runtime registers itself. The programs under `cmd/` build each one and pass it on.

### Domain and use cases

| Package | Content |
|---|---|
| `internal/domain` | The records (function, version, alias, activation, schedule, binding), the manifest and its validation |
| `internal/errors` | The error type `CSError` and every error code |
| `internal/app` | The use cases, one package each: `functions`, `publish`, `aliases`, `schedules`, `subscriptions`, `cadence` (worker bindings), `signing`, `egress`, `audit`, `activations`, `invocation` (the rules of running a function) and `paging` |

### Roles

| Package | Role |
|---|---|
| `internal/roles` | What the roles share: their names, the dependencies of a process (`Deps`) and `Serve`, which lets requests in flight finish for `server.shutdown_grace_ms` when the process stops |
| `internal/roles/control` | The control plane: HTTP handlers over the use cases. The `wire*.go` files map records to the types of `api`. Once a minute it brings the schedules on codeQ in line with the stored records |
| `internal/roles/gateway` | The HTTP gateway: checks the caller, applies the rate limits, handles `Idempotency-Key` and passes the call to an invoker |
| `internal/roles/invoker` | Runs functions. Its `Executor` admits an invocation, loads and verifies the bundle, resolves secrets and egress policy, runs the function and records the activation. It also takes queued work from codeQ: `queued.go`, `schedules.go`, `subscriptions.go` |
| `internal/roles/poller` | The `cadence` role: polls Cadence, runs activities through the invoker and workflows in its own process |
| `internal/invoke` | How a role calls the invoker: directly in the same process, or over `POST /internal/v1/invoke` in another one. `Installation` checks that the caller belongs to the same installation |

Tests are next to the code they test. `internal/roles/control/lifecycle_contract_test.go` fixes the behavior of functions, drafts, versions and aliases that [Entity State Machines](Reference-Entity-State-Machines) describes.

### Runtimes

| Package | Content |
|---|---|
| `internal/runtime` | The runtime registry, the cs-js runtime (`runner.go`), and `Host`, which serves the host calls of every runtime and checks them against the manifest |
| `internal/runtime/python` | cs-python: runs `function.py` in a `python3` process and talks to it over two pipes. On Linux the interpreter has [namespaces of its own](Operators-Security#the-runtimes) |
| `internal/runtime/wasm` | cs-wasm: runs a module in wazero and accepts only known imports |
| `internal/runtime/egress` | The per-tenant policy for outbound requests |
| `internal/runtime/types` | The type declarations that `cs fn init` writes for editors |
| `internal/runtime/parity` | The [parity harness](Development-Tools-Parity-Harness), which runs the same fixtures on every runtime |
| `internal/worker` | Runs functions in their own processes when `cs_invoker_pool.isolation.mode` is `process`. Works on Unix only |
| `internal/hostservices` | Connects `cs.kv`, `cs.codeq` and the Cadence calls to the platform's storage, queue and Cadence. The invoker and `cs fn test --stack` both use it |

[Adding a Runtime](Contributors-Adding-a-Runtime) explains how these fit together.

### Cadence

| Package | Content |
|---|---|
| `internal/cadence` | The port to Cadence (`Frontend`), the payload codecs (JSON, msgpack, raw) and the rate limit of heartbeats |
| `internal/cadence/frontend` | The gRPC client of Cadence |
| `internal/cadence/apiv1` | Generated Go code of the Cadence API. `make proto` writes it again |
| `internal/cadence/workflow` | The workflow API `cs.workflow` and the replay of a run's history |
| `internal/cadence/determinism` | The [determinism linter](Development-Tools-Determinism-Linter), which checks workflows at publish |

### Plugins

Each plugin is an interface with one or more drivers. The driver is chosen in the configuration.

| Package | Drivers |
|---|---|
| `internal/plugins/authn` | `tikti` |
| `internal/plugins/persistence` | `cefasdb`, the only code that knows how records are laid out in tables |
| `internal/plugins/messaging` | `codeq`, built on codeQ's own Go clients |
| `internal/plugins/secrets` | `memory` for development, `vault` for production |

### Other packages

| Package | Content |
|---|---|
| `internal/audit` | The audit events and their sinks |
| `internal/authz` | Who calls the API and what they may do |
| `internal/bundle` | Canonical bundles and the frozen import map |
| `internal/cache` | What a process keeps in memory of what it reads from storage |
| `internal/cli` | The commands of `cs`, its profiles, its output formats and the templates of `cs fn init` |
| `internal/codeq` | The filter and the dispatch loop of subscriptions |
| `internal/config` | Reads and checks the YAML configuration |
| `internal/doccheck` | Checks the links, commands and identifiers in the documentation |
| `internal/httpx` | The error envelope, the HTTP status of each code, and JSON helpers |
| `internal/idempotency` | The records behind `Idempotency-Key` |
| `internal/limits` | The default sizes and quotas |
| `internal/observability` | Logs, metrics, traces and activation sampling |
| `internal/openapitest` | Checks the OpenAPI document against the handlers |
| `internal/ratelimit` | The request rate per tenant and per function |
| `internal/sbom` | Writes CycloneDX 1.5 documents |
| `internal/scheduler` | Checks cron rules and turns a schedule into its rule on codeQ. Sous has no scheduler loop |
| `internal/signing` | Ed25519 signing and verification of versions |
| `internal/testutil` | Test doubles. Only tests may import it |
| `internal/tikti` | Gets the access tokens that Sous uses on CefasDB and codeQ |
| `internal/version` | The version, commit and date of the build |

## `api/`: the HTTP API

`api/` has a Go type for the body of every request and response, the error codes and the error envelope. The CLI and the Go SDK import it. Version 1 changes only by addition.

`api/openapi/openapi.yaml` describes the same API. After you change it, write its JSON form:

```bash
go test ./api/openapi -run TestTheJSONIsTheYAML -update
```

Tests check the document against the Go types and against the routes, statuses and query parameters of the handlers.

## `client/` and `sdk/`: the SDKs

`client/` is the Go SDK, `sdk/typescript` the TypeScript one and `sdk/rust` the Rust one. The three follow one design, `sdk/README.md`. `sdk/conformance` runs the same scenarios through each of them against the real services (`make test-conformance`).

`sdk/function` is different: it holds packages for the code of a function, one per runtime. See [Clients](Developers-Clients) for how to use the SDKs.

## `spec/`: the contracts of functions

| File | What it describes |
|---|---|
| `cs.function.script.v1.json` | The JSON Schema of `manifest.json`. See [Schemas](Reference-Schemas) |
| `cs.host.v1.json` | What the platform gives a function: `ctx`, events, host calls and errors. See [Host Contract](Reference-Host-Contract) |
| `wasm/cs_host.h` | The C header of the cs-wasm imports and exports |

Tests keep each file equal to the code. For example, `spec/spec_test.go` checks that the schema and `Manifest.Validate` accept and reject the same manifests.

## `test/`: tests that need more than one package

| Directory | Run with | Needs |
|---|---|---|
| `test/parity/fixtures` | `make test-parity` | `python3` for the cs-python cells, which are skipped without it |
| `test/stack` | `make test-stack` | The services of `make stack-up` |
| `test/stack`, Cadence tests | `make test-cadence` | `make stack-up` and `make cadence-up` |
| `test/integration` | `make integration` | A running Sous. `integration_test.go` names the environment variables for its URL, tenant, namespace and token |

The stack tests start the server themselves. They cover what unit tests cannot: roles in separate processes, retries through codeQ, subscriptions, and schedules that keep ticking across a restart. [Contributors: Resources](Contributors-Resources) lists every test command.

## `deploy/`: running Sous

| Path | Content |
|---|---|
| `helm/code-sous` | The Helm chart. One Deployment per role, plus its ConfigMap, NetworkPolicy, HorizontalPodAutoscaler and PodDisruptionBudget. See [Deployment: Kubernetes](Operators-Deployment-Kubernetes) |
| `codecloud-local.Dockerfile` | The server image. It contains only `/app/cs-server` |
| `compose` | Sous, Tikti, CefasDB and codeQ as containers, and a separate Cadence for tests. See [Local Stack](Operators-Deployment-Docker-Compose) |
| `observability` | Two Grafana dashboards, the SLO definitions and the Prometheus alerts. See [Observability](Operators-Observability) |
| `sous-deploy-template` | An example of a deployment repository: a GitHub Actions workflow that builds images from a pinned Sous and runs `helm upgrade --install` |

## `roadmap/`: the plan

`roadmap/README.md` lists eight epics, E1 to E8. Each has a directory with an `epic.md` and one `task-NN.md` per task. The files are written once; GitHub issues hold the current status. See [What to Contribute](Contributors-What-to-Contribute).

## `npm/cs/`: the npm package of the CLI

`npm/cs` publishes as `@osvaldoandrade/cs`. Its postinstall script downloads the `cs` binary for your platform from the matching GitHub Release and checks its SHA-256. A mismatch fails the installation.

## Next steps

- [Contributors: Resources](Contributors-Resources): how to build, test and open a pull request.
- [What to Contribute](Contributors-What-to-Contribute): ideas for a first change.
- [Architecture](Operators-Architecture): how the roles work together at run time.
- [Adding a Runtime](Contributors-Adding-a-Runtime): what a new language needs.
