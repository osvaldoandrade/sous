# Developers: Prerequisites

Sous is an execution layer that runs on a small set of other services. Before a developer can publish a function and invoke it end-to-end, the workstation must be able to compile the Sous server and the CLI, run the infrastructure dependencies that the server expects to find on localhost, and present a valid Tikti identity at every call site.

This page walks through each prerequisite, explains why Sous depends on it, and ends with the commands that start the local stack. Items marked optional may be deferred until the developer first needs them.

The intended audience is a contributor or an early integrator running the platform on their own machine. Production operators who deploy Sous to Kubernetes should also read [Deployment Kubernetes](Operators-Deployment-Kubernetes); the dependency list there is the same, but the operational shape — TLS, replicated codeQ, hardened Tikti, Vault HA, database backups — is different.

## Go toolchain

Sous is a Go monorepo. The top-level `go.mod` pins `go 1.26.12`, which means the toolchain version on the developer machine must satisfy that minimum.

Older toolchains either refuse the module or download the pinned release on first use, depending on the `GOTOOLCHAIN` setting. The pin tracks a patched Go release because the standard library is part of what `govulncheck` scans in CI. Install Go 1.26 or newer from the upstream distribution, confirm with `go version`, and make sure `$GOPATH/bin` is on the shell `PATH` so the `cs` CLI ends up runnable after `make build`.

Sous does not require CGO. The default toolchain configuration is sufficient. A developer who has previously set `CGO_ENABLED=1` for unrelated projects may continue to do so; the build will still produce static binaries because none of the imported packages link against C libraries.

The Makefile target `make build` is the canonical way to produce the server and the CLI. It builds `cs-server` and the `cs` CLI binary into the `bin/` directory at the repository root. One server binary does every job of the platform: its `--roles` flag chooses whether a process is the control plane (`control`), the HTTP gateway (`gateway`), the invoker that runs functions (`invoker`), the Cadence poller (`cadence`), or several of them. The default, `control,gateway,invoker`, is a whole installation in one process.

## Local dependencies

Three services need to run alongside the server: CefasDB for storage, Tikti for identity, and codeQ for queued work. `make stack-up` builds them from what `hack/stack/versions.env` pins, a release of Tikti and of CefasDB and the codeQ whose Go clients Sous is built with, the one in `go.mod`, and runs them as local processes. No container runtime is needed.

Besides Go, `make stack-up` needs these tools on the `PATH`: `git`, `redis-server`, `openssl`, `curl` and `python3`.

### CefasDB

CefasDB is the database of Sous. It holds functions, drafts, versions, aliases, activations, trigger bindings, and what functions store through `cs.kv`. The local one listens on `127.0.0.1:18083` (gRPC) and `127.0.0.1:18084` (HTTP) and keeps its data in `.stack/run/cefasdb`. Like in production, it accepts only access tokens that Tikti issued. [CefasDB](Enabled-Services-CefasDB) describes a production installation.

### Tikti and codeQ

codeQ is the task queue for the work that nobody waits for: API calls in async mode, the ticks of schedules, which codeQ's own cron produces, and the messages of the topics that functions subscribe to. The invoker leases this work, runs the function and answers the task. In this version that codeQ refuses the consumers of the invoker, so queued work is created and waits ([codeQ](Enabled-Services-codeQ#the-consumers-are-refused)). An invocation whose caller waits, such as an HTTP request, does not pass through codeQ. Tikti issues the access tokens that the CLI presents to Sous and that Sous presents to codeQ and CefasDB. The topics and messages are documented under [codeQ Topics](Event-Sources-codeQ-Topics).

Tikti listens on `127.0.0.1:18081` and codeQ on `127.0.0.1:18082`, with its gRPC streams for workers and producers on `18085` and `18086`. The stack also starts a Redis on port 16379, which is Tikti's own storage. Topics need no setup; a topic exists as soon as something publishes to it.

## A Tikti tenant and bearer token

Sous delegates all identity decisions to Tikti. The platform never issues credentials of its own, never stores passwords, and never trusts an unverified principal.

Every authenticated request that reaches the control plane or the HTTP gateway carries a bearer token that the server verifies with Tikti's published signing keys. The token's claims shape the principal record (`sub`, `tenant`, `roles[]`) used downstream by authorization checks.

`make stack-up` provides this for local development. It creates the tenant `acme-dev` and a user whose tokens carry the actions the developer plans to exercise — `cs:function:create`, `cs:function:publish`, `cs:function:invoke:http`, and so on, as described in [Tikti IAM](Enabled-Services-Tikti-IAM). `make stack-token` prints an access token for that user. `make stack-up` also writes an API key of the tenant, with the same actions, to `.stack/run/sous-acme-dev.credential`; the CLI logs in with that key.

A team that already operates Tikti centrally can use it instead: set `plugins.authn.tikti.issuer_url` and `audience` to the team's installation, and have an administrator of a tenant there create an API key for that audience. CefasDB and codeQ must then trust the same Tikti.

The CLI command `cs auth login --credential-file <file>` exchanges the key for an access token at Tikti, asks the control plane whether it accepts the token, and then stores the session in `auth.json` under the user's configuration directory (`$XDG_CONFIG_HOME/code-sous/` on Linux, `~/Library/Application Support/code-sous/` on macOS) for reuse by subsequent commands. The CLI replaces the token before it expires. The key and the token are held only on the developer's workstation, in a file that only the user can read; the key goes only to Tikti, and the server never persists the token.

## Optional: Cadence cluster

Sous integrates with Cadence through the Cadence poller, the `cadence` role of `cs-server`. The poller long-polls for Activity tasks bound to registered tasklists and hands each one straight to an invoker, where it becomes a regular activation. The role is not among the defaults: a process has it only when `--roles` names it.

A developer who is only exploring HTTP and schedule triggers can skip Cadence entirely; the rest of the stack runs cleanly without Cadence on the network.

The poller speaks the gRPC API of the Cadence frontend (`uber.cadence.api.v1`, port 7833) at the address in `cs_cadence_poller.cadence.addr`, with the Go code that `make proto` generates from the official IDL. For development, `make cadence-up` starts a Cadence server with Postgres in Docker Compose and registers the domain `sous-test`; `make cadence-down` stops it. The settings of the poller itself live under `cs_cadence_poller` in `config.example.yaml`; domain, tasklist, worker identity and poller counts are part of each worker binding.

The integration story, including how Activity Type maps to a Sous function ref, is described end-to-end in [Cadence Integration](Event-Sources-Cadence-Activities).

## Optional: HashiCorp Vault for secrets

Sous loads function secrets through a pluggable provider interface. The default driver is `memory`, which reads from a seed map embedded in `config.yaml` and is sufficient for unit tests and local exploration.

A second driver, `vault`, delegates secret resolution to a HashiCorp Vault cluster's KV v2 engine and is the recommended path for production.

A developer who wants to validate their Vault integration locally should run the official `vault` container in dev mode, populate a few paths under the configured `kv_mount`, export `VAULT_TOKEN`, and flip `plugins.secrets.driver` to `vault` in `config.yaml`. The Vault wiring, including how an entry like `STRIPE_KEY=payments/stripe_key` in the secrets of a version's configuration is resolved at activation time, is documented under [Security](Operators-Security).

## Optional: A modern editor

Functions on Sous ship as bundles of two files: `manifest.json` and the entry file of the runtime. For `cs-js` and `cs-python` the entry file is plain text (`function.js`, `function.py`) that the runtime parses on demand, so there is no build step and any editor that produces UTF-8 is sufficient. A `cs-wasm` function ships a compiled `module.wasm`, so it needs the toolchain of its source language (for example Rust or TinyGo) to build the module.

Many developers reach for VS Code with the built-in JavaScript language service because it surfaces syntax issues before `cs fn test` is invoked. `cs-python` (the host's `python3`, which `cs fn test` also needs on the `PATH`) and `cs-wasm` are described under [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly), next to [JavaScript](Creating-Functions-JavaScript).

## Sizing the local stack

The local stack is sized for a single developer machine. Sous itself is one `cs-server` process with the control plane, the HTTP gateway and the invoker; next to it run Tikti with its Redis, CefasDB and codeQ.

A workstation with 8 GB of free RAM has substantial headroom. CPU usage is negligible at rest and bursts only while functions execute.

## Ports the local stack expects to own

Before starting the stack, a developer should confirm that nothing on the workstation already holds these ports:

- `16379` — Redis, the storage of the local Tikti.
- `18081` — Tikti.
- `18082` — codeQ.
- `18083` — CefasDB (gRPC).
- `18084` — CefasDB (HTTP).
- `18085` — codeQ's stream for workers.
- `18086` — codeQ's stream for producers.
- `8080` — the control plane's HTTP API.
- `8081` — the HTTP gateway.
- `8082` — the invoker: health, metrics, and the internal endpoint that the other roles call when the invoker runs in another process.
- `8084` — the Cadence poller's health and metrics, only when the `cadence` role is started.

Each role keeps its own listener, also when one process has several roles, and each listener serves `/healthz`, `/readyz` and `/metrics`. Nothing listens on `8083` any more: it was the port of the scheduler, which no longer exists. The ports of the server can be changed in the configuration (`cs_control.http.addr`, `cs_http_gateway.http.addr`, `cs_invoker_pool.http.addr` and `cs_cadence_poller.http.addr`). `SOUS_STACK_REDIS_PORT`, `SOUS_STACK_TIKTI_PORT`, `SOUS_STACK_CODEQ_PORT`, `SOUS_STACK_CEFASDB_PORT` and `SOUS_STACK_CEFASDB_HTTP_PORT` change those of the stack; the addresses in the configuration must match.

## Network egress from user code

Once the local stack is up, function code that calls outbound HTTP needs a path out. The runtime's egress story is gated by the manifest's capability list (`capabilities.http.allowHosts`), and by the tenant's egress policy when it has one; a `cs.http.fetch` to a host outside the list is denied at the runtime layer regardless of network topology. A `cs-python` function has no `cs.http` at all, and its audit hook refuses socket connections.

A developer who wants to test a function that hits a third-party API should expect the workstation to need standard outbound HTTPS access on the usual ports. There is no inbound port mapping required for the function to make outbound calls.

## Quickstart: bring up the dependency stack

With the tools above installed and the repository checked out, a developer can start the local infrastructure with one command from the repository root:

```bash
make stack-up
```

It builds Tikti, CefasDB and codeQ on its first run, which takes a few minutes, starts them, and creates the development tenants. It ends with one line for each service that is ready.

Then write the configuration that connects the Sous server to this stack:

```bash
make stack-config
```

It prints the path of the file, `.stack/run/sous.yaml`.

A developer who needs to reset the local state — for example after experimenting with publish-time signing — can tear everything down and start fresh:

```bash
make stack-reset
make stack-up
make stack-config
```

`make stack-reset` stops the stack and removes `.stack/run`, which wipes the functions, versions and activations, the queues, the accounts and their keys. The API key of the CLI is one of those keys, so log in again with the new credential file afterwards. The Sous server itself keeps no on-disk state.

A stack that was created by an older version of `hack/stack/stack.sh` must be reset once, because its `sous` client in Tikti does not accept API keys; `make stack-up` says so when that is the case. A stack that was created before Sous moved to codeQ v0.6 must be reset as well: the client of its API key for the installation's queues does not allow the scope `codeq:schedules:manage`, which the key now has in place of `codeq:admin`, and Tikti cannot change a client. `make stack-up` stops and says that Tikti gave no API key. A stack that was created before Sous moved to codeQ's Go clients must be reset too: the codeQ it builds now does not take the data of the one before.

After that, the workstation is ready for the server described in [Developers Getting Started](Developers-Getting-Started). The next page, [Developers Using Sous](Developers-Using-Sous), explains the mental model behind the addressing scheme and identity flow before the first function is published.

## Verifying the dependency stack

A developer who wants to sanity-check the stack before bringing up the server can do so with a few short commands that exercise the network paths the server will use.

To confirm that Tikti, CefasDB and codeQ answer, and that Tikti issues tokens:

```bash
curl -fsS http://127.0.0.1:18081/readyz
curl -fsS http://127.0.0.1:18084/readyz
curl -fsS -o /dev/null http://127.0.0.1:18082/metrics && echo codeQ is up
make -s stack-token
```

If these commands succeed, the server started in [Developers Getting Started](Developers-Getting-Started) will find its dependencies on first connect. Its own `/readyz` then confirms that CefasDB and codeQ accept the installation's credentials.

## Common pitfalls

A small number of issues come up repeatedly when a developer brings the stack up for the first time:

- **Wrong Go version.** Builds fail with confusing errors about `slog` or `errors.Is`. The fix is to install Go 1.26 or newer.
- **Port already in use.** `make stack-up` stops with `port ... is in use by another process`. The fix is either to free the port or to choose another one.
- **Stack not running.** `/readyz` of the server returns an error that names the dependency: `CS_STORAGE_UNAVAILABLE` (CefasDB), `CS_CODEQ_UNAVAILABLE` or `CS_IDENTITY_UNAVAILABLE` (Tikti). The fix is to start it with `make stack-up`.
- **Expired token.** A session created with an API key replaces its token before it expires, so this happens only with a token obtained in another way. After a login with `--token`, commands stop with `the access token expired at ...`; a token passed to `curl` by hand is answered `CS_AUTHN_EXPIRED_TOKEN`. The fix is to log in with the API key, `cs auth login --credential-file .stack/run/sous-acme-dev.credential`, and to take tokens for `curl` from `cs auth token`.
- **Wrong tenant.** The tenant of a session is the tenant of its API key, and `cs auth whoami` prints it. `cs auth login --tenant <tenant>` fails when the key belongs to another tenant, and a request whose URL names another tenant is answered `CS_AUTHZ_RESOURCE_MISMATCH`. The fix is to log in with a key of the intended tenant; for the local stack that is `acme-dev`.

These pitfalls are covered in more detail under [Runbooks](Operators-Runbooks), which doubles as a quick-reference once the stack is in routine use.
