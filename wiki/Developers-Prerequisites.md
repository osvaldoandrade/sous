# Developers: Prerequisites

Sous is a multi-service execution layer. Before a developer can publish a function and invoke it end-to-end, the workstation must be able to compile the Go binaries that make up the control plane and data plane, run a small set of infrastructure dependencies that those binaries expect to find on localhost, and present a valid Tikti identity at every call site.

This page walks through each prerequisite, explains why Sous depends on it, and ends with the commands that start the local stack. Items marked optional may be deferred until the developer first needs them.

The intended audience is a contributor or an early integrator running the platform on their own machine. Production operators who deploy Sous to Kubernetes should also read [Deployment Kubernetes](Deployment-Kubernetes); the dependency list there is the same, but the operational shape — TLS, replicated codeQ, hardened Tikti, Vault HA — is different.

## Go toolchain

Sous is a Go monorepo. The top-level `go.mod` pins `go 1.26.12`, which means the toolchain version on the developer machine must satisfy that minimum.

Older toolchains either refuse the module or download the pinned release on first use, depending on the `GOTOOLCHAIN` setting. The pin tracks a patched Go release because the standard library is part of what `govulncheck` scans in CI. Install Go 1.26 or newer from the upstream distribution, confirm with `go version`, and make sure `$GOPATH/bin` is on the shell `PATH` so the `cs` CLI ends up runnable after `make build`.

Sous does not require CGO. The default toolchain configuration is sufficient. A developer who has previously set `CGO_ENABLED=1` for unrelated projects may continue to do so; the build will still produce static binaries because none of the imported packages link against C libraries.

The Makefile target `make build` is the canonical way to produce the daemons and the CLI. It builds `cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-scheduler`, `cs-cadence-poller`, and the `cs` CLI binary into the `bin/` directory at the repository root.

## Local dependencies

Three services need to run alongside the daemons: KVRocks for storage, Tikti for identity, and codeQ for queued work. KVRocks runs in a container defined by the repository's `docker-compose.yml`. Tikti and codeQ are built from source and run as local processes by `make stack-up`.

### KVRocks

KVRocks is a Redis-protocol-compatible key-value store that persists to disk and supports replication. Sous uses it as the canonical store for tenants, namespaces, functions, drafts, versions, aliases, activations, and trigger bindings.

The design intentionally targets the Redis TCP wire because every Go and node client already understands it, and because KVRocks gives the platform two properties that an in-memory Redis cannot: durable writes that survive restarts, and predictable space accounting for bundles and activations.

The local image binds `localhost:6666` and uses an unauthenticated config suitable for development only. Production deployments are expected to enable password authentication and to front KVRocks with a TLS-terminating proxy; both are configured under `plugins.persistence.kvrocks.auth` in `config.example.yaml`.

### Tikti and codeQ

codeQ is the task queue between the trigger services and `cs-invoker-pool`: the former publish `InvocationRequest` envelopes to it, and the latter leases them, runs the function and answers. Tikti issues the access tokens that the CLI presents to Sous and that Sous presents to codeQ. The topics and messages are documented under [codeQ Topics](Event-Sources-codeQ-Topics).

`make stack-up` builds the releases pinned in `hack/stack/versions.env` and starts them on `127.0.0.1:18081` (Tikti) and `127.0.0.1:18082` (codeQ), with a Redis for Tikti on port 16379. Besides Go it needs these tools on the `PATH`: `git`, `redis-server`, `openssl`, `curl` and `python3`. Topics need no setup; a topic exists as soon as something publishes to it.

### Docker runtime

KVRocks is the only container. Docker Engine 20.10 or newer (with the `docker compose` plugin) is sufficient. On Linux a developer may use any compatible runtime that honours `docker-compose.yml` semantics.

macOS and Windows developers typically run Docker Desktop or Rancher Desktop; both have been observed to work with the bundled image. Resource defaults that ship with those products (2 CPU, 4 GB RAM) are enough for the local stack; the daemons themselves add only a few hundred megabytes of resident memory each.

## A Tikti tenant and bearer token

Sous delegates all identity decisions to Tikti. The platform never issues credentials of its own, never stores passwords, and never trusts an unverified principal.

Every authenticated request that reaches `cs-control` or `cs-http-gateway` carries a bearer token that one of those daemons verifies with Tikti's published signing keys. The token's claims shape the principal record (`sub`, `tenant`, `roles[]`) used downstream by authorization checks.

`make stack-up` provides this for local development. It creates the tenant `acme-dev` and a user whose tokens carry the actions the developer plans to exercise — `cs:function:create`, `cs:function:publish`, `cs:function:invoke:http`, and so on, as described in [Tikti IAM](Enabled-Services-Tikti-IAM). `make stack-token` prints an access token for that user.

A team that already operates Tikti centrally can use it instead: set `plugins.authn.tikti.issuer_url` and `audience` to the team's installation, and obtain an access token for a tenant there. codeQ must then trust the same Tikti.

The CLI command `cs auth login --tenant <t> --token <bearer>` then writes the credentials into `$XDG_CONFIG_HOME/code-sous/auth.json` for reuse by subsequent commands. The token is held only on the developer's workstation; the daemons never persist it.

## Optional: Cadence cluster

Sous integrates with Cadence as a workflow source through `cs-cadence-poller`. The poller long-polls a Cadence frontend for Activity tasks bound to registered tasklists and dispatches them through codeQ to the invoker pool, where each task becomes a regular activation.

A developer who is only exploring HTTP and schedule triggers can skip Cadence entirely; the rest of the stack runs cleanly without a Cadence frontend on the network.

For developers who do plan to exercise the Cadence path, the recommended setup is the upstream `ubercadence/cadence` Docker image (or the maintained `uber/cadence-server` derivative), exposed on `localhost:7933`. The configuration knobs that `cs-cadence-poller` consumes — domain, tasklist, worker identity, poller counts — live under `cs_cadence_poller` in `config.example.yaml`.

The integration story, including how Activity Type maps to a Sous function ref and how heartbeats translate into log chunks, is described end-to-end in [Cadence Integration](Cadence-Integration).

## Optional: HashiCorp Vault for secrets

Sous loads function secrets through a pluggable provider interface. The default driver is `memory`, which reads from a seed map embedded in `config.yaml` and is sufficient for unit tests and local exploration.

A second driver, `vault`, delegates secret resolution to a HashiCorp Vault cluster's KV v2 engine and is the recommended path for production.

A developer who wants to validate their Vault integration locally should run the official `vault` container in dev mode, populate a few paths under the configured `kv_mount`, export `VAULT_TOKEN`, and flip `plugins.secrets.driver` to `vault` in `config.yaml`. The Vault wiring, including how a manifest entry like `STRIPE_KEY=payments/stripe_key` is resolved at activation time, is documented under [Security](Security).

## Optional: A modern editor

Functions on Sous today ship as plain text bundles — `function.js` plus `manifest.json` — that the runtime parses on demand. There is no build step. Any editor that produces UTF-8 JavaScript is sufficient.

Many developers reach for VS Code with the built-in JavaScript language service because it surfaces syntax issues before `cs fn test` is invoked. Future runtimes (`cs-python`, `cs-wasm`) are described under [Runtime cs-js](Runtime-cs-js) and the language-specific pages that follow, but they share the same "text bundle, no build" contract.

## Sizing the local stack

The local stack is sized for a single developer machine. Approximate resident footprints when idle:

- `kvrocks` container: 80–150 MB.
- `cs-control`: 30–60 MB.
- `cs-http-gateway`: 30–50 MB.
- `cs-invoker-pool`: 60–120 MB (grows with cached bundles; the cache cap is `cs_invoker_pool.cache.bytes_max` in `config.example.yaml`).
- `cs-scheduler`: 20–40 MB.

A workstation with 8 GB of free RAM has substantial headroom. CPU usage is negligible at rest and bursts only while functions execute.

## Ports the local stack expects to own

Before starting the stack, a developer should confirm that nothing on the workstation already holds these ports:

- `6666` — KVRocks (Redis wire).
- `16379` — Redis, the storage of the local Tikti.
- `18081` — Tikti.
- `18082` — codeQ.
- `8080` — `cs-control` HTTP API.
- `8081` — `cs-http-gateway` HTTP API.
- `8082` — `cs-invoker-pool` health and metrics.
- `8083` — `cs-scheduler` health and metrics.
- `8084` — `cs-cadence-poller` health and metrics.

The daemons' ports can be changed in the configuration, except `8083` and `8084`, which are fixed. The compose file is editable for the KVRocks port, and `SOUS_STACK_REDIS_PORT`, `SOUS_STACK_TIKTI_PORT` and `SOUS_STACK_CODEQ_PORT` change the others; the addresses in the configuration must match.

## Network egress from user code

Once the local stack is up, function code that calls outbound HTTP needs a path out. The runtime's egress story is gated by the manifest's capability list (`net.fetch.allowed_hosts[]`); a function with no such capability is denied at the runtime layer regardless of network topology.

A developer who wants to test a function that hits a third-party API should expect the workstation to need standard outbound HTTPS access on the usual ports. There is no inbound port mapping required for the function to make outbound calls.

## Quickstart: bring up the dependency stack

With the tools above installed and the repository checked out, a developer can start the local infrastructure with two commands from the repository root:

```bash
docker compose up -d
make stack-up
```

The first one starts `kvrocks` on `localhost:6666`, which serves the Redis wire protocol used by every control-plane write. The second one builds Tikti and codeQ on its first run, which takes a few minutes, starts them, and creates the development tenants. It ends with one line for each service that is ready.

Then write the configuration that connects the daemons to this stack:

```bash
make stack-config
```

It prints the path of the file, `.stack/run/sous.yaml`.

A developer who needs to reset the local state — for example after experimenting with publish-time signing or after corrupting an alias by hand — can tear everything down and start fresh:

```bash
docker compose down -v
make stack-down
rm -rf .stack/run
docker compose up -d
make stack-up
make stack-config
```

Removing the KVRocks container wipes the functions, versions and activations; removing `.stack/run` wipes the queues, the accounts and their keys. The Sous daemons themselves keep no on-disk state.

After that, the workstation is ready for the daemons described in [Developers Getting Started](Developers-Getting-Started). The next page, [Developers Using Sous](Developers-Using-Sous), explains the mental model behind the addressing scheme and identity flow before the first function is published.

## Verifying the dependency stack

A developer who wants to sanity-check the stack before bringing up the daemons can do so with a few short commands that exercise the network paths the daemons will use.

To confirm KVRocks responds on the Redis wire, the `redis-cli` from any Redis distribution suffices:

```bash
redis-cli -h localhost -p 6666 PING
```

The expected response is `PONG`. A developer without `redis-cli` on hand can fall back to `docker exec`:

```bash
docker compose exec kvrocks kvrocks-cli -p 6666 PING
```

To confirm Tikti and codeQ answer, and that Tikti issues tokens:

```bash
curl -fsS http://127.0.0.1:18081/readyz
curl -fsS -o /dev/null http://127.0.0.1:18082/metrics && echo codeQ is up
make -s stack-token
```

If these commands succeed, the daemons started in [Developers Getting Started](Developers-Getting-Started) will find their dependencies on first connect. Their own `/readyz` then confirms that codeQ accepts the installation's credential.

## Common pitfalls

A small number of issues come up repeatedly when a developer brings the stack up for the first time:

- **Wrong Go version.** Builds fail with confusing errors about `slog` or `errors.Is`. The fix is to install Go 1.26 or newer.
- **Port already in use.** Docker reports a bind error, or `make stack-up` stops with `port ... is in use by another process`. The fix is either to free the port or to choose another one.
- **Stack not running.** `/readyz` of every daemon returns an error that names the dependency: `CS_KVROCKS_UNAVAILABLE`, `CS_CODEQ_UNAVAILABLE` or `CS_IDENTITY_UNAVAILABLE` (Tikti). The fix is to start it with `docker compose up -d` or `make stack-up`.
- **Expired token.** Calls return `CS_AUTHN_EXPIRED_TOKEN`. The fix is to log in again with the output of `make -s stack-token`.
- **Wrong tenant on the token.** `cs auth login` succeeds but `cs fn create` fails with `CS_AUTHZ_RESOURCE_MISMATCH`. The fix is to pass the token's own tenant to `cs auth login --tenant`; for the local stack that is `acme-dev`.

These pitfalls are covered in more detail under [Runbooks](Runbooks), which doubles as a quick-reference once the stack is in routine use.
