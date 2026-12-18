# Tutorial: From Local Dev to First Publish

This tutorial walks a reader from an empty checkout to a running function that responds to HTTP traffic, end to end, in roughly fifteen minutes. The reader is assumed to have Go 1.26+, `git`, `redis-server`, `openssl`, `curl` and `python3` available, but no prior SOUS state on disk: no built binaries, no running services, no auth tokens. The first build of the local stack takes a few minutes more. Each step is annotated with the reasoning that motivates it, because the goal here is not to memorize commands but to internalize the publish loop the platform expects.

The page expands on the abbreviated quickstart at [Get Started](Get-Started) and should be read end to end the first time through. The companion tutorial [Tutorial: Promote Through Aliases](Tutorial-Promote-Through-Aliases) picks up from where this one finishes, with a v1 already published.

## What the reader will build

A single-handler function named `reconcile` that accepts an HTTP POST, logs a structured line, and returns a JSON body. By the end the reader will have invoked that function through the gateway, read its activation record from the control plane, and confirmed the runtime parity guarantee: the bytes that ran locally are the bytes that ran in the invoker pool.

The platform's mental model is worth introducing before any commands run. SOUS treats a function as a small bundle of UTF-8 source plus a manifest, never as a container image. There is no build step the reader controls, no Dockerfile to author, no CI pipeline to wire. The runtime is fixed by the platform, the bundle is uploaded as content-addressed bytes, and the only artifact a function author produces is the source plus the manifest. That choice is what makes agent-driven function authoring tractable: the artifact surface is small enough for a model to generate end to end, and the runtime parity guarantee means there is no "but it worked on my laptop" failure mode between local test and cluster publish.

## 1. Start local dependencies

SOUS needs three services: CefasDB, its database; Tikti, which issues the tokens it authenticates callers with; and codeQ, the task queue that carries invocations. All three are built from pinned releases and run as local processes:

```bash
make stack-up
```

Tikti listens on `127.0.0.1:18081`, codeQ on `127.0.0.1:18082` and CefasDB on `127.0.0.1:18083`. `make stack-up` also creates a development tenant, `acme-dev`, with a user, a codeQ credential and an API key for the CLI. It must end by reporting all three services ready. If it does not, do not continue: a missing dependency here surfaces later as errors in the gateway, and reading the log that the message names, for example `.stack/run/cefasdb.log`, once is cheaper than chasing those.

The command does not start a SOUS service. The platform is run as a set of native processes for local development so that the reader can attach a debugger to any one of them, swap a single binary without recycling state, and read logs interleaved with the runtime's own JSON output.

## 2. Build the binaries

```bash
make build
```

The Makefile compiles every command under `cmd/` into `./bin/`. There are six binaries the reader will care about in this tutorial: `cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-scheduler`, `cs-cadence-poller`, and the `cs` CLI itself. The build is hermetic — no network access is needed once `go mod download` has resolved dependencies once — and finishes in roughly thirty seconds on a warm cache.

A common first stumble: forgetting to add `./bin` to `PATH`. The remainder of this tutorial calls each binary by its relative path (`./bin/cs ...`) to remove that variable, but the reader is free to symlink or alias for daily use.

## 3. Bring up a local config

Every service reads a YAML config that selects backends for the messaging, storage, and authentication plugins. The repository ships `config.example.yaml` with sensible local defaults, and one command completes it for the running stack:

```bash
make stack-config
```

The command writes `.stack/run/sous.yaml` and prints its path. The file points the persistence plugin at the local CefasDB, the messaging plugin at the local codeQ, and authentication at the local Tikti, and it holds the codeQ credentials of the development tenants. The reader should leave it alone for this tutorial. The canonical guidance for a real installation lives in [Tikti IAM](Enabled-Services-Tikti-IAM), [CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ).

## 4. Start the services

Open one terminal per service. The order matters less than it appears — each service tolerates its peers being absent at startup and retries — but starting `cs-control` first means the CLI's first call has somewhere to land:

```bash
./bin/cs-control --config .stack/run/sous.yaml
```

`cs-control` is the system's brain. It owns the function catalog, version metadata, alias pointers, schedule definitions, and WorkerBindings. Every CLI mutation flows through it, which is also why it emits the audit stream that [Tutorial: Promote Through Aliases](Tutorial-Promote-Through-Aliases) will read later. Bring it up first and verify the startup line that includes `cs-control starting on :8080`.

```bash
./bin/cs-http-gateway --config .stack/run/sous.yaml
```

The gateway is the only public ingress in the system. It terminates HTTP, authenticates the caller against Tikti, looks up the function/alias pair in CefasDB, and invokes synchronously: it publishes onto the `cs.invoke` topic and waits until the invoker has stored the result in CefasDB. See [HTTP Invoke Path](HTTP-Invoke-Path) for the wire-level contract.

```bash
./bin/cs-invoker-pool --config .stack/run/sous.yaml
```

The invoker pool is the execution plane. It leases invocations from `cs.invoke`, runs the function inside an isolated runtime adapter (cs-js, cs-python, or cs-wasm), stores the result, and answers the codeQ task with it. Each invoker process can host many concurrent activations, bounded per tenant by the rate limit and inflight semaphore. The local pool has the same boundaries that protect a real cluster.

```bash
./bin/cs-scheduler --config .stack/run/sous.yaml
```

The scheduler exists for cron-style triggers. This tutorial does not register a schedule, but starting the scheduler now means a later `cs schedule create` call will work without restarting the stack.

```bash
./bin/cs-cadence-poller --config .stack/run/sous.yaml
```

The Cadence poller is similarly preemptive: it idles unless a WorkerBinding has been registered. [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) will exercise it; here it simply exists.

At this point all five services are running and the gateway is accepting traffic on `localhost:8081`. The reader can confirm that each one reaches CefasDB, Tikti and codeQ with `GET /readyz`:

```bash
for port in 8080 8081 8082 8083 8084; do curl -s "http://localhost:$port/readyz"; echo; done
```

## 5. Authenticate the CLI

The CLI keeps its session on disk, in the file `auth.json` under the user's configuration directory: `$HOME/.config/code-sous/` on Linux, `$HOME/Library/Application Support/code-sous/` on macOS. A fresh checkout has no such file, so the first command is:

```bash
./bin/cs auth login --credential-file .stack/run/sous-acme-dev.credential
```

The file holds an API key of the tenant `acme-dev`, which `make stack-up` created in the local Tikti. The CLI asks `cs-control`, at the default `http://localhost:8080`, where Tikti is; exchanges the key there for an access token; asks `cs-control` whether it accepts that token; and only then stores the session, which holds the key. A token of the key lasts ten minutes and the CLI replaces it before it expires, so the reader logs in once.

There is no tenant to pass: the tenant comes from the key. It is the logical owner of every artifact this tutorial will create. Function names, namespaces, schedules, and aliases all hang off a tenant ID, which means the same function name can exist independently across tenants without colliding.

A successful login prints who the CLI is logged in as and where it saved the session:

```
logged in to http://localhost:8080 as apikey:ak_... (tenant acme-dev)
saved the session to /home/me/.config/code-sous/auth.json
```

The reader can confirm with:

```bash
./bin/cs auth whoami
```

`whoami` asks `cs-control` how it reads the token, and prints the subject, the tenant, the API URL, the kind of login and the actions the token grants. If it prints the tenant `acme-dev`, the CLI is ready to talk to `cs-control`.

## 6. Scaffold a function

```bash
./bin/cs fn init reconcile --template http-handler
```

The `init` subcommand renders a template from `internal/cli/templates/files/` into a new directory, `reconcile/`. The `http-handler` template is the right starting point for this tutorial because the goal is a function that responds to HTTP traffic. Other templates ship for `cadence-activity`, `scheduled-job`, and `codeq-consumer` shapes; `cs fn init --list` prints the full set with one-line descriptions.

A scaffold completes silently with a single line confirming the directory and template used. The directory holds a short `README.md` and the two files that matter:

- `function.js`, the handler source. The default export is an `async` function with the signature `(event, ctx) => result`. The template's body logs a structured line through `cs.log.info` and returns `{ statusCode: 200, headers, body, isBase64Encoded }`. This shape is the contract every cs-js function honours; the gateway translates the return value into an HTTP response when the trigger is HTTP, and the activation record captures it verbatim otherwise.
- `manifest.json`, the function's declared resource budget and capability surface. The fields the reader should read carefully are `limits` (timeout, memory ceiling, concurrency) and `capabilities`. Capabilities are the platform's narrow-waist for side effects: the function cannot touch KV outside the declared prefixes, cannot publish to topics outside the declared globs, and cannot reach hosts outside the `allowHosts` list. A function that omits a capability simply cannot perform that side effect; the runtime returns a typed `CS_RUNTIME_CAP_DENIED` error, which is recorded in the activation.

The reader should open both files and skim them. The platform makes no other assumption about the on-disk layout — there is no `package.json`, no build step, no transpiler. The runtime expects ES module source, and that is the level the function lives at.

### Reading the manifest carefully

The reader who came to SOUS from a serverless background may be tempted to skim the manifest, since the field names are familiar. That instinct is wrong here. The manifest is the security contract: it is what makes a function safe to publish on a multi-tenant platform without sandboxing every side effect at the kernel level. Three fields deserve close reading.

`limits.timeoutMs` and `limits.memoryMb` are hard ceilings the runtime enforces. A function that exceeds either is killed and the activation reports `CS_RUNTIME_TIMEOUT` or `CS_RUNTIME_MEMORY`. These are not advisory budgets; the invoker measures wall clock and resident set and terminates without giving the function a chance to clean up.

`capabilities.http.allowHosts` is an exact-match list of outbound hostnames the function may reach. There is no wildcard form for `*.example.com`; the reader names every host the function will call. The cs-js HTTP binding refuses to dial anything else, including localhost or private IP ranges. For tenants that need broader egress, [Security](Security) covers the per-tenant egress allowlist that overlays this.

`capabilities.kv.prefixes` and `capabilities.kv.ops` together gate access to `cs.kv`, the tenant's key-value store. Prefixes are byte-prefix matched (no globbing); ops are an explicit subset of `get`, `set`, `del`. A function with `prefixes: ["ctr:"]` and `ops: ["get"]` can read keys starting with `ctr:` and only read them — a `set` call on the same key still fails.

The reader should treat manifest edits as a deliberate act, not a copy-paste. A capability list that is too narrow surfaces as a clean denial error during local test, which is cheap. A capability list that is too wide is a silent risk the platform cannot detect.

## 7. Run an offline test

```bash
./bin/cs fn test --path reconcile --event event.json
```

`cs fn test` is the most important command in the local loop. It executes the function inside the same cs-js runtime that the cluster invoker uses — the exact same goja-based adapter, the exact same capability gates, the exact same JSON event encoding. The contract is identical because the runtime is the same code path: `cs fn test` calls into `internal/runtime` directly.

The reader will need to create a small `event.json` first:

```bash
cat > event.json <<'JSON'
{ "message": "hello" }
JSON
```

The CLI loads `function.js` and `manifest.json` from the directory in `--path`, constructs a synthetic `ctx` with `trigger.type === "api"`, and calls the default export. Stdout shows the function's return value and any structured log lines.

This step deserves the slow read. Running the function locally before publish catches the entire class of bugs that would otherwise show up as a failed activation in the cluster: missing imports, syntax errors that pass `node` but not goja, capability requests the manifest forgot to declare. Each round trip through publish-and-invoke costs seconds; each round trip through `cs fn test` costs milliseconds. The discipline that produces reliable functions is the one that fails locally first.

### What `cs fn test` does not do

The parity guarantee is precise: `cs fn test` runs the same handler with the same runtime and the same capability gates. It does not, however, simulate the full cluster environment. Two differences are worth naming so the reader is not surprised later.

The first is authentication. `cs fn test` does not read the CLI's session and contacts no service, so it works without a login. It runs the function locally with a fixed principal, `sub` `cli` with the roles `["role:app"]`, and the tenant `t_local`, and it does not consult the per-version role allowlists that the gateway enforces. A function whose allowlist will refuse the reader's token at the gateway can still pass `cs fn test`. The reader should therefore include a smoke-test invocation through the gateway (step 9) as part of the publish loop, not skip it.

The second is concurrency. The local runner runs the handler once per `cs fn test` call. The cluster invoker can run many concurrent activations of the same function, bounded by the manifest's `limits.maxConcurrency` and the tenant's rate limit. A function that mutates shared state must be designed for that: a `cs.kv.get` followed by a `cs.kv.set` is not atomic, so overlapping activations can lose an update of a counter. It must also be tested for concurrent-update correctness in some other harness; local single-shot testing will not surface a race condition. [Testing](Testing) describes the integration harness that exercises concurrency.

## 8. Upload and publish

A function exists in two phases: a draft is an opaque bundle of bytes on the control plane, identified by SHA-256, with no public route. A version is a published, immutable record built from a draft, with declared limits and per-trigger-type role allowlists. Aliases name versions for traffic-routing. To get the function on the public path the reader must walk through both.

```bash
./bin/cs fn create reconcile
./bin/cs fn draft upload --path reconcile reconcile
```

Flags may go before or after the function name; both orders work. The CLI reads `function.js` and `manifest.json` and posts the bundle to the control plane. The server computes the SHA-256 of the bundle, stores the draft in CefasDB, and returns a draft ID. Every upload gets a new ID, which is valid for 24 hours by default.

```bash
./bin/cs fn publish \
  --draft drf_... \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http \
  --invoke-schedule-roles role:worker \
  --invoke-cadence-roles role:cadence \
  reconcile
```

The publish call materializes a version from a draft. The `--timeout-ms` and `--memory-mb` flags pin the runtime budget at version-create time; once published they cannot be edited (a stronger guarantee than the manifest itself, which is part of the bundle and could in principle change between drafts). The three `--invoke-*-roles` flags name the Tikti roles allowed to invoke this version through each trigger surface. In this tutorial the reader is the only caller, and the HTTP allowlist names an action that the tokens of the reader's API key carry. On a real tenant the role allowlist is the platform's authorization gate: a function with `--invoke-http-roles role:app` cannot be reached by a caller carrying only `role:scheduled`, even if the gateway can otherwise resolve the alias.

The server stores the version record, emits a `FunctionPublished` audit event to the ledgerDB stream ([ledgerDB Audit](ledgerDB-Audit) describes the envelope), and returns the version number. Versions are monotonic per `(tenant, namespace, function)` and are immutable forever; that immutability is what makes alias-based promotion safe, as the next tutorial explores.

## 9. Wire an alias and invoke

```bash
./bin/cs fn alias set --version 1 reconcile prod
```

An alias is a named pointer from a string label (`prod`, `staging`, `canary`, whatever the tenant chooses) to a version number, scoped to a single function. The gateway also accepts a version number in place of the alias, but routing the public surface through aliases is what enables atomic promotion and one-step rollback.

With `prod` pointing at version 1, the function is reachable:

```bash
curl -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "content-type: application/json" \
  -d '{"message":"hello from curl"}' \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/prod
```

`cs auth token` prints a valid access token of the session, so `curl` calls the gateway as the same principal as the CLI. The gateway verifies the bearer token, resolves `reconcile@prod` to version 1, publishes an `InvocationRequest` envelope onto `cs.invoke`, blocks until the matching `InvocationResult` is in CefasDB, and returns the function's body to the caller.

### What happens between curl and response

It is worth pausing on the trip the request just made, because the same sequence underpins every other trigger surface. The gateway received the HTTP request, verified the token with Tikti's signing keys, and resolved the tenant from the URL path. It then read from CefasDB the version that `reconcile@prod` currently points at. The gateway then published an `InvocationRequest` envelope to codeQ, on the topic `cs.invoke`, and began to poll CefasDB for an `InvocationResult` carrying the same `request_id`.

On the execution side, one of the invoker-pool workers leased the request from `cs.invoke`, fetched the function bundle from CefasDB, checked its SHA-256, recorded the activation as running, instantiated a cs-js runtime instance, and called the default export with the event the gateway forwarded plus a freshly constructed `ctx`. Every side effect the function attempted — log emission, KV access, outbound HTTP — went through the runtime's mediation layer, which checked the manifest's capability declarations before allowing the call. The function returned a value, the invoker recorded the final state, stored the logs and the `InvocationResult`, and answered the codeQ task, and the gateway found the result and returned the response.

The reader has not been asked to think about any of that, which is the design intent: the developer surface ends at "I wrote a handler and pointed an alias at it." The internal mechanics live in [Architecture](Architecture) for the times when they matter.

## 10. Read the activation

Every invocation, regardless of trigger, produces an activation record. The activation is the platform's source of truth for "did this run, what did it return, what did it log, how long did it take". The gateway returns only what the function returned; `cs fn invoke` also prints the `activation_id`:

```bash
./bin/cs fn invoke --event event.json reconcile@prod
```

With that ID in `ACTIVATION_ID`, read the record:

```bash
curl -H "Authorization: Bearer $(./bin/cs auth token)" \
  http://localhost:8080/v1/tenants/acme-dev/activations/$ACTIVATION_ID
```

The response includes the status (`success`, `error` or `timeout`), the duration in milliseconds, and either the function's return value or the error envelope. The `cs fn logs --activation <id>` command does the same thing with the convenience of `--follow` and a tail-friendly format; see the CLI reference for the full surface.

Activations expire after `cs_control.limits.activation_ttl_seconds` (7 days by default), and their results and logs are size-capped to bound the storage they use. For long-lived audit needs the reader subscribes to the ledgerDB stream rather than relying on activation retention.

### Common first-time stumbles

A handful of failure modes catch most readers on their first walk-through.

The most common is a tenant mismatch between the session and the URL path. The tenant of the session always comes from the API key, and `cs auth whoami` prints it; the gateway resolves the tenant from the URL segment immediately after `/v1/web/`. If the URL names a tenant other than the token's, the gateway returns `403` with `CS_AUTHZ_RESOURCE_MISMATCH`. The CLI builds its own URLs from the tenant of the session, so this happens with a hand-written `curl` URL. The fix is to correct the URL, or to log in with a key of the tenant that the URL names.

The second is a stale `bin/`. After editing source the reader must rebuild and restart the affected service: `make build` recompiles, but a running `cs-control` keeps the old binary in memory. The local loop tolerates this — restart the one process that changed and the rest will reconnect — but new readers occasionally chase a "fix that did not take effect" through several layers before realizing the binary on disk is not the one running.

The third is forgetting that capabilities are deny-by-default. A function that calls `cs.kv.get("foo")` without declaring a matching prefix under `capabilities.kv.prefixes` returns `CS_RUNTIME_CAP_DENIED` from the runtime layer, surfaces in the activation as a `failed` status, and never even reaches the data path. Reading the error message in the activation rather than the function's stdout is the quickest way to diagnose this class of failure.

## What the reader has just done

The publish-and-invoke loop the reader just walked through is the same loop every workload follows, from the simplest reconciliation function to a Cadence workflow that orchestrates dozens of activities. The shape is always: scaffold, test offline against the same runtime, upload a draft, publish a version, point an alias, invoke through the alias, read the activation.

The two pieces of that loop that deserve to become muscle memory are `cs fn test` (because it makes failures cheap) and the alias indirection (because it makes promotion and rollback atomic, and the next tutorial will exploit it). The rest of the platform — schedules, Cadence, codeQ subscriptions — slots onto this same loop without changing it.

### A visual map of the local stack

```mermaid
flowchart LR
  CLI[cs CLI] -->|REST| CTRL[cs-control]
  CTRL -->|reads/writes| KV[(CefasDB)]
  CTRL -->|audit stream| LDG[ledgerDB]
  Caller[curl / agent] -->|HTTP| GW[cs-http-gateway]
  GW -->|resolve alias, read result| KV
  GW -->|publish| INV[cs.invoke topic on codeQ]
  SCH[cs-scheduler] -->|lease, schedules| KV
  POLL[cs-cadence-poller] -->|bindings| KV
  POOL[cs-invoker-pool] -->|lease and answer| INV
  POOL -->|fetch bundle, store result| KV
  SCH[cs-scheduler] -.->|cron triggers| INV
  POLL[cs-cadence-poller] -.->|activity tasks| INV
```

The dashed edges are not exercised by this tutorial but exist in the running stack, idle. The reader will see the scheduler edge wired up in any cron-style use case, and the Cadence-poller edge wired up in [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow).

## Next steps

- [Tutorial: Promote Through Aliases](Tutorial-Promote-Through-Aliases) ships v2 of this function safely.
- [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) wires two activities into a durable Cadence workflow.
- [Concepts: Function Lifecycle](Concepts-Function-Lifecycle) covers the draft-to-version-to-alias state machine in detail.
- [CLI](CLI) lists every subcommand and flag the tutorial referenced.
