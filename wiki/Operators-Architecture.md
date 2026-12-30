# Operators: Architecture

Sous is a function-execution platform built as a two-plane system. The control plane owns lifecycle state and policy. The data plane takes invocations in (the HTTP gateway, schedules, subscriptions and the Cadence poller) and runs them (the invoker). All of it is one server binary, `cs-server`, and the `--roles` flag chooses which of these jobs a process does: `control`, `gateway`, `invoker` and `cadence`. The default, `control,gateway,invoker`, is a whole installation in one process.

The two planes have different reliability budgets. The control plane must be strongly validated and consistent — every mutation goes through one authoritative API that writes to CefasDB, emits an audit event, and only then returns success. The control plane is small, low-throughput, and survives by being correct. The data plane, by contrast, must scale horizontally and tolerate user-code failures without compromising the platform. It runs untrusted code inside a sandbox, by default in a process of its own for each function, and persists activations as side effects.

An invocation takes one of two paths, and which one depends on whether somebody waits for the answer. A call whose caller waits — an HTTP request to the gateway, a synchronous `:invoke` call to the control plane, a Cadence activity — goes straight to an invoker: a function call when the invoker role is in the same process, an HTTP request to the invoker's listener when it is in another. Nothing is queued on this path, and nobody polls for a result. Work that nobody waits for — an API call in `async` mode, a tick of a schedule, a message of a subscription — goes through the task queue codeQ. The queue holds that work while the invoker is busy or down, delivers it again when an invoker dies with it, and holds it between the attempts of a retry.

Multi-tenancy threads through every layer. URLs encode the tenant, principals carry the tenant claim from Tikti, records are stored under their tenant, codeQ message envelopes carry the tenant alongside the payload, secret paths are scoped to the tenant, and audit events are emitted with a tenant tag. No single component owns tenancy; each enforces it locally at its boundary. This is by design — a single missed check is recoverable, but a single point of trust is not.

## Component overview

The platform runs one Sous server binary plus three external dependencies. The server is written in Go and built from `cmd/cs-server`; the code of each role is a package under `internal/roles/`. The external dependencies are CefasDB (the source of truth for all persistent state), codeQ (the task queue for the work nobody waits for, and the producer of schedule ticks), and Tikti (the identity provider that issues bearer tokens, including the ones Sous uses on CefasDB and codeQ). Optional integrations include Cadence (for workflow trigger), Vault (for secret material), and a ledgerDB-compatible sink (for tamper-evident audit). A production deployment runs the Sous server plus CefasDB, codeQ, and Tikti at minimum; Cadence, Vault, and ledgerDB are added when the corresponding capability is required.

The roles of the server are:

| Role | Job | Listener |
| --- | --- | --- |
| `control` | The control-plane REST API; registers and reconciles schedule rules on codeQ | `cs_control.http.addr` (default `:8080`) |
| `gateway` | The HTTP gateway, `/v1/web/...` | `cs_http_gateway.http.addr` (default `:8081`) |
| `invoker` | Runs functions: the calls the other roles hand it, and the work it takes from codeQ | `cs_invoker_pool.http.addr` (default `:8082`) |
| `cadence` | Polls Cadence for activities and decision tasks | `cs_cadence_poller.http.addr` (default `:8084`) |

`cs-server --config <file>` starts `control,gateway,invoker`. The `cadence` role starts only when it is named. A role name the server does not know is refused before anything starts. Each role keeps its own listener, and each listener serves `/healthz`, `/readyz` and `/metrics`. There is no scheduler process, and nothing listens on `:8083`.

An installation that runs functions apart from its APIs starts one kind of process with `--roles invoker` and another with `--roles control,gateway` (and, when it uses Cadence, one with `--roles cadence`), all with the same configuration. In that configuration `cs_invoker_pool.url` names where the invoker processes are reached, for example `http://cs-invoker-pool:8082` or the address of a load balancer in front of several. A process without the `invoker` role refuses to start without it. Such a process keeps up to 256 idle connections to that address and sends later invocations over them; it closes a connection after 30 seconds without use, before the invoker's server would after its 60, so that no invocation goes out on a connection the server is closing. The Helm chart does this: one Deployment per role, each running the same image with a different `--roles` argument.

The processes of an installation recognize each other without a secret of their own. Every process holds the installation's codeQ API key (`plugins.messaging.codeq.credential`). A process that sends an invocation to an invoker shows a Tikti access token of that key, and the invoker accepts a token that the configured Tikti signed, that has not expired, and that carries the same tenant and audience as the invoker's own token (`internal/invoke/installation.go`). A user's token for Sous, or a tenant's own codeQ key, is refused.

The diagram below shows the major edges; tertiary edges (probes, metrics scrape, Prometheus) are omitted for clarity.

```mermaid
graph TD
  Client[Client / Agent] -->|HTTPS /v1/web| GW[gateway role]
  Client -->|REST| CP[control role]
  Cad[cadence role]
  INV[invoker role]

  GW -->|invoke, caller waits| INV
  CP -->|sync invoke, caller waits| INV
  Cad -->|invoke, Cadence waits| INV

  CP -->|publish cs.invoke: async calls| Q[(codeQ)]
  CP -->|schedule rules| Q
  Q -->|cs.invoke, cs.schedule, tenant topics| INV
  INV -->|answer the task, dead letters| Q

  CP <-->|RW| KV[(CefasDB)]
  INV <-->|RW| KV
  GW <-->|RW| KV
  KV -->|R| Cad

  CP -->|signing keys| TK[Tikti]
  GW -->|signing keys| TK
  INV -->|fetch secret| V[Vault]

  Cad <-->|Cadence RPC| CD[Cadence]

  CP -->|emit| LDG[ledgerDB sink]
```

Not shown: every process also exchanges the installation's API keys at Tikti for the access tokens it presents to CefasDB and codeQ, and to the invoker when that is another process.

The server reads its configuration from a file at startup and connects to CefasDB and codeQ. State lives in CefasDB. Routing, identity, and policy live in the configuration. Processes with the same roles are interchangeable replicas. On SIGINT or SIGTERM a process stops accepting requests and lets the requests in flight finish for up to 10 seconds; its queue consumers take no new messages and finish the one in hand. A second signal ends the process at once. If one role of a process fails, the process exits, so whatever supervises it restarts all its roles together.

A useful mental model for the roles is that each owns one I/O loop:

- The control plane owns the REST mutation loop (request in, validation, database write, audit emit, response out).
- The HTTP gateway owns the HTTP request loop (request in, invoke, response out).
- The Cadence poller owns the Cadence long-poll loop (poll, invoke or execute, respond).
- The invoker owns execution: it runs what the other roles hand it, and it owns the lease-execute-answer loop for the work on codeQ (lease a task, execute, persist, answer it).

There is no tick loop in Sous. codeQ's own cron produces the ticks of schedules, and the invoker takes them from the queue like any other queued work.

## Control plane

The control plane is the only role that mutates state on the lifecycle side of the platform. Cited at internal/roles/control/main.go, it exposes a REST API rooted at `/v1/tenants/{tenant}/...` and serves the following surfaces:

- **Functions**: create, read, delete (internal/roles/control/main.go: `createFunction`, `readFunction`, `deleteFunction`; the delete's steps are in internal/roles/control/delete_function.go).
- **Drafts and versions**: upload a draft bundle, publish it to an immutable version. Publishing is the act that allocates a monotonic version number and stamps the canonical sha256. The publish handler optionally verifies an Ed25519 detached signature against the tenant's active signing key. See internal/roles/control/lifecycle.go and internal/roles/control/signing_keys.go.
- **Aliases**: bind a human-readable alias (`prod`, `staging`) to a version. An alias update is a single write; of two concurrent ones the last wins.
- **SBOMs**: cited at internal/roles/control/sbom.go, the SBOM endpoint exposes the bundle's software bill of materials computed at publish time.
- **Signing keys**: rotate a tenant's Ed25519 key pair. The private key is returned exactly once at rotation; subsequent reads expose only the public half. See internal/roles/control/signing_keys.go.
- **Invocations**: `POST .../functions/{name}:invoke`. In `sync` mode (the default) the control plane hands the invocation to an invoker and answers with its result. In `async` mode it publishes the invocation to `cs.invoke` and answers `202` with the activation ID and `"status":"queued"`.
- **Schedules**: create and delete schedules. A schedule is a record in CefasDB and a rule on codeQ, which produces its ticks.
- **Subscriptions**: create, list, read and delete the bindings of functions to codeQ topics. The invoker runs their consumers.
- **WorkerBindings**: create and delete Cadence WorkerBindings, which the Cadence poller reads to know which domains and task lists to poll.
- **Activations**: read activation metadata, logs, and decision trees for completed invocations (internal/roles/control/activation_tree.go).
- **Audit history**: replay a tenant's recent audit events from the history that the recorder of `internal/app/audit` keeps in CefasDB.

The control plane is the only writer of functions, versions and aliases. One or two replicas are enough because most of its endpoints are low-throughput. The replicas do not coordinate with each other: whatever may happen only once, such as the creation of a function or a version, is a conditional write in CefasDB. Authentication verifies the Tikti access token with Tikti's published signing keys (`internal/plugins/authn/tikti`), and authorization checks both the tenant claim and a per-action capability (`cs:function:create`, `cs:audit:read`, etc.). Every successful mutation emits an audit event via the recorder of `internal/app/audit`, which writes the event to CefasDB (for replay) and to a configured sink (stdout, codeq, or webhook).

The mutation handlers share a common shape, cited at internal/roles/control/main.go: `authorize` extracts the principal and validates the tenant claim against the URL parameter, the request body is decoded into its type of package `api`, the public wire contract, and mapped to the records of the domain, the record is written, and then `auditAfterCommit` passes the event to the recorder, which sends it to the sink and adds it to the history before the handler answers. A failure of either does not undo the mutation or fail the request; the control plane logs a warning.

The publish handler is the most complex of these and deserves a sentence here for the operator. It accepts a draft ID and an optional `X-CS-Signature` header. It loads the draft, recomputes the canonical sha256, verifies the signature against the tenant's active Ed25519 public key, and reserves the next version number for the draft. Then it writes the bundle and the SBOM, the version record, the pointer to the latest version and, if asked, the alias, in this order. The version exists from the moment its record is written; before that, readers see nothing of it. A publish that is interrupted can be repeated with the same draft and finishes under the same number. An abandoned one leaves a gap in the numbers. The handler ends with a `function.publish` audit event. Cited at internal/app/publish (`Service.Publish`), internal/roles/control/publish.go (`publishVersion`) and internal/plugins/persistence/persistence.go.

The control plane also keeps codeQ's schedule rules in line with the schedule records (internal/roles/control/schedules.go). Creating a schedule registers its rule on codeQ first and stores the record after; deleting removes the record and then the rule. Once a minute a reconciliation compares the two: every schedule on record gets its rule (created or corrected), and rules without a record are removed. The records are the truth, and the rules follow them.

## Data plane ingress

Each way into the data plane owns a particular trigger type and builds a uniform `InvocationRequest`. They differ in whether somebody waits for the result: the gateway and the Cadence poller hand the request to an invoker and wait; schedules and subscriptions arrive as messages on codeQ, and the invoker takes them from there.

### HTTP gateway

Cited at internal/roles/gateway/main.go, the gateway role terminates the public HTTP invoke endpoint. It binds to `/v1/web/{tenant}/{namespace}/{function}/{ref}`, where `ref` is either a numeric version or an alias name. The gateway:

1. Verifies the bearer token with Tikti's published signing keys.
2. Authorizes the action `cs:function:invoke:http` and verifies the principal's tenant claim matches the URL.
3. Resolves the alias to a concrete version through CefasDB.
4. Enforces request-size limits (body, headers, query string) and the per-tenant rate limit (internal/roles/gateway/ratelimit_mw.go).
5. Optionally honors `Idempotency-Key`, answering a repeated identical request with the stored answer to the first one (internal/roles/gateway/idempotency_mw.go).
6. Maps the HTTP request into an API Gateway v2-shaped event payload and packs it into an `InvocationRequest` whose deadline is now plus the version's timeout.
7. Hands the request to an invoker — the one in its process, or one it reaches at `cs_invoker_pool.url` — and waits for the outcome.
8. Maps the result back to an HTTP response — status code, headers, body — and writes it to the client. A function that failed is answered `504 CS_RUNTIME_TIMEOUT` when it timed out, `500 CS_RUNTIME_MEMORY_LIMIT` when it passed its memory limit, and `500 CS_RUNTIME_EXCEPTION` otherwise.

The gateway keeps only its rate-limit buckets and Tikti's signing keys in memory and is sized for capacity: N replicas behind a service. Idempotency records are in CefasDB and shared by all replicas.

When the invoker has no room, the gateway answers `429` at once: `CS_CONCURRENCY_LIMIT` when the invoker runs as many functions as `cs_invoker_pool.workers.max_inflight` allows, `CS_TENANT_INFLIGHT_LIMIT` when the tenant uses its whole share. Both answers carry `Retry-After: 1`. Nothing ran, so the client may repeat the request. When no invoker can be reached — the role is in another process and that process is down — the gateway answers `503 CS_INVOKER_UNAVAILABLE`, also at once.

When the client disconnects, the function is interrupted. With the `cs-js` runtime the activation is recorded with status `error` and error type `Canceled`; `cs-python` and `cs-wasm` functions are stopped as well (the Python process is killed, the WebAssembly module is closed), and their activations are recorded as an ordinary `error`. A function process that has not answered 500 ms after the invoker passed the cancellation on is ended, and its activation is recorded with error type `Canceled`, whatever the runtime. A request with an `Idempotency-Key` is the exception: its client means to ask again for the answer of this one run, so the run goes on to its end and its answer is stored. A function that reaches its timeout ends with status `timeout` and error type `Timeout`.

The gateway also serves egress callbacks from user code. When a function makes an outbound HTTP call through the runtime's egress shim to one of the gateway's own hosts (`cs_invoker_pool.parent_activation_hosts`), the shim stamps `X-CS-Parent-Activation` on the outbound request (a request to any other host never carries it). When the call lands back on the gateway (a function-calling-function pattern), the gateway propagates the parent activation ID into the new `InvocationRequest` so the control plane can later materialize an agent decision tree (internal/roles/control/activation_tree.go).

### Schedules

Sous has no scheduler of its own. The ticks of a schedule are produced by codeQ's cron, on the installation's own codeQ tenant, as messages on the topic `cs.schedule` (`plugins.messaging.codeq.topics.schedule`). The control plane registers one rule per schedule, and the invoker consumes the topic and runs the function of each tick (internal/roles/invoker/schedules.go). Behavior worth noting:

- **Cron and interval**: an interval schedule (`every_seconds`) becomes the rule `@every <n>s`; a cron schedule passes its five-field expression and its timezone through. codeQ judges the rule: one it refuses is a `400 CS_VALIDATION_FAILED` with codeQ's message, and nothing is stored. codeQ does not accept `7` for Sunday; use `0`.
- **First tick and missed slots**: the first tick of a new schedule is at the first slot of its rule, not at creation. Slots missed while codeQ was down are not made up for one by one; codeQ fires one and resumes. Ticks produced while Sous was down wait on the queue and run when it is back.
- **Overlap policy**: `skip` is decided when a tick is taken. If the previous tick of the schedule is still running, the new one is answered as skipped. With `queue` and `parallel`, every tick runs.
- **Jitter**: a schedule with `jitter_ms` delays each tick by a part of it that is fixed per schedule, so schedules with the same rule do not all start at once. A wait of a second or more is spent on the queue (the tick is returned once and comes back); a shorter one is spent in the invoker.
- **Retries**: a tick is queued work, so the retry policy of `cs_invoker_pool.retry` applies to it. See [Retries and dead letters](Managing-Functions-Retries).

The invoker stamps `trigger.type=schedule` onto the invocation of a tick, with `schedule_name` and `tick_id` in the trigger source. There is no tick sequence number. The tick's message names the schedule and nothing else: what runs is read when the tick is handled, so a schedule changed in between runs as it is now, and a tick of a schedule that was deleted in between is answered as skipped and its rule is removed.

Managing schedules on codeQ needs the scope `codeq:schedules:manage` on the installation's codeQ API key, which opens the schedules of the installation's tenant and nothing else that codeQ leaves to administrators. Without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope. The settings under `cs_scheduler` are ignored; a configuration file that still has them loads. See [Schedule](Event-Sources-Schedule).

### Cadence poller

Cited at internal/roles/poller, the `cadence` role is the Cadence integration. For each enabled WorkerBinding it spawns N polling goroutines (per `binding.Pollers.Activity`) that long-poll Cadence's `PollForActivityTask` (or `PollForDecisionTask` for workflow-kind bindings) and convert the returned task into an `InvocationRequest`. Behavior:

- **Two kinds of bindings**: the poller handles activity bindings (the default) and workflow bindings (`"kind": "workflow"`, internal/roles/poller/decision.go: `pollDecisionLoop`). Activity bindings hand the task to an invoker and wait for its outcome; workflow bindings run the workflow executor inline on the delivered history and answer with its decisions (`RespondDecisionTaskCompleted`), or with `RespondDecisionTaskFailed` when the workflow cannot decide.
- **Dedup by task token**: every Cadence task carries a unique `task_token`. The poller derives the activation ID from its hash, so a redelivery of the same token is the same activation, which the invoker answers from its stored record once it finished.
- **Calls to workflows**: `cs.cadence.startWorkflow` and the calls beside it ([Workflow Clients](Programming-Model-Workflow-Clients)) are not the poller's. The invoker that runs the function makes them with the workflow API of the frontend, on the domains `tenant_domains` gives the tenant, so the invoker processes need `cs_cadence_poller.cadence.addr` for them too.
- **Heartbeats**: `cs.cadence.heartbeat` in a function is recorded by the invoker that runs it, with `RecordActivityTaskHeartbeat` and the task token the poller put on the invocation, at most `heartbeat.max_per_second` per activity. Any process may record the heartbeat of any task, so heartbeats work with any number of poller and invoker replicas; the invoker processes need `cs_cadence_poller.cadence.addr` for it.
- **Concurrency**: each binding has its own in-flight semaphore (`binding.Limits.MaxInflightTasks`), preventing a single tenant or task list from saturating the poller.

The poller scales as N replicas per binding, with the binding's poller count tunable per-tenant. It is the only role that holds open long-lived RPC connections to an external workflow engine; this makes its replica-count tuning more nuanced than that of the other roles. Each binding spawns `binding.Pollers.Activity` goroutines per replica, so a binding with 8 pollers and 2 replicas creates 16 concurrent long-polls against Cadence.

For each activity the poller calls the invoker and waits (`awaitResult` at internal/roles/poller/result.go). When the outcome arrives, the poller responds to Cadence with `RespondActivityTaskCompleted` or `RespondActivityTaskFailed` and clears the entry in its in-flight activity tracker. When the process stops, the poller waits for these answers for up to `server.shutdown_grace_ms`. An invocation that could not run — the invoker refused it for lack of room, or no invoker could be reached — is failed as well, and Cadence retries it by the activity's own retry policy. Sous does not retry an activity itself.

## Data plane execution: the invoker

Cited at internal/roles/invoker, the invoker is the only role that runs user code. Its `Executor` (executor.go) admits an invocation, runs it and records what happened, for two kinds of caller: the roles that have somebody waiting, which call it directly or through `POST /internal/v1/invoke` on its listener, and its own consumers, which take from codeQ the work that nobody waits for (`cs.invoke`, `cs.schedule` and the tenants' subscription topics). One invocation passes these steps:

1. **Validate the request**: a request without an activation ID, a request ID, a tenant, a namespace or a function is refused with `CS_VALIDATION_FAILED`.
2. **Take a place**: the invoker's own limit (`cs_invoker_pool.workers.max_inflight`) and the tenant's share of it (64 at once per tenant by default; the variable `CS_INVOKER_TENANT_INFLIGHT` changes it). A caller that waits is refused at once when there is no place, with `429 CS_CONCURRENCY_LIMIT` or `429 CS_TENANT_INFLIGHT_LIMIT`. Queued work takes its tenant's place first and then a place in the invoker, and waits for neither. Without one it holds nothing: work from `cs.invoke` or `cs.schedule` goes back to the queue for a wait that grows from about a second up to five minutes, which is neither an attempt of the retry policy nor a delivery that codeQ counts, and the consumer takes the next message; work from a subscription goes back to its topic in the same way.
3. **Check for an earlier run**: if the activation of this invocation already finished, the invoker answers with the stored outcome and runs nothing. An activation that the gateway or the control plane of the same process made a moment ago, for a caller that waits and sent no `Idempotency-Key`, is not looked for: nothing can have recorded it. Every other one is: an activation that a caller named by its key, one that came from another process, work from the queue and a Cadence activity.
4. **Check the function and resolve alias to version**: the function must exist and not be deleted. If the request carries only an alias, the invoker reads the alias from CefasDB and stamps the resolved version into the activation metadata, and it reads the record of the version. A version that the gateway or the control plane of the same process resolved for the request is not read again.
5. **Load the bundle**: the bundle is a tar archive containing `function.js` (or the language-specific entry) and `manifest.json`. Bundles are cached in the invoker by their SHA-256, bounded by `cs_invoker_pool.cache.bundles_max` and `bytes_max`. A bundle that is not cached is read from CefasDB and verified against its digest.
6. **Check the signature**: a version that was published with a signature has it verified again, with the key it names (internal/app/invocation/signature.go).
7. **Wait for the function's turn**: a version runs at most `max_concurrency` times at once in one invoker process. Further invocations wait in line. A caller that waits does so until the deadline of its invocation (the version's timeout); if the deadline comes first, it gets `429 CS_CONCURRENCY_LIMIT` and the function did not run for it. Queued work does not wait in line: it gives its places back and waits as in step 2.
8. **Record the start (queued work only)**: for work from the queue the invoker writes an `ActivationRecord` with `status=running` before the function runs, so that a second delivery of the same message finds it. For a caller that waits, nothing is written before the function runs.
9. **Resolve secrets**: VersionConfig.Secrets references are resolved through the configured secrets provider (memory for dev, Vault for production). The resolved values are exposed to user code via `cs.env.get`.
10. **Run the function**: one of cs-js, cs-python, or cs-wasm runs the function inside its sandbox. With `cs_invoker_pool.isolation.mode: process`, the default, that happens in a function process of its own (see [Function processes](#function-processes)); with `mode: none`, inside the invoker.
11. **Redact and truncate**: the values of the version's secrets are replaced by `[redacted]` in the log and in the error of the activation. `max_result_bytes`, `max_error_bytes`, and `max_log_bytes` are enforced at the boundary. Overflows set `result_truncated=true`.
12. **Record the outcome**: for a caller that waits, the final state of the activation and its log are written in one durable write, and only then is the caller answered, so `GET /activations/{id}` and its logs can be read back immediately. If that write fails, the caller gets the storage error (5xx), not the function's answer. For queued work, the final state is written over the running record, and the log after it.

The invoker also implements the retry policy for queued work (internal/roles/invoker/queued.go and retry.go), activation sampling, which decides whether an activation is recorded (internal/roles/invoker/sampling.go), and the subscription consumers (internal/roles/invoker/subscriptions.go). It is sized for capacity: N replicas, each with its own limits.

Three concurrency layers compose inside one invoker process (internal/roles/invoker/inflight.go and the per-version semaphores in executor.go). The `max_inflight` cap bounds the total number of invocations the process holds a place for. The per-tenant cap provides a fairness floor so a single tenant cannot monopolize a process. The per-version `max_concurrency` cap (declared in `VersionConfig`) bounds how many copies of one function version run at once, which keeps one runaway function from starving the others. All three are per process: with several invoker replicas, each applies its own.

What steps 4 to 6 read, and the egress policy of the tenant, the roles of a process keep in memory for the invocations that follow (internal/cache), up to `server.invocation_reads.cache_entries` records of each kind. A warm synchronous call then goes to CefasDB once, for the write that records its activation. A version never changes and is kept until it is pushed out; it is kept for the function as it was created, so a function deleted and created again under the same name runs nothing of the one before. What can change is trusted for `server.invocation_reads.cache_ttl_ms` (1 s by default): that a function is live, where an alias points, a signature that verified, the egress policy of a tenant. The roles change CefasDB through a wrapper that makes the caches of their process forget what each change touches, so a delete, an alias moved, a policy put or a key rotated or revoked applies at once to the invocations that process starts. Another process sees the change within the TTL: a function deleted elsewhere may run here for up to that long after its delete was answered. Each read of an invocation gets `attempts` attempts of `attempt_timeout_ms` (2 of 300 ms by default) before the invocation fails with `503 CS_STORAGE_UNAVAILABLE`; the bundle, which may be large and is read once per digest, and the other calls of the control plane keep the bounds of `plugins.persistence.cefasdb`.

Idempotency is built into the execution path. Every `InvocationRequest` carries an `activation_id`; if its activation record is already terminal, the invoker answers with the stored result rather than re-running user code. The same invocation arriving twice at the same moment in one invoker process runs once, and both callers get the same outcome. A queued message that is delivered again after it finished — for example because the process died before codeQ learned the answer — therefore runs nothing. If an invoker dies while a queued function runs, the lease of the message runs out and another invoker runs the function again, so delivery of queued work to user code is at least once. A caller that waited for an invoker that died gets an error and decides itself whether to repeat the call.

### Function processes

With `cs_invoker_pool.isolation.mode: process`, the default, the invoker runs every invocation in a process of its own (internal/worker). The process is `cs-server` itself, started again by the invoker; it knows its job from the variable `SOUS_FUNCTION_PROCESS=1` in its environment and talks to the invoker over two pipes. Nothing else has to be installed. Function processes are children of the invoker and run on its machine, in its container.

- A function process runs one version of one function of one tenant, one invocation at a time, and nothing else for as long as it lives.
- An invocation takes a process that ran the same version before and was kept, else a spare one started ahead of time (`isolation.spare`), else it starts one. `cs_invoker_function_processes_total{start}` counts which.
- The invoker hands the process the bundle (once per process), the request, the secrets of the version, the tenant's egress policy and the limits. `cs.kv` and `cs.codeq` calls come back to the invoker, which serves them as the tenant of the invocation; `cs.http.fetch` calls leave from the function process. The log lines of cs-js and cs-wasm functions reach the invoker as they are written, so a process that is ended loses none of them; cs-python hands its log over with its answer.
- A process that answered is kept for the next invocation of the same version (`isolation.keep`), also when the answer is a failure of the function, such as an exception. Each invocation still starts with a fresh interpreter. A process whose function was stopped at its deadline or by a cancellation, whose runtime failed (`RuntimePanic`), or that ended without an answer is not kept.
- The process holds the function to its memory and processor time, as [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) describes for each runtime.
- When the invoker cannot start or reach a process, the invocation fails with `503 CS_INVOKER_UNAVAILABLE` and the function did not run; queued work goes back to the queue. When the invoker ends, its function processes end too.

With `mode: none` the runtimes run inside the invoker, and none of this applies.

## Queue: codeQ

codeQ is the task queue that carries the work nobody waits for. Sous reaches it with codeQ's own Go clients, over its gRPC streams where the configuration names them and over its HTTP API otherwise, with access tokens that Tikti issues in exchange for an API key. In this version the codeQ that Sous needs lets those tokens create tasks and keep schedules and refuses them for the work of a consumer, so what is queued waits ([codeQ](Enabled-Services-codeQ#the-consumers-are-refused)). Sous's own work uses these topics, which live in a codeQ tenant reserved for the installation:

- `cs.invoke`: API calls in `async` mode. The control plane publishes here; the invoker consumes.
- `cs.schedule`: the ticks of schedules. codeQ's cron produces them; the invoker consumes.
- `cs.dlq.invoke`: the dead-letter topic for queued work that failed for good.
- `cs.audit.{tenant}`: audit events, when the audit sink is `codeq`.

There is no topic for results. The invoker answers the codeQ task of the work it ran, and that answer is the task's result on codeQ. The task ID of an asynchronous API call is its `request_id`, so publishing it twice queues it once.

The topics that functions publish to and subscribe to live in each tenant's own codeQ tenant and are reached with that tenant's credential. The function bound to a topic is the worker of that topic: the message is its event, and what the function returns answers the codeQ task, so whoever created the task reads the function's outcome as the task's result. The messages are documented in [codeQ Topics](Event-Sources-codeQ-Topics); credentials, delivery and capacity are documented in [codeQ](Enabled-Services-codeQ).

Each message is leased for 60 seconds, and the lease is renewed while the function runs, so a function that runs longer than the lease still runs once. If the process dies, the lease runs out and another one takes the message over, after a wait that codeQ adds for an expired lease (up to ten seconds after a first delivery with its defaults). A failed attempt that the retry policy repeats returns the message to codeQ for the wait the policy sets; the queue holds it meanwhile, not a worker. Work that fails for good is answered on codeQ as failed, and a dead-letter envelope goes to `cs.dlq.invoke`. A failure that is not the function's — storage or codeQ not answering — does not count as an attempt: the message goes back with a delay that grows (1 s, 4 s, 16 s, up to 5 minutes), and codeQ dead-letters it after 20 deliveries. The whole mechanism is described in [Retries and dead letters](Managing-Functions-Retries).

codeQ also carries audit events for deployments that prefer a queue over webhook delivery. The audit sink driver `codeq` publishes each event to `cs.audit.{tenant}`, where an ingestor that holds the installation's credential consumes it. A message goes to one consumer, so an ingestor that feeds several destinations (compliance pipeline, ledgerDB, SIEM) copies the events itself.

Every role depends on the `messaging.Provider` interface; the driver in `internal/plugins/messaging/codeq`, which is built on codeQ's Go clients, is the only code that talks to codeQ. Delivery is at least once. There are no partitions, consumer groups or offsets: any number of replicas lease from the same queue, and changing that number needs nothing in codeQ.

## Persistence: CefasDB

CefasDB is the source of truth for everything that survives a process restart: functions, drafts, versions, aliases, schedules, WorkerBindings, activations, logs, signing keys, audit history, subscriptions, idempotency records, and the data functions keep through `cs.kv`. Every process reaches it over gRPC with an access token that Tikti issues for the installation's API key.

The control plane and the invoker are the primary writers. The gateway writes idempotency records. The Cadence poller only reads.

Sous does not use transactions. What has to happen at once is a conditional write of one record, and records that refer to others are written after them. The version record after its bundle, and the final state of a queued activation only over a running one, are the two cases that matter most.

Drafts (`draft_ttl_seconds`, default 24 hours), activations with their logs and the audit history (`activation_ttl_seconds`, default 7 days), and idempotency records (one hour) expire. A finished activation that expired is answered with `410 CS_ACTIVATION_TTL_EXPIRED` for three more lifetimes and is unknown after that. Versions and their bundles stay forever.

The supported topology is a single node that syncs every write to disk. It has no replicas and no failover, so its restart time is the time Sous is down. Installation, credentials, tables, capacity and troubleshooting are documented in [CefasDB](Enabled-Services-CefasDB).

## External integrations

Sous integrates with four external systems besides CefasDB and codeQ. Tikti is always required; the others are needed when the capability they provide is used.

**Tikti** is the identity provider. Sous verifies each caller's access token against Tikti's published signing keys (`internal/plugins/authn/tikti`) and trusts its tenant claim as the canonical tenant ID. Tikti also issues the access tokens Sous uses on CefasDB and codeQ, in exchange for the API keys described in [CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ). A token of the installation's codeQ key is also what the processes of an installation show each other.

**Vault** is the secrets backend. Sous resolves `VersionConfig.Secrets` references through `internal/plugins/secrets/vault`, which speaks the KV v2 API using a static token; it supports no other Vault auth method. The resolved values are exposed to user code via `cs.env.get`. Sous holds the Vault token at boot; rotation is documented in [Operators: Administrative Operations](Operators-Administrative-Operations).

**ledgerDB sink** is the tamper-evident audit destination. Sous's audit recorder writes every successful control-plane mutation to a configured `Sink` (stdout, codeq, or webhook); operators wire the webhook or codeq topic to a ledgerDB ingest pipeline for cryptographic chaining. See [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

**Cadence** is the workflow engine. Sous speaks the gRPC API of the Cadence frontend (`uber.cadence.api.v1`): the Cadence poller polls for activity and decision tasks and answers them, and the invoker records the heartbeats of the activities it runs. Sous publishes no events back to Cadence beyond completions and decisions; Cadence holds the workflow state. The poller is configured per-binding (a record in CefasDB), not per-cluster, which lets each tenant target a separate Cadence domain and task list. The Cadence address itself (`cs_cadence_poller.cadence.addr`) is cluster-wide; tenants share the Cadence cluster but isolate via domain.

Sous exposes its metrics in the Prometheus format at `/metrics` on every listener and writes structured logs through the `observability.Logger`. Alert sinks such as Slack or PagerDuty are wired by the operator, to Prometheus alerts or to the audit topics.

## Data flow: HTTP sync invocation

The HTTP sync flow is the most common path. A client sends an HTTPS request to the gateway, the gateway hands an `InvocationRequest` to an invoker, the invoker executes the function and records the activation, and the gateway maps the result to the HTTP response. No queue is involved.

```mermaid
sequenceDiagram
  participant U as Client
  participant G as Gateway role
  participant T as Tikti
  participant K as CefasDB
  participant I as Invoker role
  participant V as Vault

  U->>G: HTTPS request + Authorization
  G->>T: GET signing keys (cached)
  T-->>G: JWKS
  G->>G: verify token: sub, tenant, roles
  G->>G: tenant check + rate limit
  G->>G: authz cs:function:invoke:http
  G->>K: ResolveVersion(alias)
  K-->>G: version
  G->>K: GetVersion(version)
  K-->>G: meta + config
  G->>G: require role intersection
  G->>G: enforce size limits
  G->>I: Invoke (function call, or POST /internal/v1/invoke)
  I->>I: take a place, or refuse with 429
  I->>K: read version, load bundle (cached by digest)
  I->>I: wait for a max_concurrency place
  I->>V: read secrets (if referenced)
  V-->>I: secret values
  I->>I: run the function in its function process, or in place with mode none
  I->>K: write activation + logs (one write)
  I-->>G: InvocationResult
  G-->>U: HTTP response
```

The contract worth noting is that the caller's request and the function's run are one call. The deadline of the invocation is set by the gateway from the version's timeout, and the invoker interrupts the function at that deadline. When the client goes away, the request's context ends and the function is interrupted, unless the request carries an `Idempotency-Key`. The answer reaches the client only after the activation was written, so what the client was told can be read back.

Most of the time of a small synchronous call is the one durable write. Measurements of this path, with functions in processes of their own and inside the invoker, are in [Capacity and Limits](Operators-Capacity-and-Limits#latency-of-a-synchronous-call); `make bench-sync` repeats them on a running stack.

Idempotency adds a correlation key. When the client sends `Idempotency-Key`, the gateway stores the function's answer in CefasDB, and for an hour any gateway replica answers a repetition of the request with it. The record belongs to the caller and the function, and the gateway looks for it only after it has authorized the caller. The gateway also derives a stable `activation_id` from the record and the request. If it died before it could store the answer, the repeated request has the same `activation_id`, and the invoker answers it with the stored result of the finished activation. This protects against client-side retries, network failures between client and gateway, and gateway crashes. Only what the function answered is stored under the key: a request that was refused before the function ran (`429`, `503`) is not stored, so repeating it runs the function.

Rate limiting is enforced at the gateway boundary before the invocation. The middleware in internal/roles/gateway/ratelimit_mw.go applies a per-tenant RPS limit (`rate_limits.tenant_rps`) and, when `rate_limits.function_rps` is above 0, a per-function one on top. Requests that exceed either return `CS_RATE_LIMITED` and never reach an invoker. The rate limiter is replica-local; in a multi-replica deployment, the effective cluster-wide rate is `replicas * configured_rps`. Operators tuning these values should account for replica count.

## Data flow: scheduled invocation

Nobody waits for a scheduled invocation. codeQ produces the tick, the invoker takes it from the queue and runs the function, and the activation is the durable record.

```mermaid
sequenceDiagram
  participant CP as Control role
  participant K as CefasDB
  participant Q as codeQ
  participant I as Invoker role

  CP->>Q: PUT schedule rule (create, and once a minute to reconcile)
  CP->>K: store the schedule record
  loop Every slot of the rule
    Q->>Q: put a tick on cs.schedule
  end
  Q->>I: Deliver the tick
  I->>K: GetSchedule
  K-->>I: schedule (or not found: answer skipped, remove the rule)
  I->>K: ResolveVersion + GetVersion
  I->>I: check invoke_schedule_roles
  opt overlap_policy = skip
    I->>K: mark the schedule as running
    K-->>I: ok (or already running: answer skipped)
  end
  I->>K: write ActivationRecord(running)
  I->>I: execute
  I->>K: write terminal activation, then logs
  I->>Q: Answer the tick (or return it for a retry)
```

The answer of the tick is what takes it off the queue. A tick that will not run — the schedule was deleted or disabled, the previous tick is still running under `skip`, or the version does not let schedules invoke it — is answered as skipped, not failed: nothing is wrong with the queue's message.

Scheduled invocations differ from HTTP invocations in two other important ways. First, the principal is synthetic — the invoker stamps `sp:cs-scheduler` as the actor sub, since no human is in the loop. It carries the roles `role:worker` and `sp:cs-scheduler`, and the tick runs only if one of them is in the version's `invoke_schedule_roles` allowlist. Second, the activation ID follows from the tick, so a tick that is delivered again continues its own invocation instead of starting a second one.

## Data flow: Cadence Activity

Activity invocations look like HTTP invocations from the invoker's perspective — same request, same execution, a caller that waits. The difference is on the ingress side: the poller takes the task from Cadence and reports the outcome back to it.

```mermaid
sequenceDiagram
  participant C as Cadence
  participant P as Cadence role
  participant I as Invoker role
  participant K as CefasDB

  P->>C: PollForActivityTask (long-poll)
  C-->>P: ActivityTask (task_token)
  P->>P: dedup check (task_token hash)
  P->>P: build InvocationRequest
  P->>I: Invoke (function call, or POST /internal/v1/invoke)
  I->>K: load bundle / execute / write activation
  I-->>P: InvocationResult
  P->>P: cache result by task_token
  alt success
    P->>C: RespondActivityTaskCompleted
  else failure
    P->>C: RespondActivityTaskFailed
  end
```

The poller bridges two protocols: Cadence RPC on one side and the invoker on the other. The bridge is durable because Cadence will redeliver any unacked task. While the poller runs, its dedup record answers a redelivery of the same token; after a restart, the stored activation does.

The poller's in-process activation map is the operationally important detail here. When the poller starts an invocation, it stashes a `taskInfo` entry keyed by `activation_id` containing the `task_token`, binding key, and result codec. One goroutine per invocation then waits for the `InvocationResult`, looks up the entry, formats the response per the binding's output codec, and calls `RespondActivityTaskCompleted`, `RespondActivityTaskFailed` or `RespondActivityTaskCanceled`. If the poller restarts in between, the map and the dedup record are lost, because both live in memory, and Cadence delivers the activity again after its own timeout. The `activation_id` derives from the task token, so if the same token comes back the invoker answers with the stored result instead of running the function again. This is the durability seam: in-process state survives normal operation; the activation record in CefasDB survives restarts.

## Data flow: Cadence Workflow (DecisionTask)

Workflow bindings are a different animal. Decision-task execution must be deterministic, so the workflow code runs inside the poller — not in the invoker — against the embedded history that Cadence delivers with each decision task. The invoker is not in the loop.

```mermaid
sequenceDiagram
  participant C as Cadence
  participant P as Cadence role
  participant K as CefasDB
  participant W as workflow.Executor

  P->>C: PollForDecisionTask (long-poll)
  C-->>P: DecisionTask (history, workflow_type)
  P->>K: ResolveVersion + GetVersion + GetBundle
  K-->>P: meta + bundle
  P->>P: bundle.ExtractTar
  P->>W: Execute(source, task)
  W-->>P: Decisions
  P->>C: RespondDecisionTaskCompleted(decisions)
```

The workflow executor at `internal/cadence/workflow` makes the decisions `ScheduleActivityTask`, `StartTimer`, `RecordMarker`, `CancelTimer`, `RequestCancelActivityTask`, `StartChildWorkflowExecution`, `SignalExternalWorkflowExecution`, `RequestCancelExternalWorkflowExecution`, `UpsertWorkflowSearchAttributes`, `CompleteWorkflowExecution`, `FailWorkflowExecution`, `CancelWorkflowExecution` and `ContinueAsNewWorkflowExecution`, hands the workflow its signals and the request to cancel its run, and answers its queries. A workflow that cannot decide fails the decision task (`RespondDecisionTaskFailed`), and Cadence schedules it again. See [Cadence Workflows](Event-Sources-Cadence-Workflows). The contract that workflow code must remain deterministic is what justifies running it inside the poller rather than in the invoker: deterministic replay requires a known process and a known runtime.

Workflow bindings consequently change the scaling shape of the Cadence poller. An activity-kind poller is I/O bound — its work is to long-poll, invoke, and respond. A workflow-kind poller is CPU bound on the decision loop: every replay runs the full workflow code against the history. Operators should size workflow pollers with more CPU headroom per replica and lower per-binding poll concurrency than activity pollers. The two kinds can coexist on the same replica because each binding owns its own goroutines; the poller does not distinguish at the top level.

## Data flow: control-plane mutation + audit

Every mutation through the control plane follows a single contract. The request is authenticated, authorized, and validated; the mutation is written to CefasDB; only after that succeeds does the audit recorder emit an event. This ordering is load-bearing: the audit trail must never include a mutation that did not happen.

```mermaid
sequenceDiagram
  participant C as Client
  participant CP as Control role
  participant T as Tikti
  participant K as CefasDB
  participant SK as Audit Sink
  participant L as ledgerDB (optional)

  C->>CP: REST mutation (e.g., POST /versions)
  CP->>T: GET signing keys (cached)
  T-->>CP: JWKS
  CP->>CP: verify token, authz action + tenant claim
  CP->>CP: validate body / shape / signature
  CP->>K: write the record
  K-->>CP: ok
  CP->>SK: AfterCommit(event)
  alt sink = stdout
    SK->>SK: write JSON line
  else sink = codeq
    SK->>SK: Publish cs.audit.{tenant}
  else sink = webhook
    SK->>L: POST signed event
    L-->>SK: 2xx
  end
  CP->>K: append to the audit history
  CP-->>C: 200/201 + body
```

The audit recorder also adds the event to the tenant's history in CefasDB, which `GET /v1/tenants/{tenant}/audit` reads. The recorder is fault-tolerant: a failure of the sink or of the history does not undo the mutation; the recorder logs a warning and moves on.

Three sink drivers exist out of the box (`internal/audit/sink.go`): stdout (one JSON line per event), codeq (publish to `cs.audit.{tenant}`), and webhook (POST to a configured URL with optional HMAC signing). Operators choose the sink via `plugins.audit.sink` in the config. The stdout sink is the dev default because it requires no external dependency; production deployments typically use webhook (pointing at a ledgerDB ingestor) or codeq (with a separate ingestor that consumes the audit topic with the installation's credential). Switching sinks safely is documented in [Operators: Administrative Operations](Operators-Administrative-Operations).

The audit endpoint pages over a tenant's events, newest first, looking at no more than `plugins.audit.history_limit` stored events (default 1000) for each page, and events expire with `cs_control.limits.activation_ttl_seconds`. Expired events are reachable only through the external sink. This is by design: the history is for near-line replay during operator debugging; the durable record lives in the configured sink.

## Multi-tenant isolation

Tenancy is enforced at every boundary, redundantly and on purpose.

- **URL paths**: every authenticated endpoint encodes the tenant as a path parameter. The handler compares the URL tenant against the principal's tenant claim from Tikti and rejects mismatches with `CS_AUTHZ_RESOURCE_MISMATCH`.
- **Principal checks**: actions are checked against the principal's role set via `authz.CheckAction`. The action namespace (`cs:function:create`, `cs:audit:read`, etc.) is the per-action capability surface.
- **Stored records**: every record of a tenant is stored under a key that contains the tenant. The server takes the tenant from the checked request, not from the client's data, and names are encoded, so no name of a function or key reaches into another tenant. Functions see only their own tenant's `cs.kv` data.
- **codeQ queues**: codeQ derives the tenant from the caller's token. A tenant's topics are reached only with that tenant's credential and the platform's topics only with the installation's. A message from a tenant's queue takes its tenant from the queue, whatever its body says, and the invoker stamps the tenant onto every activation it writes.
- **The internal invoke endpoint**: `POST /internal/v1/invoke` on the invoker's listener accepts only tokens of the installation's own codeQ key. A tenant's token is refused there, whatever its scopes.
- **Function processes**: with `isolation.mode: process` a function process runs one version of one function of one tenant and is never given to another. The invoker serves its `cs.kv` and `cs.codeq` calls as the tenant of the invocation, whatever the process sends.
- **Secret paths**: Vault paths are namespaced as `{base}/{tenant}/...`; the secrets provider never crosses the prefix.
- **Audit event tenant tagging**: audit events carry `tenant` as a top-level field. The audit replay endpoint enforces the tenant claim against the URL tenant before returning any event.

The redundancy is intentional. A single missed check at one layer is recoverable by the next layer. The platform never trusts a single source of tenancy; it cross-checks.

## Failure modes

How far a failure reaches depends on how the roles are divided over processes. In one process, every role stops and starts together. With the roles in separate processes, each failure below has a bounded blast radius.

**Control plane down**: lifecycle mutations are unavailable, and so are `:invoke` calls and the reading of activations and logs. The rest keeps running — HTTP invocations through the gateway, Cadence tasks, subscriptions, and the ticks of existing schedules, which codeQ produces and the invoker runs. Schedules cannot be created or deleted, and the reconciliation of schedule rules pauses. Recovery: restart. State lives in CefasDB; no data loss.

**Gateway down**: HTTP invocations fail at the load balancer. Schedules, subscriptions, API calls and Cadence triggers keep working. Recovery: scale up replacement replicas. Clients see HTTP 502/503 until capacity returns.

**Cadence poller down**: Cadence stops receiving acknowledgments for in-flight tasks. Cadence redelivers; if the same task token comes back, the invoker answers it from the stored activation. Schedules and HTTP invocations unaffected. Recovery: restart.

**Invoker down (all replicas)**: callers that wait are answered `503 CS_INVOKER_UNAVAILABLE` at once; Cadence activities are failed, and Cadence retries them by policy. Work on the queue is not lost: asynchronous API calls, ticks and subscription messages wait on codeQ and run when invokers return, and codeQ goes on producing ticks meanwhile. Messages that an invoker held when it died come back when their lease runs out. Recovery: scale up.

**Invoker at its limit**: callers that wait are refused with `429` and `Retry-After: 1`, counted in `cs_invoker_refused_total`. Queued work goes back to its queue and comes again after waits that grow from about a second, which shows as tasks that wait on codeQ (`delayed` in the statistics of the queue); `cs_invoker_queue_lag_seconds` measures the wait for a first delivery and does not show it. Recovery: add invoker replicas, or raise `max_inflight` if the replicas have room.

**A function passes a limit, or its process ends**: with `isolation.mode: process`, only that invocation fails, with error type `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed`, `Timeout` or `Canceled`. The invoker and the other functions it runs go on, and `cs_invoker_functions_stopped_total{reason}` counts the processes that ended without an answer. With `mode: none` a cs-js function has no memory limit, and one that fills the memory of the invoker takes the invoker, and the work of every tenant in it, with it. Recovery: nothing on the platform side; the tenant fixes the function or publishes a version with a larger `memoryMb`. See [Runbooks](Operators-Runbooks).

**No function process can be started**: the invoker logs `cannot start a process for functions`. Invocations that find neither a kept nor a spare process fail with `503 CS_INVOKER_UNAVAILABLE`, and queued work goes back to the queue. An invoker with `mode: process` that cannot start its first function process does not start at all. Recovery: give the invoker's machine or container the memory and processes it needs.

**codeQ down**: the control plane and the Cadence poller report not ready on `/readyz`; the gateway and the invoker stay ready, because synchronous invocations do not use codeQ, and go on serving them. Asynchronous API calls fail, schedules cannot be created or deleted, and no ticks are produced. Consumers keep trying, with pauses of a few seconds. Recovery: restore codeQ. The platform resumes from where it left off without a restart; codeQ does not make up for the slots a schedule missed one by one, it fires one tick and resumes.

**CefasDB down**: every role fails readiness probes, and calls fail with `503 CS_STORAGE_UNAVAILABLE`. Work that was already queued goes back to the queue each time an invoker fails to run it, with a pause that grows from 1 second to 5 minutes, and codeQ dead-letters it after 20 deliveries. Recovery: restart the node; the server resumes without a restart. There is no second node to fail over to, so this is the single hardest dependency. If its disk is lost, everything written since the last backup of the data directory is lost with it. See [CefasDB](Enabled-Services-CefasDB).

**Tikti down**: callers' tokens are still accepted, because the signing keys are cached. Sous cannot obtain new access tokens for CefasDB and codeQ, or for the invoker in another process, so the platform stops when the current ones expire, with `CS_IDENTITY_UNAVAILABLE`, and readiness fails with them. Recovery: restore Tikti; no restart is needed.

**Vault down**: invocations that reference secrets fail before the function runs, with `CS_SECRET_UNAVAILABLE`. Invocations that do not reference secrets keep running. Recovery: restore Vault.

**Cadence down**: workflow and activity triggers stop. The Cadence poller logs poll failures and polls again after 200 ms; it does not crash. Other triggers unaffected. Recovery: restore Cadence; the poller resumes.

The pattern is consistent: each failure is surfaced through a typed error and is recoverable by restoring the failed component. The state of record is always CefasDB plus codeQ; the Sous processes themselves are interchangeable replicas.

Two anti-patterns worth calling out. First, do not run the invoker and a workflow-kind Cadence poller on the same node when CPU is constrained — the activity poller's long-poll cost is small, but a workflow poller's decision-loop execution shares CPU with invoker workloads in unhelpful ways. Second, do not co-locate CefasDB and codeQ on the same hardware: a disk-subsystem incident then takes down the database and the queue simultaneously.

## Scaling characteristics

Each role has a distinct scaling profile, and matching that profile to the operator's observed workload is the core of capacity planning. One process with every role is the simplest installation; separate processes per role are what lets each be scaled on its own.

**The control plane** scales with API-call rate, not with tenant count or function count. It is the slowest-changing dimension of the platform. A mutation waits for its writes to reach CefasDB's disk; if mutation latency climbs, look at that disk, not at the replica count.

**The gateway** scales with HTTP request rate. Each in-flight request holds a goroutine and, when the invoker is another process, one HTTP connection to it for as long as the function runs. The gateway does not poll for results.

**The invoker** scales with invocation throughput times function CPU/memory cost. Its resource consumption is dominated by the runtime — cs-js is the lightest, cs-wasm next, cs-python the heaviest. `max_inflight`, the tenant's share and `max_concurrency` are per process, so adding replicas adds room. With `isolation.mode: process` every running function is a process of its own, and the spare and kept processes wait beside them; size the memory of a replica by [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function). Mixed-runtime fleets often benefit from separate node pools or NodeAffinity rules to keep memory-heavy Python invocations off the CPU-heavy JS invokers. cs-python functions run only on invokers whose image has `python3`; the shipped server image has none.

**Schedules** need no process of their own. Their cost is one codeQ rule per schedule and one queued tick per slot, which an invoker runs.

**The Cadence poller** scales with the total number of Cadence pollers across all bindings. Per-binding tuning (`pollers.activity`, `max_inflight_tasks`) is more impactful than replica count for most fleets. A common deployment runs 2 replicas with most of the concurrency at the binding level.

**CefasDB** does not scale out: the supported topology is one node. An invocation whose caller waits makes one write that waits for its disk: the final state of the activation together with its log. Queued work makes three: the start, the final state, and the log. Prefer storage with fast syncs.

The capacity-planning shortcut is to start with the chart defaults, observe steady-state CPU, refusals and queue lag for a representative workload, and adjust the dominant constraint. Sous publishes the metrics required for this decision at `/metrics`.

## Identity flow

Identity threads through every component but has a single canonical resolution path. Every external request to a public Sous endpoint (the control plane's REST surface, the gateway's invoke surface) carries a bearer token. The receiving role verifies the token with Tikti's published signing keys and takes the principal from its claims: `sub`, `tenant`, and `roles`. The principal flows into the handler context via the `authz` middleware (cited at internal/authz).

The handler then performs two checks. First, the principal's tenant claim must match the URL's tenant parameter — anything else is a cross-tenant attempt and returns `CS_AUTHZ_RESOURCE_MISMATCH`. Second, the requested action (`cs:function:create`, `cs:function:invoke:http`, etc.) must be in the principal's role-derived capability set; missing capability returns `CS_AUTHZ_DENIED`.

For invocation paths, the principal is propagated into the `InvocationRequest` and carried to the invoker. Before an invocation runs, a third check is enforced: the function's per-trigger role allowlist (`config.authz.invoke_http_roles`, `config.authz.invoke_schedule_roles`, `config.authz.invoke_cadence_roles`) must intersect with the principal's roles. The gateway, the control plane and the Cadence poller make this check before they call the invoker; for a schedule the invoker makes it when it takes the tick. The three-level check (tenant claim, action capability, function role allowlist) is intentional defense in depth.

Synthetic principals are stamped for triggers where no human is in the loop. A scheduled invocation runs as `sp:cs-scheduler` with `role:worker`. A Cadence activity runs as `sp:cs-cadence-poller` with `role:cadence`. A subscription's invocation runs as `subscription:<binding>` with `role:subscription`. These principals never appear in Tikti; they are pure platform identities. A function that should not be schedulable simply omits both `role:worker` and `sp:cs-scheduler` from its `invoke_schedule_roles` allowlist.

Between the processes of one installation, identity is the installation's own codeQ API key, as described under [Component overview](#component-overview). It grants nothing new: whoever holds a token of that key can already put invocations for any tenant on the installation's queue.

## Backpressure surfaces

The platform exposes backpressure through three distinct surfaces, each operationally meaningful.

**HTTP-side backpressure** is per-tenant rate limiting in the gateway. When a client exceeds its rate, the gateway returns `CS_RATE_LIMITED` with a `Retry-After` header. This surface is preemptive — it sheds load before it reaches an invoker.

**Execution-side backpressure for callers that wait** is refusal. An invoker at its own limit, or a tenant at its share, answers `429` with `Retry-After: 1` at once instead of making the caller wait; `cs_invoker_refused_total{reason}` counts these by `invoker`, `tenant` and `function`. Only the function's own `max_concurrency` makes a waiting caller stand in line, and only until the deadline of its invocation.

**Queue-side backpressure** applies to the work nobody waits for. A consumer that has taken a message for which the invoker has no room gives it back to codeQ, without a delivery counted, and all of the work waits there, with no lease held. `cs_invoker_queue_lag_seconds` reports how long the message last taken from `cs.invoke` had waited there for its first delivery. Lag that keeps growing, or tasks that pile up as `delayed` in codeQ's statistics of the queue, is the signal that the invokers are under-provisioned for the queued work.

The three surfaces compose. A misbehaving tenant first hits the rate limit (preemptive), then the tenant's share of the invoker. Each surface has a typed error or a metric, so operators can attribute observed pressure to the right cause.

## Versioning and rollout

Sous functions are versioned by a per-function counter. Every publish takes the next number for its draft and produces an immutable version in CefasDB (configuration, bundle and SBOM). Numbers only grow, and an abandoned publish leaves a gap. Aliases map human-readable names (`prod`, `staging`, `canary`) to specific version numbers. Aliases are the rollout mechanism: an operator promotes a new version by pointing the `prod` alias at it, and rolls back by repointing the alias at the previous version.

This versioning scheme has two important properties. First, no version is ever overwritten — a published version is a content-addressable artifact that cannot change. Second, a version number is never reused. Deleting the function (`deleteFunction`) marks it deleted, so that nothing runs it any more, then removes its triggers, aliases and versions, but keeps the counter, so a function created again under the name goes on from the last number. Bundles stay in CefasDB under their digests, so an invocation in flight that already resolved version N still finds its bundle.

Alias rollouts are atomic single-writes (`PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}`). The role that accepts an invocation reads the alias then (for schedules and subscriptions, the invoker does when it takes the message), and the resolved version is stamped into the activation record, so an alias change mid-traffic produces a clean cutover: requests in flight at the moment of cutover land on whichever version they read; subsequent requests land on the new version. There is no version-pinning window.

Operators running blue-green deployments typically use two aliases (`prod-blue`, `prod-green`) plus a third alias (`prod`) pointing at whichever color is live. The cutover is a single alias write; rollback is a single alias write back. The two color aliases stay pinned to their respective versions and serve as a safety net during the rollout window.

## Observability boundaries

Each Sous process emits two observability streams: structured logs and Prometheus metrics. The streams have different consumers and different latency characteristics.

Logs are emitted to stdout as JSON, one event per line, with a stable schema (`ts_ms`, `level`, `service`, `message`, `request_id`, and `tenant`, `namespace`, `function`, `activation_id` where they apply). The `observability.Logger` in `internal/observability` enforces this contract. The `service` field names the part of the server that wrote the line: `cs-control`, `cs-http-gateway`, `cs-invoker`, `cs-cadence-poller`, `codeq` or `cefasdb`. Logs are intended for human reading and ad-hoc query — operators ship them through a log aggregator (fluent-bit, vector, cloud-provider log collection) to a query engine (Elasticsearch, Loki, BigQuery).

Metrics are exposed at `/metrics` on every listener. A process serves the same set of measurements on every port it listens on, whatever roles it has, so each process is scraped once, on one port; scraping two ports of one process counts everything twice. The metric prefix is `cs_`. The most operationally important metrics are `cs_invocations_total`, `cs_invocation_duration_seconds`, `cs_api_requests_total`, `cs_api_request_duration_seconds`, `cs_invoker_inflight`, `cs_invoker_refused_total`, `cs_invoker_queue_lag_seconds` and `cs_schedule_ticks_total`. Metrics are pulled by Prometheus on a scrape interval; the scrape configuration is operator-side (not in the chart). The full list is in [Observability](Operators-Observability).

The gateway records the W3C `traceparent` header of a request in the trigger source of the invocation, where the activation keeps it. Activations that call each other are linked through `X-CS-Parent-Activation`, and `GET /v1/tenants/{tenant}/activations/{id}/tree` returns the resulting tree, which also lists the retries of a queued invocation under its first attempt.

The streams complement each other. Logs answer "what happened?", metrics answer "how often / how fast?", and the activation tree answers "what called what?". An operator response to an incident typically queries metrics first (to confirm the symptom) and reads logs and activations after (to understand the failure mode).
