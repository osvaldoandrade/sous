# Operators: Architecture

This page explains how Sous is built: the roles of the server, the services it depends on, the path of each kind of call, and what stops working when a part fails. Read it before you deploy Sous, and come back to it when you size or debug an installation.

## The parts

Sous is one server binary, `cs-server`. The flag `--roles` says which jobs a process does:

| Role | What it does | Listens on (default) | Setting |
|---|---|---|---|
| `control` | The **control plane**: the REST API that publishes and manages functions. It also keeps the schedule rules on codeQ up to date | `:8080` | `cs_control.http.addr` |
| `gateway` | The **HTTP gateway**: serves functions at `/v1/web/...` | `:8081` | `cs_http_gateway.http.addr` |
| `invoker` | The **invoker**: runs the functions. It takes calls from the other roles and queued work from codeQ | `:8082` | `cs_invoker_pool.http.addr` |
| `cadence` | The **Cadence poller**: takes activities and decision tasks from Cadence | `:8084` | `cs_cadence_poller.http.addr` |

Without `--roles`, a process has the roles `control,gateway,invoker`, which is a whole installation. The `cadence` role starts only when you name it. The server refuses to start with a role name it does not know.

Each role has its own listener, and each listener serves `/healthz`, `/readyz` and `/metrics`, unless `server.metrics.addr` gives `/metrics` a listener of its own. There is no scheduler process, and nothing listens on `:8083`.

Sous depends on these services:

| Service | Needed | What Sous uses it for |
|---|---|---|
| **CefasDB** | Always | The database. It holds everything that survives a restart |
| **codeQ** | Always | The task queue for asynchronous work. It also produces the ticks of schedules |
| **Tikti** | Always | The identity provider. It issues the tokens of callers, and the tokens Sous uses on CefasDB and codeQ |
| **Cadence** | For Cadence activities and workflows | The workflow engine |
| **Vault** | For secrets, in production | The secrets store |
| **ledgerDB** or another audit store | For tamper-evident audit | Receives the audit events, through a webhook or codeQ |

```mermaid
graph TD
  Client[Client] -->|HTTPS /v1/web| GW[gateway]
  Client -->|REST| CP[control]
  Cad[cadence]
  INV[invoker]

  GW -->|invoke, caller waits| INV
  CP -->|sync invoke, caller waits| INV
  Cad -->|invoke, Cadence waits| INV

  CP -->|async calls, schedule rules| Q[(codeQ)]
  Q -->|async calls, ticks, tenant topics| INV
  INV -->|results, dead letters| Q

  CP <-->|read, write| KV[(CefasDB)]
  INV <-->|read, write| KV
  GW <-->|read, write| KV
  KV -->|read| Cad

  CP -->|signing keys| TK[Tikti]
  GW -->|signing keys| TK
  INV -->|secrets| V[Vault]

  Cad <-->|tasks| CD[Cadence]
  INV -->|heartbeats, workflow calls| CD

  CP -->|audit events| LDG[audit sink]
```

The diagram leaves out one edge: every process exchanges the installation's API keys at Tikti for the access tokens it shows to CefasDB, to codeQ, and to an invoker in another process.

## The two paths of a call

Which path a call takes depends on whether its caller waits for the result.

| | The caller waits | The caller does not wait |
|---|---|---|
| **Triggers** | HTTP request to the gateway, synchronous `:invoke` call, Cadence activity | API call in `async` mode, tick of a schedule, message of a subscription |
| **Path** | Straight to an invoker. Nothing is queued | Through codeQ, from where an invoker takes it |
| **When the invoker is full** | Refused at once with `429` | Goes back to the queue and waits there |
| **When the function fails** | The caller gets the failure. Sous does not retry | Sous retries when the [retry policy](Managing-Functions-Retries) allows it |
| **When the invoker dies** | The caller gets an error and decides whether to repeat the call | codeQ delivers the work to another invoker |

On the direct path, the call is a function call when the process has the `invoker` role. Otherwise it is an HTTP request, `POST /internal/v1/invoke`, to the invoker's listener.

## One process or several

To run functions apart from the APIs, start separate processes with the same configuration:

```bash
cs-server --config config.yaml --roles invoker
cs-server --config config.yaml --roles control,gateway
cs-server --config config.yaml --roles cadence   # only with Cadence
```

Set `cs_invoker_pool.url` to the address of the invoker processes, or of a load balancer in front of them, for example `http://cs-invoker-pool:8082`. A process without the `invoker` role does not start without this setting. The Helm chart runs one Deployment per role.

Processes with the same roles are interchangeable replicas: their state is in CefasDB and codeQ, and they share one configuration file, which each reads when it starts.

**How the processes recognize each other.** Every process holds the installation's codeQ API key (`plugins.messaging.codeq.credential`). To call an invoker, a process shows a Tikti access token of that key. The invoker accepts a token that Tikti signed, that has not expired, and that has the same tenant and audience as its own token. It refuses users' tokens and tenants' codeQ keys. The key grants nothing extra: whoever holds it can already queue invocations for any tenant.

**Connections to the invoker.** A process keeps up to 256 idle connections to `cs_invoker_pool.url` and closes one after 30 seconds without use. The invoker's server closes idle connections later, after 60 seconds, so no call goes out on a connection that the server is closing.

**Shutdown.** On SIGINT or SIGTERM, a process stops accepting requests and gives those in flight up to `server.shutdown_grace_ms` (10 seconds by default) to finish. Its queue consumers take no new messages and finish the ones in hand. A second signal ends the process at once.

**Failure of a role.** When one role of a process fails, the whole process exits, so that your supervisor restarts all its roles.

## The control plane

The control plane serves the [REST API](Developers-REST-API) under `/v1/tenants/{tenant}/...`:

| Resource | What you can do |
|---|---|
| Functions | Create, list, read, delete |
| Drafts and versions | Upload a **draft** (a bundle that is not yet a version), publish it as a **version** (immutable, numbered), read versions and their SBOM |
| Aliases | Point a name such as `prod` at a version; list, read and delete aliases |
| Invocations | Call a function with `POST .../functions/{name}:invoke`, in `sync` or `async` mode |
| Schedules, subscriptions, Cadence worker bindings | Create, list, read, update and delete. You can also enable and disable a subscription |
| Activations | List them, and read the record, the log and the tree of calls. An **activation** is the record of one run |
| Signing keys | Rotate, read the active key, revoke |
| Egress policy | Read and replace where the tenant's functions may connect |
| Audit history | Read the tenant's recent changes |

It is the only role that writes functions, versions and aliases. Most of its endpoints see little traffic, so one or two replicas are enough. Replicas do not coordinate: what may happen only once, such as creating a function, is a conditional write in CefasDB. Of two concurrent updates of an alias, the last one wins.

### What happens on a change

Every change follows the same order:

1. Verify the token, and check the tenant and the action (see [Identity](#identity)).
2. Validate the request.
3. Write the change to CefasDB.
4. Send an audit event to the configured sink, and add it to the tenant's audit history in CefasDB.
5. Answer the caller.

The event is sent only after the write succeeds, so the audit trail never shows a change that did not happen. If the sink or the history fails, the change stays and the request succeeds; the control plane logs a warning.

```mermaid
sequenceDiagram
  participant C as Client
  participant CP as control
  participant T as Tikti
  participant K as CefasDB
  participant SK as Audit sink

  C->>CP: change (for example POST /versions)
  CP->>T: GET signing keys (cached)
  CP->>CP: verify token, tenant and action
  CP->>CP: validate the request
  CP->>K: write the record
  K-->>CP: ok
  CP->>SK: audit event
  CP->>K: add the event to the audit history
  CP-->>C: 200 or 201
```

`plugins.audit.sink` chooses the sink:

| Sink | What it does | Typical use |
|---|---|---|
| `stdout` (default) | Writes one JSON line per event | Development. Needs nothing else |
| `codeq` | Publishes to the topic `cs.audit.{tenant}` on the installation's own queues | Production, with a consumer that holds the installation's credential |
| `webhook` | Sends `POST` to a URL, signed with HMAC when you set a secret | Production, for example in front of ledgerDB |

The history serves `GET /v1/tenants/{tenant}/audit`, newest first. Events expire after `cs_control.limits.activation_ttl_seconds` (7 days by default), and each page looks at no more than `plugins.audit.history_limit` stored events (1000 by default). The sink is the long-term record. To change it safely, see [Change the audit sink](Operators-Administrative-Operations).

### Publishing a version

A publish takes a draft ID and, optionally, a signature in the header `X-CS-Signature`. The control plane:

1. Loads the draft and checks its files, its manifest and its limits.
2. Verifies the signature, when there is one, with the tenant's active Ed25519 key. The signature covers the bundle's SHA-256 and the version's configuration.
3. Reserves the next version number for the draft.
4. Writes the bundle and the SBOM, then the version, then the pointer to the latest version, then the alias if you asked for one.
5. Emits the audit event `function.publish`.

Readers see nothing of the version until its record is complete. If a publish is interrupted, repeat it with the same draft: it finishes under the same number. An abandoned publish leaves a gap in the numbers.

### Calling a function through the API

- **`sync`** (the default): the control plane passes the call to an invoker and returns the result. The response is `200` also when the function failed, and `504 CS_RUNTIME_TIMEOUT` when it did not end by its deadline.
- **`async`**: the control plane records the activation as `queued`, publishes the call to the codeQ topic `cs.invoke` and returns `202` with the activation ID and `"status":"queued"`.

### Keeping schedules on codeQ

A **schedule** is a record in CefasDB and a rule on codeQ. The record is the truth, and the rule follows it:

- Creating or updating a schedule sends the rule to codeQ first. If codeQ refuses the rule, nothing is stored.
- Deleting a schedule removes the record first and then the rule. If codeQ does not answer, the delete still succeeds. The rule goes later, at its next tick or at the next comparison.
- Once a minute, the control plane compares all rules with the records. It creates or corrects the rules that differ, and removes those without a record.

## The HTTP gateway

The gateway serves `/v1/web/{tenant}/{namespace}/{function}/{ref}`, where `{ref}` is a version number or an alias. For each request it:

1. Verifies the token with Tikti's signing keys, and checks that its tenant is the one in the URL.
2. Applies the rate limits.
3. Checks that the caller may perform `cs:function:invoke:http`.
4. Resolves the alias to a version, and checks the caller's roles against the version's `authz.invoke_http_roles`.
5. Checks the size of the query, the headers and the body.
6. Looks for a stored response, when the request has an `Idempotency-Key`.
7. Builds the event (the API Gateway HTTP payload, version 2.0) and an `InvocationRequest` whose deadline is now plus the version's timeout.
8. Passes the request to an invoker and waits.
9. Returns the function's status code, headers and body.

```mermaid
sequenceDiagram
  participant U as Client
  participant G as gateway
  participant T as Tikti
  participant K as CefasDB
  participant I as invoker
  participant V as Vault

  U->>G: HTTPS request with token
  G->>T: GET signing keys (cached)
  G->>G: verify token, tenant, rate, action
  G->>K: resolve the alias, read the version (cached)
  G->>G: check roles and size limits
  G->>I: invoke (function call, or POST /internal/v1/invoke)
  I->>I: take a place, or refuse with 429
  I->>K: load the bundle (cached)
  I->>I: wait for a max_concurrency place
  I->>V: read secrets, if the version has any
  I->>I: run the function
  I->>K: write the activation and its log (one write)
  I-->>G: result
  G-->>U: HTTP response
```

**When the call fails:**

| Response | Meaning |
|---|---|
| `504 CS_RUNTIME_TIMEOUT` | The function reached its timeout. The activation has the status `timeout` and the error type `Timeout` |
| `500 CS_RUNTIME_MEMORY_LIMIT` | The function passed its memory limit |
| `500 CS_RUNTIME_EXCEPTION` | The function failed in another way |
| `429 CS_RATE_LIMITED` | The tenant or the function is over its request rate |
| `429 CS_CONCURRENCY_LIMIT` | The invoker already runs `cs_invoker_pool.workers.max_inflight` functions, or the function was at its `max_concurrency` until the call's deadline |
| `429 CS_TENANT_INFLIGHT_LIMIT` | The tenant already uses its whole share of the invoker |
| `503 CS_INVOKER_UNAVAILABLE` | No invoker could be reached, or it could not start a process for the function |

Every `429` carries a `Retry-After` header. After a `429` or a `503 CS_INVOKER_UNAVAILABLE` because no invoker was reached, the function did not run.

**Rate limits.** `cs_http_gateway.rate_limits.tenant_rps` limits each tenant, and `function_rps`, when above 0, each function on top. The control plane applies the same limits to `:invoke`. Each replica counts on its own, so the rate of the whole cluster is the number of replicas times the setting.

**When the client disconnects**, the invoker interrupts the function, and the activation ends with the status `error` and the error type `Canceled`. A function process that has not answered 500 ms after the cancellation is ended. A request with an `Idempotency-Key` is the exception: its function runs to the end and the response is stored.

**Idempotency.** With an `Idempotency-Key`, the gateway stores the function's response in CefasDB for one hour, and any replica returns it when the same caller repeats the same request to the same function. The gateway looks for a stored response only after it authorizes the caller.

- The activation ID is derived from the key and the request. If the gateway dies before it stores the response, the repeated request finds the result in the activation.
- While the first request runs, a repetition gets `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After`.
- After a `429`, the key is free again, and repeating the request runs the function.
- After a `503`, or another server error without a result from the function, the function may still be running. The key stays held until 30 seconds after the call's deadline, and until then a repetition gets the `409`.

**Functions that call functions over HTTP.** When a function sends a request to one of the gateway's own hosts (`cs_invoker_pool.parent_activation_hosts`), the runtime adds the header `X-CS-Parent-Activation`. The gateway stores the parent in the new activation, which is how the API shows the tree of calls. Requests to any other host never carry the header. A function can also call another one directly with `cs.invoke`: see [Calling another function](Programming-Model-Functions#calling-another-function).

The gateway keeps only rate-limit counters, signing keys and short-lived caches in memory, so you can add replicas freely. [HTTP](Event-Sources-HTTP) describes this trigger in full.

## Schedules

codeQ's cron produces the ticks of schedules, as messages on the topic `cs.schedule` of the installation's own queues (`plugins.messaging.codeq.topics.schedule`). The invoker takes each tick and runs the function. The tick names only the schedule: the invoker reads what to run when it takes the tick, so a change to the schedule applies to ticks that already wait.

```mermaid
sequenceDiagram
  participant CP as control
  participant K as CefasDB
  participant Q as codeQ
  participant I as invoker

  CP->>Q: register the rule
  CP->>K: store the schedule
  loop Every slot of the rule
    Q->>Q: put a tick on cs.schedule
  end
  Q->>I: deliver the tick
  I->>K: read the schedule and the version
  I->>I: check invoke_schedule_roles
  opt overlap_policy = skip
    I->>K: mark the schedule as running
  end
  I->>K: write the activation as running
  I->>I: run the function
  I->>K: write the final state, then the log
  I->>Q: complete the tick, or return it for a retry
```

- **Rule.** An interval schedule becomes the rule `@every <n>s`. A cron schedule passes its five fields and its time zone. If codeQ refuses the rule, the request fails with `400 CS_VALIDATION_FAILED` and codeQ's message.
- **First tick.** It comes at the first slot of the rule, not when you create the schedule.
- **Missed slots.** When codeQ was down, it fires one tick and resumes; it does not make up for each slot. Ticks produced while Sous was down wait on the queue and run when it is back.
- **Overlap.** With `skip`, a tick that arrives while the previous one still runs is skipped. With `queue` and `parallel`, every tick runs.
- **Skipped ticks.** A tick is also skipped when its schedule was deleted or disabled, or when the version does not allow schedules. A skipped tick is complete, not failed.
- **Jitter.** `jitter_ms` delays each tick by a part of it that is fixed for the schedule, so schedules with the same rule do not all start at once. A delay of a second or more is spent on the queue, a shorter one in the invoker.
- **Retries.** The policy in `cs_invoker_pool.retry` applies. See [Retries](Managing-Functions-Retries).
- **Identity.** The function runs as `sp:cs-scheduler`, with the roles `role:worker` and `sp:cs-scheduler`. One of them must be in the version's `authz.invoke_schedule_roles`.
- **Activation.** The trigger is `schedule`, with `schedule_name` and `tick_id` in its source. The activation ID is derived from the tick, so a tick that codeQ delivers again continues the same activation.

The installation's codeQ API key needs the scope `codeq:schedules:manage`. Without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope. The server ignores the settings under `cs_scheduler`. See [Schedule](Event-Sources-Schedule).

## The Cadence poller

A **worker binding** connects a Cadence task list to functions. For each enabled binding, the poller runs `pollers.activity` long polls per replica: a binding with 8 pollers on 2 replicas makes 16 long polls. It reads the bindings again every `cs_cadence_poller.refresh_seconds`, so a change needs no restart. The binding's `max_inflight_tasks` bounds its tasks in progress in one replica, so that one binding cannot fill the poller.

The poller polls a binding only when its tenant owns the Cadence domain, as `cs_cadence_poller.tenant_domains` says. It logs the others and counts them in `cs_cadence_bindings_unowned`.

### Activities

The poller passes each activity to an invoker, waits, and reports the outcome to Cadence:

```mermaid
sequenceDiagram
  participant C as Cadence
  participant P as cadence
  participant I as invoker
  participant K as CefasDB

  P->>C: PollForActivityTask (long poll)
  C-->>P: task with its token
  P->>K: resolve the version, check its roles
  P->>I: invoke (function call, or POST /internal/v1/invoke)
  I->>K: load the bundle, run, write the activation
  I-->>P: result
  alt success
    P->>C: RespondActivityTaskCompleted
  else the workflow canceled the activity
    P->>C: RespondActivityTaskCanceled
  else failure
    P->>C: RespondActivityTaskFailed
  end
```

- **Redelivery.** The activation ID is derived from the task token. If Cadence delivers the same token again, the invoker returns the stored result once the activation has finished, and does not run the function again. This also holds after the poller restarts.
- **Retries.** Sous does not retry an activity. A failure goes to Cadence, which applies the activity's own retry policy. That includes a call that could not run, because the invoker was full or could not be reached.
- **Heartbeats.** The invoker that runs the function sends the heartbeats of `cs.cadence.heartbeat`, at most `cs_cadence_poller.heartbeat.max_per_second` per activity. They work with any number of replicas.
- **Calls to workflows.** The invoker also makes the calls of `cs.cadence.startWorkflow` and the functions beside it, on the domains of the tenant. See [Workflow Clients](Programming-Model-Workflow-Clients).
- **Shutdown.** The poller waits up to `server.shutdown_grace_ms` to report the activities in progress.

> **Note:** Heartbeats and calls to workflows leave from the invoker, so the invoker processes need `cs_cadence_poller.cadence.addr` too.

### Workflows

A binding with `"kind": "workflow"` takes decision tasks. The poller runs the workflow code itself: it replays the code against the history that Cadence sends with the task, and answers with the workflow's decisions.

```mermaid
sequenceDiagram
  participant C as Cadence
  participant P as cadence
  participant K as CefasDB

  P->>C: PollForDecisionTask (long poll)
  C-->>P: task with the history
  P->>K: read the version and its bundle
  P->>P: replay the workflow against the history
  alt the workflow decided
    P->>C: RespondDecisionTaskCompleted (decisions)
  else it could not decide
    P->>C: RespondDecisionTaskFailed
  end
```

- Workflow code must be deterministic, because each decision task runs it again from the start.
- The poller also answers the workflow's queries and delivers its signals and cancellation requests.
- The poller calls an invoker only for local activities (`cs.workflow.executeLocalActivity`), which run inside the decision task.
- When a workflow cannot decide, Cadence schedules the decision task again.
- A run stays on the version it started with. See [Versions of a run](Event-Sources-Cadence-Workflows#versions-of-a-run).

## The invoker

The invoker is the role that runs user code, apart from workflow code. It serves the calls of the other roles, and it consumes `cs.invoke`, `cs.schedule` and the topics of the tenants' subscriptions.

### The steps of an invocation

1. **Validate.** The request must name an activation, a request, a tenant, a namespace and a function. Otherwise it fails with `CS_VALIDATION_FAILED`.
2. **Take a place** in the invoker and in the tenant's share of it. See [Concurrency limits](#concurrency-limits).
3. **Look for an earlier run.** If the activation already finished, the invoker returns the stored result and runs nothing. It skips this check for a new call without an `Idempotency-Key`.
4. **Resolve.** The function must exist and not be deleted. An alias becomes a version, which the activation records.
5. **Load the bundle** from the cache or from CefasDB, and check its SHA-256.
6. **Verify the signature**, when the version was published with one.
7. **Take a `max_concurrency` place** of the version.
8. **Record the start**, for queued work only: an activation with the status `running`, so that a second delivery of the message finds it.
9. **Read the secrets** the version names. The function reads them with `cs.env.get`.
10. **Run the function** in its runtime, `cs-js`, `cs-python` or `cs-wasm`.
11. **Redact and cut.** The values of the secrets become `[redacted]` in the log and the error. The result, the error and the log are cut at `max_result_bytes`, `max_error_bytes` and `max_log_bytes` (`cs_invoker_pool.limits`), and a cut result or log sets `result_truncated=true`.
12. **Record the outcome.**
    - For a caller that waits, the final state and the log are one durable write, and the caller gets the response after it. If the write fails, the caller gets the storage error, not the function's response.
    - With `durability: async`, the caller gets the response first, and the invoker writes the activation in a batch soon after. See [Durability of activations](Programming-Model-Functions#durability-of-activations).
    - For queued work, the final state replaces the `running` record, and the log follows.

[Activation sampling](Operators-Observability#activation-sampling) can leave out all or part of the record.

### Concurrency limits

Three limits apply in each invoker process. Adding replicas adds room.

| Limit | Setting | Default | A caller that waits | Queued work |
|---|---|---|---|---|
| All functions | `cs_invoker_pool.workers.max_inflight` | 2048 in the example configuration | `429 CS_CONCURRENCY_LIMIT` at once | Goes back to the queue |
| One tenant | The variable `CS_INVOKER_TENANT_INFLIGHT` | 64 | `429 CS_TENANT_INFLIGHT_LIMIT` at once | Goes back to the queue |
| One version | The version's `max_concurrency` | Set at publish, 1 to 100 | Waits in line until its deadline, then `429 CS_CONCURRENCY_LIMIT` | Goes back to the queue |

- Queued work that finds no room waits on the queue for about a second, then twice as long each time, up to five minutes. This uses neither an attempt of the retry policy nor a delivery that codeQ counts.
- A function called with `cs.invoke` does not wait in line. When its version is at `max_concurrency`, the call fails at once with `CS_CONCURRENCY_LIMIT`.

### How often a function runs

- **The same activation twice at once** in one invoker process runs once, and both callers get the result.
- **A message delivered again after its work finished** runs nothing. This happens when a process dies before codeQ learns the result.
- **A message whose invoker died while the function ran** runs again on another invoker. Queued work therefore runs at least once.
- **A caller whose invoker died** gets an error. Sous does not repeat the call.

### What the invoker caches

Bundles are cached by their SHA-256, within `cs_invoker_pool.cache.bundles_max` and `bytes_max`. The roles of a process also share a cache of the records that a call reads (`server.invocation_reads`), so a warm synchronous call goes to CefasDB once, to write its activation.

| Cached record | Kept for |
|---|---|
| Versions | Until evicted. A version never changes |
| Whether a function exists, where an alias points, verified signatures, egress policies | `cache_ttl_ms`, 1 second by default |

A change made through a process applies to that process at once. **Other processes see it within `cache_ttl_ms`**: a function deleted through one process may still run in another for up to that long.

`cache_entries` bounds the records of each kind (10000 by default). Each read gets 2 attempts of 300 ms (`attempts`, `attempt_timeout_ms`) before the call fails with `503 CS_STORAGE_UNAVAILABLE`. Bundle reads and the other calls of the control plane use the limits in `plugins.persistence.cefasdb` instead.

### Function processes

By default (`cs_invoker_pool.isolation.mode: process`) each function runs in its own process. The process is `cs-server` itself, started again by the invoker with `SOUS_FUNCTION_PROCESS=1` in its environment, so there is nothing else to install. It is a child of the invoker, in the same container, and talks to it over two pipes.

- **One function only.** A process runs one version of one function of one tenant, one call at a time, for as long as it lives.
- **Where a process comes from.** A call takes a process kept from an earlier call of the same version, or a spare one that is ready (`isolation.spare`), or starts one. `cs_invoker_function_processes_total{start}` counts each case.
- **What it receives.** The bundle, the request, the version's secrets, the tenant's egress policy and the limits.
- **What it reaches.** `cs.kv` and `cs.codeq` calls go back to the invoker, which serves them as the tenant of the call. `cs.http.fetch` calls leave from the function process.
- **Log lines** reach the invoker as the function writes them, so they survive a process that is ended.
- **Reuse.** A process that returned a result is kept for the next call (`isolation.keep`), for up to a minute, also when the function threw an exception. `cs-js` and `cs-wasm` start each call with a fresh runtime. `cs-python` keeps the interpreter, so a module's global variables stay from one call to the next: see [Kept interpreters](Creating-Functions-Python#kept-interpreters). A process is not kept after a timeout, a cancellation, a failure of the runtime (`RuntimePanic`) or an end without an answer.
- **Limits.** The process holds the function to its memory and processor time. See [Limits of a running function](Operators-Capacity-and-Limits#limits-of-a-running-function).
- **When no process can start**, the call fails with `503 CS_INVOKER_UNAVAILABLE` and the function does not run. Queued work goes back to the queue.
- **When the invoker ends**, its function processes end too.

With `mode: none`, functions run inside the invoker and none of this applies. A `cs-js` function then has no memory limit.

## The services Sous depends on

### codeQ

codeQ carries the work whose caller does not wait. Sous uses its gRPC streams when the configuration names them, and its HTTP API otherwise. The access tokens come from Tikti, in exchange for an API key.

The installation has its own codeQ tenant, with these topics:

| Topic | Content | Written by | Read by |
|---|---|---|---|
| `cs.invoke` | API calls in `async` mode | Control plane | Invoker |
| `cs.schedule` | Ticks of schedules | codeQ's cron | Invoker |
| `cs.dlq.invoke` | A dead-letter record for each queued call that failed permanently | Invoker | You, if you need the records |
| `cs.audit.{tenant}` | Audit events, when the audit sink is `codeq` | Control plane | Your consumer |

There is no topic for results: the invoker completes the codeQ task with the result. The task ID of an `async` call is its `request_id`, so publishing the call twice queues it once.

**Tenants' topics.** The topics that functions publish and subscribe to are in each tenant's own codeQ tenant, and Sous reaches them with that tenant's key. A subscribed function is the worker of its topic: the message is its event, and its result completes the task, where the message's producer can read it. See [codeQ Topics](Event-Sources-codeQ-Topics).

**Delivery** is at least once:

- A message is leased for 60 seconds, and the lease is renewed while the function runs. A function that runs longer than the lease still runs once.
- When the invoker dies, the lease expires and another invoker takes the message. codeQ adds a wait after an expired lease, up to ten seconds after a first delivery with its defaults.
- A failed attempt that the retry policy repeats goes back to the queue for the wait of the policy.
- Work that fails permanently completes its task as failed, and a dead-letter record goes to `cs.dlq.invoke`.
- A failure that is not the function's, such as storage that does not answer, uses no attempt of the policy. The message goes back for 1, 4, 16 seconds and so on, up to 5 minutes. On the installation's topics, codeQ moves it to the dead-letter queue after 20 deliveries. On a tenant's topic, the task or codeQ's own setting decides the number.

[Retries](Managing-Functions-Retries) describes all of this. There are no partitions, consumer groups or offsets: any number of invokers read from the same queue, and changing that number needs no change in codeQ. A message goes to one consumer, so an audit consumer that feeds several destinations must copy the events itself.

### CefasDB

CefasDB is the source of truth for functions, drafts, versions, aliases, schedules, worker bindings, subscriptions, activations and their logs, signing keys, the audit history, idempotency records and the data of `cs.kv`. Every process reaches it over gRPC, with an access token that Tikti issues for the installation's API key.

The control plane and the invoker write most of it. The gateway writes idempotency records. The Cadence poller only reads.

| Data | Kept for |
|---|---|
| Drafts | `cs_control.limits.draft_ttl_seconds`, 24 hours by default |
| Activations with their logs, audit history | `cs_control.limits.activation_ttl_seconds`, 7 days by default |
| Idempotency records | One hour for the gateway, 24 hours for the control plane |
| Versions | Until the function is deleted |
| Bundles and SBOMs | Permanently, also after the function is deleted |

A finished activation that expired returns `410 CS_ACTIVATION_TTL_EXPIRED` for three more lifetimes. After that it is unknown.

Sous uses no transactions. What must happen at once is a conditional write of one record, and a record that refers to another is written after it.

The supported setup is a single node that syncs every write to disk. It has no replicas and no failover: while it restarts, Sous is down. See [CefasDB](Enabled-Services-CefasDB).

### Tikti, Cadence, Vault and the audit store

- **Tikti.** Sous verifies callers' tokens with the signing keys Tikti publishes, and takes the tenant from the token. See [Tikti IAM](Enabled-Services-Tikti-IAM).
- **Cadence.** Sous uses the gRPC API of the Cadence frontend (`uber.cadence.api.v1`). `cs_cadence_poller.cadence.addr` is one address for the whole installation. `cs_cadence_poller.tenant_domains` gives each tenant its Cadence domains. Cadence holds the state of the workflows.
- **Vault.** The invoker reads secrets with the KV v2 API and a static token, which each process reads when it starts. Sous supports no other Vault auth method. See [Vault token rotation](Operators-Administrative-Operations).
- **Audit store.** Point the `webhook` or `codeq` sink at your store. For cryptographic chaining, see [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

## Identity

Every request to the control plane or the gateway carries a bearer token. The role verifies it with Tikti's signing keys and reads the **principal** from it: the subject, the tenant and the roles. Then it checks:

1. **Tenant.** The token's tenant must be the one in the URL. Otherwise the request fails with `CS_AUTHZ_RESOURCE_MISMATCH`.
2. **Action.** The principal must have the action, such as `cs:function:create`. Otherwise the request fails with `CS_AUTHZ_DENIED`.
3. **Role allowlist**, to run a function over HTTP or the API. One of the principal's roles must be in the version's `authz.invoke_http_roles`. Otherwise the request fails with `CS_AUTHZ_ROLE_MISSING`.

Schedules and Cadence have allowlists of their own: `authz.invoke_schedule_roles`, which the invoker checks, and `authz.invoke_cadence_roles`, which the Cadence poller checks.

Where no person or client makes the call, Sous sets the principal itself. These principals do not exist in Tikti:

| Trigger | Principal | Roles |
|---|---|---|
| Schedule | `sp:cs-scheduler` | `role:worker`, `sp:cs-scheduler` |
| Cadence activity | `sp:cs-cadence-poller` | `role:cadence`, `sp:cs-cadence-poller` |
| Subscription | `subscription:<name>` | `role:subscription` |
| `cs.invoke` from another function | `function:<namespace>/<function>` | None |

To keep schedules from running a function, leave both roles of `sp:cs-scheduler` out of its `invoke_schedule_roles`.

## Tenant isolation

Several layers keep tenants apart, so that one missed check does not expose another tenant:

- **URLs.** Every endpoint of a tenant has the tenant in its path, and the token must match it.
- **Stored records.** The key of every record contains the tenant, taken from the checked request. Names are encoded, so no name can reach another tenant's records. Functions see only their own tenant's `cs.kv` data.
- **Queues.** codeQ takes the tenant from the token. A tenant's topics open only with that tenant's key, and the installation's topics only with the installation's key. The tenant of a subscription's message comes from the queue, whatever the message says.
- **The internal endpoint.** `POST /internal/v1/invoke` accepts only tokens of the installation's own codeQ key.
- **Processes.** With `isolation.mode: process`, a process runs one function of one tenant and is never given to another.
- **Secrets.** Vault paths contain the tenant, `sous/{tenant}/...`, and the provider refuses a path that leaves it.
- **Cadence domains.** A domain belongs to one tenant at most, and a tenant uses only its own.
- **Audit.** Each event carries its tenant, and the history returns only the events of the caller's tenant.

Tenants share the invoker and the Cadence cluster. [Security](Operators-Security) says what the runtimes protect and what they do not.

## When there is too much work

Sous limits load in three places. Each one has an error or a metric that names it.

| Where | Applies to | What happens | Signal |
|---|---|---|---|
| Request rate, in the gateway and on `:invoke` | HTTP and API calls | `429 CS_RATE_LIMITED` before the call reaches an invoker | The response, with `Retry-After` |
| Places in the invoker | Calls whose caller waits | `429` at once, with `Retry-After: 1`. Only `max_concurrency` makes a caller wait in line | `cs_invoker_refused_total{reason}`, where the reason is `invoker`, `tenant` or `function` |
| The queue | Work whose caller does not wait | The work waits on codeQ and holds no lease | `cs_invoker_queue_lag_seconds`, and the tasks codeQ counts as `delayed` |

`cs_invoker_queue_lag_seconds` is how long the message last taken from `cs.invoke` waited for its first delivery. Work that went back for lack of room does not show there: it shows as `delayed` in codeQ's statistics of the queue. If either keeps growing, add invokers. See [Drain a codeQ backlog](Operators-Administrative-Operations).

## When a part fails

In one process, all roles stop and start together. With the roles apart, a failure reaches only what the table shows.

| What fails | What stops | What keeps working | Recovery |
|---|---|---|---|
| **Control plane** | Changes, `:invoke` calls, reading activations and logs, the comparison of schedule rules | HTTP calls, Cadence tasks, subscriptions, ticks of existing schedules | Restart it. No data is lost |
| **Gateway** | HTTP calls. Clients see `502` or `503` from the load balancer | Everything else | Add or restart replicas |
| **Cadence poller** | Cadence activities and workflows. Cadence delivers the tasks again after its own timeouts | Everything else | Restart it |
| **Every invoker** | Callers get `503 CS_INVOKER_UNAVAILABLE` at once. Activities fail, and Cadence retries them by their policy | Queued work waits on codeQ, and codeQ still produces ticks | Start invokers. Messages a dead invoker held come back when their lease expires |
| **codeQ** | `async` calls, new ticks, creating and updating schedules, subscriptions | Synchronous calls through the gateway, Cadence activities, deleting schedules | Restore codeQ. Consumers reconnect without a restart. A schedule fires one tick for the slots it missed |
| **CefasDB** | Everything: calls fail with `503 CS_STORAGE_UNAVAILABLE` | Queued work goes back to codeQ, with waits from 1 second to 5 minutes | Restart the node. Sous resumes without a restart |
| **Tikti** | At first nothing. When the current access tokens expire, calls fail with `CS_IDENTITY_UNAVAILABLE` | Callers' tokens are still accepted, because the signing keys are cached | Restore Tikti. No restart is needed |
| **Vault** | Functions that use secrets fail with `CS_SECRET_UNAVAILABLE` before they run | Functions without secrets | Restore Vault |
| **Cadence** | Activities and workflows. The poller logs each failed poll and tries again after 200 ms | Everything else | Restore Cadence |

> **Warning:** CefasDB is a single node. If its disk is lost, everything written since the last backup is lost. See [CefasDB backup and restore](Operators-Administrative-Operations#cefasdb-backup-and-restore).

During a CefasDB outage, codeQ moves a message of the installation's topics to the dead-letter queue after 20 deliveries. An administrator of the codeQ tenant can put it back: see [A dead letter that is requeued](Managing-Functions-Retries#a-dead-letter-that-is-requeued-on-codeq).

**Readiness.** `/readyz` fails when a service the role needs does not answer:

| Role | Checks |
|---|---|
| `control`, `cadence` | CefasDB and codeQ |
| `gateway`, `invoker` | CefasDB. Synchronous calls do not use codeQ |

### A function or its process fails

- **A function passes a limit, or its process ends.** With `isolation.mode: process`, only that call fails, with the error type `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed`, `Timeout` or `Canceled`. `cs_invoker_functions_stopped_total{reason}` counts the processes that ended without an answer. The tenant fixes the function or publishes a version with more memory.
- **The invoker cannot start processes.** It logs `cannot start a process for functions`. Calls that find neither a kept nor a spare process fail with `503 CS_INVOKER_UNAVAILABLE`, and queued work goes back to the queue. An invoker that cannot start its first process does not start. Give its machine or container more memory and processes.

> **Warning:** With `isolation.mode: none`, a `cs-js` function has no memory limit. A function that uses up the invoker's memory ends the invoker, and with it the running work of every tenant.

[Runbooks](Operators-Runbooks) has the steps for each incident.

## What to scale

| Part | Load grows with | What to do |
|---|---|---|
| Control plane | API calls, not tenants or functions | One or two replicas. If changes are slow, look at CefasDB's disk first |
| Gateway | HTTP requests. Each one holds a connection to the invoker while the function runs | Add replicas |
| Invoker | Calls, times the CPU and memory of each function. `cs-js` is the lightest runtime, then `cs-wasm`, then `cs-python` | Add replicas. Size their memory by [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) |
| Schedules | One codeQ rule per schedule and one tick per slot | Nothing of their own: invokers run the ticks |
| Cadence poller, activities | The number of long polls. Mostly waits | Tune `pollers.activity` and `max_inflight_tasks` of the binding before you add replicas. Two replicas are common |
| Cadence poller, workflows | CPU: each decision replays the workflow | Give it more CPU and fewer polls per binding than for activities |
| CefasDB | Writes. It does not scale out | Use a disk with fast syncs |

Writes per call, each of which waits for CefasDB's disk:

| Call | Writes |
|---|---|
| The caller waits | One: the final state with the log. It is most of the time of a small call |
| Queued work | Three in the invoker: the start, the final state, the log |
| `async` API call | One more, in the control plane: the `queued` record |

[Capacity and Limits](Operators-Capacity-and-Limits#latency-of-a-synchronous-call) has measurements. `make bench-sync` repeats them on a running stack.

To plan capacity, start with the defaults of the Helm chart. Run a typical load, watch CPU, refused calls and queue lag, and change the setting that limits you.

Advice on placement:

- `cs-python` runs only on an invoker image that has `python3`. The published server image has none.
- Consider separate node pools for memory-heavy Python functions and CPU-heavy JavaScript functions.
- Do not run invokers and workflow pollers on the same node when CPU is scarce: both need it.
- Do not put CefasDB and codeQ on the same disk or machine: one hardware failure then takes both.

## Versions and rollout

- **Numbers.** Each publish creates the next version of the function. A version never changes, and its number is never used again.
- **Release and roll back** by moving an alias, with `cs alias set <function> prod <version>` or `PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}`. It is a single write.
- **When a move takes effect.** Calls that already resolved the alias finish on the old version. Other processes see the move within `server.invocation_reads.cache_ttl_ms`, 1 second by default. For schedules and subscriptions, the invoker resolves the alias when it takes the message. The activation records the version that ran.
- **Blue-green.** Keep the aliases `prod-blue` and `prod-green` on their versions, and point `prod` at the version that is live. Switching and rolling back are one alias change each.
- **Deleting a function** marks it deleted, so nothing runs it, then removes its schedules, subscriptions, Cadence activities, aliases and versions. The version counter stays: a new function with the same name continues the numbers. Bundles stay too, so a call in progress can still load its code.

## Observability

| Signal | Where | Answers |
|---|---|---|
| **Metrics** | `/metrics` on every listener, in Prometheus format, with the prefix `cs_` | How often, how fast |
| **Logs** | Standard output, one JSON object per line | What happened |
| **Activation tree** | `GET /v1/tenants/{tenant}/activations/{id}/tree` | Which function called which, and the retries of a queued call |
| **Traces** | An OpenTelemetry collector, when `server.tracing.endpoint` is set | Where the time went |

**Metrics.** A process serves the same metrics on every port it listens on, so scrape each process once, on one port. Scraping two ports counts everything twice. You set up the scraping: the chart does not. Start with these:

- `cs_invocations_total`, `cs_invocation_duration_seconds`
- `cs_api_requests_total`, `cs_api_request_duration_seconds`
- `cs_invoker_inflight`, `cs_invoker_refused_total`, `cs_invoker_queue_lag_seconds`
- `cs_schedule_ticks_total`

**Logs.** Each line has `ts_ms`, `level`, `service` and `message`, and where they apply `request_id`, `tenant`, `namespace`, `function` and `activation_id`. `service` names the part that wrote the line: `cs-control`, `cs-http-gateway`, `cs-invoker`, `cs-cadence-poller`, `codeq` or `cefasdb`.

**Trace context.** The gateway stores a request's `traceparent` header in the activation's trigger.

In an incident, start with the metrics to confirm the symptom, then read the logs and the activations to find the cause. [Observability](Operators-Observability) lists every metric and describes [tracing](Operators-Observability#tracing). Sous sends no alerts itself: connect Slack or PagerDuty to Prometheus alerts or to the audit events.

## Where the code is

| Part | Package |
|---|---|
| Server and `--roles` | `cmd/cs-server` |
| Control plane, gateway, invoker, Cadence poller | `internal/roles/control`, `internal/roles/gateway`, `internal/roles/invoker`, `internal/roles/poller` |
| Rules of an invocation, a publish, a schedule | `internal/app/invocation`, `internal/app/publish`, `internal/app/schedules` |
| Function processes | `internal/worker` |
| Calls between processes | `internal/invoke` |
| Workflow replay | `internal/cadence/workflow` |
| Audit | `internal/app/audit`, `internal/audit` |
| Drivers for CefasDB, codeQ, Tikti and Vault | `internal/plugins` |

## Next steps

- [Deployment: Kubernetes](Operators-Deployment-Kubernetes): install the roles as separate Deployments.
- [Configuration Reference](Operators-Configuration-Reference): every setting this page names.
- [Capacity and Limits](Operators-Capacity-and-Limits): size the invokers.
- [Security](Operators-Security): what isolation protects and what it does not.
- [Runbooks](Operators-Runbooks): what to do when something fails.
