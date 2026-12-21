# Programming Model: Triggers and Schedules

Functions in Sous never invoke themselves.

Every execution begins at a trigger — a boundary component that translates an external event into a uniform `InvocationRequest` and hands it to the invoker: directly when a caller waits for the answer, and through codeQ when nobody does.

The trigger families are intentionally narrow in scope and broad in coverage: an HTTP request, a periodic tick, or a Cadence ActivityTask are the three main ways code enters the invoker; a message on a codeQ topic is a fourth, described in [Event Sources: codeQ Topics](Event-Sources-codeQ-Topics).

Each one has a single boundary: the HTTP gateway, codeQ's cron together with the invoker, or the Cadence poller. The gateway, the invoker and the poller are roles of the one server binary, `cs-server`.

The platform's design treats the trigger surface and the execution surface as separable concerns.

A trigger is responsible for authentication, request shaping, and producing a well-formed `InvocationRequest`.

The invoker is responsible for resolving the function ref, enforcing version-scoped capabilities and roles, dispatching to a runtime, and producing an `InvocationResult`.

Neither side needs to know the other's mechanics — they meet on the schema of the `InvocationRequest`.

New trigger families can be added without changing execution semantics, and runtime improvements roll out to every trigger family at once.

What follows describes when to choose each family and what each one carries on the wire.

The detailed mechanics — error handling, idempotency keys, body encoding, heartbeats — live in the dedicated event-source pages that this document links to.

## The three families

Sous defines three trigger families today. Each one solves a different problem and carries a different authentication identity:

- **HTTP triggers** serve synchronous request/response traffic. They are low-latency and the caller blocks on the result. The boundary is the HTTP gateway (the `gateway` role of `cs-server`), which calls the invoker directly. The caller's identity is the Tikti bearer token on the request.
- **Schedule triggers** fire periodically without a caller. They are fire-and-forget: codeQ's cron produces a tick at every slot of the schedule, the invoker takes the tick from the queue and runs the function, and nobody awaits the result. There is no scheduler process. The identity on the envelope is a fixed service principal, `sp:cs-scheduler`.
- **Cadence triggers** drive activities inside durable workflows. They are owned by the Cadence poller, which speaks the gRPC API of the Cadence frontend (`internal/cadence/frontend`) at the address it is configured with; the workflow is a Sous workflow, which the same poller runs, or runs in a Cadence worker outside Sous. The boundary is the Cadence poller (the `cadence` role of `cs-server`), which calls the invoker directly while Cadence waits. The identity on the envelope is the poller's service principal, `sp:cs-cadence-poller`.

A fourth shape — `api` — appears in the invocation schema's `trigger.type` enum (see [Reference: Schemas](Reference-Schemas#2-invocationrequest)).

It marks invocations made through the control plane's invoke endpoint (`POST .../functions/{name}:invoke`, the endpoint behind `cs fn invoke`), for example a runbook step that runs a specific version by hand.

In sync mode the control plane calls the invoker directly and returns the result; with `"mode":"async"` it queues the invocation on codeQ and answers `202` with the activation ID.

The `api` shape is not a trigger family of its own and has no boundary of its own; the control plane serves it.

A fifth value, `subscription`, marks invocations for the messages of a codeQ topic the function is subscribed to.

Production traffic always enters through one of the three families above.

## Choosing a family

The choice between HTTP, schedule, and Cadence is rarely subtle.

The differences are visible at the API edge: who is calling, what they expect back, and how long they are willing to wait.

**Choose HTTP** when an external caller needs an answer.

An HTTP trigger is appropriate for synchronous API endpoints, webhook handlers that must return a status code, and any integration where the response body is the contract.

The caller pays for the wait; the platform binds the work to a function timeout and returns a result or an error. When the invoker has no room it answers 429 at once, and the caller repeats the request.

Latency budgets are tight: the call goes straight to an invoker, and its upper bound is the function timeout.

The request and response payloads must fit the gateway limits (6 MiB request body, 64 KiB headers, 16 KiB query).

**Choose Schedule** when the work is periodic and no caller is waiting.

A schedule trigger fits cron-like reconciliations, periodic exports, ledger fold operations, and any maintenance work that should run on a wall-clock cadence.

Each schedule has an overlap policy (`skip`, `queue`, or `parallel`) that says what happens to a tick whose predecessor is still running. Only `skip` changes anything today: the invoker answers such a tick as skipped. `queue` and `parallel` are accepted, and both let the tick run next to its predecessor.

Result delivery is asynchronous — the activation record carries the outcome, but no caller is consuming it.

**Choose Cadence** when the work is one step inside a durable orchestration.

A Cadence trigger fits any activity that a workflow executor needs to schedule, retry, await, and recover from failure on.

The activity sees a single attempt as a normal invocation; the durability and retry policy live in the Cadence workflow that scheduled it.

Cadence activities are the right primitive whenever multiple steps need to compose with at-least-once delivery, retries with backoff, and crash-safe progress across long wall-clock windows.

A common pattern combines two or three families against the same function: an HTTP trigger exposes the function for synchronous testing and manual replay, a schedule trigger drives the periodic happy path, and a Cadence trigger drives the durable orchestration that uses the same function as an activity.

Because all three converge on the same invocation envelope and the same version-pinned manifest, the function's behavior is identical in all three contexts.

## A uniform envelope

Every trigger family ultimately produces the same shape: an `InvocationRequest` of the shape `cs.invoke.v1` (see [Reference: Schemas](Reference-Schemas#2-invocationrequest)). It is encoded as JSON whenever it leaves a process: on the `cs.invoke` topic for an async API call, and on the way to an invoker that runs in another process.

The schema's required fields are:

- `activation_id` — UUID, unique per invocation, generated by the trigger.
- `request_id` — short identifier of the request. For an invocation queued on `cs.invoke` it is also the ID of the codeQ task.
- `tenant`, `namespace` — function addressing.
- `ref` — `{function, alias?, version?}`. Exactly one of `alias` or `version` is set.
- `trigger` — `{type, source}`. `type` is one of `http`, `schedule`, `cadence`, `api`, `subscription`; `source` carries family-specific context, which the function reads as `ctx.trigger.source`.
- `principal` — `{sub, roles}` describing the caller's Tikti identity.
- `deadline_ms` — absolute deadline by which the invoker must finish or fail.
- `event` — the user-visible payload the handler receives.

The invoker treats this envelope as the ground truth for the invocation.

It does not consult the trigger that produced the envelope.

It runs the function the same way for every family. What differs is admission: an invocation whose caller waits (`http`, `cadence`, synchronous `api`) is refused at once when the invoker has no room, while work from a queue waits for room, in the queue or in a subscription's own consumer, and, when it fails, is repeated if the installation's retry policy says so.

This is what enables triggers to evolve independently: as long as the envelope is well-formed and the principal is honest, the invoker does not care which boundary produced it.

```mermaid
flowchart LR
    HTTP[HTTP gateway<br/>HTTP request] -->|direct| INVOKER[Invoker]
    CADENCE[Cadence poller<br/>ActivityTask] -->|direct| INVOKER
    API[Control plane<br/>invoke endpoint] -->|sync mode, direct| INVOKER
    API -->|async mode| CODEQ[codeQ<br/>cs.invoke, cs.schedule, tenant topics]
    CRON[codeQ cron<br/>tick of a schedule] --> CODEQ
    PRODUCER[Producer on a tenant topic<br/>message] --> CODEQ
    CODEQ --> INVOKER
    INVOKER --> RESULT[InvocationResult<br/>cs.results.v1]
    RESULT -.answer of the call.-> HTTP
    RESULT -.answer of the call.-> CADENCE
    RESULT -.answer of the task.-> CODEQ
    RESULT -.record.-> ACTIVATION[activation record]
```

The diagram is intentionally narrow on the producer side and shared on the consumer side.

The HTTP gateway and the Cadence poller get the result as the answer of their call to the invoker.

For a tick of a schedule there is nobody to answer: the invoker answers the tick's task on codeQ, and the activation record carries the outcome.

The poller turns the result into its response to Cadence.

## Authentication per family

Authentication is the place where the families differ most.

Each boundary checks the version's `authz` allowlist for its family against the `principal` it puts on the envelope, so the trigger family's job is to fill `principal` honestly.

### HTTP triggers carry the caller's token

The HTTP gateway requires `Authorization: Bearer <tikti_token>` on every request, validates the token against Tikti, and constructs `principal` from the token's claims:

- `principal.sub` — the user or service identity from the token.
- `principal.roles` — the role set the token presents.

The gateway then checks that the principal holds the action `cs:function:invoke:http` (one of its roles, read from the token; Tikti is not called) before building the envelope.

The gateway also enforces the version's `authz.invoke_http_roles` allowlist against the same principal, before it calls the invoker.

The caller's identity is visible to the function: an HTTP function sees the real user that invoked it in `ctx.principal`.

The activation record does not keep it, and invocations are not audit events; the audit stream records changes to the control plane.

The HTTP trigger family covers webhooks and public APIs equally well.

A webhook is just an HTTP invocation whose caller happens to be a third-party service holding a tenant-issued token.

See [Event Sources: HTTP](Event-Sources-HTTP) for the detailed endpoint shape, request/response mapping, and idempotency-key semantics.

### Schedule triggers carry a system identity

A scheduled invocation has no human caller.

codeQ's cron produces the tick, and the invoker that takes the tick from the queue runs the function as a fixed service principal:

- `principal.sub` — `sp:cs-scheduler`. The name is kept from the time when a scheduler process existed.
- `principal.roles` — `role:worker` and `sp:cs-scheduler`.

The version's `authz.invoke_schedule_roles` allowlist must include one of these roles. Otherwise the tick is answered as skipped and the function does not run.

A function that should not be schedulable simply omits that role.

The asymmetry is intentional: an HTTP-only function and a schedule-only function are configured differently at the manifest level, and the platform enforces the boundary without any per-function plumbing.

The schedule trigger family is documented in detail at [Event Sources: Schedule](Event-Sources-Schedule), including the overlap policies (`skip`, `queue`, `parallel`), what happens to missed ticks, and the reconciliation that keeps the rules on codeQ in line with the schedule records.

### Cadence triggers carry the workflow identity

The Cadence poller is a Cadence worker.

It receives ActivityTasks from a Cadence cluster, maps them to function refs through a per-tenant `WorkerBinding`, and produces `InvocationRequest` envelopes whose principal is the poller's own service identity:

- `principal.sub` — `sp:cs-cadence-poller`.
- `principal.roles` — `role:cadence` and `sp:cs-cadence-poller`.

The version's `authz.invoke_cadence_roles` allowlist must include one of these roles; the poller checks it before it invokes the function.

The principal is the same for every domain and tasklist, so the allowlist admits the Cadence path as a whole.

The `trigger.source` block carries the Cadence identifiers — `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `attempt` — so the activation record can be correlated back to the workflow execution. The `event` repeats them under `event.cadence`, and the activity's input arrives undecoded in `event.input`, as `{raw_base64, codec, content_type}`.

The Cadence path is unique in that it also produces an asynchronous response back to Cadence: the poller calls the invoker, waits for the result of that call, matches its `activation_id` to the original `taskToken`, and calls Cadence's respond API with the result bytes.

The function itself sees a normal invocation; the durability happens outside its view.

See [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities) for the binding model, the heartbeat protocol, and the recovery rules for poller crashes.

## Idempotency by family

Each trigger family owns its own idempotency strategy, built on the `activation_id`. It identifies the execution, so a second request for a finished activation gets its stored result instead of another run. For an invocation queued on `cs.invoke`, the `request_id` is in addition the codeQ task ID, so a repeated publish queues one invocation:

- HTTP triggers honor an optional `Idempotency-Key` header. The gateway derives `activation_id` as a UUIDv5 of the caller, the function reference, the key and the request, so identical retries collapse onto the same activation. Without the header, the gateway generates a UUIDv4 and treats the call as a unique request.
- Schedule triggers derive `activation_id` and `request_id` from the tick. A tick that codeQ delivers a second time resolves to the same activation and does not run twice. `trigger.source.tick_id` identifies the tick.
- Cadence triggers derive `activation_id` from the activity's `taskToken` hash. A redelivered ActivityTask with the same token resolves to the same activation; the poller then responds to Cadence with the existing result.

The deduplication window is bounded by activation retention; repeats outside that window are not deduplicated.

User code that runs against multiple trigger families should still write idempotency markers under tenant-scoped KV prefixes if the work is destructive.

The trigger-level dedup catches retries within the platform, but user-level invariants (for example, "do not charge the same invoice twice across redeploys") need user-level enforcement.

## Result delivery patterns

Result delivery is the most visible behavioral difference between the families:

**HTTP triggers are synchronous.**

The gateway hands the request to an invoker and waits for the answer of that call; nothing is queued and nothing is polled.

The call is bounded by the function's `timeoutMs`.

When the invoker has no room, the gateway returns HTTP 429 with `Retry-After: 1` at once; when no invoker can be reached, it returns HTTP 503.

When the client goes away, the function is interrupted, unless the request carries an `Idempotency-Key`.

If the function returns within budget, the gateway translates the response envelope into headers, status code, and body, and returns it to the caller.

**Schedule triggers are fire-and-forget.**

codeQ produces the tick and the invoker runs the function; nobody waits for the result.

The per-schedule mark that drives the `skip` overlap policy is set and cleared by the invoker.

A tick whose function fails is repeated only if the installation's retry policy says so; see [Retries and dead letters](Managing-Functions-Retries).

The activation record is the durable record of what happened; there is no caller to receive the response.

**Cadence triggers are asynchronous with a response.**

The poller continues polling for more tasks while activities run.

For each task, a goroutine calls the invoker, waits for the result and reports completion or failure to Cadence. An invocation that the invoker refuses, or that reaches no invoker, is reported as a failed activity, which Cadence retries by the activity's own policy.

From Cadence's perspective the activity is just an asynchronous worker; from the function's perspective the invocation is just another envelope.

In all three families the activation record is the persistent ground truth.

The result envelope (`cs.results.v1`) carries status, duration, error fields, and log pointers, and the activation store persists it for the configured retention window.

A debugger inspecting an activation does not need to know which trigger family produced it — the record is uniform.

## Trigger boundary as a single seam

The three families together cover the operational surface Sous targets: synchronous integration, periodic maintenance, and durable orchestration.

They share a single envelope, a single invoker, and a single result shape.

They differ only in how they authenticate, how they decide when to fire, and how they consume the result.

Every additional trigger family slots into the same shape, as the codeQ subscription trigger does: produce an `InvocationRequest`, hand it to the invoker, and use its result as far as the boundary's own bookkeeping requires.

## Trigger configuration belongs to the tenant

Each trigger family carries its own configuration model, and each model lives on the tenant's side of the platform.

HTTP triggers need no configuration object of their own.

Every published function is addressable at `/v1/web/{tenant}/{namespace}/{function}/{ref}`; what decides whether a caller reaches it is the version's `authz.invoke_http_roles` allowlist, which the gateway checks on every request before producing the envelope. A version published with an empty allowlist is not reachable over HTTP.

The gateway path is described in [Event Sources: HTTP](Event-Sources-HTTP).

Schedule triggers are durable schedule records.

A tenant creates a schedule by naming a function ref, an interval, and an overlap policy.

The control plane registers a rule for the schedule with codeQ's cron, which produces a tick at every slot of the rule.

The full schedule shape lives in [Event Sources: Schedule](Event-Sources-Schedule).

Cadence triggers are WorkerBindings.

A WorkerBinding names a Cadence `domain`, `tasklist`, the poller's `worker_id`, polling concurrency, and an `activity_map` that resolves Cadence `ActivityType` names to function refs.

A tenant onboards a Cadence integration by registering a WorkerBinding; the poller refreshes the binding list on a configurable interval and starts or stops poll loops as bindings appear and disappear.

Schedules and WorkerBindings are persisted in the same control plane that owns functions, versions, and aliases, next to the allowlists of each version.

A trigger that points at a function ref pins itself to that ref's resolution at invoke time — if the ref names an alias, the trigger gets whatever version the alias currently resolves to.

This is what lets a single alias retarget redirect both HTTP traffic and scheduled invocations in lockstep, without changing the trigger's own configuration.

## Why one envelope and not three

A platform that exposed three separate execution paths — one for HTTP, one for schedule, one for Cadence — would have to specialize the runtime, the activation log, the capability checks, and the role checks three times.

Each specialization would be a place where the families could diverge subtly, and each divergence would be a place where a function's behavior depends on the trigger that called it.

That is exactly the property the platform's design avoids.

By producing one envelope shape and dispatching through one invoker, the platform guarantees that the function's contract is the same in every invocation context.

The trigger families differ in how they authenticate and how they handle the result, but the function never sees any of that — it sees an `event` and produces a return value or an error.

The narrowness of this seam is what makes the platform's behavior predictable.

A function whose HTTP invocation works correctly will work correctly in a schedule or a Cadence context, provided its `authz` block admits the new trigger.

A function whose Cadence retries surface a subtle bug will surface that same bug when the same input arrives as repeated HTTP requests. (Requests with the same `Idempotency-Key` do not show it: the gateway answers them from the first activation without running the function again.)

The trigger choice is operational, not behavioral.

## Adding a fourth family

The platform's trigger surface is deliberately extensible.

The envelope is versioned (`cs.invoke.v1`), the way into the invoker is one interface (`invoke.Invoker` in `internal/invoke`, plus the queue for work nobody waits for), and the principal shape is independent of the producing trigger.

A further family — for example, a stream-trigger that consumes change-data-capture events — would slot in by following the same five rules every existing family follows:

1. Authenticate the caller against a Tikti identity (real user, service principal, or external integration) and build `principal` honestly.
2. Authorize the call against the version's `authz` allowlist before invoking.
3. Construct an `InvocationRequest` that conforms to the schema, with an `activation_id` that stays the same when the same work arrives again.
4. Call the invoker directly when a caller waits for the answer; queue the work on codeQ when nobody does.
5. Use the result of the invocation only as far as the family's own bookkeeping requires.

Any boundary that obeys these rules is indistinguishable to the invoker from the existing three.

This is the platform's primary extension point and the place where future product surfaces would land.

## Tenant isolation across families

Every trigger family operates per tenant.

The HTTP gateway dispatches against the tenant named in the path, which must be the tenant of the caller's token (`CS_AUTHZ_RESOURCE_MISMATCH` otherwise); a request for tenant A cannot resolve to a function in tenant B.

The ticks of all tenants' schedules are produced on the installation's own queues in codeQ; each tick names the tenant of its schedule, and the invocation carries that tenant.

The Cadence poller binds to a tenant's WorkerBindings; activity invocations carry the tenant identifier in the envelope, and any cross-tenant resolution is a control-plane bug rather than a possible runtime path.

The platform enforces this at the storage layer.

Every record is stored under its tenant, each tenant's `cs.kv` data is a key space of its own, each tenant's codeQ topics live in its own codeQ tenant, and audit events carry the tenant.

The gateway's rate limits and the invoker's share of places are kept per tenant, so one tenant's traffic is bounded before it can take the whole invoker; the invoker's overall limit (`cs_invoker_pool.workers.max_inflight`) is shared by all tenants.

The model means an operator can reason about a tenant's behavior in isolation, and a tenant can reason about its own behavior without modeling what other tenants are doing.

Cross-tenant communication is possible only through explicit interfaces, such as an HTTP trigger that a tenant exposes deliberately, and every such interface goes through Tikti for authentication and authorization. A codeQ topic is not one: functions and subscriptions reach only the topics of their own tenant.

## Where to read next

For the operational depth of each family, see:

- [Event Sources: HTTP](Event-Sources-HTTP) — endpoint shape, request mapping, response mapping, idempotency, gateway limits.
- [Event Sources: Schedule](Event-Sources-Schedule) — schedule model, overlap policies, missed ticks, reconciliation with codeQ.
- [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities) — WorkerBinding shape, polling loop, heartbeat protocol, crash recovery.
- [Event Sources: codeQ Topics](Event-Sources-codeQ-Topics) — subscriptions, platform topics, the message envelope.
- [Retries and dead letters](Managing-Functions-Retries) — what happens when work from a queue fails.
