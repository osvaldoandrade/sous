# Event Sources: Cadence Activities

The Cadence poller (the `cadence` role of `cs-server`) is the bridge between Sous and a Cadence cluster. It long-polls Cadence for ActivityTasks, maps each task into an `InvocationRequest`, hands that request straight to an invoker, waits for the `InvocationResult`, and responds to Cadence with `RespondActivityTaskCompleted` or `RespondActivityTaskFailed`. The poller is the only Sous role that initiates network connections to Cadence; the invoker remains Cadence-agnostic, sees only a generic invocation, and never speaks Cadence's wire protocol.

This split lets a tenant define long-running, retried, multi-step business workflows in Cadence while keeping the actual unit-of-work code in plain Sous functions. The Cadence cluster owns durability, retries, timer scheduling, and the workflow event history; Sous owns the runtime sandbox, capability enforcement, audit, and observability of each activity body. Activity authors write the same `function(event, ctx)` shape they would for an HTTP trigger or a schedule tick — the only marker that the event came from Cadence is `event.type === "cadence.activity"` and the `event.cadence` correlation block.

The poller is the package `internal/roles/poller`. It is not among the default roles of `cs-server`: it starts only when `cadence` is named in `--roles`, and it needs a Cadence at `cs_cadence_poller.cadence.addr`. A process that has the `cadence` role without the `invoker` role also needs `cs_invoker_pool.url`, the address where the invoker processes are reached. The poller loads `WorkerBinding` records from the persistence layer, spawns poll-loop goroutines per binding, and runs HTTP endpoints for `/healthz`, `/readyz`, and `/metrics` on port 8084, which is fixed. Cadence waits for the outcome of an activity, so the poller calls the invoker directly, as the HTTP gateway does; nothing is published to codeQ and no result is polled for. For every activity it accepted, the poller keeps an in-memory `activation_id → taskToken` mapping and ships the response over the Cadence HTTP client at `internal/cadence/client.go`. The pages that follow walk through the binding model, lifecycle, polling mechanics, payload mapping, response handling, heartbeats, codecs, error scenarios, observability, and a complete worked example.

## WorkerBinding model

A WorkerBinding is the registration record that says "this tenant operates a Cadence worker for `domain=X, tasklist=Y, activity_type=Z`, and each task should be routed to Sous function `tenant/namespace/function/alias`." Bindings are created and deleted via the control-plane endpoints registered in `internal/roles/control/main.go`:

```
POST   /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}
```

The request body (`api.CreateWorkerBindingRequest` in `internal/api/requests.go`) carries the following fields:

| Field | Required | Description |
|-------|----------|-------------|
| `name` | yes | Tenant-unique binding name, following the rule of function names, `[a-z][a-z0-9_-]{2,63}` (otherwise `400 CS_VALIDATION_NAME_INVALID`). Together with tenant and namespace it forms the binding key `tenant:namespace:name`. |
| `domain` | yes | Cadence domain. The poller passes it verbatim to `PollForActivityTask`. Length-bounded at 128 chars by `validateWorkerBindingRequest`. |
| `tasklist` | yes | Cadence tasklist. One binding addresses one tasklist; a tenant that operates several tasklists creates several bindings. |
| `worker_id` | yes | Stable identity the poller reports to Cadence. Used by Cadence for sticky scheduling and operator dashboards. |
| `activity_map` | yes | Map from Cadence ActivityType (string) to a `WorkerBindingRef` (`function`, `alias`, optional pinned `version`). At least one entry is required. |
| `pollers.activity` | no | Number of poll-loop goroutines to spawn per binding. Defaults to 1, capped at 256. |
| `limits.max_inflight_tasks` | no | Per-binding semaphore that caps concurrent in-flight activities. Defaults to `cs_cadence_poller.limits.max_inflight_tasks_default`. |
| `input_codec` | no | Accepted and ignored: the control plane does not store it, so the binding uses `json`. See [Codecs (E8.02)](#codecs-e802). |
| `output_codec` | no | Accepted and ignored, like `input_codec`. |

The control-plane handler `createWorkerBinding` (at `internal/roles/control/main.go`) authorises the caller with action `cs:cadence:worker:create`, validates the payload via `validateWorkerBindingRequest`, fills server-owned fields (`tenant`, `namespace`, `enabled`), persists the record through `store.PutWorkerBinding`, and emits an audit event of kind `cadence.worker.create`. Deletes flow through `deleteWorkerBinding` at the same file and emit `cadence.worker.delete`. Both handlers require Tikti-issued credentials; without the corresponding action the call returns `403 CS_AUTHZ_DENIED`.

The `validateWorkerBindingRequest` function (at `internal/roles/control/main.go`) is the single point of binding-shape enforcement. It rejects:

- Names that break the rule of function names, `[a-z][a-z0-9_-]{2,63}`, with `400 CS_VALIDATION_NAME_INVALID`.
- Empty or oversize `domain`, `tasklist`, `worker_id` (> 128 chars).
- Empty `activity_map` with `activity_map is required`.
- Activity-map entries whose key is blank, whose `function` is blank or over 64 chars, whose alias fails `api.ValidateAlias`, or whose `version` is negative.
- `pollers.activity` outside `[0, 256]`.
- `limits.max_inflight_tasks` outside `[0, 100000]`.

A complete binding payload looks like this:

```json
{
  "name": "payments-activities",
  "domain": "payments",
  "tasklist": "payments-activities",
  "worker_id": "cs-payments-01",
  "pollers": { "activity": 8 },
  "limits": { "max_inflight_tasks": 256 },
  "activity_map": {
    "SousInvokeActivity": { "function": "reconcile", "alias": "prod" },
    "SousSettleActivity": { "function": "settle",   "alias": "prod" }
  }
}
```

The stored `WorkerBinding` record has a `kind` field, and the poller runs a binding whose `kind` is `"workflow"` on the DecisionTask surface described in [Event-Sources-Cadence-Workflows](Event-Sources-Cadence-Workflows). The create request has no such field, though, and `createWorkerBinding` stores every binding with an empty `kind`, which the poller treats as `"activity"`. Every binding created through the API is therefore an activity binding.

### Authorization on the binding itself

Creating a binding is authorised at the control plane via `cs:cadence:worker:create`. Polling the resulting tasklist is authorised separately at the invocation surface: the poller's own service principal (`sp:cs-cadence-poller`, with roles `role:cadence` and `sp:cs-cadence-poller`) must intersect with the target function version's `authz.invoke_cadence_roles`. The two checks compose so that a tenant who can register a binding cannot trivially route Cadence traffic into a function whose author did not opt in to Cadence triggers. The role check happens in `resolveActivity` at `internal/roles/poller/resolve.go` via `domain.IntersectsRoles`, before the function is invoked.

## Lifecycle

A binding moves through three operator-driven states: created, updated, deleted. The poller observes the persistence layer and reconciles its in-memory goroutine pool to match.

1. **Register**. An operator `POST`s a binding to the control plane. The record is persisted with `enabled: true`. Within `refresh_seconds` (configured under `cs_cadence_poller.refresh_seconds` in `internal/config/cadence.go`; 10 in `config.example.yaml`) the poller's reconciler — `refreshLoop` in `internal/roles/poller/bindings.go` — notices the new key, opens a context, allocates a semaphore sized to `limits.max_inflight_tasks`, and spawns `pollers.activity` goroutines that begin long-polling Cadence. The reconciler holds the poller-wide mutex during the diff to keep the desired and actual sets consistent.
2. **Update**. Edits to an existing binding (tasklist, activity map, codecs, kind, `pollers.activity`, `limits.max_inflight_tasks`) are durably persisted and picked up on the next refresh tick. The reconciler remembers the settings each binding runs with; a binding whose stored settings differ has its poll loops stopped and started again with the new ones. A binding restarted with the same `limits.max_inflight_tasks` keeps its semaphore, so the activities it accepted before the change still count against the limit. Activities that are already in flight are unaffected because they are tracked by `activation_id`, not by the goroutine that polled them.
3. **Delete**. A `DELETE` against the binding removes the record. On the next refresh tick the reconciler sees the desired set no longer contains the key, calls the binding's cancel function, and stops the poll loops. Any activity the poller has already accepted runs to its outcome — the response path uses the stored `activation_id → taskToken` mapping and does not need the binding to still exist.

Disabling a binding without deleting it (setting `enabled: false`) has the same effect on the poller as a delete: the reconciler's first pass filters disabled bindings out of the desired set, so the loops are torn down on the next refresh tick. Re-enabling the binding brings the loops back on the tick after.

The reconciler call chain is:

```
refreshLoop  →  refreshBindings  →  store.ListAllWorkerBindings  →  diff vs p.running  →  start / stop goroutines
```

The store interface (`internal/plugins/persistence/persistence.go`) requires `ListAllWorkerBindings(ctx) ([]api.WorkerBinding, error)`, which returns every binding across all tenants. This is intentional: a single poller deployment serves every tenant in the cluster, so partitioning by tenant would force one deployment per tenant. Scaling is horizontal at the deployment level, not at the binding level.

## Long-poll mechanics

Each binding owns one or more identical goroutines running `pollLoop` in `internal/roles/poller/activity.go`. The loop calls `PollForActivityTask(domain, tasklist, worker_id)` over the HTTP client defined in `internal/cadence/client.go`. Cadence's contract for that endpoint is "block until either a task is available or the server-side long-poll deadline expires"; on expiry the response carries `{"task": null}` which the client decodes to a nil pointer, and the loop simply re-polls.

The HTTP client's per-call timeout is 20 seconds (see `NewHTTPClient` in `internal/cadence/client.go`). This is the per-RPC budget, not the long-poll budget — operators running against a Cadence cluster with longer poll windows can increase it by configuring the upstream client. The poll loop sleeps 200 ms after a failed poll (logged at `WARN`) and polls again at once when a long-poll ends without work; the pause is intentionally short so a degraded Cadence cluster recovers quickly once it returns.

Concurrency is bounded by two mechanisms working together:

1. **Per-binding semaphore.** A buffered channel (the `sem` of the binding's `runningBinding` in the poller) is sized to `limits.max_inflight_tasks` at goroutine-spawn time. Each poll-loop goroutine attempts to push a token into the channel before issuing a poll. A full channel blocks the loop on a non-blocking select with a 100 ms sleep fallback, throttling the poll rate without burning CPU. The goroutine that runs an activity's invocation pops the token when it has answered Cadence, freeing a slot for the next poll.
2. **Cadence-side poll quota.** Cadence itself imposes a per-tasklist quota of in-flight polls. Setting `pollers.activity` to a value larger than the Cadence quota wastes goroutines without increasing throughput. The recommended starting point is one poller goroutine per expected concurrent activity, adjusted from there by how fast Cadence delivers tasks.

The net effect is that the poller never has more than `max_inflight_tasks` activities pending acknowledgement to Cadence, regardless of how many poll-loop goroutines a binding owns.

Cancellation propagates through the context tree rooted at `refreshBindings`. A binding deletion cancels its dedicated context, which causes any in-flight `PollForActivityTask` to return `context.Canceled` from `postJSON` and the loop to exit cleanly. Process shutdown cancels the top-level context which fans out to every binding.

### Per-binding tuning

The two knobs that matter for throughput are `pollers.activity` and `limits.max_inflight_tasks`. They interact:

- **`pollers.activity` controls poll concurrency.** Each goroutine holds one outstanding `PollForActivityTask` at a time. Raising this value lets the poller drain a backlog faster after a transient outage but does not increase steady-state throughput beyond what Cadence is willing to deliver.
- **`limits.max_inflight_tasks` controls in-flight tasks.** This is the upper bound on activities concurrently pending acknowledgement. Setting it too low caps throughput; setting it too high lets the binding ask for more of the invoker than there is room for, and activities that the invoker refuses are failed (see "Response handling").

A reasonable starting point for a tasklist whose activities average 200 ms is `pollers.activity = 4`, `limits.max_inflight_tasks = 64`. Functions in the 1–10 s range typically want `pollers.activity = 8`, `limits.max_inflight_tasks = 128`. Functions in the minute range are dominated by `StartToCloseTimeout`; they send no heartbeats (see [Heartbeats](#heartbeats)), so give them no `HeartbeatTimeout`.

The poller is horizontally scalable: deploying N replicas multiplies the effective `pollers.activity` and `max_inflight_tasks` by N for every binding. The poller keeps no deduplication state of its own: the `activation_id` derives from the `task_token` hash, so if the same task reaches the same or a second replica, the invoker answers it with the stored result once the first run has finished.

### Dedup at the poll site

Cadence may redeliver an `ActivityTask` whose `task_token` matches one the poller has already started — for example after a poll-acknowledge timeout, or when a Cadence node restarts before observing the worker's ack. The poller derives the activation from the token:

```
taskHash       = sha256(task.TaskToken)
activationID   = uuidv5(NameSpaceOID, "cadence:"+tenant+":"+taskHash)
```

A redelivery is therefore handed to the invoker as the same activation. When the first delivery has finished, the invoker answers from the activation's stored record and the function is not re-executed; the poller sends that answer to Cadence through the binding's output codec, as it does any result. The record lives in CefasDB, so this holds across a restart of the poller and across replicas. If the first delivery is still running in the same process, the invoker makes the second wait for it and share its outcome; in another process the two may race, and Cadence's own retry policy settles on one. An invocation that could not run at all leaves no record, so its redelivery runs it.

## Task to InvocationRequest mapping

When a poll returns a task, the loop performs four checks before it invokes the function (`resolveActivity` in `internal/roles/poller/resolve.go`, which also resolves the function of a workflow task). It resolves with the same resolver as the gateway and the control plane (`invocation.Resolver` in `internal/app/invocation`):

1. **Activity-type resolution**. The `binding.ActivityMap[task.ActivityType]` lookup yields the target `FunctionRef`. A missing entry results in `RespondActivityTaskFailed(taskToken, reason="mapping_not_found", details=...)` and the loop moves on.
2. **Version resolution**. The resolver's `Version` materialises the alias or pinned version into a concrete integer (`store.ResolveVersion`). A resolution failure yields `RespondActivityTaskFailed(..., reason="resolve_version_failed", ...)`.
3. **Version load**. The resolver then loads the version's record (`store.GetVersion`). A version whose record cannot be read yields `RespondActivityTaskFailed(..., reason="version_not_found", ...)`.
4. **Role allowlist**. The poller's own service principal must intersect with the version's `authz.invoke_cadence_roles`. A missing role yields `RespondActivityTaskFailed(..., reason="role_missing", ...)`.

Once the four checks pass, the poller constructs an `InvocationRequest` and passes the resolved version along with it (`invocation.WithTarget`), so that an invoker in the same process does not read the version again. The activity input bytes (delivered as `task.InputBase64`) are wrapped into the function's `event.input` envelope. The shape is fixed regardless of codec — the bytes always ride as base64 on the JSON wire — but a `codec` and `content_type` hint accompanies them so the runtime can route the decoder correctly:

```json
{
  "type": "cadence.activity",
  "cadence": {
    "domain":       "payments",
    "tasklist":     "payments-activities",
    "workflowId":   "wf-7c14",
    "runId":        "rn-3290",
    "activityId":   "act-2",
    "activityType": "SousInvokeActivity",
    "attempt":      1
  },
  "input": {
    "raw_base64":   "eyJvcmRlcl9pZCI6ICJvcmQtNDIifQ==",
    "codec":        "json",
    "content_type": "application/json"
  }
}
```

The `event.cadence.*` block is the correlation envelope: it gives the function `workflowId`, `runId`, and `activityId`, so that what the function logs can be tied to a single workflow step. The same identifiers appear in `trigger.source` on the `InvocationRequest`, so they are on the activation record without the function having to forward them explicitly, and the function also reads them as `ctx.trigger.source`. The construction code is `activityInvocation` in `internal/roles/poller/activity.go`, with `buildEventInput` in `internal/roles/poller/codec.go`.

The full `InvocationRequest` looks like this:

```json
{
  "activation_id": "8d6e22ad-b00a-5a4f-9612-7c5e92a9c5e7",
  "request_id":    "req_2b9e...",
  "tenant":        "t_abc123",
  "namespace":     "payments",
  "ref":           { "function": "reconcile", "alias": "prod", "version": 17 },
  "trigger": {
    "type":   "cadence",
    "source": {
      "domain":       "payments",
      "tasklist":     "payments-activities",
      "workflowId":   "wf-7c14",
      "runId":        "rn-3290",
      "activityId":   "act-2",
      "activityType": "SousInvokeActivity",
      "attempt":      1
    }
  },
  "principal":   { "sub": "sp:cs-cadence-poller", "roles": ["role:cadence", "sp:cs-cadence-poller"] },
  "deadline_ms": 1763250120000,
  "event":       { /* as above */ }
}
```

`deadline_ms` is set to `now + config.timeout_ms` so the invoker can enforce a Sous-side timeout independent of Cadence's `StartToCloseTimeout`. The two are intentionally separate — a tenant might prefer to time out faster than Cadence to free the invoker's places sooner, or the reverse.

The poller derives the `activation_id` from a SHA-256 of the Cadence `task_token` via UUIDv5 (`NameSpaceOID`). Stickiness matters because Cadence may redeliver the same task after a poll-acknowledge timeout; reusing the same logical activation lets the invoker answer from the stored record if a terminal result already exists, and lets observability queries collapse multiple deliveries of the same task into one activation row.

Before it calls the invoker, the poller remembers the task in memory, in its in-flight activity tracker (`p.activities.add(activationID, taskInfo{...})`). The entry carries the task token, semaphore handle, and the binding's output codec, so the result handler can encode and respond without re-reading the binding. The poller stores nothing in the database; if it restarts, Cadence delivers the activity again after its own timeout.

## Response handling

The poller starts one `awaitResult` goroutine per accepted activity. It calls `p.invoker.Invoke`, which runs the function on the invoker of the same process, or on an invoker in another process over `POST /internal/v1/invoke`, and returns the `InvocationResult` when the function has finished. The invocation is not tied to the binding's context, so removing a binding does not abandon an activity that was accepted. When the process stops, the poller waits for the activities in flight to be answered for up to `server.shutdown_grace_ms` before it returns. `completeActivity` then joins on `activation_id`, releases the semaphore slot, and dispatches on `res.Status`:

- **`success`**. The poller runs the binding's output codec over `res.Result` (the `api.FunctionResponse`) via `encodeActivityPayload`. The encoded bytes are base64-wrapped and sent to `RespondActivityTaskCompleted(taskToken, payload)`. The `raw` codec gets a small special case: instead of marshalling the response object it treats `response.body` as the wire payload, base64-decoding it first when `isBase64Encoded` is true.
- **`error`**. The poller serialises the `api.InvocationError` to JSON, base64-wraps it, and calls `RespondActivityTaskFailed(taskToken, reason="error", details=...)`. The error envelope stays JSON regardless of `output_codec` — workflow consumers expect a stable structured error contract across codec choices.
- **`timeout`**. Same as error, with `reason="timeout"`. This is the platform-internal timeout, not Cadence's own start-to-close timeout: the function exceeded `config.timeout_ms`.

An invocation that could not run at all is also reported as a failed activity, with `reason="error"` and an error of type `InvokeFailed` that carries the reason. This is the case when the invoker is at one of its limits (`CS_CONCURRENCY_LIMIT`, `CS_TENANT_INFLIGHT_LIMIT`), when no invoker can be reached (`CS_INVOKER_UNAVAILABLE`), or when storage fails. Sous never retries an activity itself: Cadence applies the retry policy of the activity.

The codec encode step can itself fail — for example when the binding selects `raw` but the function returned a structured object. `encodeActivityPayload` returns an error, the poller logs `codec encode failed`, ships `RespondActivityTaskFailed(taskToken, reason="codec_encode_failed", details=<message>)`, and continues. The semaphore slot is freed regardless of which branch fired.

The poller keeps no record of its own of what it answered. The next time Cadence delivers the same `task_token` (because the original ack was lost in transit), the delivery reaches the invoker as the same `activation_id`, and the invoker answers with the stored result instead of running the function again (see [Dedup at the poll site](#dedup-at-the-poll-site)).

On poller crash before responding, Cadence's start-to-close timeout fires and the task is reassigned to another poller (or the same one after restart). The activation record in CefasDB survives the crash: a redelivery with the same task token maps to the same `activation_id`, and the invoker answers with the stored result instead of running the function again.

### Result codec edge cases

The output codec only governs the success payload. Three behaviours are worth calling out:

- **`json` codec**. The payload is the JSON of the `FunctionResponse`, `{"statusCode":200,"headers":{...},"body":"..."}`, not the function's value itself; workflow code decodes it and then parses `body`. A cs-js function that returns an object keeps only its `statusCode`, `headers`, `body` and `isBase64Encoded`, so `return { receipt }` ships `{"statusCode":200}`. One that returns nothing ships `{"statusCode":200}` as well.
- **`msgpack` codec**. The encoder runs over the same `FunctionResponse` shape, but the wire payload is binary msgpack. Workflow code on the receiving side must use a msgpack decoder; mixing JSON and msgpack on the same tasklist is a configuration error caught at codec-flip time only when the workflow first tries to decode the response.
- **`raw` codec**. The encoder treats `response.body` as the literal wire payload. When `response.isBase64Encoded` is true the body is base64-decoded first; otherwise the body's UTF-8 bytes are shipped as-is. This makes `raw` the right choice for protobuf, Thrift, compressed blobs, or any binary format the poller never needs to introspect.

## Heartbeats

Cadence lets a long-running activity send heartbeats, so that the workflow service can detect a wedged worker before the activity's `StartToCloseTimeout`. No heartbeat of an activity that Sous runs reaches Cadence today:

- cs-js has `cs.cadence.heartbeat()`. Under a Cadence trigger it returns `undefined` and sends nothing; under any other trigger it throws `CS_RUNTIME_CAPABILITY_DENIED` (`bindCadence` in `internal/runtime/runner.go`). cs-python and cs-wasm have no heartbeat call.
- The poller consumes the platform topic `cs.cadence.heartbeat` on codeQ (`consumeHeartbeats` in `internal/roles/poller/heartbeat.go`) and forwards each message it can match to Cadence with `RecordActivityTaskHeartbeat(taskToken, details)`. Nothing in Sous publishes to that topic, and the poller sends no heartbeat on a function's behalf.

So do not give activities that Sous runs a `HeartbeatTimeout` shorter than they can run: Cadence times out an activity whose heartbeat does not arrive in time. Bound them with `StartToCloseTimeout`.

What the consumer does with a message, should one arrive:

- **Message shape**. `{"activation_id": "...", "details_base64": "..."}`. The decoded details are passed to Cadence as they are.
- **Per-activation rate limit**. The poller forwards at most `cs_cadence_poller.heartbeat.max_per_second` heartbeats per activation (default 2), tracked in memory by the poller's in-flight activity tracker (`inflight` in `internal/roles/poller/inflight.go`); the rest are dropped without an error.
- **Activation tracking**. A heartbeat for an `activation_id` this poller does not hold is dropped (the activity is already terminal, or another replica took it). Each message goes to one poller replica, so with more than one replica a heartbeat is lost whenever it reaches a replica that does not hold the activity.

## Codecs (E8.02)

The poller can use a codec per binding: it picks the codec at task-poll time and routes both the input (passed to the function) and the output (sent to `RespondActivityTaskCompleted`) through it. Codecs are registered in `internal/cadence/codec.go` and looked up by name. A binding created through the API always uses `json`, though: `createWorkerBinding` does not copy `input_codec` and `output_codec` from the request into the stored record, and does not check them either, so an unknown name is not refused. Three codecs are bundled:

| Name      | Content-Type                | Behaviour |
|-----------|-----------------------------|-----------|
| `json`    | `application/json`          | Default. JSON-marshal the function's `FunctionResponse` and base64-wrap it on the Cadence wire. Empty / unset codec names resolve to `json`. |
| `msgpack` | `application/msgpack`       | Msgpack-encode (`github.com/vmihailenco/msgpack/v5`). Interoperates with Java / Go workflow workers that already speak msgpack on a given tasklist. |
| `raw`     | `application/octet-stream`  | Passthrough. `event.input.raw_base64` ships verbatim; the function's `response.body` ships verbatim back. The escape hatch for opaque Thrift / protobuf / compressed payloads. |

Selection is per-direction on the binding:

- `input_codec` annotates the `event.input` envelope so the runtime can decode the bytes Cadence delivered.
- `output_codec` controls how the function's `FunctionResponse` is serialised before `RespondActivityTaskCompleted`.

An empty or unknown codec name resolves to JSON for both directions. `CS_VALIDATION_UNSUPPORTED_CODEC` is defined for refusing unknown names, but nothing returns it. The codec registry is process-global and registered on `package init`; an operator who wants to ship a custom codec links a new entry into the binary via `cadence.RegisterCodec(name, c)`.

### Codec registry contract

The `Codec` interface (in `internal/cadence/codec.go`) is intentionally narrow:

```go
type Codec interface {
    Encode(v any) ([]byte, error)
    Decode(data []byte, v any) error
    ContentType() string
}
```

`Encode` produces the wire bytes Sous sends to Cadence; `Decode` populates a Go value from the wire bytes Cadence delivers; `ContentType` reports the MIME type for logging. The `RawBytesCodec` makes `Encode` accept `[]byte`, `*[]byte`, or `string` directly, and `Decode` requires a `*[]byte` target so callers can bypass JSON-style reflection entirely. The codec lives next to the HTTP client so a future codec that needs HTTP headers (e.g., a protobuf codec that wants to set `Accept: application/protobuf`) can extend the client without touching the poller.

### Flipping a tasklist to a binary codec

This cannot be done through the API today, since the control plane does not keep a binding's codecs.

## Error scenarios

The poller maps several canonical failure modes to Cadence-facing responses. The table is exhaustive for the v0.1 surface:

| Scenario | Detected at | Cadence response | Operator signal |
|---|---|---|---|
| Cadence unreachable | `pollLoop` poll call | (no ack; Cadence retries) | WARN logs `cadence poll failed`; no new activations with `trigger.type = "cadence"`. |
| Activity-type not in `activity_map` | `resolveActivity` mapping check | `RespondActivityTaskFailed(reason="mapping_not_found")` | The reason in the Cadence workflow history. |
| Version alias does not resolve | `resolveActivity` resolve check | `RespondActivityTaskFailed(reason="resolve_version_failed")` | The reason and the store error in the Cadence workflow history. |
| Resolved version missing | `resolveActivity` version-load check | `RespondActivityTaskFailed(reason="version_not_found")` | As above. |
| Role allowlist mismatch | `resolveActivity` role check | `RespondActivityTaskFailed(reason="role_missing")` | Reflects a misconfigured function — the function did not opt in to Cadence triggers. |
| Invoker full or unreachable | `awaitResult` | `RespondActivityTaskFailed(reason="error")` with error type `InvokeFailed` | WARN log `activation <id> did not run` with the code; `cs_invoker_refused_total{reason}` for refusals. |
| Function cannot decode its input | function | `RespondActivityTaskFailed(reason="error", details=<json error envelope>)` | `cs_invocations_total{trigger="cadence",status="error"}`; the activation record carries the error. |
| Codec encode failure (output) | `completeActivity` encode step | `RespondActivityTaskFailed(reason="codec_encode_failed")` | WARN log `codec encode failed`; rare on the JSON path, more common with `raw`. |
| Function throw / runtime exception | invoker → result | `RespondActivityTaskFailed(reason="error", details=<json error envelope>)` | `cs_invocations_total{trigger="cadence",status="error"}` + activation record with status `error`. |
| Sous-side timeout (`config.timeout_ms`) | invoker | `RespondActivityTaskFailed(reason="timeout")` | Pairs with `cs_invocations_total{trigger="cadence",status="timeout"}`. |
| Cadence start-to-close timeout | Cadence-side | (poller's eventual ack is rejected; dedup serves the cached result on retry) | Higher Cadence retry rate; WARN log `cadence did not accept the result of activation <id>`. |
| Respond RPC fails (post-completion) | `completeActivity` respond call | (no ack; Cadence retries) | WARN log `cadence did not accept the result of activation <id>`, with the `CS_CADENCE_RESPOND_FAILED` error. |
| Poller crash mid-flight | (process restart) | (Cadence redelivers after its timeout; if the activation was recorded, the invoker answers from the record, and otherwise the function runs) | Process restart count. A function that was running on an invoker in another process is interrupted when the poller's connection ends. |

Cadence's own `StartToCloseTimeout` is the upper bound for any of the above: if the activity exceeds it before the poller responds, Cadence reassigns the task and the poller's eventual response is rejected. The dedup store still records the prior terminal state, so a retried delivery short-circuits to the cached result rather than re-executing the function.

## Observability

The poller serves `/healthz`, `/readyz` and `/metrics` on port 8084. A process serves the same set of series on every port it listens on, so a process that has the `cadence` role together with other roles is scraped once, on one port.

No series is specific to the Cadence poller. The activities show up in the series of the invoker, under the trigger `cadence`:

- `cs_invocations_total{tenant,namespace,function,trigger="cadence",runtime,status}` counts the function runs that reached an outcome, by `status` (`success`, `error`, `timeout`).
- `cs_invocation_duration_ms{tenant,trigger="cadence"}` is the histogram of how long they took.
- `cs_invoker_refused_total{reason}` counts the invocations with a caller waiting that the invoker refused for lack of room, activities among them.

Structured logs follow the platform shape (`ts_ms`, `level`, `service="cs-cadence-poller"`, `message`, `request_id`). The poller logs warnings; it writes no line for an activity that completed. The messages an operator meets are:

- `binding refresh failed: ...` when the bindings cannot be read from storage.
- `cadence poll failed: ...` when a long-poll returns an error.
- `activation <id> did not run: ...` when the invoker refused the invocation or could not be reached.
- `cadence did not accept the result of activation <id>: ...` when the respond call to Cadence fails.
- `codec encode failed: ...` when the result cannot be encoded with the binding's output codec.

Sous does not export trace spans. What ties an activation to its workflow are the identifiers in `trigger.source` (`domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `attempt`), which are stored on the activation record.

### Dashboards

A minimal Cadence-bridge dashboard answers three questions:

1. *Are activities running?* Plot `sum by (status) (rate(cs_invocations_total{trigger="cadence"}[1m]))`. The share of `success` is the activity success rate as Sous sees it.
2. *How long do they take?* Plot `histogram_quantile(0.95, sum by (le) (rate(cs_invocation_duration_ms_bucket{trigger="cadence"}[5m])))` and compare it with the `StartToCloseTimeout` of the workflows.
3. *Is the invoker refusing work?* Plot `sum by (reason) (rate(cs_invoker_refused_total[5m]))`. A rate above zero means callers that wait, activities included, are being turned away; such activities fail with `InvokeFailed` and Cadence retries them.

The same activations can be read through the [REST API](Developers-REST-API): an activation of the Cadence bridge has `trigger.type = "cadence"`.

## Worked example

A Go workflow scheduling a Sous activity, the matching WorkerBinding, and the Sous function it routes to. This walks through the path end-to-end so an operator can replicate the integration on a fresh cluster.

### Cadence workflow (Go)

```go
package payments

import (
    "encoding/json"
    "time"

    "go.uber.org/cadence"
    "go.uber.org/cadence/workflow"
)

func ReconcileWorkflow(ctx workflow.Context, orderID string) (string, error) {
    ao := workflow.ActivityOptions{
        TaskList:               "payments-activities",
        StartToCloseTimeout:    2 * time.Minute,
        RetryPolicy: &cadence.RetryPolicy{
            InitialInterval:    1 * time.Second,
            BackoffCoefficient: 2.0,
            MaximumInterval:    1 * time.Minute,
            MaximumAttempts:    5,
        },
    }
    ctx = workflow.WithActivityOptions(ctx, ao)

    // The activity result is the function's response: statusCode,
    // headers and body. The function puts its own JSON in body.
    var res struct {
        StatusCode int    `json:"statusCode"`
        Body       string `json:"body"`
    }
    err := workflow.ExecuteActivity(ctx, "SousInvokeActivity",
        map[string]any{"order_id": orderID}).Get(ctx, &res)
    if err != nil {
        return "", err
    }
    var out struct {
        Receipt string `json:"receipt"`
    }
    if err := json.Unmarshal([]byte(res.Body), &out); err != nil {
        return "", err
    }
    return out.Receipt, nil
}
```

The workflow sets no `HeartbeatTimeout`, because no heartbeat reaches Cadence from a Sous activity (see [Heartbeats](#heartbeats)). The workflow author owns the retry policy, the timeouts, and the activity name. The activity name (`SousInvokeActivity` above) is the key the poller looks up in the WorkerBinding's `activity_map`.

### WorkerBinding registration

```bash
curl -X POST \
  -H "Authorization: Bearer $TIKTI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "payments-activities",
    "domain": "payments",
    "tasklist": "payments-activities",
    "worker_id": "cs-payments-01",
    "pollers": { "activity": 8 },
    "limits": { "max_inflight_tasks": 256 },
    "activity_map": {
      "SousInvokeActivity": { "function": "reconcile", "alias": "prod" }
    }
  }' \
  https://control.sous.example.com/v1/tenants/t_abc123/namespaces/payments/cadence/workers
```

Successful registration returns `201 Created` with the persisted record. Within `refresh_seconds` the poller picks up the binding and begins polling.

### Sous function (`reconcile@prod`)

```js
const B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

// cs-js has no Buffer and no atob. This is enough for ASCII JSON.
function fromBase64(s) {
  let bits = 0, value = 0, out = "";
  for (const ch of s.replace(/=+$/, "")) {
    value = ((value << 6) | B64.indexOf(ch)) & 0xffffff;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out += String.fromCharCode((value >> bits) & 0xff);
    }
  }
  return out;
}

export default async function (event, ctx) {
  // event.type === "cadence.activity"
  // event.cadence.{workflowId,runId,activityId} carry correlation
  const { order_id } = JSON.parse(fromBase64(event.input.raw_base64));

  const receipt = await reconcileOrder(order_id);

  // Only statusCode, headers, body and isBase64Encoded of the returned
  // object reach Cadence, so the result goes in body.
  return { statusCode: 200, body: JSON.stringify({ receipt }) };
}
```

The function is plain Sous code: it has no Cadence dependency, no workflow concepts, and the only Cadence-shaped affordance is reading `event.cadence.*` for correlation.

### Publishing the function

```bash
cs fn create reconcile --runtime cs-js
cs fn draft upload reconcile --path .
cs fn publish reconcile --draft <draft-id> --alias prod \
  --timeout-ms 60000 --invoke-cadence-roles role:cadence
```

The `invoke_cadence_roles` allowlist is what lets the poller's `sp:cs-cadence-poller` principal route tasks into the function. A function without that role on its published version will surface `role_missing` on the Cadence wire.

### End-to-end flow

```mermaid
sequenceDiagram
  participant C as Cadence
  participant P as Cadence poller
  participant I as Invoker
  participant K as CefasDB

  P->>C: PollForActivityTask(domain, tasklist)
  C-->>P: ActivityTask{ task_token, activity_type, input_base64, ... }
  P->>P: resolve binding, codec, version, roles
  P->>I: Invoke(InvocationRequest, event.type=cadence.activity)
  alt the invoker has no room or cannot be reached
    I-->>P: error
    P->>C: RespondActivityTaskFailed(task_token, reason=error, InvokeFailed)
  else admitted
    I->>I: Execute function on user bundle
    I->>K: Record the activation, one write
    I-->>P: InvocationResult (status, result, error)
    P->>P: Encode output via output_codec
    alt status == success
      P->>C: RespondActivityTaskCompleted(task_token, payload)
    else status == error
      P->>C: RespondActivityTaskFailed(task_token, reason=error, details)
    else status == timeout
      P->>C: RespondActivityTaskFailed(task_token, reason=timeout, details)
    end
  end
  P->>P: Persist dedup record, delete task mapping
```

The diagram captures one delivery. The call from the poller to the invoker is a function call when both roles run in one process, and an HTTP request to `POST /internal/v1/invoke` otherwise; codeQ is not on the path. On a Cadence retry of the same `task_token`, the poller's dedup short-circuit takes the place of the invocation and replies directly from the cached terminal result, bypassing the invoker entirely.

### Verifying the integration

Once the binding is live and the workflow has triggered at least once, the bridge is healthy if all of the following hold:

- `cs_invocations_total{trigger="cadence",status="success"}` advances every time the workflow scheduled an activity.
- The corresponding activation record carries `trigger.type = "cadence"` and a matching `workflowId` / `runId` in `trigger.source`.
- The Cadence workflow history shows `ActivityTaskCompleted` events whose payload is the JSON of the function's response.

If any of these are missing, the table in [Error scenarios](#error-scenarios) lists which failure mode to suspect and where to look in the logs.

### Runbook: when activities stop completing

If the rate of `cs_invocations_total{trigger="cadence",status="success"}` drops to zero on an installation that previously worked, walk the path in this order. The commands assume the Helm chart, where the poller is the Deployment `cs-cadence-poller` (`cs-server --roles cadence`).

1. **Is the poller running and polling?** The `cadence` role runs only in a process that names it in `--roles`. `kubectl logs deploy/cs-cadence-poller | grep "cadence poll failed"` shows poll failures: a connection-refused error means Cadence is unreachable; a stream of HTTP 4xx/5xx means the poller is talking to a Cadence that has rejected its credentials or its tasklist.
2. **Is the binding in the desired set?** There is no endpoint that lists bindings; the audit history (`GET /v1/tenants/{tenant}/audit` with `action=cadence.worker.create` or `cadence.worker.delete`) shows recent changes. A binding that was deleted or disabled stops polling on the next refresh tick.
3. **Is the function invoked?** Look at `cs_invocations_total{trigger="cadence"}` on the `/metrics` of the invoker. If it stops growing while polls return tasks, the poller failed the task before it invoked the function, and the Cadence history shows the reason it gave (`mapping_not_found`, `resolve_version_failed`, `version_not_found`, `role_missing`).
4. **Is the invoker refusing or unreachable?** `kubectl logs deploy/cs-cadence-poller | grep "did not run"`. The line carries the code: `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT` means the invoker is full, and `CS_INVOKER_UNAVAILABLE` means it cannot be reached; check the invoker processes and `cs_invoker_pool.url`.
5. **Are responses landing?** `kubectl logs deploy/cs-cadence-poller | grep "did not accept the result"`. A rejected response usually means the task already timed out at Cadence; dedup will replay the cached result on the next delivery of the same task.

The activation record in CefasDB is the safety net for these failure modes: the result of an activity that failed to ack stays there for the activation TTL, and a redelivery of the same task token is answered from it without re-running the function.

## Related pages

- [Event-Sources-Cadence-Workflows](Event-Sources-Cadence-Workflows) — the DecisionTask-side bridge for workflow bindings (`kind: "workflow"`), which the API cannot create today. Shares the WorkerBinding record and the poller.
- [REST API](Developers-REST-API) — the activation endpoints, where every Cadence-triggered execution can be read.
- [Operators-Observability](Operators-Observability) — full metric and log catalogue.
- [codeQ Topics](Event-Sources-codeQ-Topics) — the platform topic the poller consumes (`cs.cadence.heartbeat`), to which nothing publishes. Activities themselves do not go through codeQ.
- [Tikti IAM](Enabled-Services-Tikti-IAM) — the role and action model that gates `cs:cadence:worker:create`, `cs:cadence:worker:delete`, and the `invoke_cadence_roles` allowlist.
