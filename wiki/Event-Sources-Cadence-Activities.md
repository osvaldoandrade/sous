# Event Sources: Cadence Activities

The Cadence poller runs Sous functions as Cadence activities. It long-polls a Cadence task list for activity tasks, runs the function that each task's activity type maps to, and answers Cadence with the function's outcome. The workflow that schedules the activity can be a Sous workflow (see [Cadence Workflows](Event-Sources-Cadence-Workflows)) or a workflow written with any Cadence client library; to Cadence, Sous is one more worker of the task list.

The poller is the `cadence` role of `cs-server`, the package `internal/roles/poller`. It is not a default role: a process runs it only when `--roles` names it. Cadence waits for the outcome of an activity, so the poller hands each activity straight to an invoker, as the HTTP gateway does with a request, and no queue sits in between. A process that has the `cadence` role and not the `invoker` role reaches the invoker processes at `cs_invoker_pool.url`.

## How Sous reaches Cadence

Sous speaks the gRPC API of the Cadence frontend, `uber.cadence.api.v1`. No proxy or bridge sits between them.

- **The API.** The `.proto` files are vendored from [cadence-idl](https://github.com/cadence-workflow/cadence-idl) at commit `9d5deb7`, the IDL of Cadence server v1.4.6, under `internal/cadence/apiv1/idl`, whose README records the source. `make proto` generates the Go code into `internal/cadence/apiv1`.
- **The client.** `internal/cadence/frontend` implements the port `cadence.Frontend` (`internal/cadence/frontend.go`). A long poll has a deadline of 70 seconds; every other call has 10 seconds. Every call carries the headers the frontend's RPC layer requires: `rpc-service: cadence-frontend`, `rpc-caller: sous`, `rpc-encoding: proto`. Payloads are the bytes Cadence holds, with no further wrapping.
- **The address.** `cs-server` builds the client when `cs_cadence_poller.cadence.addr` is set (`cmd/cs-server/cadence.go`) and hands it to the roles of the process. The `cadence` role refuses to start without it. The invoker processes need it too, because they record the heartbeats of the activities they run (see [Heartbeats](#heartbeats)).

## Worker bindings

A worker binding ties a Cadence domain and task list to Sous functions. An activity binding, the default `kind`, maps each activity type of the task list to a function reference. Bindings belong to a namespace and are managed through the REST API; [REST API: Cadence worker bindings](Developers-REST-API#110-cadence-worker-bindings) has the routes, the validation rules and the answers.

| Route | Action | Answer |
|---|---|---|
| `POST /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers` | `cs:cadence:worker:create` | `201` and the binding; `409 CS_ALREADY_EXISTS` when the name is taken; `403 CS_AUTHZ_DENIED` for a domain the tenant does not own |
| `GET .../cadence/workers` | `cs:cadence:worker:read` | `200` and `{items, next_cursor}`, paged by `limit` and `cursor` |
| `GET .../cadence/workers/{name}` | `cs:cadence:worker:read` | `200` and the binding |
| `PUT .../cadence/workers/{name}` | `cs:cadence:worker:update` | `200` and the binding; `404` when it does not exist; `403 CS_AUTHZ_DENIED` for a domain the tenant does not own |
| `DELETE .../cadence/workers/{name}` | `cs:cadence:worker:delete` | `204` |

The fields of a binding:

| Field | Meaning |
|---|---|
| `name` | Name of the binding in its namespace, by the rule of function names. |
| `domain`, `tasklist` | The Cadence domain and task list the poller polls. The domain is one of the tenant's (see [Domains](#domains)). |
| `worker_id` | The identity the poller gives in its polls of this binding. |
| `kind` | `activity` (the default) or `workflow`. A workflow binding polls decision tasks; see [Cadence Workflows](Event-Sources-Cadence-Workflows). |
| `activity_map` | Activity type to function reference: `{ "function": ..., "alias": ... }` or `{ "function": ..., "version": ... }`. For a workflow binding, the keys are workflow types. |
| `pollers.activity` | How many long polls of the task list the poller keeps open for the binding. Default `1`, at most `256`. |
| `limits.max_inflight_tasks` | How many tasks of the binding may be in flight at once in one poller process. Default `cs_cadence_poller.limits.max_inflight_tasks_default`. |
| `input_codec`, `output_codec` | `json` (the default), `msgpack` or `raw`. See [Codecs](#codecs). Another name is refused with `400 CS_VALIDATION_UNSUPPORTED_CODEC`. |
| `enabled` | Default `true`. A binding with `false` is kept and not polled; `PUT` it with `true` to resume. |

A binding that serves two activity types of a task list:

```json
{
  "name": "payments-activities",
  "domain": "payments",
  "tasklist": "payments",
  "worker_id": "sous-payments",
  "activity_map": {
    "Reconcile": { "function": "reconcile", "alias": "prod" },
    "Settle":    { "function": "settle",    "alias": "prod" }
  },
  "pollers": { "activity": 4 },
  "limits": { "max_inflight_tasks": 64 }
}
```

One activity binding of a task list maps every activity type that Cadence sends there. Two activity bindings on the same task list take each other's tasks, and each fails the types it does not map with `mapping_not_found`. A task list may have one activity binding and one workflow binding: the first takes the activity tasks, the second the decision tasks.

`cs worker create` creates the binding above, with an `--activity` for each type; `--kind`, `--pollers`, `--max-inflight`, `--input-codec`, `--output-codec` and `--disabled` set the other fields, which take their defaults when left out. `cs worker update` replaces a binding the same way, and `cs worker list`, `get` and `delete` read and remove them:

```bash
./bin/cs worker create payments-activities --domain payments --tasklist payments --worker-id sous-payments \
  --activity Reconcile=reconcile@prod --activity Settle=settle@prod --pollers 4 --max-inflight 64
./bin/cs worker list
```

### Domains

Cadence knows nothing of the tenants of Sous: a domain is what it keeps apart. So a tenant binds only its own domains, which the operator gives in `cs_cadence_poller.tenant_domains` (see [Configuration](#configuration)). A create or an update of a binding that names another domain is refused with `403 CS_AUTHZ_DENIED`, whose message names the domain; the answer is the same whether another tenant has the domain or none does. A tenant that the setting leaves out has no domain, and binds none.

An update is also how a paused binding is enabled again, so a binding stored with a domain its tenant does not own, such as one created before tenants had domains, is not enabled by it: such a binding is updated to a domain of its tenant, or deleted. The poller does not poll it in the meantime (see below).

### How the poller follows the bindings

The poller reads the bindings of every tenant when it starts and then every `cs_cadence_poller.refresh_seconds`. It starts the poll loops of an enabled binding that has none, stops those of a binding that was deleted or disabled, and restarts those of a binding whose settings changed. Activities already accepted are not affected: each answers Cadence on its own, even when its binding is gone. A binding restarted with the same `limits.max_inflight_tasks` keeps its count of activities in flight.

A binding whose tenant does not own its domain is left out as a disabled one is: no poll loop runs for it, and no task of it is taken. The poller logs it when it first leaves it out, and counts it in `cs_cadence_bindings_unowned` (see [Observability](#observability)). It reads the domains when it starts, so a binding whose tenant is given its domain is polled once the process starts again with that configuration.

## Polling and concurrency

Each binding has `pollers.activity` poll loops. A loop takes a slot of the binding's semaphore, which has `limits.max_inflight_tasks` slots, and then long-polls the task list. An activity holds its slot until the poller has answered Cadence. So one poller process has at most `max_inflight_tasks` activities of a binding in flight, however many loops the binding has. A long poll that ends without a task gives the slot back and polls again. A poll that fails is logged as `cadence poll failed: ...` and repeated after 200 ms.

Every poller process polls every enabled binding whose tenant owns its domain. N replicas multiply the long polls and the activities in flight of each binding by N.

## The activity contract

### Resolution

When a task arrives, the poller resolves its function with the resolver that the gateway and the control plane use (`resolveActivity` in `internal/roles/poller/resolve.go`). A task that fails a check is answered at once with `RespondActivityTaskFailed`, the reason below, and a detail:

| Check | Reason |
|---|---|
| The activity type is a key of `activity_map`. | `mapping_not_found` |
| The alias or version resolves. | `resolve_version_failed` |
| The version's record can be read. | `version_not_found` |
| The version's `authz.invoke_cadence_roles` names a role of the poller. | `role_missing` |

The poller runs functions as `sp:cs-cadence-poller`, with the roles `role:cadence` and `sp:cs-cadence-poller`. A version allows it by naming one of them, for example with `cs publish ... <dir> --invoke-cadence-roles role:cadence`.

### What the function receives

The function's `event`:

```json
{
  "type": "cadence.activity",
  "cadence": {
    "domain": "payments",
    "tasklist": "payments",
    "workflowId": "order-42",
    "runId": "6f0c...",
    "activityId": "act-0",
    "activityType": "Reconcile",
    "workflowType": "OrderWorkflow",
    "attempt": 0
  },
  "input": {
    "raw_base64": "eyJvcmRlcklkIjoiby00MiJ9",
    "codec": "json",
    "content_type": "application/json"
  }
}
```

`input.raw_base64` holds the bytes of the activity's input as Cadence holds them, in base64. The poller does not decode them. `codec` and `content_type` name the binding's `input_codec`. A workflow that passes a JSON value, as a Sous workflow does, gives JSON bytes, which a cs-js function reads with the helpers of the runtime: `JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)))` (see [Base64 and UTF-8](Creating-Functions-JavaScript#base64-and-utf-8)).

`ctx.trigger.type` is `"cadence"`, and `ctx.trigger.source` holds the same identifiers as `event.cadence`. `attempt` is `0` for the first attempt. The identifiers are stored on the activation record, so an activation can be tied to its workflow run.

The invocation's activation ID derives from the task token (a UUID v5 of the tenant and the SHA-256 of the token), so Cadence delivering the same task again continues the same activation. The invoker answers such a delivery from the activation's record once the first one finished. The invocation's deadline is the function's own timeout from the moment the task arrived. The invocation also carries the task token (`CadenceTaskToken` of the `InvocationRequest`), which the function does not see and its heartbeats use.

### The answer

The poller answers Cadence when the invocation ends (`completeActivity` in `internal/roles/poller/result.go`):

| Outcome | Answer |
|---|---|
| The function returned. | `RespondActivityTaskCompleted` with the function's response, encoded by `output_codec`. |
| The function threw or failed. | `RespondActivityTaskFailed` with the reason `error` and, as details, the invocation's error as JSON: `{"type": ..., "message": ...}`. |
| The function ran past its timeout. | `RespondActivityTaskFailed` with the reason `timeout`. |
| The function ended on the cancellation a heartbeat reported. | `RespondActivityTaskCanceled`, with the error as JSON as details. See [Cancellation](#cancellation). |
| The invocation could not run: the invoker had no room (`CS_CONCURRENCY_LIMIT`, `CS_TENANT_INFLIGHT_LIMIT`), could not be reached (`CS_INVOKER_UNAVAILABLE`), or storage failed. | `RespondActivityTaskFailed` with the reason `error` and an error of type `InvokeFailed`. |
| `output_codec` cannot encode the response. | `RespondActivityTaskFailed` with the reason `codec_encode_failed`. |

With the default `json` codec, the result is the JSON of the function's response: `{"statusCode":200,"headers":{...},"body":"..."}`, with `isBase64Encoded` when it is set. It is not the value the function returned: what a function answers becomes a response by the rule of every runtime (see [the host contract](Reference-Host-Contract#response)), so an object with a numeric `statusCode` keeps only `statusCode`, `headers`, `body` and `isBase64Encoded`, and any other value, such as `{ receipt }`, becomes the `body` as JSON. The workflow reads the data from `body`. The poller does not look at `statusCode`: a function that returns 500 completes its activity. Only a throw, a timeout, a cancellation or an invocation that could not run fails it.

Cadence may deliver a task again while its function still runs. Each delivery holds a slot of its own; the poller answers the task once and both deliveries give their slot back. When the process stops, the poller waits up to `server.shutdown_grace_ms` for the activities in flight to be answered. If the poller stops before it answers, Cadence times the activity out by its own timeouts and delivers it again or fails it, as the workflow's options say.

## Codecs

A binding names one codec for each direction. The codecs are registered in `internal/cadence/codec.go`.

| Codec | Content type | `output_codec`: what Cadence receives |
|---|---|---|
| `json` | `application/json` | The JSON of the function's response. The default. |
| `msgpack` | `application/msgpack` | The same response, encoded as MessagePack. |
| `raw` | `application/octet-stream` | The response's `body` alone, as bytes; base64-decoded first when the function set `isBase64Encoded`. |

`input_codec` does not change the input bytes. It only sets `event.input.codec` and `event.input.content_type`, so the function knows how to decode `raw_base64`.

The details of a failed or canceled activity are always JSON, whatever the codec. A Sous workflow reads activity results as JSON (see [Cadence Workflows](Event-Sources-Cadence-Workflows#payloads)), so the activity binding that serves one keeps the `json` output codec.

## Heartbeats

An activity that runs long sends heartbeats, so that Cadence can tell a running activity from a lost one, and so that the workflow can cancel it. A cs-js function sends one with `cs.cadence.heartbeat(details)`:

```js
cs.cadence.heartbeat({ done: 40, total: 100 })
```

- The call records `details`, encoded as JSON, with `RecordActivityTaskHeartbeat`, by the task token of the invocation. The details are what Cadence shows as the progress of the pending activity, for example in `DescribeWorkflowExecution`. `details` may be left out.
- The invoker records the heartbeat. A function that runs in a process of its own sends it to its invoker over its pipe. Any process may record the heartbeat of any task, so heartbeats work with any number of poller and invoker replicas.
- At most `cs_cadence_poller.heartbeat.max_per_second` heartbeats of one task go to Cadence each second. A call that comes sooner than that after the last one sent does not reach Cadence, and gets the answer that one got.
- The call is synchronous. It returns `undefined` once Cadence has answered, or at once when the limit held the heartbeat back.

When the workflow gives the activity a heartbeat timeout (`heartbeatTimeoutSeconds` in a Sous workflow), the function must call `cs.cadence.heartbeat` more often than that, or Cadence times the activity out with the timeout type `HEARTBEAT`. A function that does not send heartbeats is bounded by the activity's start-to-close timeout.

A heartbeat that cannot be recorded throws an error with the code `CS_CADENCE_HEARTBEAT_FAILED`: Cadence refused it or could not be reached, the invoker has no `cs_cadence_poller.cadence.addr`, or the invocation carries no task token. Under any trigger other than `cadence`, the call throws `CS_RUNTIME_CAPABILITY_DENIED`. A function may catch either and go on.

A function that runs as a [local activity](Programming-Model-Workflows#executelocalactivityactivitytype-input-options) of a workflow has no task in Cadence. Its heartbeats record nothing and return at once, in every runtime, so the same function runs both ways; `ctx.trigger.source.local` is `true` there.

Every runtime has the call, with the same meaning and the same codes:

| Runtime | The call | A heartbeat that fails |
| --- | --- | --- |
| cs-js | `cs.cadence.heartbeat(details)` | throws a `CsError` |
| cs-python | `cs.cadence.heartbeat(details=None)` | raises `cs.HostError` |
| cs-wasm | the import `cs_cadence_heartbeat(details_ptr, details_len)`, with the details as JSON, or no bytes for none | returns a negative status, and `cs_last_error` answers the code |

In cs-wasm the status says what happened without more reading: `0` when the heartbeat is recorded, `-4` once the workflow asked to cancel the activity, `-2` outside a Cadence activity, `-1` for details that are not JSON, and `-3` when Cadence could not be told. [Creating Functions: WebAssembly](Creating-Functions-WebAssembly#heartbeats) describes the import, and the crate `sous-function` wraps it as `cadence::heartbeat`.

### Cancellation

A workflow may request the cancellation of an activity. Cadence tells the worker in its answer to the next heartbeat, and `cs.cadence.heartbeat` then throws an error with the code `CS_CADENCE_CANCELED` (error type `ActivityCanceled`).

- A function that does not catch the error ends, and the poller answers `RespondActivityTaskCanceled`.
- A function that catches it to clean up and throws it again ends the same way.
- A function that catches it and returns a response ends normally, and the poller completes the activity with that response.
- A function that sends no heartbeats does not learn of the cancellation. It runs to its end, and the poller answers as it would otherwise.

```js
try {
  for (const item of items) {
    await process(item)
    cs.cadence.heartbeat({ done: item.index })
  }
} catch (e) {
  await undoPartialWork()
  throw e
}
```

A cs-python function learns of it the same way: `cs.cadence.heartbeat` raises `cs.HostError` with that code, and a function that does not catch it, or raises it again, ends canceled. A cs-wasm module learns of it from the status of `cs_cadence_heartbeat`, `-4` (`CS_ERR_CANCELED`): it cleans up and calls `cs_fail_last()`, which ends the invocation as canceled, as letting the error through does in the other two. A module that answers instead completes the activity.

## Retries

Sous never retries an activity. Cadence does, by the retry policy the workflow gives the activity when it schedules it; without a policy, a failed activity is reported to the workflow at once. Each attempt is a new task, and runs the function again with `ctx.trigger.source.attempt` one higher. A policy may name reasons it does not retry (`nonRetriableErrorReasons`); the reasons Sous fails an activity with are `error`, `timeout`, `codec_encode_failed`, and the resolution reasons above.

## Configuration

The settings are in `cs_cadence_poller`; [Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller) describes each.

- `cadence.addr`: the frontend's gRPC API, `host:port` (port 7833 when left out). `CS_CADENCE_ADDR` overrides it. Every process that runs the `cadence` or the `invoker` role needs it.
- `cadence.identity`: the name the process gives Cadence in its answers and heartbeats. Polls carry the binding's `worker_id`.
- `cadence.tls`: TLS to the frontend.
- `tenant_domains`: the Cadence domains of each tenant, `acme: [orders, billing]`. A tenant's bindings name only its domains. A domain belongs to one tenant at most, and a tenant left out has none.
- `http.addr`: where the poller listens, `:8084` when left out.
- `refresh_seconds`, `heartbeat.max_per_second`, `limits.max_inflight_tasks_default`.

The poller serves `/healthz`, `/readyz` and `/metrics` at `cs_cadence_poller.http.addr`, port 8084 unless the configuration names another. `/readyz` checks the storage and the queue; it does not call Cadence.

## Observability

One metric is the poller's own: `cs_cadence_bindings_unowned`, a gauge of the enabled bindings it leaves out because their tenant does not own their domain. It should be `0`. Activities show in the series of the invoker, with the trigger `cadence`:

- `cs_invocations_total{trigger="cadence",status}` counts the runs that reached an outcome (`success`, `error`, `timeout`).
- `cs_invocation_duration_seconds{trigger="cadence"}` is how long they took.
- `cs_invoker_refused_total{reason}` counts the invocations with a caller waiting that the invoker refused for lack of room, activities among them.

The poller logs with `service="cs-cadence-poller"` and writes nothing for an activity that completed. The warnings:

- `binding refresh failed: ...`: the bindings could not be read from storage.
- `worker binding <tenant>/<namespace>/<name> is not polled: its tenant does not own the Cadence domain "<domain>" (cs_cadence_poller.tenant_domains)`: the binding names a domain that the configuration does not give its tenant. It is written when the poller first leaves the binding out, not at every refresh. Give the domain to the tenant, or update the binding to a domain of its tenant, or delete it.
- `cadence poll failed: ...`: a long poll failed.
- `activation <id> did not run: ...`: the invoker refused the invocation or could not be reached.
- `cadence did not accept the result of activation <id>: ...`: the answer to Cadence failed (`CS_CADENCE_RESPOND_FAILED`), for example because the activity had timed out there.
- `codec encode failed: ...`: the response could not be encoded with the output codec.

Each run of an activity is an activation, which the [REST API](Developers-REST-API#18-activations) reads by its ID, the `ctx.activation_id` the function saw.

## Error scenarios

| Scenario | Answer to Cadence | Where to look |
|---|---|---|
| Cadence unreachable | None; the poll is repeated | `cadence poll failed` |
| The binding's tenant does not own its domain | None; no task of the binding is taken, and Cadence times the activity out before it starts | `is not polled`; `cs_cadence_bindings_unowned` |
| Activity type not in `activity_map` | Failed, `mapping_not_found` | The workflow history |
| Alias or version does not resolve | Failed, `resolve_version_failed` or `version_not_found` | The workflow history |
| Version does not allow the poller | Failed, `role_missing` | The version's `invoke_cadence_roles` |
| Invoker full or unreachable | Failed, `error`, type `InvokeFailed` | `did not run`; `cs_invoker_refused_total` |
| Function throws | Failed, `error`, the error as details | The activation record |
| Function runs past its timeout | Failed, `timeout` | `cs_invocations_total{status="timeout"}` |
| Function stops on a cancellation | Canceled | The activation record, type `ActivityCanceled` |
| No heartbeat within the heartbeat timeout | None; Cadence times the activity out (`HEARTBEAT`) | The workflow history |
| Activity timed out at Cadence before the answer | The answer is refused | `did not accept the result` |
| Poller stopped before it answered | None; Cadence times the activity out and may retry it | Process restarts |

## Example

A function that serves the activity type `Reconcile`, the binding above, and a Sous workflow that schedules it:

```js
// reconcile/function.js: the activity
export default async function handle(event, ctx) {
  const { orderId } = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)))
  const receipt = await reconcile(orderId)
  return { statusCode: 200, body: JSON.stringify({ receipt }) }
}
```

```js
// order-workflow/function.js: the workflow
export default async function order(input, ctx) {
  const response = await cs.workflow.scheduleActivity("Reconcile", { orderId: input.orderId }, {
    startToCloseTimeoutSeconds: 120,
    retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 5 },
  })
  return JSON.parse(response.body)
}
```

```mermaid
sequenceDiagram
  participant C as Cadence
  participant P as Cadence poller
  participant I as Invoker
  P->>C: PollForActivityTask(domain, task list, worker_id)
  C-->>P: activity task (token, type, input)
  P->>P: resolve the function, check its roles
  P->>I: InvocationRequest (trigger cadence)
  I-->>C: RecordActivityTaskHeartbeat (from cs.cadence.heartbeat)
  I-->>P: InvocationResult
  alt success
    P->>C: RespondActivityTaskCompleted(response)
  else error or timeout
    P->>C: RespondActivityTaskFailed(reason, details)
  else canceled
    P->>C: RespondActivityTaskCanceled(details)
  end
```

[Sample App: Cadence Activity](Sample-Apps-Cadence-Activity) is a complete activity with heartbeats and cancellation, and [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) runs a workflow and its activities end to end on a local Cadence.

## Related pages

- [Cadence Workflows](Event-Sources-Cadence-Workflows): workflow bindings and the decision loop.
- [Programming Model: Workflows](Programming-Model-Workflows): the workflow API and its replay model.
- [Workflow Clients](Programming-Model-Workflow-Clients): starting and talking to workflows from any function.
- [REST API](Developers-REST-API#110-cadence-worker-bindings): the routes of worker bindings.
- [Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller): the settings.
- [Error Codes](Reference-Error-Codes): `CS_CADENCE_HEARTBEAT_FAILED`, `CS_CADENCE_CANCELED`, `CS_CADENCE_RESPOND_FAILED`, and `CS_CADENCE_UNAVAILABLE`, `CS_CADENCE_QUERY_FAILED` and `CS_CADENCE_WORKFLOW_FAILED` of the calls to workflows.
