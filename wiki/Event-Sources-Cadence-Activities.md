# Event Sources: Cadence Activities

The Cadence poller runs Sous functions as Cadence activities. An **activity** is one step of a workflow: it can do I/O, take long, fail and be retried. Use this when a workflow, written in Sous or with any Cadence client library, needs a Sous function to do some of its work.

The **Cadence poller** is the `cadence` role of `cs-server`. It long-polls a Cadence task list, runs the function that each activity type maps to, and reports the outcome to Cadence. To Cadence, Sous is one more worker of the task list.

## Before you start

- A Cadence server that Sous can reach. For local work, [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) starts one.
- A process that runs the `cadence` role. It is not a default role: name it in `--roles`. A process with `cadence` and without `invoker` reaches the invokers at `cs_invoker_pool.url`.
- `cs_cadence_poller.cadence.addr` in the configuration of every process with the `cadence` or the `invoker` role.
- A Cadence domain for your tenant, in `cs_cadence_poller.tenant_domains` (see [Domains](#domains)).

## Example

1. Write a function that serves the activity type `Reconcile`:

   ```js
   // reconcile/function.js: the activity
   export default async function handle(event, ctx) {
     const { orderId } = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)))
     const receipt = await reconcile(orderId)
     return { statusCode: 200, body: JSON.stringify({ receipt }) }
   }
   ```

   `reconcile(orderId)` stands for your own code. `cs fn init <dir> --template cadence-activity` writes a complete starting point.

2. Publish it, and allow the poller to run it:

   ```bash
   ./bin/cs fn create reconcile
   ./bin/cs publish reconcile reconcile --alias prod --invoke-cadence-roles role:cadence
   ```

3. Bind the task list to the function:

   ```bash
   ./bin/cs worker create payments-activities --domain payments --tasklist payments \
     --worker-id sous-payments --activity Reconcile=reconcile@prod
   ```

4. Schedule the activity from a workflow on the same task list. This one is a Sous workflow:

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

[Sample App: Cadence Activity](Sample-Apps-Cadence-Activity) is a complete activity with heartbeats and cancellation.

## How an activity runs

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

Cadence waits for the outcome of an activity, so the poller calls an invoker directly. No queue sits in between.

## Worker bindings

A **worker binding** ties a Cadence domain and task list to functions. It belongs to a namespace. This one serves two activity types:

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

The same binding with the CLI:

```bash
./bin/cs worker create payments-activities --domain payments --tasklist payments --worker-id sous-payments \
  --activity Reconcile=reconcile@prod --activity Settle=settle@prod --pollers 4 --max-inflight 64
./bin/cs worker list
```

| Field | CLI flag | Meaning |
|---|---|---|
| `name` | The argument | The binding's name in its namespace. It follows the rule of function names. |
| `domain`, `tasklist` | `--domain`, `--tasklist` | The Cadence domain and task list to poll. The domain must be your tenant's (see [Domains](#domains)). |
| `worker_id` | `--worker-id` | The identity that the poller gives when it polls for this binding. |
| `kind` | `--kind` | `activity` (the default) or `workflow`. See [Cadence Workflows](Event-Sources-Cadence-Workflows#the-workflow-binding). |
| `activity_map` | `--activity`, once per type | Activity type to function: `{ "function": ..., "alias": ... }` or `{ "function": ..., "version": ... }`. In a workflow binding, the keys are workflow types. |
| `pollers.activity` | `--pollers` | How many long polls the poller keeps open. Default `1`, at most `256`. |
| `limits.max_inflight_tasks` | `--max-inflight` | How many of the binding's tasks one poller process runs at once. Default `cs_cadence_poller.limits.max_inflight_tasks_default`. |
| `input_codec`, `output_codec` | `--input-codec`, `--output-codec` | `json` (the default), `msgpack` or `raw`. See [Codecs](#codecs). Any other name fails with `400 CS_VALIDATION_UNSUPPORTED_CODEC`. |
| `enabled` | `--disabled` sets `false` | Default `true`. A binding with `false` is kept and not polled. |

> **Note:** Use one activity binding per task list, and map every activity type in it. Two activity bindings on one task list take each other's tasks, and each fails the types that it does not map with `mapping_not_found`. One activity binding and one workflow binding can share a task list.

### Manage bindings

| Command | Route, under `/v1/tenants/{tenant}/namespaces/{namespace}` | Action | Response |
|---|---|---|---|
| `cs worker create` | `POST /cadence/workers` | `cs:cadence:worker:create` | `201`; `409 CS_ALREADY_EXISTS` when the name is taken; `403 CS_AUTHZ_DENIED` for a domain that is not the tenant's |
| `cs worker list` | `GET /cadence/workers` | `cs:cadence:worker:read` | `200` and `{items, next_cursor}`, paged by `limit` and `cursor` |
| `cs worker get` | `GET /cadence/workers/{name}` | `cs:cadence:worker:read` | `200` |
| `cs worker update` | `PUT /cadence/workers/{name}` | `cs:cadence:worker:update` | `200`; `404` when it does not exist; `403 CS_AUTHZ_DENIED` as for a create |
| `cs worker delete` | `DELETE /cadence/workers/{name}` | `cs:cadence:worker:delete` | `204` |

An update **replaces** the binding: a field that you leave out gets its default. To pause a binding, update it with `--disabled` and all its other flags. To resume it, update it without `--disabled`.

The [REST API](Developers-REST-API#110-cadence-worker-bindings) has the validation rules.

### Domains

A Cadence **domain** is what keeps workflows apart from each other. Cadence has no notion of Sous tenants, so an operator assigns domains to tenants in `cs_cadence_poller.tenant_domains`:

```yaml
cs_cadence_poller:
  tenant_domains:
    acme: [orders, billing]
```

- A domain belongs to one tenant at most. A tenant that is not listed has none and cannot create bindings.
- Creating or updating a binding with another domain fails with `403 CS_AUTHZ_DENIED`. The message names the domain, and is the same whether another tenant has it or nobody does.
- A stored binding whose tenant does not own its domain is not polled. Update it to a domain of the tenant, delete it, or give the tenant the domain.
- The poller reads `tenant_domains` when it starts. Restart it after a change.

### When a change takes effect

The poller reads the bindings when it starts and then every `cs_cadence_poller.refresh_seconds`. It starts, stops or restarts the polls of the bindings that changed.

Activities already in progress are not affected. Each reports to Cadence, even when its binding is gone. They still count against `limits.max_inflight_tasks`, unless you changed that limit.

## What the function receives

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

- **The input is not decoded.** `input.raw_base64` holds the bytes from Cadence, in base64. A Sous workflow sends JSON. In `cs-js`, read it as the [example](#example) does (see [Base64 and UTF-8](Creating-Functions-JavaScript#base64-and-utf-8)).
- **`codec` and `content_type`** name the binding's `input_codec`.
- **`attempt`** is `0` for the first attempt.
- **`ctx.trigger.type`** is `"cadence"`, and `ctx.trigger.source` holds the same fields as `event.cadence`. The activation record keeps them, so you can find the workflow run of an activation.

The function has its own timeout, counted from when the task arrived.

## What Cadence receives

| Outcome | Answer to Cadence |
|---|---|
| The function returned | `RespondActivityTaskCompleted`, with the response encoded by `output_codec` |
| The function threw or failed | `RespondActivityTaskFailed`, reason `error`, with the error as details: `{"type": ..., "message": ...}` |
| The function passed its timeout | `RespondActivityTaskFailed`, reason `timeout` |
| The function ended on a cancellation that a heartbeat reported | `RespondActivityTaskCanceled`, with the error as details (see [Cancellation](#cancellation)) |
| The function could not run: the invoker had no room (`CS_CONCURRENCY_LIMIT`, `CS_TENANT_INFLIGHT_LIMIT`), could not be reached (`CS_INVOKER_UNAVAILABLE`), or storage failed | `RespondActivityTaskFailed`, reason `error`, with an error of type `InvokeFailed` |
| `output_codec` cannot encode the response | `RespondActivityTaskFailed`, reason `codec_encode_failed` |
| The function could not be resolved | `RespondActivityTaskFailed`, with a [resolution reason](#resolution) |

With the default `json` codec, the result is the function's **response**, `{"statusCode":200,"headers":{...},"body":"..."}`, with `isBase64Encoded` when it is set. It is not the value you returned:

- An object with a numeric `statusCode` keeps only `statusCode`, `headers`, `body` and `isBase64Encoded`.
- Any other value, such as `{ receipt }`, becomes the `body`, as JSON.

The workflow reads the data from `body`. The [Host Contract](Reference-Host-Contract#response) has the full rule.

> **Note:** The poller does not look at `statusCode`. A function that returns 500 **completes** its activity. To fail the activity, throw.

### Resolution

Before it runs a function, the poller makes these checks. A task that fails one is failed at once, with this reason:

| Check | Reason |
|---|---|
| The activity type is in `activity_map` | `mapping_not_found` |
| The alias or version resolves | `resolve_version_failed` |
| The version's record can be read | `version_not_found` |
| The version's `authz.invoke_cadence_roles` names a role of the poller | `role_missing` |

The poller runs functions as `sp:cs-cadence-poller`, with the roles `role:cadence` and `sp:cs-cadence-poller`. Name one of them when you publish: `--invoke-cadence-roles role:cadence`.

### Codecs

A binding has one codec for each direction:

| Codec | Content type | What Cadence receives with `output_codec` |
|---|---|---|
| `json` (the default) | `application/json` | The function's response as JSON |
| `msgpack` | `application/msgpack` | The function's response as MessagePack |
| `raw` | `application/octet-stream` | The response's `body` alone, as bytes. It is decoded from base64 first when the function set `isBase64Encoded` |

- `input_codec` does not change the input. It only sets `event.input.codec` and `event.input.content_type`, so that the function knows how to decode `raw_base64`.
- The details of a failed or canceled activity are always JSON.
- Keep the `json` output codec for a Sous workflow, which reads results as JSON (see [Payloads](Event-Sources-Cadence-Workflows#payloads)).

## Heartbeats

A **heartbeat** tells Cadence that a long activity is still running. It is also how the function learns that the workflow canceled it. Send one with `cs.cadence.heartbeat(details)`:

```js
cs.cadence.heartbeat({ done: 40, total: 100 })
```

`details` is optional. Cadence shows it as the progress of the pending activity, for example in `DescribeWorkflowExecution`.

- **How often.** When the workflow sets a heartbeat timeout (`heartbeatTimeoutSeconds` in a Sous workflow), send heartbeats more often than that. Otherwise, Cadence times the activity out with the type `HEARTBEAT`. Without a heartbeat timeout, only the activity's other timeouts apply.
- **Rate limit.** At most `cs_cadence_poller.heartbeat.max_per_second` heartbeats of one task go to Cadence each second. A call that comes sooner returns at once, with the answer of the last one sent. You can call it in a tight loop.
- **Synchronous.** The call returns once Cadence has answered.
- **Local activities.** A heartbeat in a [local activity](Programming-Model-Workflows#executelocalactivityactivitytype-input-options) does nothing and returns at once. `ctx.trigger.source.local` is `true` there.

Every runtime has the call:

| Runtime | Call | When it fails |
| --- | --- | --- |
| `cs-js` | `cs.cadence.heartbeat(details)` | Throws a `CsError` |
| `cs-python` | `cs.cadence.heartbeat(details=None)` | Raises `cs.HostError` |
| `cs-wasm` | The import `cs_cadence_heartbeat(details_ptr, details_len)`, with the details as JSON, or no bytes for none | Returns a negative status, and `cs_last_error` gives the code |

The errors, and the status that `cs-wasm` returns:

| Code | `cs-wasm` status | Cause |
|---|---|---|
| None | `0` | The heartbeat is recorded |
| `CS_CADENCE_CANCELED` | `-4` | The workflow asked to cancel the activity |
| `CS_RUNTIME_CAPABILITY_DENIED` | `-2` | The trigger is not `cadence` |
| `CS_CADENCE_HEARTBEAT_FAILED` | `-3` | Cadence refused the heartbeat or could not be reached, the invoker has no `cs_cadence_poller.cadence.addr`, or the invocation has no task token |
| `CS_VALIDATION_FAILED` | `-1` | `cs-wasm` only: the details are not JSON |

A function can catch any of them and go on. In `cs fn test --trigger cadence`, a heartbeat fails with `CS_CADENCE_HEARTBEAT_FAILED`, because there is no task.

[WebAssembly](Creating-Functions-WebAssembly#heartbeats) describes the import. The crate `sous-function` wraps it as `cadence::heartbeat`.

### Cancellation

When a workflow cancels an activity, the function's next heartbeat fails with `CS_CADENCE_CANCELED` (error type `ActivityCanceled`). What you do then decides how the activity ends:

| The function | The activity ends |
|---|---|
| Does not catch the error | Canceled |
| Catches it, cleans up and throws it again | Canceled |
| Catches it and returns a response | Completed, with that response |
| Sends no heartbeats | As it would without the cancellation, because it never learns of it |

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

`cs-python` works the same way, with `cs.HostError`. A `cs-wasm` module gets the status `-4` (`CS_ERR_CANCELED`). It cleans up and calls `cs_fail_last()` to end as canceled. If it answers instead, the activity completes.

## Retries

Cadence retries activities, by the retry policy that the workflow gives when it schedules them. Sous never retries one itself. Without a policy, the first failure goes to the workflow.

Each attempt runs the function again, with `ctx.trigger.source.attempt` one higher. A policy can list reasons that are not retried (`nonRetriableErrorReasons`). The reasons that Sous gives are `error`, `timeout`, `codec_encode_failed` and the [resolution reasons](#resolution).

### Repeated deliveries and restarts

- **Cadence delivers the same task twice.** Both deliveries share one activation, because its ID derives from the task token. The poller answers the task once. If the first delivery has finished, the invoker answers the second from its record and does not run the function.
- **The poller stops.** It waits up to `server.shutdown_grace_ms` for activities in progress.
- **The poller dies before it answers.** Cadence times the activity out, and retries or fails it as the workflow's options say. The function can therefore run more than once: make it safe to repeat.

## Concurrency

One poller process runs at most `limits.max_inflight_tasks` activities of a binding at once, however many `pollers.activity` it has. A long poll counts against the limit while it waits, and an activity counts until the poller has answered Cadence.

Every poller process polls every enabled binding. With N replicas, multiply the long polls and the activities of each binding by N.

## Configuration

The settings are in `cs_cadence_poller`. The [Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller) describes each.

| Setting | Meaning |
|---|---|
| `cadence.addr` | The gRPC API of the Cadence frontend, `host:port`. Port 7833 when you leave it out. `CS_CADENCE_ADDR` overrides it. The `cadence` role does not start without it. |
| `cadence.identity` | The name this process gives Cadence in its answers and heartbeats. Polls carry the binding's `worker_id`. |
| `cadence.tls` | TLS to the frontend. |
| `tenant_domains` | The Cadence domains of each tenant (see [Domains](#domains)). |
| `http.addr` | Where the poller serves `/healthz`, `/readyz` and `/metrics`. Default `:8084`. |
| `refresh_seconds` | How often the poller reads the bindings. |
| `heartbeat.max_per_second` | The most heartbeats of one task sent to Cadence each second. |
| `limits.max_inflight_tasks_default` | The limit of a binding that sets none. |

`/readyz` checks the storage and the queue. It does not call Cadence.

### How Sous reaches Cadence

Sous speaks the gRPC API of the Cadence frontend, `uber.cadence.api.v1`, with no proxy in between.

- **Who connects.** The poller polls and answers. The invokers record the heartbeats of the activities they run, so they need `cadence.addr` too.
- **Timeouts.** A long poll has a deadline of 70 seconds, and every other call has 10 seconds.
- **Headers.** Every call carries `rpc-service: cadence-frontend`, `rpc-caller: sous` and `rpc-encoding: proto`.
- **API version.** The `.proto` files are those of Cadence server v1.4.6, copied from [cadence-idl](https://github.com/cadence-workflow/cadence-idl) at commit `9d5deb7` into `internal/cadence/apiv1/idl`. `make proto` generates the Go code from them.

## Observability

Each run of an activity is an activation. Read it by its ID, `ctx.activation_id` in the function, with the [REST API](Developers-REST-API#18-activations) or `cs activation get`.

| Metric | Meaning |
|---|---|
| `cs_cadence_bindings_unowned` | Enabled bindings that the poller leaves out because their tenant does not own their domain. It should be `0`. |
| `cs_invocations_total{trigger="cadence",status}` | Runs that reached an outcome: `success`, `error` or `timeout`. |
| `cs_invocation_duration_seconds{trigger="cadence"}` | How long they took. |
| `cs_invoker_refused_total{reason}` | Invocations with a waiting caller that the invoker refused for lack of room, activities among them. |

The poller logs with `service="cs-cadence-poller"`. It logs nothing for an activity that completed. Its warnings:

| Warning | Meaning |
|---|---|
| `binding refresh failed: ...` | The bindings could not be read from storage. |
| `worker binding <tenant>/<namespace>/<name> is not polled: its tenant does not own the Cadence domain "<domain>" (cs_cadence_poller.tenant_domains)` | See [Domains](#domains). Logged when the poller first leaves the binding out, not at every refresh. |
| `cadence poll failed: ...` | A long poll failed. The poller polls again after 200 ms. |
| `activation <id> did not run: ...` | The invoker refused the invocation or could not be reached. |
| `cadence did not accept the result of activation <id>: ...` | The answer to Cadence failed (`CS_CADENCE_RESPOND_FAILED`), for example because the activity had timed out there. |
| `codec encode failed: ...` | The output codec could not encode the response. |

## Troubleshooting

| Symptom | Cause | Where to look |
|---|---|---|
| No activity runs | Cadence cannot be reached. The poller keeps trying | The log: `cadence poll failed` |
| Cadence times activities out before they start | The binding's tenant does not own its domain, so its tasks are not taken | The log: `is not polled`; the metric `cs_cadence_bindings_unowned` |
| Failed with `mapping_not_found` | The activity type is not in `activity_map` | The workflow history |
| Failed with `resolve_version_failed` or `version_not_found` | The alias or version does not resolve | The workflow history |
| Failed with `role_missing` | The version does not allow the poller | The version's `invoke_cadence_roles` |
| Failed with `error`, type `InvokeFailed` | The invoker is full or cannot be reached | The log: `did not run`; the metric `cs_invoker_refused_total` |
| Failed with `error`, any other type | The function threw | The activation record |
| Failed with `timeout` | The function passed its own timeout | `cs_invocations_total{status="timeout"}` |
| Canceled | The function stopped on a cancellation | The activation record, type `ActivityCanceled` |
| Timed out with `HEARTBEAT` | The function sent no heartbeat within the heartbeat timeout | The workflow history |
| Timed out, and the function finished | The activity had timed out at Cadence before the answer | The log: `did not accept the result` |
| Timed out, and the poller logged nothing | The poller stopped before it answered | Restarts of the process |

## Next steps

- [Cadence Workflows](Event-Sources-Cadence-Workflows): bind and operate a Sous workflow.
- [Programming Model: Workflows](Programming-Model-Workflows): schedule activities, and handle their failures.
- [Workflow Clients](Programming-Model-Workflow-Clients): start workflows, and talk to them, from any function.
- [Error Codes](Reference-Error-Codes): every `CS_CADENCE_*` code.
