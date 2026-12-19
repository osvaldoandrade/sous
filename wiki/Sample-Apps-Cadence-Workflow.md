# Sample App: Cadence Workflow

This sample builds a Cadence workflow that orchestrates two activities and
returns a combined result. The workflow schedules a `validate` activity,
waits for the result, schedules a `process` activity based on the validated
input, waits again, then returns a single response that combines both
outputs. The example demonstrates the workflow executor's deterministic
replay model and the publish-time guard that catches nondeterministic code
before it can corrupt history.

What runs today: the two activities run in SOUS, behind a WorkerBinding,
and the workflow bundle publishes and is checked by the determinism linter.
The workflow bundle does not run. The Cadence poller runs a workflow only
for a WorkerBinding whose `kind` is `workflow`, and no binding can have that
kind: neither `cs cadence worker create` nor the request body of the API has
a `kind` field, and the control plane stores every binding as an activity
binding. Until that changes, the workflow logic runs in a Cadence worker
written with a Cadence client library, as in
[Tutorial: Building a Workflow](Tutorial-Building-a-Workflow), and the
workflow handler below shows what the SOUS executor expects.

The workflow executor lives under `internal/cadence/workflow/executor.go`
and the publish-time determinism linter lives under
`internal/cadence/determinism/`. The executor gives the workflow handler
one platform API, `cs.cadence.scheduleActivity`, and a `console` whose
lines it keeps but does not publish. Nothing else of the `cs-js` capability
set is bound: there is no `cs.log`, `cs.kv`, `cs.codeq` or `cs.http` in a
workflow.

## Workflow handler

The workflow handler is an ESM module that schedules activities through
`cs.cadence.scheduleActivity(type, input)` and uses their return values.
The executor implements a "single-await" model: a call to `scheduleActivity`
whose activity is not yet in the history records a `ScheduleActivityTask`
decision and suspends the workflow until the next DecisionTask delivers the
activity's outcome. On replay, the executor walks the same call sequence and
returns the already-recorded outcomes from history; the workflow's own logic
is run again from the top, so it must produce the same call sequence for the
same inputs.

The handler is called with `(input, ctx)`. `input` is the workflow's start
input, decoded from JSON, and `ctx` is `{ workflow_id, run_id,
workflow_type }`. An activity's outcome is what the activity function
returned, which for a SOUS activity is `{ statusCode, headers, body }`; the
data is in `body`.

```javascript
// function.js — the workflow
export default function workflow(input, ctx) {
  console.log("start", ctx.workflow_id)

  // First step: validate the input. The executor records this call as
  // a ScheduleActivityTask decision and suspends. On the next
  // DecisionTask the activity's return value is supplied here.
  const validated = JSON.parse(cs.cadence.scheduleActivity("ValidateActivity", {
    order_id: input.order_id,
    payload:  input.payload,
  }).body)

  if (!validated.ok) {
    return { order_id: input.order_id, error: "validation_failed", reason: validated.reason }
  }

  // Second step: process the validated input. Same shape, different
  // activity type. The executor records a second decision and suspends
  // again.
  const processed = JSON.parse(cs.cadence.scheduleActivity("ProcessActivity", {
    order_id: input.order_id,
    fields:   validated.fields,
  }).body)

  return {
    order_id:     input.order_id,
    validated_at: validated.validated_at_history_ms,
    processed_at: processed.processed_at_history_ms,
    result:       processed.result,
  }
}
```

The value the handler returns becomes the workflow's result: the executor
encodes it as JSON in a `CompleteWorkflowExecution` decision. Unlike an
activity's result, it is not reduced to an HTTP response.

The two timestamps the workflow returns deserve a closer look. The handler
does not call `Date.now()`; both `validated_at_history_ms` and
`processed_at_history_ms` come from the activity's return value, which was
recorded in Cadence history at the time the activity actually ran. That
distinction is what makes the workflow deterministic: a replay running an
hour after the original run reads the same numbers from history, even
though wall-clock time has moved on. A handler that called `Date.now()`
directly would get a fresh value on every replay and silently corrupt
state — which is exactly what the determinism linter is built to catch
(see [Determinism Linter](Development-Tools-Determinism-Linter)).

## Activity handlers

The two activities are ordinary `cs-js` functions, identical in shape to
the activity in [Sample App: Cadence Activity](Sample-Apps-Cadence-Activity).
Each lives in its own bundle and is published independently. The `validate`
activity is allowed to call `Date.now()` because activities are not
replayed; only the activity's return value lands in history.

The Cadence poller hands an activity its input as `event.input`, an object
`{ raw_base64, codec, content_type }` that carries the bytes Cadence holds,
encoded in base64. The cs-js runtime has no `atob`, so each activity starts
with a small decoder:

```javascript
// cs-js has no atob: this turns base64 into a string.
function fromBase64(s) {
  const abc = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
  let bits = 0, n = 0, out = ""
  for (const ch of s) {
    const v = abc.indexOf(ch)
    if (v < 0) continue
    bits = ((bits << 6) | v) & 0xffff
    n += 6
    if (n >= 8) {
      n -= 8
      out += "%" + ((bits >> n) & 0xff).toString(16).padStart(2, "0")
    }
  }
  return decodeURIComponent(out)
}
```

```javascript
// validate/function.js (after fromBase64)
export default async function handle(event, ctx) {
  const input = JSON.parse(fromBase64(event.input.raw_base64))
  const order_id = input.order_id
  const fields = input.payload || {}

  if (!order_id || !fields.amount) {
    return {
      statusCode: 200,
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        ok: false,
        reason: "missing_required_fields",
      }),
      isBase64Encoded: false,
    }
  }

  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      ok: true,
      fields,
      validated_at_history_ms: Date.now(),
    }),
    isBase64Encoded: false,
  }
}
```

```javascript
// process/function.js (after fromBase64)
export default async function handle(event, ctx) {
  const { order_id, fields } = JSON.parse(fromBase64(event.input.raw_base64))

  // Real work would happen here; for the sample, the result is a
  // canonical receipt with a deterministic shape.
  const receipt = {
    order_id,
    amount: fields.amount,
    state:  "processed",
  }

  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      result:                   receipt,
      processed_at_history_ms:  Date.now(),
    }),
    isBase64Encoded: false,
  }
}
```

Both activities return their data in `body` because the cs-js runner keeps
only `statusCode`, `headers`, `body` and `isBase64Encoded` of a returned
object. `validate` reports invalid input with `ok: false` rather than an
error status: only a thrown error or a timeout fails an activity in
Cadence, and a `statusCode` of 400 or 500 still completes it.

## Manifests

The three bundles share most of the manifest. The workflow bundle declares
`cadence.kind: "workflow"`, which is the publish-time signal that the
determinism linter must run; the two activity bundles declare
`cadence.kind: "activity"` (or omit the field, which defaults to activity)
so they skip the linter.

```json
// workflow manifest
{
  "name": "order-workflow",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 60000, "memoryMb": 64, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1000 }
  },
  "cadence": { "kind": "workflow" }
}
```

```json
// validate manifest (process manifest is identical except for the name)
{
  "name": "validate",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 10000, "memoryMb": 64, "maxConcurrency": 4 },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 5000 }
  },
  "cadence": { "kind": "activity" }
}
```

The workflow's capability arrays are empty because the workflow handler
must not reach the network or any store; network IO is non-deterministic
by nature, so the workflow delegates every external call to an activity.
The entries must still be present, because every manifest is validated
against the same schema. They grant nothing to the workflow in any case:
the executor does not bind `cs.http` or the other capability APIs, so a
call to `cs.http.fetch` in a workflow throws a `TypeError`. The linter
refuses such a call before that: its `fetch` pattern matches
`cs.http.fetch(` as well as a bare `fetch(`.

## WorkerBindings

The activities need one binding that maps both activity types of their
task list to the functions. Both types must be in the same binding: a
poller that receives an activity type its binding does not map fails the
task with `mapping_not_found`, so two bindings on one task list would fail
each other's activities. `cs cadence worker create` maps a single type, so
this binding is posted to the API:

```json
{
  "name":      "order-activities",
  "domain":    "orders",
  "tasklist":  "orders-activities",
  "worker_id": "cs-orders-act-01",
  "pollers":   { "activity": 8 },
  "limits":    { "max_inflight_tasks": 256 },
  "activity_map": {
    "ValidateActivity": { "function": "validate", "alias": "prod" },
    "ProcessActivity":  { "function": "process",  "alias": "prod" }
  }
}
```

```bash
./bin/cs http invoke /v1/tenants/acme-dev/namespaces/default/cadence/workers -d @order-activities.json
```

A binding for the workflow itself cannot be created. The stored binding
record has a `kind` field, which the poller reads to start a DecisionTask
loop instead of an ActivityTask loop, but the API does not accept it and
the control plane never sets it. For a binding of that kind the poller
looks the `WorkflowType` up in the same `activity_map`; there is no
`workflow_map`, no `codec` field and no `pollers.decision`. The request
fields `input_codec` and `output_codec` are accepted but not stored, so
activity input and output are always JSON.

## Publish

The publish path looks the same for all three bundles. The workflow bundle
goes through the additional determinism check; if the handler reaches for
a banned API the publish endpoint returns `422` with
`CS_WORKFLOW_NON_DETERMINISTIC` and a populated `violations[]` array
naming the offending file, line, column, and pattern.

```bash
# Three independent publishes.
./bin/cs fn create order-workflow
./bin/cs fn draft upload order-workflow --path ./workflow
./bin/cs fn publish order-workflow --draft <id> --timeout-ms 60000 --memory-mb 64 \
  --invoke-cadence-roles role:cadence
./bin/cs fn alias set order-workflow prod --version 1

./bin/cs fn create validate
./bin/cs fn draft upload validate --path ./validate
./bin/cs fn publish validate --draft <id> --timeout-ms 10000 --memory-mb 64 \
  --invoke-cadence-roles role:cadence
./bin/cs fn alias set validate prod --version 1

./bin/cs fn create process
./bin/cs fn draft upload process --path ./process
./bin/cs fn publish process --draft <id> --timeout-ms 10000 --memory-mb 64 \
  --invoke-cadence-roles role:cadence
./bin/cs fn alias set process prod --version 1
```

The poller invokes activities as `sp:cs-cadence-poller`, with the roles
`role:cadence` and `sp:cs-cadence-poller`, which is why each version names
`role:cadence` in its cadence roles.

## Determinism in action

The linter runs at publish time against the workflow bundle only. The two
patterns that matter for this sample are `Date.now` and inline randomness.
If the workflow handler is rewritten to read wall-clock time directly:

```javascript
// BAD — workflow handler that reads wall-clock time.
export default function workflow(input, ctx) {
  const start = Date.now()  // determinism violation
  const validated = cs.cadence.scheduleActivity("ValidateActivity", input)
  return { statusCode: 200, body: String(Date.now() - start) }
}
```

the publish call returns `422` with (the per-violation `message` fields
are shortened here):

```json
{
  "error": {
    "code": "CS_WORKFLOW_NON_DETERMINISTIC",
    "message": "workflow function contains 2 nondeterministic call(s); see violations[]",
    "request_id": "req_...",
    "violations": [
      { "file": "function.js", "line": 2, "column": 17, "pattern": "Date.now", "message": "Date.now() reads the wall clock; ..." },
      { "file": "function.js", "line": 4, "column": 42, "pattern": "Date.now", "message": "Date.now() reads the wall clock; ..." }
    ]
  }
}
```

and no version is created. The same guard catches `Math.random`,
`setTimeout`, `setInterval`, `setImmediate`, `new Date()` with no
arguments, `fetch(`, `performance.now` and `crypto.getRandomValues`. See
[Determinism Linter](Development-Tools-Determinism-Linter) for the full
pattern list and how to add new ones.

## End-to-end flow

With the workflow running in a Cadence worker of the reader's own, one
execution goes as follows. A workflow client starts `OrderWorkflow` on the
worker's task list; the worker's workflow code schedules
`ValidateActivity` on `orders-activities`; the SOUS poller, which
long-polls that task list for the `order-activities` binding, picks the
task up and hands the invocation straight to an invoker, with no queue in
between; the invoker runs `validate`; the poller reports the result to
Cadence, which records an `ActivityTaskCompleted` event and hands the
worker a new DecisionTask; and the cycle repeats for `process`. The third
DecisionTask runs the workflow to completion.

```mermaid
sequenceDiagram
  participant W as Workflow Client
  participant C as Cadence
  participant WW as Workflow worker
  participant P as Cadence poller
  participant I as Invoker

  W->>C: StartWorkflowExecution(OrderWorkflow)
  C-->>WW: DecisionTask #1
  WW->>C: ScheduleActivityTask ValidateActivity
  C-->>P: ActivityTask(ValidateActivity)
  P->>I: Invoke(InvocationRequest)
  I-->>P: InvocationResult(validated)
  P->>C: respond activity completed
  C-->>WW: DecisionTask #2
  WW->>C: ScheduleActivityTask ProcessActivity
  C-->>P: ActivityTask(ProcessActivity)
  P->>I: Invoke(InvocationRequest)
  I-->>P: InvocationResult(processed)
  P->>C: respond activity completed
  C-->>WW: DecisionTask #3
  WW->>C: CompleteWorkflowExecution
```

For a binding of kind `workflow`, the poller code takes the place of the
workflow worker: it runs the workflow handler above inside the Cadence
poller (the `cadence` role of `cs-server`), replaying it against the
history of each DecisionTask, and only the activities go to an invoker.
No such binding can be created today.

A workflow handler can schedule any number of activities, one at a time,
branch on their results, and run for hours or days; the only constraint is
determinism across replays. For the activity-only case (a single
side-effecting step that does not coordinate further work), use the
simpler shape in [Sample App: Cadence Activity](Sample-Apps-Cadence-Activity).
For the workflow runtime contract and the full banned-API list, see
[Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows) and
[Determinism Linter](Development-Tools-Determinism-Linter).
