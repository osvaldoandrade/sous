# Tutorial: Building a Workflow

This tutorial walks a reader through a Cadence workflow that orchestrates two activities, with the activities running as SOUS functions. The reader is assumed to have completed [Tutorial: From Local Dev to Publish](Tutorial-Local-Dev-to-Publish), so the local stack is up, `./bin/cs` and `./bin/cs-server` are built, and the CLI is logged in to the tenant `acme-dev`. Every command below runs from the repository root.

Before any code, the reader should know what SOUS does and does not do with Cadence today:

- **SOUS runs Cadence activities.** The Cadence poller long-polls a task list for activity tasks, runs the function each activity type is bound to, and reports the outcome back. This half of the tutorial works end to end.
- **SOUS does not run Cadence workflows yet.** A function can be published as a workflow (`"cadence": { "kind": "workflow" }` in its manifest), and the control plane checks it with the determinism linter at publish time. The poller also contains a workflow executor that replays such a function against its history. But the poller only starts that executor for a WorkerBinding whose `kind` is `workflow`, and no binding can have that kind: `cs cadence worker create` has no flag for it, the request body of the API has no `kind` field, and the control plane stores every binding as an activity binding. The workflow in this tutorial therefore runs in a Cadence worker the reader writes with a Cadence client library, outside SOUS.
- **The poller needs a service that speaks its protocol.** It does not use a Cadence client library. It sends JSON over HTTP to the address in `cs_cadence_poller.cadence.addr` (`localhost:7933` unless the reader changed it): `POST /v1/poll-activity-task`, `/v1/respond-activity-completed`, `/v1/respond-activity-failed` and `/v1/record-activity-heartbeat` (see [`internal/cadence/client.go`](https://github.com/osvaldoandrade/sous/blob/main/internal/cadence/client.go)). SOUS does not ship a service that serves these paths. The reader needs one in front of the Cadence cluster, or a stub fixture for development.

The server from the first tutorial runs the control plane, the HTTP gateway and the invoker. The Cadence poller is a fourth role, `cadence`, which is only started when it is named. Stop the server and start it again with all four roles:

```bash
./bin/cs-server --config .stack/run/sous.yaml --roles control,gateway,invoker,cadence
```

The poller reads the bindings from the store every `cs_cadence_poller.refresh_seconds` (10 by default) and serves its own `/healthz`, `/readyz` and `/metrics` on `:8084`.

The goal is to internalise three things: what an activity function receives and what of its return value reaches Cadence, how one WorkerBinding maps several activity types to functions, and how the determinism linter checks a workflow function at publish time.

The page extends the surface introduced by [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows) and [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities). The [Determinism Linter](Development-Tools-Determinism-Linter) reference covers the publish-time check this tutorial demonstrates, and [Programming Model: Workflows](Programming-Model-Workflows) describes the workflow executor.

## What the reader will build

A two-activity workflow named `provision`. Activity one (`reserve_capacity`) is a stub that pretends to reserve capacity for a tenant and returns a reservation ID. Activity two (`bind_resources`) is a stub that pretends to bind compute and returns a binding handle. The workflow calls activity one, takes its result, threads it into activity two, and returns the binding.

The two activities are SOUS functions, each with its own bundle, manifest, and publish lifecycle. The workflow runs in the reader's own Cadence worker. The reader also publishes the same workflow logic as a SOUS function, `provision_workflow`, to see what the determinism linter checks.

## How SOUS takes part in a Cadence workflow

An activity task that reaches the poller becomes one invocation of an activity function in the invoker, producing one activation, with the manifest's capabilities enforced as for any other trigger. The poller hands the invocation straight to the invoker and waits for it; no queue sits in between, because Cadence waits for the answer. When the function returns, the poller reports the result to Cadence; when it throws or times out, the poller reports a failed activity.

An activity function runs once per attempt, can perform IO, and is free to use the platform's full capability surface. The workflow is a different kind of code: Cadence replays it from the start against the workflow's history every time it needs a decision, so it must take the same path on every replay. In this tutorial that code lives in the reader's Cadence worker, and the Cadence client library is what replays it.

## 1. Scaffold the two activities

Both activities are independent functions, each in its own directory:

```bash
./bin/cs fn init reserve_capacity --template cadence-activity
./bin/cs fn init bind_resources --template cadence-activity
```

`cs fn init <dir>` creates the directory and writes `function.js`, `manifest.json` and `README.md` into it. The `cadence-activity` template differs from the `http-handler` template in its `manifest.json`: a longer timeout (30 seconds vs. 3) and a larger memory budget (128 MB vs. 64), because activities typically do more work than synchronous handlers. Its `function.js` calls `cs.cadence.heartbeat` only when `ctx.trigger.type` is `"cadence"`, because the call throws under any other trigger. The call does nothing else today: it sends no heartbeat to Cadence, so the tutorial's handlers leave it out.

Two facts about the activity contract shape the handlers:

- **The input arrives encoded.** The poller does not decode the bytes Cadence holds for the activity. It puts them in `event.input` as `{ raw_base64, codec, content_type }`, with `codec` `"json"` and `content_type` `"application/json"`. The cs-js runtime has no `atob`, so the handler decodes base64 itself.
- **Only an HTTP-shaped result reaches Cadence.** The cs-js runner reduces the value a handler returns to the fields `statusCode`, `headers`, `body` and `isBase64Encoded`; any other field is dropped. A returned `{ reservationId }` would reach Cadence as `{"statusCode":200}`. The handler therefore puts its data in `body` as a JSON string.

The reader replaces `reserve_capacity/function.js` with:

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

export default async function handle(event, ctx) {
  const input = event.input && event.input.raw_base64
    ? JSON.parse(fromBase64(event.input.raw_base64))
    : {}
  cs.log.info({ name: "reserve_capacity", input })
  const tenant = input.tenant || "unknown"
  const reservationId = `res-${tenant}-${ctx.activation_id.slice(0, 8)}`
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ reservationId, tenant }),
  }
}
```

And `bind_resources/function.js` with the same `fromBase64` helper followed by:

```javascript
export default async function handle(event, ctx) {
  const input = event.input && event.input.raw_base64
    ? JSON.parse(fromBase64(event.input.raw_base64))
    : {}
  cs.log.info({ name: "bind_resources", input })
  if (!input.reservationId) {
    throw new Error("missing_reservation")
  }
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ bindingId: `bind-${input.reservationId}` }),
  }
}
```

`bind_resources` throws when it has no reservation, rather than returning an error status, because only a thrown error or a timeout makes the activity fail in Cadence; step 8 comes back to this. The activation ID in the reservation ID is a debugging affordance: the poller derives it from the activity task, so a redelivery of the same task carries the same ID, and the reader can find the activation of an attempt from its result (step 7).

The reader tests each activity locally with an event shaped like the one the poller builds. The input is the JSON the workflow will send, encoded in base64:

```bash
cat > reserve_capacity/event.json <<EOF
{"input": {"raw_base64": "$(printf '{"tenant":"tenant-42"}' | base64)", "codec": "json", "content_type": "application/json"}}
EOF
cat > bind_resources/event.json <<EOF
{"input": {"raw_base64": "$(printf '{"reservationId":"res-tenant-42-0f3a9c1e"}' | base64)", "codec": "json", "content_type": "application/json"}}
EOF
./bin/cs fn test --path reserve_capacity --event reserve_capacity/event.json
./bin/cs fn test --path bind_resources --event bind_resources/event.json
```

Each run prints the outcome, with the result's `body` holding the JSON the handler built, and exits `0`. `./bin/cs fn test --path bind_resources` without an event exits `3` and reports the `missing_reservation` exception.

## 2. Publish the activities

Each activity is created and published independently, with the role the Cadence poller invokes as:

```bash
./bin/cs fn create reserve_capacity
./bin/cs fn draft upload reserve_capacity --path reserve_capacity
./bin/cs fn publish reserve_capacity --draft drf_... --alias prod \
  --timeout-ms 30000 --memory-mb 128 \
  --invoke-cadence-roles role:cadence
```

The same pattern for `bind_resources`. The poller invokes as the service principal `sp:cs-cadence-poller`, with the roles `role:cadence` and `sp:cs-cadence-poller`, and refuses an activity whose version does not name one of them in its cadence roles: it fails the activity with the reason `role_missing`. An activity that should also be reachable through the gateway for manual testing would additionally name a role of the caller under `--invoke-http-roles`, but a strict production activity is locked to the Cadence path.

After both publishes the platform has two activities, each with its `prod` alias pointing at version 1.

## 3. Register one WorkerBinding for both activities

A WorkerBinding tells the poller which domain and task list to long-poll and which SOUS function each activity type runs. Both activities share the task list `provision-activities`, so they must share one binding: a poller that receives an activity type its binding does not map fails that task with the reason `mapping_not_found`, so two bindings on one task list would fail each other's activities.

`cs cadence worker create` maps a single activity type: its `--activity` flag is one string, and a second `--activity` replaces the first. A binding with two activity types is created through the API. The reader writes `binding.json`:

```json
{
  "name": "provision-activities",
  "domain": "provision",
  "tasklist": "provision-activities",
  "worker_id": "cs-provision-01",
  "activity_map": {
    "reserve_capacity": { "function": "reserve_capacity", "alias": "prod" },
    "bind_resources":   { "function": "bind_resources",   "alias": "prod" }
  },
  "pollers": { "activity": 8 },
  "limits": { "max_inflight_tasks": 256 }
}
```

and posts it with the session's token:

```bash
./bin/cs http invoke /v1/tenants/acme-dev/namespaces/default/cadence/workers -d @binding.json
```

The answer is `status=201` and the stored binding. The keys of `activity_map` are Cadence `ActivityType` strings; the values are SOUS function references. Within the next refresh the poller starts eight long-poll loops on `(provision, provision-activities)` and routes each task to `reserve_capacity@prod` or `bind_resources@prod` by its activity type. The alias is resolved again for every task, so moving `prod` to a new version takes effect at the next task. See [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities) for the full binding shape.

For a single activity type the CLI form is enough:

```bash
./bin/cs cadence worker create provision-activities \
  --domain provision \
  --tasklist provision-activities \
  --worker-id cs-provision-01 \
  --activity reserve_capacity=reserve_capacity@prod
```

Three limits of the binding API are worth knowing. There is no command or route that lists or reads bindings; the control plane serves only `POST` and `DELETE` on `/v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers`. The fields `input_codec` and `output_codec` are accepted in the request but not stored, so input and output are always JSON. And a binding posted again under the same name replaces the stored record, but a poller that already runs the binding keeps the old one until it restarts; to change a binding, delete it with `DELETE .../cadence/workers/provision-activities`, wait for a refresh, and post it again.

## 4. Write the workflow as a SOUS function and let the linter check it

The reader writes the workflow logic as a SOUS function too, to see what SOUS checks for a workflow. There is no platform-shipped template for this, so the reader creates the directory and files manually:

```bash
mkdir provision_workflow
```

`provision_workflow/function.js`:

```javascript
export default function workflow(input, ctx) {
  const reserved = cs.cadence.scheduleActivity("reserve_capacity", {
    tenant: input.tenant,
  })
  const reservation = JSON.parse(reserved.body)

  const bound = cs.cadence.scheduleActivity("bind_resources", {
    reservationId: reservation.reservationId,
  })

  return {
    tenant: input.tenant,
    reservationId: reservation.reservationId,
    bindingId: JSON.parse(bound.body).bindingId,
  }
}
```

`provision_workflow/manifest.json`:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 30000, "memoryMb": 128, "maxConcurrency": 1 },
  "cadence": { "kind": "workflow" },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1000 }
  }
}
```

In the workflow executor `cs.cadence.scheduleActivity(type, input)` returns the activity's result, which for a SOUS activity is the reduced `{ statusCode, headers, body }`; that is why the code parses `body`. The `capabilities` block grants nothing, but its three entries must be present: every manifest is validated against the same schema, which requires them. The workflow executor binds none of them anyway; its `cs` object has only `cadence.scheduleActivity`.

The `cadence.kind` field changes one thing at publish time: the control plane runs the determinism linter against `function.js` and every `deps/*.js` file, and refuses the publish if a banned API appears. The reader sees it by putting a wall-clock read into the workflow, for example `const startedAt = Date.now()` as the first line of the function body, and publishing:

```bash
./bin/cs fn create provision_workflow
./bin/cs fn draft upload provision_workflow --path provision_workflow
./bin/cs fn publish provision_workflow --draft drf_... --alias prod \
  --invoke-cadence-roles role:cadence
```

The publish fails with `422 CS_WORKFLOW_NON_DETERMINISTIC`, and the CLI exits `2` and prints the error body, whose `violations` array names the file, line, column, pattern, and a remediation message for each banned call. The reader removes the call, uploads a new draft, and publishes again. See [Determinism Linter](Development-Tools-Determinism-Linter) for the full ban list.

`cs fn test` cannot run this function: it runs functions as activities, and in an activity `cs.cadence.scheduleActivity` throws `CS_RUNTIME_CAPABILITY_DENIED`.

## 5. What SOUS does not do with the workflow yet

The published `provision_workflow` version is never run. The poller runs the workflow executor only for a binding whose `kind` is `workflow`, and the control plane never stores one: `kind` is not a field of the binding request, and the handler that creates bindings does not set it. For the same reason a workflow binding cannot name a `WorkflowType`.

When that changes, the executor in [`internal/cadence/workflow`](https://github.com/osvaldoandrade/sous/blob/main/internal/cadence/workflow) is what will run the function: on every decision task it replays the function from the start against the history and emits one `ScheduleActivityTask` decision at a time, or a `CompleteWorkflowExecution` decision when the function returns. [Programming Model: Workflows](Programming-Model-Workflows) describes it. Until then, the workflow runs in a Cadence worker.

## 6. Run the workflow in a Cadence worker

The reader writes the workflow with a Cadence client library and runs it in a worker of their own, registered for the domain `provision` and a task list of its own, for example `provision-workflow`. SOUS does not ship a Cadence client surface of its own. A sketch of the workflow with the Go client (`go.uber.org/cadence/workflow`), with the worker and its transport left out:

```go
// sousResult is what a SOUS activity returns.
type sousResult struct {
    StatusCode int    `json:"statusCode"`
    Body       string `json:"body"`
}

func ProvisionWorkflow(ctx workflow.Context, tenant string) (string, error) {
    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        TaskList:               "provision-activities",
        ScheduleToStartTimeout: time.Minute,
        StartToCloseTimeout:    time.Minute,
    })

    var reserved sousResult
    err := workflow.ExecuteActivity(ctx, "reserve_capacity", map[string]string{"tenant": tenant}).Get(ctx, &reserved)
    if err != nil {
        return "", err
    }
    var reservation struct {
        ReservationID string `json:"reservationId"`
    }
    if err := json.Unmarshal([]byte(reserved.Body), &reservation); err != nil {
        return "", err
    }

    var bound sousResult
    err = workflow.ExecuteActivity(ctx, "bind_resources", map[string]string{"reservationId": reservation.ReservationID}).Get(ctx, &bound)
    if err != nil {
        return "", err
    }
    return bound.Body, nil
}
```

Three things matter for the SOUS side. `TaskList` in the activity options is the task list of the binding from step 3. The activity names are the keys of its `activity_map`. And the result of each activity is the JSON of `{ statusCode, headers, body }`, so the workflow reads its data from `Body`. The Go client encodes the activity's argument as JSON, which is what the handlers decode from `raw_base64`.

The reader starts the workflow with the client's `StartWorkflow`, on the worker's own task list. Cadence writes `WorkflowExecutionStarted` into history and the reader's worker takes over; SOUS sees only the two activity tasks.

## 7. What happens on each activity task

The poller's loop for the binding sends `POST /v1/poll-activity-task` with the domain, the task list and the worker ID. When a task comes back, the poller:

1. looks the activity type up in `activity_map`, and fails the task with `mapping_not_found` when it is not there;
2. resolves the alias to a version, and checks that the version's cadence roles include a role of the poller;
3. derives the activation ID, a UUID v5 of the tenant and a hash of the task token, so a redelivery of the same task gets the same ID;
4. builds the event, `{ type: "cadence.activity", cadence: { domain, tasklist, workflowId, runId, activityId, activityType, attempt }, input: { raw_base64, codec, content_type } }`, with `trigger.type` `"cadence"`;
5. hands the invocation to the invoker and waits;
6. on success, sends the JSON of `{ statusCode, headers, body, isBase64Encoded }` to `/v1/respond-activity-completed`; on an error or a timeout, sends the reason `error` or `timeout`, with the JSON of the error as details, to `/v1/respond-activity-failed`.

The poller remembers each task's outcome for 24 hours, in its own memory, and answers a redelivery of the same task token with that outcome instead of running the function again. A restarted poller has forgotten them.

## 8. Read the activity trace

The reader inspects the workflow's progress through two channels. The first is Cadence history itself, available from the cluster's UI or its client library; that is the ground truth for "what happened in this workflow execution." The second is the SOUS activation of each activity attempt, with `trigger.type == "cadence"`. Cross-referencing the two gives the full picture: history says which activities ran, in what order, with what attempts; activations say what the activity actually did, what it logged, and how long it took.

The control plane reads an activation by its ID; it has no endpoint that lists the activations of a function or of a workflow execution. The ID is the value the activity sees as `ctx.activation_id`, the one whose first eight characters the `reserve_capacity` handler puts into the reservation ID. With the whole ID in `ACTIVATION_ID`:

```bash
curl -H "Authorization: Bearer $(./bin/cs auth token)" \
  "http://localhost:8080/v1/tenants/acme-dev/activations/$ACTIVATION_ID"
```

`cs auth token` prints a valid access token of the CLI's session, and `acme-dev` is the tenant of the local stack from the first tutorial. The answer is the record of that one attempt of the `reserve_capacity` activity. It carries the workflow ID, run ID, and activity ID under `trigger.source`, as `workflowId`, `runId` and `activityId`, which is how the operator joins back to the workflow execution in Cadence's UI. Its logs are at `/v1/tenants/acme-dev/activations/$ACTIVATION_ID/logs`, or `./bin/cs fn logs --activation $ACTIVATION_ID`.

```mermaid
sequenceDiagram
  participant WW as reader's workflow worker
  participant K as Cadence
  participant AP as Cadence poller
  participant IP as invoker

  K-->>WW: DecisionTask 1 (history: started)
  WW-->>K: ScheduleActivityTask reserve_capacity
  AP->>K: poll provision-activities
  K-->>AP: ActivityTask reserve_capacity
  AP->>IP: InvocationRequest
  IP-->>AP: InvocationResult {statusCode, body}
  AP-->>K: respond activity completed
  K-->>WW: DecisionTask 2 (history: + reserve_capacity done)
  WW-->>K: ScheduleActivityTask bind_resources
  K-->>AP: ActivityTask bind_resources
  AP->>IP: InvocationRequest
  IP-->>AP: InvocationResult {statusCode, body}
  AP-->>K: respond activity completed
  K-->>WW: DecisionTask 3 (history: + bind_resources done)
  WW-->>K: CompleteWorkflowExecution
```

## 9. Handle failures

An activity fails in Cadence only when the function throws, runs past its timeout, or could not be run at all (the invoker refused it or could not be reached). A function that returns a `statusCode` of 400 or 500 has still succeeded: the poller completes the activity with that result, and it is up to the workflow to look at `statusCode`.

The reader who wants to see the failure path changes the Go workflow to send `bind_resources` an empty map instead of the reservation, and starts a fresh workflow execution. The handler throws `missing_reservation`, the poller fails the activity with the reason `error` and the error as details, and Cadence writes `ActivityTaskFailed` to history. In the Go workflow above, the `Get` of that activity returns an error, and the workflow decides what to do: schedule the activity again, fall back to another activity, or return the error to fail the workflow.

Whether a failed activity is attempted again is decided by Cadence, by the retry policy the workflow gave the activity in its options. SOUS never repeats an activity by itself: a Cadence activity has a caller that waits, so the invoker runs the function once and the poller reports that one outcome. A WorkerBinding carries no retry policy.

## 10. What the reader has internalised

Three things compose the Cadence surface of SOUS today. The activity function is a normal SOUS function with a cadence role among its invoke roles, that decodes `event.input.raw_base64` and returns its data in `body`. The WorkerBinding maps the activity types of one task list to functions, and is created with `cs cadence worker create` for one type or through the API for several. The determinism linter checks any function whose manifest says `"cadence": { "kind": "workflow" }` at publish time.

The workflow itself runs in a Cadence worker outside SOUS until a binding can have the kind `workflow`. The executor that will run it in SOUS replays the function against its history on every decision task, with `cs.cadence.scheduleActivity` as its only platform API; the replay model is the same one the reader's Cadence client library applies to the Go workflow above.

## Next steps

- [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows) is the reference companion for the workflow surface.
- [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities) covers the activity tier in depth.
- [Determinism Linter](Development-Tools-Determinism-Linter) lists the banned APIs and the override mechanism.
- [Programming Model: Workflows](Programming-Model-Workflows) describes the replay model and the workflow executor.
