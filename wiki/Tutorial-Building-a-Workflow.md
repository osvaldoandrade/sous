# Tutorial: Building a Workflow

This tutorial builds a Cadence workflow that runs two activities, all of it inside Sous: the workflow is a Sous function, the activities are Sous functions, and the Cadence poller of `cs-server` runs both against a local Cadence server. The reader is assumed to have completed [Tutorial: From Local Dev to Publish](Tutorial-Local-Dev-to-Publish): the process stack is up (`make stack-up`), `./bin/cs` and `./bin/cs-server` are built, `.stack/run/sous.yaml` exists, and the CLI is logged in to the tenant `acme-dev`. Every command runs from the repository root.

What the reader builds: a workflow `provision` that reserves capacity for a tenant (activity `reserve_capacity`), binds resources to the reservation (activity `bind_resources`), and returns both IDs. Along the way the reader sees the determinism linter refuse a workflow, what the history of a run holds, and the difference between a workflow that fails its run and one that fails its decision task.

[Programming Model: Workflows](Programming-Model-Workflows) describes the workflow API; [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows) and [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities) describe what the poller does.

## 1. Start Cadence

```bash
make cadence-up
```

The target runs `deploy/compose/cadence.yaml`: the Cadence server image `ubercadence/server:v1.4.6-auto-setup` on Postgres 17.4. It sets up the schema of the database, registers the domain `sous-test`, and returns once the domain is there. Only the gRPC API of the Cadence frontend is open, on `127.0.0.1:7833`. It needs Docker, and stays apart from the process stack, which runs without Cadence.

## 2. Start the server with the Cadence role

The Cadence poller is the role `cadence` of `cs-server`, which runs only when `--roles` names it. Stop the server of the first tutorial and start it again with four roles, pointed at the local Cadence:

```bash
CS_CADENCE_ADDR=127.0.0.1:7833 ./bin/cs-server --config .stack/run/sous.yaml \
  --roles control,gateway,invoker,cadence
```

The server prints `cs-server <version>: roles control,gateway,invoker,cadence` on standard error. `CS_CADENCE_ADDR` overrides `cs_cadence_poller.cadence.addr`, the address of the frontend's gRPC API; the poller refuses to start without one, and the invoker needs it to record heartbeats. The poller serves its probes at `cs_cadence_poller.http.addr`, port 8084 in this configuration:

```bash
curl -fsS http://127.0.0.1:8084/readyz
```

The answer is `ready`. The poller reads the worker bindings every `cs_cadence_poller.refresh_seconds` (10 in the configuration); there are none yet.

## 3. Write the activities

An activity is an ordinary function. Scaffold the two:

```bash
./bin/cs fn init reserve_capacity --template cadence-activity
./bin/cs fn init bind_resources --template cadence-activity
```

The `cadence-activity` template writes `function.js`, `manifest.json` and `README.md`, with a 30-second timeout. Two facts shape the handlers:

- **The input arrives in base64.** The poller puts the bytes of the activity's input in `event.input.raw_base64`. A Sous workflow sends its input as JSON, so the handler decodes the base64 with `Uint8Array.fromBase64` and `TextDecoder`, which cs-js has as other JavaScript runtimes do, and parses JSON.
- **The result is a response.** cs-js keeps only `statusCode`, `headers`, `body` and `isBase64Encoded` of a returned object, and that response, as JSON, is the activity's result. The handler puts its data in `body`.

Replace `reserve_capacity/function.js` with:

```javascript
// The text of base64, as UTF-8.
function fromBase64(s) {
  return new TextDecoder().decode(Uint8Array.fromBase64(s))
}

export default async function handle(event, ctx) {
  const input = JSON.parse(fromBase64(event.input.raw_base64))
  cs.log.info({ name: "reserve_capacity", input })
  if (!input.tenant) {
    throw new Error("missing_tenant")
  }
  const reservationId = `res-${input.tenant}-${ctx.activation_id.slice(0, 8)}`
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ reservationId }),
  }
}
```

And `bind_resources/function.js` with the same `fromBase64` followed by:

```javascript
export default async function handle(event, ctx) {
  const input = JSON.parse(fromBase64(event.input.raw_base64))
  cs.log.info({ name: "bind_resources", input })
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ bindingId: `bind-${input.reservationId}` }),
  }
}
```

`reserve_capacity` throws when it has no tenant, rather than returning an error status: only a thrown error, a timeout or an invocation that could not run fails an activity in Cadence. Step 9 comes back to this. The activation ID in the reservation ID makes the activation of the attempt easy to find (step 8).

Test each one locally, with an event shaped like the one the poller builds:

```bash
cat > reserve_capacity/event.json <<EOF
{"input": {"raw_base64": "$(printf '{"tenant":"tenant-42"}' | base64)", "codec": "json", "content_type": "application/json"}}
EOF
cat > bind_resources/event.json <<EOF
{"input": {"raw_base64": "$(printf '{"reservationId":"res-tenant-42-0f3a9c1e"}' | base64)", "codec": "json", "content_type": "application/json"}}
EOF
./bin/cs fn test reserve_capacity --event reserve_capacity/event.json
./bin/cs fn test bind_resources --event bind_resources/event.json
```

Each run prints the result, with the handler's JSON in `body`, and exits `0`.

## 4. Publish the activities

```bash
./bin/cs fn create reserve_capacity
./bin/cs publish reserve_capacity reserve_capacity --alias prod \
  --invoke-cadence-roles role:cadence
```

The same for `bind_resources`. The poller runs functions as `sp:cs-cadence-poller`, with the role `role:cadence`, and fails the activity of a version that does not name it with the reason `role_missing`.

## 5. Write the workflow

There is no template for a workflow. Create the directory `provision_workflow` with two files.

`provision_workflow/function.js`:

```javascript
export default async function provision(input, ctx) {
  const reserved = await activity("reserve_capacity", { tenant: input.tenant })
  const bound = await activity("bind_resources", { reservationId: reserved.reservationId })
  return {
    tenant: input.tenant,
    reservationId: reserved.reservationId,
    bindingId: bound.bindingId,
  }
}

// activity runs an activity and returns the data its function put in body.
async function activity(activityType, input) {
  const response = await cs.workflow.scheduleActivity(activityType, input, {
    startToCloseTimeoutSeconds: 30,
  })
  return JSON.parse(response.body)
}
```

`provision_workflow/manifest.json`:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 5000, "memoryMb": 64, "maxConcurrency": 1 },
  "cadence": { "kind": "workflow" },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1000 }
  }
}
```

`cs.workflow.scheduleActivity` returns a promise of the activity's result, which for a Sous activity is the function's response; that is why `activity` parses `body`. The workflow is replayed from the start on every decision task, so it must make the same calls in the same order each time. The capabilities grant nothing, and must be present because every manifest is validated against the same schema.

`"cadence": { "kind": "workflow" }` makes the control plane run the determinism linter at publish. See it work: put `const startedAt = Date.now()` as the first line of `provision`, and publish:

```bash
./bin/cs fn create provision_workflow
./bin/cs publish provision_workflow provision_workflow --alias prod \
  --invoke-cadence-roles role:cadence
```

The publish fails with `422 CS_WORKFLOW_NON_DETERMINISTIC`, and the CLI exits `1` and prints the violations, one `field` line each, which name the file, line, column and pattern, with a remedy: `cs.workflow.now()` reads the time in a way every replay agrees on. Remove the line (or use `cs.workflow.now()`), upload a new draft and publish again. The workflow's version names `role:cadence` too: the poller resolves workflows as it resolves activities.

`cs fn test` cannot run a workflow: it runs a function the way the invoker does, where `cs.workflow` does not exist.

## 6. Bind the task list

One task list, `provision`, carries both the decision tasks of the workflow and the activity tasks of its activities, since `scheduleActivity` without a `taskList` option schedules on the workflow's own. It takes two bindings. Both name the domain `sous-test`, which `.stack/run/sous.yaml` gives the tenant `acme-dev` in `cs_cadence_poller.tenant_domains`: a tenant binds only the domains it is given, and a binding of another is refused with `403 CS_AUTHZ_DENIED` (see [Domains](Event-Sources-Cadence-Activities#domains)). A configuration written before the stack gave tenants their domains needs `make stack-config` again.

The workflow binding takes the decision tasks and maps the workflow type `provision` to the workflow:

```json
{
  "name": "provision-workflows",
  "kind": "workflow",
  "domain": "sous-test",
  "tasklist": "provision",
  "worker_id": "sous-provision-workflows",
  "activity_map": {
    "provision": { "function": "provision_workflow", "alias": "prod" }
  }
}
```

The activity binding takes the activity tasks and maps each activity type to its function:

```json
{
  "name": "provision-activities",
  "domain": "sous-test",
  "tasklist": "provision",
  "worker_id": "sous-provision-activities",
  "activity_map": {
    "reserve_capacity": { "function": "reserve_capacity", "alias": "prod" },
    "bind_resources":   { "function": "bind_resources",   "alias": "prod" }
  },
  "pollers": { "activity": 2 }
}
```

`cs worker create` sends each of them:

```bash
./bin/cs worker create provision-workflows --kind workflow \
  --domain sous-test --tasklist provision --worker-id sous-provision-workflows \
  --activity provision=provision_workflow@prod
./bin/cs worker create provision-activities \
  --domain sous-test --tasklist provision --worker-id sous-provision-activities \
  --activity reserve_capacity=reserve_capacity@prod --activity bind_resources=bind_resources@prod --pollers 2
./bin/cs worker list
```

Each create prints the stored binding; the list shows both. Within `refresh_seconds` the poller opens one long poll for decision tasks and two for activity tasks. Two activity bindings on one task list would take each other's tasks, which is why one binding maps both types. `cs worker update` changes a binding (with `--disabled` to pause it) and `cs worker delete` removes it; see [REST API](Developers-REST-API#110-cadence-worker-bindings) for the requests.

## 7. Run the workflow

Any Cadence client can start the workflow. With the Cadence CLI (an example; the flags differ between CLI versions, so check them with `cadence workflow start --help`):

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow start --tasklist provision --workflow_type provision \
  --workflow_id provision-1 --execution_timeout 300 \
  --input '{"tenant":"tenant-42"}'
```

The CLI is also in the Cadence image. Without a local install, `docker compose -f deploy/compose/cadence.yaml run --rm cadence-domain '<command>'` runs a command with it, next to the server, where the address is `cadence:7833` instead of `127.0.0.1:7833`.

A few seconds later the run is over:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow show --workflow_id provision-1
```

The history ends with `WorkflowExecutionCompleted`, whose result is what the workflow returned:

```json
{"bindingId":"bind-res-tenant-42-1c9e4b02","reservationId":"res-tenant-42-1c9e4b02","tenant":"tenant-42"}
```

The history between start and end records what happened:

1. **First decision task.** The history has only `WorkflowExecutionStarted`. The poller runs `provision` with the input `{ "tenant": "tenant-42" }`; it reaches `scheduleActivity("reserve_capacity", ...)` and waits. The answer is two decisions: a `SousVersion` marker, which pins the run to the version of `provision` that ran, then `ScheduleActivityTask` with the ID `act-0`.
2. **The first activity.** The activity binding's poll takes the task, the invoker runs `reserve_capacity`, and the poller completes the activity with the function's response: `ActivityTaskCompleted`.
3. **Second decision task.** The poller runs `provision` from the start. `act-0` resolves from the history with the recorded response, and the function goes on to `bind_resources`: `ScheduleActivityTask` `act-1`.
4. **The second activity**, as the first.
5. **Third decision task.** Both activities resolve from the history, the function returns, and the answer is `CompleteWorkflowExecution` with the value as JSON.

```mermaid
sequenceDiagram
  participant K as Cadence CLI
  participant C as Cadence
  participant W as poller (workflow binding)
  participant A as poller (activity binding)
  participant I as invoker

  K->>C: start provision on provision
  C-->>W: decision task 1 (started)
  W->>C: SousVersion marker, ScheduleActivityTask act-0 reserve_capacity
  C-->>A: activity task act-0
  A->>I: run reserve_capacity
  A->>C: RespondActivityTaskCompleted
  C-->>W: decision task 2 (+ act-0 completed)
  W->>C: ScheduleActivityTask act-1 bind_resources
  C-->>A: activity task act-1
  A->>I: run bind_resources
  A->>C: RespondActivityTaskCompleted
  C-->>W: decision task 3 (+ act-1 completed)
  W->>C: CompleteWorkflowExecution
```

The workflow ran three times, from the start each time, and no process held it between decision tasks. Stopping `cs-server` while the run waits, and starting it again, loses nothing: the next decision task replays the history.

## 8. Find the activations

Each attempt of an activity is an activation of its function. The reservation ID holds the first eight characters of the activation ID of `reserve_capacity`; the whole ID is the one the function saw as `ctx.activation_id`, and its logs name it. With the whole ID in `ACTIVATION_ID`:

```bash
curl -H "Authorization: Bearer $(./bin/cs auth token)" \
  "http://localhost:8080/v1/tenants/acme-dev/activations/$ACTIVATION_ID"
./bin/cs logs $ACTIVATION_ID
```

The record carries `trigger.type` `"cadence"` and, in `trigger.source`, the `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `workflowType` and `attempt` of the task. That is how an activation is tied to its run in Cadence. The workflow's own decision tasks are not activations; the history in Cadence is their record.

## 9. Handle a failure

Start a run without a tenant:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow start --tasklist provision --workflow_type provision \
  --workflow_id provision-2 --execution_timeout 300 --input '{}'
```

`reserve_capacity` throws `missing_tenant`, and the poller fails the activity with the reason `error` and the function's error as details. The activity has no retry policy, so Cadence does not try it again: `ActivityTaskFailed` reaches the workflow, and the promise of `act-0` rejects. `provision` does not catch the rejection, so the run cannot decide: the poller answers the decision task as failed, and the history of `provision-2` shows `DecisionTaskFailed`, with `activity act-0 failed: error` in its details. The run does not close. Cadence tries the decision task again, and the same history fails it the same way. A decision task failure means a bug in the workflow, which a new version fixes for the runs that start after it.

A workflow decides what an activity failure means. Change `provision` to catch it and fail the run on purpose:

```javascript
export default async function provision(input, ctx) {
  let reserved
  try {
    reserved = await activity("reserve_capacity", { tenant: input.tenant })
  } catch (e) {
    // e.kind is "failed", "timedOut" or "canceled"; e.details is the activity's error.
    cs.workflow.fail("reservation_failed", { reason: e.reason, error: e.details })
  }
  const bound = await activity("bind_resources", { reservationId: reserved.reservationId })
  return {
    tenant: input.tenant,
    reservationId: reserved.reservationId,
    bindingId: bound.bindingId,
  }
}
```

Upload and publish it as above, with `--alias prod`. `provision-2` keeps failing: a run keeps the version it started with, which its first decision recorded in the `SousVersion` marker of its history, and the new version reaches the runs that start after it. Reset `provision-2` to its first decision:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow reset --workflow_id provision-2 --reset_type FirstDecisionCompleted \
  --reason "fixed in a new version"
```

The reset starts a new run of `provision-2`, with the same input, whose history stops before its first decision completed: it has no `SousVersion` marker, so the poller runs the new version for it, and `reserve_capacity` runs again. The rejection is caught, and the run closes with `WorkflowExecutionFailed`, the reason `reservation_failed`, and the details. Cadence terminates the run that kept failing, and `provision-1` keeps its result.

Whether a failed activity is attempted again is up to the workflow: a `retryPolicy` in the options of `scheduleActivity` (for example `{ initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 3 }`) makes Cadence retry it, and the workflow sees only the last attempt. Sous never retries an activity by itself.

## 10. Clean up

```bash
./bin/cs worker delete provision-workflows
./bin/cs worker delete provision-activities
make cadence-down
```

The poller stops the polls of a deleted binding at its next refresh. `make cadence-down` stops Cadence and deletes its database.

## What the reader has seen

- A workflow is a cs-js function with `"cadence": { "kind": "workflow" }`, written with `async`/`await` against `cs.workflow`, refused at publish when it reads the clock or randomness directly.
- A workflow binding (`"kind": "workflow"`) and an activity binding share one task list; the poller replays the workflow on each decision task and runs the activities on the invoker.
- An activity's result is its function's response; its data is in `body`.
- An uncaught failure fails the decision task and leaves the run open; `cs.workflow.fail` closes the run as failed.
- A run keeps the version it started with; a new version under the alias reaches the runs that start after it.

## Next steps

- [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow) adds parallel activities, a timer and a signal.
- [Sample App: Cadence Activity](Sample-Apps-Cadence-Activity) adds heartbeats and cancellation.
- [Programming Model: Workflows](Programming-Model-Workflows) is the reference of the workflow API.
- [Determinism Linter](Development-Tools-Determinism-Linter) lists the banned APIs and the override.
