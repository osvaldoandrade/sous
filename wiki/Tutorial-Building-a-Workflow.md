# Tutorial: Building a Workflow

You build a Cadence workflow out of three Sous functions and run it on a local Cadence. The workflow, `provision`, reserves capacity for a tenant, binds resources to the reservation and returns both IDs.

- A **workflow** coordinates steps and survives restarts. Cadence keeps its history.
- An **activity** is one step: an ordinary function that does the work.
- The **Cadence poller** is the role of `cs-server` that takes tasks from Cadence and runs the function for each.

On the way you see Sous refuse a workflow that is not deterministic, read the history of a run, and handle a failed activity.

## Before you start

- Finish [From Local Dev to First Publish](Tutorial-Local-Dev-to-Publish). You need the local services running (`make stack-up`), the two binaries in `bin/`, `.stack/run/sous.yaml`, and the CLI logged in to the tenant `acme-dev`.
- Install Docker, which runs Cadence.
- Run every command from the root of the repository.

## 1. Start Cadence

```bash
make cadence-up
```

This starts Cadence (`ubercadence/server:v1.4.6-auto-setup`) and its Postgres database, and registers the domain `sous-test`. A **domain** is Cadence's unit of separation between workflows. The command returns when the domain is ready. Cadence then listens on `127.0.0.1:7833`, with its gRPC API only.

## 2. Start the server with the Cadence role

The poller runs only when `--roles` names it. Stop the server of the first tutorial with Ctrl-C, and start it with four roles:

```bash
CS_CADENCE_ADDR=127.0.0.1:7833 ./bin/cs-server --config .stack/run/sous.yaml \
  --roles control,gateway,invoker,cadence
```

The server prints `cs-server <version>: roles control,gateway,invoker,cadence`.

`CS_CADENCE_ADDR` is the address of Cadence, and overrides `cs_cadence_poller.cadence.addr` in the configuration. The poller does not start without an address, and the invoker needs it to record heartbeats.

In another terminal, check the poller:

```bash
curl -fsS http://127.0.0.1:8084/readyz
```

The answer is `ready`.

## 3. Write the activities

Create two functions from the activity template:

```bash
./bin/cs fn init reserve_capacity --template cadence-activity
./bin/cs fn init bind_resources --template cadence-activity
```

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

Replace `bind_resources/function.js` with:

```javascript
// The text of base64, as UTF-8.
function fromBase64(s) {
  return new TextDecoder().decode(Uint8Array.fromBase64(s))
}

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

Three things differ from an HTTP function:

- **The input is in base64.** The poller passes the activity's input as it came, in `event.input.raw_base64`. A Sous workflow sends JSON, so the function decodes the base64 and parses the JSON.
- **The result is the whole response.** The workflow receives `statusCode`, `headers` and `body`, and reads the data from `body`.
- **Only a throw reports a failure.** An activity fails when its function throws, times out or cannot run. A function that returns the status code 500 completes its activity. That is why `reserve_capacity` throws when the tenant is missing.

Test each one with an event like the one the poller builds:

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

Each run prints `success` and the function's JSON, for example `{"bindingId":"bind-res-tenant-42-0f3a9c1e"}`.

## 4. Publish the activities

```bash
./bin/cs fn create reserve_capacity
./bin/cs publish reserve_capacity reserve_capacity --alias prod \
  --invoke-cadence-roles role:cadence
./bin/cs fn create bind_resources
./bin/cs publish bind_resources bind_resources --alias prod \
  --invoke-cadence-roles role:cadence
```

`--invoke-cadence-roles role:cadence` lets the poller run the version. The poller acts as the principal `sp:cs-cadence-poller`, which has the role `role:cadence`. Without the flag, the activity fails with the reason `role_missing`.

## 5. Write the workflow

There is no template for a workflow. Create the directory and two files:

```bash
mkdir provision_workflow
```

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

`cs.workflow.scheduleActivity` asks Cadence to run an activity and returns a promise of its response.

Two rules shape a workflow:

- **It must be deterministic.** Sous runs the function from the start each time Cadence asks what to do next, and fills in the results so far from the history. The function must make the same calls in the same order every time.
- **It reaches nothing directly.** The manifest's capabilities are empty, and must be present. A workflow does its work through activities.

`"cadence": { "kind": "workflow" }` marks the function as a workflow, and makes the control plane check it for non-deterministic calls when you publish.

### See the check refuse a workflow

Add `const startedAt = Date.now()` as the first line of `provision`, and publish:

```bash
./bin/cs fn create provision_workflow
./bin/cs publish provision_workflow provision_workflow --alias prod \
  --invoke-cadence-roles role:cadence
```

The publish fails with `422 CS_WORKFLOW_NON_DETERMINISTIC`, and the CLI exits with `1`. For each violation it prints a `field` line with the file, the line, the column, the pattern and the remedy:

```text
field function.js:2:21: Date.now: Date.now() reads the wall clock; use cs.workflow.now() inside workflows.
```

Remove the line you added, or use `cs.workflow.now()`, and run the `cs publish` command again. It prints version `1`.

`cs fn test` cannot run a workflow, because `cs.workflow` exists only in the Cadence poller.

## 6. Connect the functions to Cadence

Cadence hands out work through **task lists**. A **worker binding** tells the poller which task list to poll and which function runs each type. This workflow uses one task list, `provision`, and needs two bindings: one for the workflow's own tasks, one for the activities.

```bash
./bin/cs worker create provision-workflows --kind workflow \
  --domain sous-test --tasklist provision --worker-id sous-provision-workflows \
  --activity provision=provision_workflow@prod
./bin/cs worker create provision-activities \
  --domain sous-test --tasklist provision --worker-id sous-provision-activities \
  --activity reserve_capacity=reserve_capacity@prod --activity bind_resources=bind_resources@prod --pollers 2
./bin/cs worker list
```

`cs worker list` shows both. The poller reads the bindings every `cs_cadence_poller.refresh_seconds`, 10 seconds in this configuration, and then starts to poll.

As JSON, the first binding is:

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

The second is:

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

Things to know:

- **Domain.** A tenant can bind only the domains that `cs_cadence_poller.tenant_domains` gives it. Any other fails with `403 CS_AUTHZ_DENIED`. `make stack-config` gives `sous-test` to `acme-dev`; if your `.stack/run/sous.yaml` is older and lacks the setting, run it again and restart the server. See [Domains](Event-Sources-Cadence-Activities#domains).
- **Task list.** `scheduleActivity` uses the workflow's own task list unless you pass the option `taskList`.
- **One activity binding per task list.** Two would take each other's tasks, so one binding maps both activity types.
- **Changes.** `cs worker update` replaces a binding, and its flag `--disabled` pauses it. `cs worker delete` removes it. The requests are in the [REST API](Developers-REST-API#110-cadence-worker-bindings).

## 7. Run the workflow

Any Cadence client can start it. With the Cadence CLI:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow start --tasklist provision --workflow_type provision \
  --workflow_id provision-1 --execution_timeout 300 \
  --input '{"tenant":"tenant-42"}'
```

> **Note:** The flags differ between versions of the Cadence CLI. Check them with `cadence workflow start --help`. If you do not have the CLI, use the one in the Cadence image: `docker compose -f deploy/compose/cadence.yaml run --rm cadence-domain '<command>'`. There the address is `cadence:7833` instead of `127.0.0.1:7833`.

After a few seconds, show the run:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow show --workflow_id provision-1
```

The history ends with `WorkflowExecutionCompleted` and the value that the workflow returned:

```json
{"bindingId":"bind-res-tenant-42-1c9e4b02","reservationId":"res-tenant-42-1c9e4b02","tenant":"tenant-42"}
```

### What the history shows

Each time Cadence needs a decision, it creates a **decision task**. The poller runs the workflow function and answers with what to do next.

1. **First decision task.** `provision` runs until it waits for `reserve_capacity`. The answer has two parts: a marker named `SousVersion`, which fixes this run to the workflow version that ran, and a request to schedule the activity `act-0`.
2. **First activity.** The poller takes the task, the invoker runs `reserve_capacity`, and the poller reports its response: `ActivityTaskCompleted`.
3. **Second decision task.** `provision` runs again from the start. The result of `act-0` comes from the history, so the function goes on to schedule `bind_resources` as `act-1`.
4. **Second activity.** The same as the first.
5. **Third decision task.** Both results come from the history. The function returns, and the run completes with its value as JSON.

```mermaid
sequenceDiagram
  participant K as Cadence CLI
  participant C as Cadence
  participant W as poller (workflow)
  participant A as poller (activities)
  participant I as invoker

  K->>C: start provision
  C-->>W: decision task 1
  W->>C: SousVersion marker, schedule act-0
  C-->>A: activity task act-0
  A->>I: run reserve_capacity
  A->>C: completed
  C-->>W: decision task 2
  W->>C: schedule act-1
  C-->>A: activity task act-1
  A->>I: run bind_resources
  A->>C: completed
  C-->>W: decision task 3
  W->>C: complete the run
```

No process holds the workflow between decision tasks. If you stop `cs-server` while a run waits and start it again, the run continues from its history.

## 8. Find the activations

Each attempt of an activity is an **activation** of its function, like any other run:

```bash
./bin/cs activation list --function reserve_capacity
./bin/cs activation get <activation_id> -o json
./bin/cs logs <activation_id>
```

The first eight characters of the activation ID are the ones in the reservation ID, because the function used `ctx.activation_id` to build it.

In the record, `trigger.type` is `cadence`. `trigger.source` ties the activation to its run in Cadence: `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `workflowType` and `attempt`.

Decision tasks do not create activations. Their record is the history in Cadence.

## 9. Handle a failure

Start a run without a tenant:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow start --tasklist provision --workflow_type provision \
  --workflow_id provision-2 --execution_timeout 300 --input '{}'
```

`reserve_capacity` throws `missing_tenant`, and the activity fails with the reason `error`. It has no retry policy, so Cadence does not retry it. The promise in the workflow rejects, and `provision` does not catch it.

Show the run with `workflow show --workflow_id provision-2`. The history has `DecisionTaskFailed`, with `activity act-0 failed: error` in its details. The run stays open: Cadence retries the decision task, and it fails the same way each time. A failed decision task means a bug in the workflow.

### Fix the workflow

A workflow should catch the activity failures it expects and decide what follows. In `provision_workflow/function.js`, replace `provision` and keep the helper `activity`:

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

`cs.workflow.fail` closes the run as failed. Publish the new version:

```bash
./bin/cs publish provision_workflow provision_workflow --alias prod \
  --invoke-cadence-roles role:cadence
```

### Move the open run to the fix

`provision-2` still fails, because a run keeps the version it started with. The new version applies to runs that start from now on. Reset the open run to its first decision:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow reset --workflow_id provision-2 --reset_type FirstDecisionCompleted \
  --reason "fixed in a new version"
```

Cadence terminates the old run and starts a new one with the same workflow ID and input. The new run has no `SousVersion` marker yet, so it uses the new version, and `reserve_capacity` runs again. This time the workflow catches the failure, and the run closes with `WorkflowExecutionFailed` and the reason `reservation_failed`. `provision-1` keeps its result.

### Retry an activity

Sous never retries an activity by itself. To have Cadence retry it, add a `retryPolicy` to the options of `scheduleActivity`:

```javascript
retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 3 }
```

The workflow then sees only the outcome of the last attempt.

## 10. Clean up

```bash
./bin/cs worker delete provision-workflows
./bin/cs worker delete provision-activities
make cadence-down
```

The poller stops polling for a deleted binding at its next refresh. `make cadence-down` stops Cadence and deletes its database.

## What to remember

- A workflow is a `cs-js` function with `"cadence": { "kind": "workflow" }` that calls `cs.workflow`.
- It takes two bindings: one of kind `workflow`, one for the activities. They can share a task list.
- An activity's data is in the `body` of its response.
- An activity failure that you do not catch leaves the run open and failing. `cs.workflow.fail` closes it.
- A run keeps its version. A new version applies to new runs, and to runs that you reset to their first decision.

## Next steps

- [Sample: Cadence Workflow](Sample-Apps-Cadence-Workflow): parallel activities, a timer and a signal.
- [Sample: Cadence Activity](Sample-Apps-Cadence-Activity): heartbeats and cancellation.
- [Programming Model: Workflows](Programming-Model-Workflows): the whole workflow API.
- [Cadence Workflows](Event-Sources-Cadence-Workflows) and [Cadence Activities](Event-Sources-Cadence-Activities): what the poller does with each task.
- [Determinism Linter](Development-Tools-Determinism-Linter): the calls it refuses, and how to override it.
