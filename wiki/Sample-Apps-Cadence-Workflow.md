# Sample App: Cadence Workflow

An order workflow that runs on Cadence. It reserves stock and prices the order at the same time, waits for a person to approve it, waits out a cooling-off period, charges the order and returns a summary.

Use this sample to see parallel activities, a signal and a timer in one workflow. A **signal** is a message that you send to a running workflow. The workflow and its activities are Sous functions.

## Before you start

- Start Cadence and a server with the `cadence` role, and log in: steps 1 and 2 of [Building a Workflow](Tutorial-Building-a-Workflow). That tutorial explains the basics that this page uses.
- Run every command from the root of the repository.
- Create the directories `order-workflow/` and `order-steps/`, each with a `function.js` and a `manifest.json` from this page.

## The workflow

```javascript
// order-workflow/function.js
export default async function order(input, ctx) {
  const receivedAt = cs.workflow.now()

  // Two activities at once: both are scheduled in the same decision task.
  const [reserved, priced] = await Promise.all([
    step("ReserveStock", { orderId: input.orderId, items: input.items }),
    step("PriceOrder", { orderId: input.orderId, items: input.items }),
  ])

  // The run waits, for as long as it takes, for the signal "approve".
  const approval = await cs.workflow.waitForSignal("approve")
  if (!approval.approved) {
    cs.workflow.fail("not_approved", { orderId: input.orderId, by: approval.by })
  }

  // A durable timer: no process holds the run while it waits.
  await cs.workflow.sleep(input.coolingOffMs || 10000)

  const charged = await step("ChargeOrder", { orderId: input.orderId, amount: priced.total })

  return {
    orderId: input.orderId,
    reservationId: reserved.reservationId,
    total: priced.total,
    chargeId: charged.chargeId,
    approvedBy: approval.by,
    tookMs: cs.workflow.now() - receivedAt,
  }
}

// step runs an activity and returns the data its function put in body.
async function step(activityType, input) {
  const response = await cs.workflow.scheduleActivity(activityType, input, {
    startToCloseTimeoutSeconds: 30,
    retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 3 },
  })
  return JSON.parse(response.body)
}
```

How each part works:

- **Two activities at once.** `Promise.all` schedules `ReserveStock` (`act-0`) and `PriceOrder` (`act-1`) together, in the first decision task.
- **The signal.** `waitForSignal("approve")` waits for as long as it takes. Its value is the signal's input, parsed from JSON. A signal that arrives before the workflow waits for it is kept.
- **The timer.** `sleep` starts a timer in Cadence, rounded up to whole seconds. No process holds the run while it waits.
- **The time.** `cs.workflow.now()` is the time of the decision task in which the workflow reached that line, and is the same in every replay. `tookMs` is the time from the first decision task to the one that sees the charge complete.
- **A run that ends in failure.** `cs.workflow.fail` closes the run as failed, with the reason `not_approved`.
- **The task list.** The activities name none, so they use the workflow's own.

Limits of this sample and of workflows:

- An activity that fails all three attempts rejects its promise. This workflow does not catch that, so its decision task fails, and Cadence retries it with the same result. In your own workflow, catch the failure and decide what follows. See [Failures](Programming-Model-Workflows#failures).
- A workflow is a single file. The poller loads only the entry file.
- A workflow has no `cs.kv`, `cs.codeq` or `cs.http`. It does that work through activities.

## The activities

One function serves all three activity types. It reads `event.cadence.activityType` to know which one to run. These are stubs: a real function would call a stock service, a price list and a payment provider with `cs.http.fetch`.

```javascript
// order-steps/function.js

// The text of base64, as UTF-8.
function fromBase64(s) {
  return new TextDecoder().decode(Uint8Array.fromBase64(s))
}

const PRICES = { "sku-1": 1200, "sku-2": 800 }

export default async function handle(event, ctx) {
  const input = JSON.parse(fromBase64(event.input.raw_base64))
  let data
  switch (event.cadence.activityType) {
    case "ReserveStock":
      data = { reservationId: "res-" + input.orderId }
      break
    case "PriceOrder":
      data = { total: input.items.reduce((sum, sku) => sum + (PRICES[sku] || 0), 0) }
      break
    case "ChargeOrder":
      data = { chargeId: "ch-" + input.orderId + "-" + input.amount }
      break
    default:
      throw new Error("unknown activity type " + event.cadence.activityType)
  }
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify(data),
  }
}
```

The workflow's input to `scheduleActivity` arrives as JSON in `event.input.raw_base64`. The workflow receives the whole response, `{ statusCode, headers, body }`, so its helper `step` parses `body`.

## The manifests

`order-workflow/manifest.json`:

```json
{
  "name": "order-workflow",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 5000, "memoryMb": 64, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1000 }
  },
  "cadence": { "kind": "workflow" }
}
```

`"cadence": { "kind": "workflow" }` is required for a workflow. It makes the control plane check the code for non-deterministic calls when you publish. The capabilities must be present, and grant nothing.

`order-steps/manifest.json`:

```json
{
  "name": "order-steps",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 10000, "memoryMb": 64, "maxConcurrency": 4 },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1000 }
  }
}
```

## Publish both

```bash
./bin/cs fn create order-workflow
./bin/cs publish order-workflow order-workflow --alias prod \
  --invoke-cadence-roles role:cadence

./bin/cs fn create order-steps
./bin/cs publish order-steps order-steps --alias prod \
  --invoke-cadence-roles role:cadence
```

Both need `--invoke-cadence-roles role:cadence`, because the Cadence poller runs both, as the principal `sp:cs-cadence-poller`.

If the workflow used `Date.now()` instead of `cs.workflow.now()`, its publish would fail with `422 CS_WORKFLOW_NON_DETERMINISTIC`.

## Connect them to Cadence

A **worker binding** tells the poller which task list to poll and which function runs each type. The task list `orders` needs two: one for the workflow, one for the activities.

```bash
./bin/cs worker create orders-workflows --kind workflow \
  --domain sous-test --tasklist orders --worker-id sous-orders-workflows \
  --activity OrderWorkflow=order-workflow@prod --pollers 2
./bin/cs worker create orders-activities \
  --domain sous-test --tasklist orders --worker-id sous-orders-activities \
  --activity ReserveStock=order-steps@prod --activity PriceOrder=order-steps@prod \
  --activity ChargeOrder=order-steps@prod --pollers 4
./bin/cs worker list
```

`cs worker list` shows both. As JSON, the first binding is:

```json
{
  "name": "orders-workflows",
  "kind": "workflow",
  "domain": "sous-test",
  "tasklist": "orders",
  "worker_id": "sous-orders-workflows",
  "activity_map": {
    "OrderWorkflow": { "function": "order-workflow", "alias": "prod" }
  },
  "pollers": { "activity": 2 }
}
```

The second is:

```json
{
  "name": "orders-activities",
  "domain": "sous-test",
  "tasklist": "orders",
  "worker_id": "sous-orders-activities",
  "activity_map": {
    "ReserveStock": { "function": "order-steps", "alias": "prod" },
    "PriceOrder":   { "function": "order-steps", "alias": "prod" },
    "ChargeOrder":  { "function": "order-steps", "alias": "prod" }
  },
  "pollers": { "activity": 4 }
}
```

`sous-test` is the domain that `make cadence-up` creates and that the local configuration gives the tenant `acme-dev`.

## Start it and approve it

With the Cadence CLI, start a run, send the signal `approve` and show the history:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow start --tasklist orders --workflow_type OrderWorkflow \
  --workflow_id order-42 --execution_timeout 600 \
  --input '{"orderId":"o-42","items":["sku-1","sku-2"]}'

cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow signal --workflow_id order-42 --name approve \
  --input '{"approved":true,"by":"ana"}'

cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow show --workflow_id order-42
```

> **Note:** The flags differ between versions of the Cadence CLI. Check them with `cadence workflow start --help`. If you set `--decision_timeout`, keep it above 5 seconds, the time that one run of the workflow function may take.

When the timer has fired and the charge is done, the history ends with `WorkflowExecutionCompleted` and this result. Its keys are in alphabetical order:

```json
{"approvedBy":"ana","chargeId":"ch-o-42-2000","orderId":"o-42","reservationId":"res-o-42","tookMs":12000,"total":2000}
```

`tookMs` depends on when you sent the signal. If you send `"approved": false`, the history ends with `WorkflowExecutionFailed` and the reason `not_approved`.

### Start it from a function

A Sous function can start and signal the workflow too:

```js
cs.cadence.startWorkflow({
  domain: "sous-test", workflowId: "order-42", workflowType: "OrderWorkflow", taskList: "orders",
  input: { orderId: "o-42", items: ["sku-1", "sku-2"] }, executionStartToCloseTimeoutSeconds: 600,
})
cs.cadence.signalWorkflow({ domain: "sous-test", workflowId: "order-42", signalName: "approve", input: { approved: true, by: "ana" } })
```

Two conditions apply: the function's manifest lists `sous-test` in `capabilities.cadence.domains`, and the configuration gives the tenant that domain. The run's decision tasks get 10 seconds, unless you set `taskStartToCloseTimeoutSeconds`. See [Workflow Clients](Programming-Model-Workflow-Clients).

## What happens during a run

```mermaid
sequenceDiagram
  participant K as Cadence client
  participant C as Cadence
  participant WB as poller (workflow)
  participant AB as poller (activities)
  participant I as Invoker

  K->>C: start OrderWorkflow
  C-->>WB: decision task
  WB->>C: schedule act-0 and act-1
  C-->>AB: ReserveStock, PriceOrder
  AB->>I: run order-steps twice
  AB->>C: both completed
  C-->>WB: decision task
  WB->>C: nothing to do, waits for the signal
  K->>C: signal approve
  C-->>WB: decision task
  WB->>C: start timer-0
  C-->>WB: decision task (timer fired)
  WB->>C: schedule act-2
  C-->>AB: ChargeOrder
  AB->>I: run order-steps
  AB->>C: completed
  C-->>WB: decision task
  WB->>C: complete the run with the summary
```

At each decision task the workflow function runs from the start against the history so far. The diagram shows only what is new each time. The two first activities can finish in either order, and Cadence may send a decision task after each.

The workflow function runs in the poller. Only the activities run on an invoker.

## Clean up

```bash
./bin/cs worker delete orders-workflows
./bin/cs worker delete orders-activities
make cadence-down
```

`make cadence-down` stops Cadence and deletes its database.

## Next steps

- [Programming Model: Workflows](Programming-Model-Workflows): the whole workflow API.
- [Cadence Workflows](Event-Sources-Cadence-Workflows): decision tasks, versions of a run and failures.
- [Sample: Cadence Activity](Sample-Apps-Cadence-Activity): an activity with heartbeats and cancellation.
