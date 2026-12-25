# Sample App: Cadence Workflow

This sample is an order workflow written in cs-js and run by Sous on Cadence. It reserves the stock and prices the order at the same time, waits for a person to approve the order with a signal, waits out a cooling-off period on a durable timer, charges the order and returns a summary. The workflow and its activities are Sous functions; one task list carries both, with a workflow binding for the decision tasks and an activity binding for the activity tasks.

It runs on the local Cadence of `make cadence-up`, whose domain is `sous-test`, the domain that the configuration of the stack gives the tenant `acme-dev`. [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) walks through starting it; [Programming Model: Workflows](Programming-Model-Workflows) describes the API.

## Workflow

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

How it maps to Cadence:

- `Promise.all` makes both `scheduleActivity` calls before anything waits, so the first decision task schedules `act-0` (`ReserveStock`) and `act-1` (`PriceOrder`) together.
- `waitForSignal("approve")` makes no decision. The run idles until a `WorkflowExecutionSignaled` event named `approve` arrives; its input, decoded from JSON, is the value of the promise. A signal sent before the workflow waits for it is kept.
- `sleep` starts the timer `timer-0`, for the duration rounded up to whole seconds.
- `cs.workflow.now()` is the time of the decision task in which the workflow reached that line, the same in every replay. `tookMs` is the time from the first decision task to the one that saw the charge complete.
- `cs.workflow.fail` closes the run as failed, with the reason `not_approved`. Without it, the workflow would go on.
- The activities are not given a task list, so they go to the workflow's own.
- An activity that fails all three attempts rejects its promise. This workflow does not catch it, so the decision task fails and Cadence tries it again, which keeps failing the same way: a real workflow catches such failures and decides (see [Failures](Programming-Model-Workflows#failures)).

The workflow is a single file. The executor loads only the entry file of the bundle, and binds no capability API.

## Activities

One function serves the three activity types; the binding maps each type to it, and the function tells them apart by `event.cadence.activityType`. These are stubs: a real one would reach a stock service, a price list and a payment provider through `cs.http.fetch`.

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

The workflow's `scheduleActivity` input reaches the function as JSON in `event.input.raw_base64`. The function's response reaches the workflow as `{ statusCode, headers, body }`, which is why `step` parses `body`.

## Manifests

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

`"cadence": { "kind": "workflow" }` makes the control plane run the determinism linter at publish, and is what the poller requires of a function it runs as a workflow. The workflow's capability arrays must be present and grant nothing.

## Publish

```bash
./bin/cs fn create order-workflow
./bin/cs publish order-workflow order-workflow --alias prod \
  --invoke-cadence-roles role:cadence

./bin/cs fn create order-steps
./bin/cs publish order-steps order-steps --alias prod \
  --invoke-cadence-roles role:cadence
```

Both versions name `role:cadence` in their cadence roles: the poller resolves workflows and activities alike as `sp:cs-cadence-poller`. A workflow that called `Date.now()` instead of `cs.workflow.now()` would be refused here with `422 CS_WORKFLOW_NON_DETERMINISTIC`.

## Bindings

The workflow binding takes the decision tasks of the task list `orders` and maps the workflow type `OrderWorkflow` to the workflow function:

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

The activity binding takes the activity tasks of the same task list:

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

## Start it and signal it

Any Cadence client starts and signals a workflow. With the Cadence CLI, against the local Cadence (an example; the flags differ between CLI versions, so check them with `cadence workflow start --help`):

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

The run's decision task timeout (the CLI's `--decision_timeout`, in seconds) must stay above the 5 seconds the executor allows a run of the function. Once the timer has fired and the charge completed, `workflow show` ends with `WorkflowExecutionCompleted` and the summary as its result, with its keys in alphabetical order:

```json
{"approvedBy":"ana","chargeId":"ch-o-42-2000","orderId":"o-42","reservationId":"res-o-42","tookMs":12000,"total":2000}
```

`tookMs` depends on when the signal came. A signal with `"approved": false` ends the run with `WorkflowExecutionFailed` and the reason `not_approved`.

A function of the tenant starts and signals it the same way, with the calls of `cs.cadence`, when its manifest lists `sous-test` in `capabilities.cadence.domains` and the configuration gives the tenant that domain ([Workflow Clients](Programming-Model-Workflow-Clients)). The decision tasks of a run it starts get 10 seconds, unless `taskStartToCloseTimeoutSeconds` says otherwise:

```js
cs.cadence.startWorkflow({
  domain: "sous-test", workflowId: "order-42", workflowType: "OrderWorkflow", taskList: "orders",
  input: { orderId: "o-42", items: ["sku-1", "sku-2"] }, executionStartToCloseTimeoutSeconds: 600,
})
cs.cadence.signalWorkflow({ domain: "sous-test", workflowId: "order-42", signalName: "approve", input: { approved: true, by: "ana" } })
```

## End-to-end flow

```mermaid
sequenceDiagram
  participant K as Cadence client
  participant C as Cadence
  participant WB as workflow binding
  participant AB as activity binding
  participant I as Invoker

  K->>C: StartWorkflowExecution(OrderWorkflow, orders)
  C-->>WB: decision task 1
  WB->>C: ScheduleActivityTask act-0, act-1
  C-->>AB: ReserveStock, PriceOrder
  AB->>I: two invocations
  AB->>C: RespondActivityTaskCompleted x2
  C-->>WB: decision task (replay: both resolve; waits for the signal)
  WB->>C: RespondDecisionTaskCompleted, no decision
  K->>C: SignalWorkflowExecution(approve)
  C-->>WB: decision task (replay: the signal resolves)
  WB->>C: StartTimer timer-0
  C-->>WB: decision task (TimerFired)
  WB->>C: ScheduleActivityTask act-2 (ChargeOrder)
  C-->>AB: ChargeOrder
  AB->>I: invocation
  AB->>C: RespondActivityTaskCompleted
  C-->>WB: decision task (replay to the end)
  WB->>C: CompleteWorkflowExecution(summary)
```

Each decision task replays the function from the start against the history so far; the diagram names only what is new in each. The two activities may complete in either order, and Cadence may send a decision task after each of them. Every run of the workflow function happens in the poller process; only the activities go to an invoker.

For a single activity with heartbeats and cancellation, see [Sample App: Cadence Activity](Sample-Apps-Cadence-Activity). For the decision loop and its failure answers, see [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows).
