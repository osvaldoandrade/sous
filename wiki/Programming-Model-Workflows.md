# Programming Model: Workflows

A workflow is the code that decides which activities run, in what order, and what to do with their results. Sous runs workflows on Cadence: Cadence keeps the state of each run as a history of events, and Sous replays the workflow function against that history whenever the run needs a decision. A run can wait for hours or days, outlive restarts of every Sous process, and go on where it stopped.

A Sous workflow is a cs-js function published with `"cadence": { "kind": "workflow" }` in its manifest. The Cadence poller (the `cadence` role of `cs-server`) runs it for the decision tasks of a workflow binding, in process. Its activities are ordinary Sous functions, which the poller hands to an invoker for the activity tasks of an activity binding. [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows) describes the bindings and the decision loop; this page describes the model and the API.

## Activities and workflows

An **activity** is one invocation of a function: it may perform I/O, use every capability its manifest grants, take long, fail and be retried. From the function's point of view it is an invocation like any other, with `ctx.trigger.type` `"cadence"` and the input in `event.input`. See [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities).

A **workflow** performs no I/O. It schedules activities, waits for timers and signals, and returns a result. Its only effects are decisions that Cadence records in the history: schedule this activity, start this timer, record this value, complete or fail the run. The workflow executor binds no `cs.kv`, `cs.codeq`, `cs.http` or `cs.log`; the work that touches the world is done by activities.

## Replay

Cadence does not keep a workflow's memory. It keeps the run's history: `WorkflowExecutionStarted`, `ActivityTaskScheduled`, `ActivityTaskCompleted`, `TimerFired`, `WorkflowExecutionSignaled`, and so on. When the run needs a decision, Cadence sends a decision task with the whole history, and the executor:

1. runs the workflow function from the start, with the run's input;
2. hands it the events of the history in their order: an activity's end settles the promise the function awaits for that activity, a fired timer settles the promise of its `sleep`, a signal settles a `waitForSignal`; the function goes on as it did when the event first happened;
3. collects what the function does that the history does not have yet. Those are the decisions of the task.

A run that schedules two activities one after the other takes three decision tasks. The first runs the function up to the first activity and schedules it. The second runs the function from the start; the first activity resolves from the history, and the second is scheduled. The third runs it again; both resolve, the function returns, and the run completes.

Nothing survives between decision tasks except the history. That is why a process can crash between two decisions without losing anything, and why a workflow must be deterministic: replayed against the same history, the function must make the same calls in the same order.

## The workflow API

The executor binds `cs.workflow`. Every function that waits returns a promise, so workflows are written with `async`/`await`; a plain function that returns a promise works too.

```js
export default async function workflow(input, ctx) {
  const result = await cs.workflow.scheduleActivity("Charge", { amount: input.amount })
  return JSON.parse(result.body)
}
```

The function receives `(input, ctx)`. `input` is the run's start input, decoded from JSON: an object as it is, another JSON value as `{ value }`, and no input as `{}`. `ctx` is `{ workflow_id, run_id, workflow_type, domain, attempt }`, where `attempt` counts the attempts of the decision task, from `0`.

### `scheduleActivity(activityType, input, options)`

Schedules an activity and returns a promise of its result: the JSON value of the result payload. For a Sous activity that is the function's response, `{ statusCode, headers, body }`, with the data in `body`. `input` is sent as JSON. The activities of a run get the IDs `act-0`, `act-1`, ... in the order the function schedules them. `cs.cadence.scheduleActivity` is the same function, under its older name.

`options` may hold:

| Option | Meaning |
|---|---|
| `taskList` | The task list of the activity. Default: the workflow's. |
| `scheduleToCloseTimeoutSeconds` | How long the activity may take, from scheduling to its end, retries included. |
| `scheduleToStartTimeoutSeconds` | How long it may wait for a worker. |
| `startToCloseTimeoutSeconds` | How long one attempt may run. |
| `heartbeatTimeoutSeconds` | How long the activity may go without a heartbeat. Zero: no heartbeats needed. |
| `retryPolicy` | `{ initialIntervalSeconds, backoffCoefficient, maximumIntervalSeconds, maximumAttempts, nonRetriableErrorReasons, expirationIntervalSeconds }`. Without it, Cadence does not retry the activity. |

An activity scheduled with none of the timeouts gets five minutes to start and five to run.

When the activity does not complete, the promise rejects with an `Error` whose message names the activity, and which has these properties:

| Property | Value |
|---|---|
| `activityId` | `act-<n>` |
| `activityType` | The type scheduled. |
| `kind` | `"failed"`, `"timedOut"` or `"canceled"`. |
| `reason` | For `failed`, the reason the worker gave: for a Sous activity `"error"`, `"timeout"`, or a resolution reason such as `"role_missing"`. For `timedOut`, the timeout: `"START_TO_CLOSE"`, `"SCHEDULE_TO_START"`, `"SCHEDULE_TO_CLOSE"` or `"HEARTBEAT"`. For `canceled`, `"canceled"`. |
| `details` | The details, decoded from JSON. For a Sous activity that failed, the invocation's error, `{ type, message }`. |

### `sleep(ms)`

Returns a promise that resolves when a Cadence timer fires. The duration is rounded up to whole seconds, and is at least one second. Timers get the IDs `timer-0`, `timer-1`, ...

### `now()`

The workflow's time, in milliseconds since the epoch. It is the time of the decision task in which the workflow first reached that point, so every replay reads the same value. Use it instead of `Date.now()`.

### `random()`

A number in `[0, 1)`, from a generator seeded by the run ID: every replay of a run draws the same numbers. Use it instead of `Math.random()`.

### `sideEffect(fn)`

Calls `fn` the first time the workflow reaches this point, records the value it returns, as JSON, in a `MarkerRecorded` event named `SideEffect`, and returns it. Replays read the recorded value and do not call `fn`. `fn` must return its value, not a promise. The linter still flags a banned API inside `fn`; mark such a line with `cs-determinism-allow` (see [Determinism Linter](Development-Tools-Determinism-Linter#how-false-positives-are-handled)).

### `waitForSignal(name)`

Returns a promise of the input, decoded from JSON, of the next signal of that name the run receives. Signals that arrive before the workflow waits for them are kept, in order, and each wait takes the next one.

### `fail(reason, details)`

Throws an error that, when the workflow function ends with it, closes the run as failed, with `reason` and `details` (as JSON). A `catch` that swallows it also swallows the failure.

### `executeChild(workflowType, input, options)`

Starts a child workflow, a run of `workflowType` whose end Cadence reports to this one, and returns a promise of its result: the JSON value it completed with. `input` is sent as JSON. The child may be any Cadence workflow; a Sous workflow is run by the workflow binding of its task list. The children of a run are named `child-0`, `child-1`, ... in the order the function starts them. A replay finds each child in the history by that name and does not start it again; a history that has another workflow type under the name fails the decision task (`workflow: nondeterministic child workflow at child-<n>: ...`).

`options` may hold:

| Option | Meaning |
|---|---|
| `workflowId` | The workflow ID of the child. Default: the run ID of the parent and the name of the child, `<runId>-child-<n>`, the same in every replay. |
| `domain` | The domain of the child. Default: the run's. See [Domains](#domains). |
| `taskList` | The task list of the child. Default: the run's. |
| `executionStartToCloseTimeoutSeconds` | How long the child's run may take. Default: the run's. |
| `taskStartToCloseTimeoutSeconds` | How long each decision task of the child may take. Default: the run's. |
| `parentClosePolicy` | What becomes of the child when the parent closes first: `"terminate"` (the default), `"requestCancel"` or `"abandon"`. |
| `workflowIdReusePolicy` | Whether the child may start under the workflow ID of a closed run: `"allowDuplicateFailedOnly"`, `"allowDuplicate"`, `"rejectDuplicate"` or `"terminateIfRunning"`. Default: Cadence's, `allowDuplicateFailedOnly`. |
| `retryPolicy` | How Cadence retries the child when it fails, written as for an activity. Without it, Cadence does not retry the child. |
| `cronSchedule` | A cron schedule on which Cadence starts the child again. |

The task list and the timeouts of the run are those it started with, as its `WorkflowExecutionStarted` event has them.

The promise has three more members:

- `started` is a promise of `{ workflowId, runId }`, which resolves when the child started.
- `signal(name, input)` sends the signal `name`, with `input` as JSON, to the child once it started, and returns a promise that resolves once Cadence delivered it. Cadence delivers it to a child of this workflow only.
- `cancel()` asks Cadence to cancel the child once it started, and returns a promise that resolves once Cadence recorded the request in the child. The child decides how it ends; when it ends canceled, the promise of its result rejects with the `kind` `"canceled"`.

When the child does not complete, the promise of its result rejects with an `Error` whose message names the child, and which has these properties:

| Property | Value |
|---|---|
| `workflowId`, `runId` | The child. `runId` is empty when the child did not start. |
| `workflowType` | The type started. |
| `kind` | `"startFailed"`, `"failed"`, `"canceled"`, `"timedOut"` or `"terminated"`. |
| `reason` | For `startFailed`, Cadence's cause: `"WORKFLOW_ALREADY_RUNNING"` when a run with the child's workflow ID is open. For `failed`, the reason the child failed with: for a Sous child, the reason it gave `cs.workflow.fail`. For `timedOut`, the timeout, `"START_TO_CLOSE"`. For `canceled` and `terminated`, the kind. |
| `details` | The details, decoded from JSON: what a child that failed gave with its reason, or what a child that ended canceled gave with its cancellation. |

A child that could not start rejects `started`, `signal` and `cancel` with the same `Error`.

```js
export default async function order(input, ctx) {
  const payment = cs.workflow.executeChild("PaymentWorkflow", { orderId: input.orderId, amount: input.amount })
  const { workflowId } = await payment.started
  await payment.signal("authorize", { by: ctx.workflow_id })
  try {
    return { paid: await payment, by: workflowId }
  } catch (e) {
    cs.workflow.fail("payment_" + e.kind, { reason: e.reason, details: e.details })
  }
}
```

### `signalExternal(workflowId, runId, signalName, input, options)`

Sends the signal `signalName`, with `input` as JSON, to another run, and returns a promise that resolves once Cadence delivered it. An empty `runId` names the current run of `workflowId`. `options.domain` names the domain of that run; the default is the run's (see [Domains](#domains)). The signals a run sends are named `signal-0`, `signal-1`, ... in the order the function sends them, the signals of its children included; a history that has another signal name under the name fails the decision task.

When Cadence cannot deliver the signal, the promise rejects with an `Error` that names the run, with the properties `workflowId`, `runId`, `signalName`, `kind` (`"failed"`) and `reason`: Cadence's cause, `"UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION"` for a run that is not there or `"WORKFLOW_ALREADY_COMPLETED"` for one that closed.

### `cancelExternal(workflowId, runId, options)`

Asks Cadence to cancel another run, and returns a promise that resolves once Cadence recorded the request in that run, which then decides how it ends. An empty `runId` names the current run of `workflowId`, and `options.domain` names its domain, as for `signalExternal`. The cancel requests of a run are named `cancel-0`, `cancel-1`, ..., those of its children included; a history that has another workflow ID under the name fails the decision task. When Cadence cannot deliver the request, the promise rejects with an `Error` that names the run, with the properties `workflowId`, `runId`, `kind` (`"failed"`) and `reason`, Cadence's cause.

### `continueAsNew(input, options)`

Throws an error that, when the workflow function ends with it, closes the run and starts a new run under the same workflow ID, with `input` (as JSON) as its input. The new run has a history of its own. `options` may name another `workflowType`, `taskList`, `executionStartToCloseTimeoutSeconds` or `taskStartToCloseTimeoutSeconds` for the new run; what they leave out is the run's, as its `WorkflowExecutionStarted` event has it. A `catch` that swallows the error also swallows the continuation.

### Domains

Cadence knows no tenants: whoever names a domain may start workflows in it and signal or cancel its runs. So a workflow may name a domain other than its run's, in `executeChild`, `signalExternal` and `cancelExternal`, only when its tenant owns that domain, as the poller's configuration says (`cs_cadence_poller.tenant_domains`, in the [Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). A call that names another domain throws a `TypeError`. The run's own domain, named or left out, is always allowed.

### Returning

The value the function returns, or the value its promise resolves to, closes the run as completed, with the value as JSON.

`console.log` and `console.error` are bound; the executor keeps their lines for the run and does not ship them anywhere.

## Deterministic code

Replayed against the same history, the function must schedule the same activities, timers and side effects, in the same order.

- **Time and randomness come from the API.** `cs.workflow.now()` instead of `Date.now()` or `new Date()`; `cs.workflow.random()` instead of `Math.random()`; `cs.workflow.sideEffect` for any other value that must not change between replays.
- **Waiting comes from the API.** `cs.workflow.sleep` instead of `setTimeout`; `waitForSignal` for input from outside the run.
- **I/O belongs to activities.** The executor binds no I/O. The linter also refuses a bare `fetch(`.
- **Order must not depend on anything outside the history.** Iterate over sorted keys when the order decides what is scheduled.

The [Determinism Linter](Development-Tools-Determinism-Linter) refuses the usual offenders at publish. At replay, the executor checks every activity against the history, and fails the decision task when the activity type at an ID differs from the history's. Other divergences, such as a different order of timers, go unseen; a workflow that changes its decisions needs a new version that running runs do not use (see [Versions and replay](#versions-and-replay)).

## Failures

A workflow can end a decision task, or a run, in three ways, and they mean different things.

**Completing.** The function returns: the run completes with the value.

**Failing the run.** The function calls `cs.workflow.fail(reason, details)` and does not catch it: the run closes as failed. This is the way to end a run whose outcome is a failure, such as an order that was not approved.

**Failing the decision task.** The function throws or rejects with anything else, the history contradicts it, or it passes the executor's limits (10,000 API calls, 5 seconds a run). The poller answers `RespondDecisionTaskFailed`, Cadence records `DecisionTaskFailed`, and schedules the decision task again. The run does not close: it stays where it was until a decision succeeds, someone terminates it, or its execution timeout ends it. This is the answer to a bug, which a new version of the workflow can fix while the run waits.

An activity that fails rejects its promise. A workflow that does not catch the rejection fails its decision task, again and again, since the replay rejects the same way each time. So a workflow catches the activity failures it expects and decides what follows:

```js
export default async function transfer(input, ctx) {
  const debit = await cs.workflow.scheduleActivity("Debit", input, { startToCloseTimeoutSeconds: 30 })
  try {
    await cs.workflow.scheduleActivity("Credit", input, {
      startToCloseTimeoutSeconds: 30,
      retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 5 },
    })
  } catch (e) {
    // e.kind is "failed", "timedOut" or "canceled"; e.details holds the activity's error.
    await cs.workflow.scheduleActivity("Refund", { debit: JSON.parse(debit.body) })
    cs.workflow.fail("credit_failed", { activity: e.activityId, kind: e.kind, reason: e.reason })
  }
  return { status: "done" }
}
```

Retries of an activity are Cadence's, by the `retryPolicy` the workflow gives it; the workflow sees only the last attempt's outcome. Sous never retries an activity itself. A Sous activity fails only when its function throws, runs past its timeout, or could not be run; a function that returns a `statusCode` of 500 completes its activity, and the workflow reads the status from the result.

## Composition patterns

**Sequence.** Await one activity, then schedule the next with its result.

**Parallel activities.** `Promise.all` schedules every activity in the same decision task and waits for all:

```js
const [stock, price] = await Promise.all([
  cs.workflow.scheduleActivity("ReserveStock", { orderId: input.orderId }),
  cs.workflow.scheduleActivity("PriceOrder", { orderId: input.orderId }),
])
```

When one rejects, `Promise.all` rejects with it. The other activities are not canceled: a workflow cannot cancel an activity.

**Durable wait.** `await cs.workflow.sleep(24 * 3600 * 1000)` holds the run for a day without any process holding it.

**Human in the loop.** `await cs.workflow.waitForSignal("approve")` holds the run until someone signals it, with any Cadence client or the Cadence CLI.

**Polling.** A loop of an activity and a `sleep` checks an outside system until it is done; every round adds to the history, so bound the number of rounds.

**Saga.** Each step that succeeds registers its compensation; when a later step fails, the workflow runs the compensations in reverse order and fails the run.

**Child workflows.** A part with a life of its own, its own history and its own failures, runs as a child: `await cs.workflow.executeChild("Shipping", order)` waits for it as for an activity, and children started together run at once, as with `Promise.all`. The parent close policy `terminate` keeps a child from outliving its parent.

**Loops without end.** A workflow that runs for ever, such as a subscription that bills every month, continues as new every so many rounds and carries in its input what the next run needs, so that the history of each run, and the cost of each replay, stay bounded.

## The workflow contract

A workflow is published like any function. Its manifest differs from an activity's in three ways:

1. It says `"cadence": { "kind": "workflow" }`. Without it, the poller refuses to run the function as a workflow.
2. Its capabilities grant nothing. The arrays must be present, because every manifest is validated against the same schema, but the executor binds no capability API.
3. The determinism linter runs on its `function.js` and its `deps/*.js` files at publish.

The executor loads only the entry file of the bundle, so a workflow cannot import other files. The version must name a role of the poller in `authz.invoke_cadence_roles`, as an activity's does (`--invoke-cadence-roles role:cadence`).

Workflows run in cs-js only.

## Versions and replay

Versions are immutable, but the poller resolves the workflow type through the binding's `activity_map` on every decision task. When the reference names an alias, moving the alias moves running runs too: their next decision task replays their history against the new version. A new version that schedules different activities, in a different order, breaks those runs at their next decision task.

To change a workflow's decisions without breaking running runs, keep the running runs on the version they started with: map their workflow type to that version number in the binding, and map a new workflow type to the new version for the runs started from then on. The other way is to let the running runs end before the alias moves.

## Where to read next

- [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows): the workflow binding, the decision loop and its failure answers.
- [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities): activity bindings, heartbeats and cancellation.
- [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow): a workflow with parallel activities, a timer and a signal.
- [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow): a workflow from scratch on a local Cadence.
- [Determinism Linter](Development-Tools-Determinism-Linter): the publish-time check.
