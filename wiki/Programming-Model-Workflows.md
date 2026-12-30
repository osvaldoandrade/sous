# Programming Model: Workflows

A workflow is the code that decides which activities run, in what order, and what to do with their results. Sous runs workflows on Cadence: Cadence keeps the state of each run as a history of events, and Sous replays the workflow function against that history whenever the run needs a decision. A run can wait for hours or days, outlive restarts of every Sous process, and go on where it stopped.

A Sous workflow is a cs-js function published with `"cadence": { "kind": "workflow" }` in its manifest. The Cadence poller (the `cadence` role of `cs-server`) runs it for the decision tasks of a workflow binding, in process. Its activities are ordinary Sous functions, which the poller hands to an invoker for the activity tasks of an activity binding. [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows) describes the bindings and the decision loop; this page describes the model and the API.

## Activities and workflows

An **activity** is one invocation of a function: it may perform I/O, use every capability its manifest grants, take long, fail and be retried. From the function's point of view it is an invocation like any other, with `ctx.trigger.type` `"cadence"` and the input in `event.input`. See [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities).

A **workflow** performs no I/O. It schedules activities, waits for timers and signals, and returns a result. Its only effects are decisions that Cadence records in the history: schedule or cancel this activity, start or cancel this timer, record this value, start this child workflow, signal or cancel that run, set these search attributes of the run, complete, fail or cancel the run, or continue it as new. The workflow executor binds no `cs.kv`, `cs.codeq`, `cs.http` or `cs.log`; the work that touches the world is done by activities.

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
| `waitForCancellation` | Once the workflow canceled the activity, `false` (the default) rejects the promise at once, and `true` settles it by how the activity ends. See [Canceling an activity](#canceling-an-activity). |

An activity scheduled with none of the timeouts gets five minutes to start and five to run.

When the activity does not complete, the promise rejects with an `Error` whose message names the activity, and which has these properties:

| Property | Value |
|---|---|
| `activityId` | `act-<n>` |
| `activityType` | The type scheduled. |
| `kind` | `"failed"`, `"timedOut"` or `"canceled"`. |
| `reason` | For `failed`, the reason the worker gave: for a Sous activity `"error"`, `"timeout"`, or a resolution reason such as `"role_missing"`. For `timedOut`, the timeout: `"START_TO_CLOSE"`, `"SCHEDULE_TO_START"`, `"SCHEDULE_TO_CLOSE"` or `"HEARTBEAT"`. For `canceled`, `"canceled"`. |
| `details` | The details, decoded from JSON. For a Sous activity that failed, the invocation's error, `{ type, message }`. |

The promise has the method `cancel()`, which cancels the activity (see [Canceling an activity](#canceling-an-activity)).

### `executeLocalActivity(activityType, input, options)`

Runs an activity as a local activity and returns a promise of its result, shaped as the result of `scheduleActivity`: for a Sous function its response, `{ statusCode, headers, body }`. Cadence schedules nothing for a local activity: the poller that runs the decision task invokes the function itself, while the task is open, and the task records the outcome in the history, in a `MarkerRecorded` event named `LocalActivity`. A replay settles the promise from the marker, at the point of the history where the marker is, and does not run the function again.

The function is the one a `scheduleActivity` with the same activity type and task list would run: the one that the activity binding of that task list, in the run's domain, maps the type to, with that binding's codecs. It runs on an invoker, as the function of any activity does, and sees `ctx.trigger.source.activityId` `local-<n>` and `ctx.trigger.source.local` `true`. `input` is sent as JSON. The local activities of a run get the IDs `local-0`, `local-1`, ... in the order the function asks for them.

`options` may hold:

| Option | Meaning |
|---|---|
| `taskList` | The task list whose activity binding maps the activity type. Default: the workflow's. |
| `startToCloseTimeoutSeconds` | How long the function may run. |

A local activity ends within its decision task. Its function must end by the earliest of three times: its own timeout, `startToCloseTimeoutSeconds`, and the time the decision task leaves. A decision task has the timeout the run was started with (`TaskStartToCloseTimeout`), counted from the moment the poller took the task; a fifth of it, two seconds at most, is kept to answer Cadence, and the local activities have the rest. A run started with a decision task timeout of ten seconds leaves the local activities of each decision task eight.

When the local activity does not complete, the promise rejects with the `Error` of an activity, whose message names the local activity:

| Property | Value |
|---|---|
| `activityId` | `local-<n>` |
| `activityType` | The type asked for. |
| `kind` | `"failed"` or `"timedOut"`. |
| `reason` | For `failed`, what an activity gets: `"error"` when the function threw or could not be run, or a resolution reason such as `"role_missing"`, or `"mapping_not_found"` when no activity binding of the task list maps the type. For `timedOut`, `"START_TO_CLOSE"`: the function did not end in the time above, whichever of the three times came first. |
| `details` | For `failed`, as for an activity: the invocation's error, `{ type, message }`. None for `timedOut`. |

The marker records a failure as it records a result, so a replay rejects the same way.

```js
export default async function order(input, ctx) {
  const rate = await cs.workflow.executeLocalActivity("LookupRate", { currency: input.currency }, { startToCloseTimeoutSeconds: 2 })
  const charged = await cs.workflow.scheduleActivity("Charge", { amount: input.amount * JSON.parse(rate.body).rate })
  return JSON.parse(charged.body)
}
```

The local activities a function asks for together run at once, and each records its marker when it ends, ahead of the decisions the function makes with its result. One that the function asks for after a result runs in the same decision task.

What a local activity does not have:

- **No `cancel()`.** Its promise settles by how the function ends.
- **No retry policy.** The function runs once. A workflow that wants another try asks again, after a `sleep` when it should wait; each try is a local activity of its own.
- **No heartbeat.** `cs.cadence.heartbeat` does nothing in a function that runs as a local activity, and nothing extends the decision task.
- **No waiting for a worker.** A scheduled activity waits until a worker takes it. A local activity fails at once when the poller polls no activity binding of its task list, or when that binding does not map the type. A binding created or changed counts from the poller's next refresh on (`cs_cadence_poller.refresh_seconds`).

The options of `scheduleActivity` that stand for these (`retryPolicy`, `heartbeatTimeoutSeconds`, `scheduleToCloseTimeoutSeconds`, `scheduleToStartTimeoutSeconds` and `waitForCancellation`) are refused: `executeLocalActivity` throws a `TypeError` that names the option, and nothing runs.

A function that returns, fails the run or continues it as new leaves behind the local activities it asked for and did not await: those not started are not run, and one that runs goes on to its end with nobody to take its outcome. A query runs none.

When a decision task fails or times out after a local activity ended, nothing of it is in the history, and the next attempt asks for the local activity again. The invoker then answers from the record of the activation, which the run, the ID, the activity type, the task list and the input name, and does not run the function a second time. A function whose activation did not finish, because its process died, does run again: write it, like any activity, so that running it twice does no harm.

#### Local activity or activity

A scheduled activity costs an activity task, one more decision task and six events of the history: `ActivityTaskScheduled`, `ActivityTaskStarted` and `ActivityTaskCompleted`, and the three events of the decision task that takes the result. A local activity costs one event and no task, and the workflow goes on in the same decision task.

Use a local activity for short work: a lookup, a validation, a small write, anything that ends well within the decision task timeout. Use `scheduleActivity` when the work may take longer than a few seconds, when Cadence should retry it, when it sends heartbeats or must be cancelable, or when a worker that is not Sous runs it.

### `sleep(ms)`

Returns a promise that resolves when a Cadence timer fires. The duration is rounded up to whole seconds, and is at least one second. Timers get the IDs `timer-0`, `timer-1`, ...

The promise has the method `cancel()`, which cancels the timer (see [Canceling a timer](#canceling-a-timer)).

### `now()`

The workflow's time, in milliseconds since the epoch. It is the time of the decision task in which the workflow first reached that point, so every replay reads the same value. Use it instead of `Date.now()`.

### `random()`

A number in `[0, 1)`, from a generator seeded by the run ID: every replay of a run draws the same numbers. Use it instead of `Math.random()`.

### `sideEffect(fn)`

Calls `fn` the first time the workflow reaches this point, records the value it returns, as JSON, in a `MarkerRecorded` event named `SideEffect`, and returns it. Replays read the recorded value and do not call `fn`. `fn` must return its value, not a promise. The linter still flags a banned API inside `fn`; mark such a line with `cs-determinism-allow` (see [Determinism Linter](Development-Tools-Determinism-Linter#how-false-positives-are-handled)).

### `waitForSignal(name)`

Returns a promise of the input, decoded from JSON, of the next signal of that name the run receives. Signals that arrive before the workflow waits for them are kept, in order, and each wait takes the next one.

### `setQueryHandler(queryType, fn)`

Answers the queries of `queryType` with what `fn` returns for the arguments of the query, as JSON. The arguments are decoded like the input of a signal. A later call for the same type replaces `fn`. The types that start with `__` are Cadence's: setting one throws a `TypeError`.

```js
export default async function order(input, ctx) {
  let stage = "charging"
  cs.workflow.setQueryHandler("stage", () => stage)
  await cs.workflow.scheduleActivity("Charge", { amount: input.amount })
  stage = "waiting for approval"
  await cs.workflow.waitForSignal("approve")
  stage = "approved"
  return { stage }
}
```

A query is answered once the history is replayed, by the handlers the replay set, from the state it left: the run as it stands after the last event Cadence sent with the query. A handler answers at once and changes nothing in the run: in a handler, every function of `cs.workflow` but `now`, `random`, `setQueryHandler` and `searchAttributes` throws a `TypeError`, because it would decide or wait. A query fails, and its client gets the reason as the error of its query, when the run has no handler for its type, or when the handler throws or returns a promise that rejects or has not settled. Every workflow answers `__stack_trace`, the query of `cadence workflow stack`, with what it waits for. [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows#queries) describes how queries reach the poller.

### `fail(reason, details)`

Throws an error that, when the workflow function ends with it, closes the run as failed, with `reason` and `details` (as JSON). A `catch` that swallows it also swallows the failure.

### `cancelRequested()`

Returns a promise that resolves once someone asks Cadence to cancel the run, with `{ cause, identity }`: why, and who asked. See [Canceling the run](#canceling-the-run).

### `isCancelRequested()`

Whether someone asked to cancel the run, at the point of the replay where the function calls it.

### `canceled(details)`

Throws an error that, when the workflow function ends with it, closes the run as canceled, with `details` (as JSON), whether or not someone asked to cancel it. A `catch` that swallows it also swallows the cancellation.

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
| `searchAttributes` | The search attributes the child starts with, an object of attribute names, each with its value (see [Search attributes](#search-attributes)). Default: none. A child does not take its parent's. |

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

Throws an error that, when the workflow function ends with it, closes the run and starts a new run under the same workflow ID, with `input` (as JSON) as its input. The new run has a history of its own. `options` may name another `workflowType`, `taskList`, `executionStartToCloseTimeoutSeconds` or `taskStartToCloseTimeoutSeconds` for the new run; what they leave out is the run's, as its `WorkflowExecutionStarted` event has it. The new run keeps the search attributes of the run, those it started with and those the workflow set, unless `options.searchAttributes` names others: that object takes the place of them all, and an empty one leaves the new run none (see [Search attributes](#search-attributes)). A `catch` that swallows the error also swallows the continuation.

### `searchAttributes()`

Returns the search attributes of the run at the point of the replay where the function calls it, as a new object: those the run started with, with those the workflow set up to there, each value decoded from JSON. It decides nothing, so a query handler may call it. See [Search attributes](#search-attributes).

### `upsertSearchAttributes(attributes)`

Sets the search attributes that `attributes` names, each to its value, sent as JSON, and leaves the others of the run as they are. `attributes` is an object of attribute names with one name at least; anything else, an empty object too, throws a `TypeError`. A value of `null` does not remove an attribute: Cadence keeps it as `null`.

```js
export default async function order(input, ctx) {
  cs.workflow.upsertSearchAttributes({ CustomKeywordField: "charging", CustomIntField: input.items.length })
  await cs.workflow.scheduleActivity("Charge", { amount: input.amount })
  cs.workflow.upsertSearchAttributes({ CustomKeywordField: "charged" })
  return cs.workflow.searchAttributes()
}
```

The upserts of a run are counted in the order the function makes them. A replay finds each in the history by its place and does not decide it again, and reads from the history the values it set. A history whose upsert at that place set other attribute names fails the decision task (`workflow: nondeterministic search attributes at upsert-<n>: ...`). An upsert that Cadence refuses fails the decision task too (see [Search attributes](#search-attributes)).

### Domains

Cadence knows no tenants: a domain is what it keeps apart. So a workflow may name a domain other than its run's, in `executeChild`, `signalExternal` and `cancelExternal`, only when its tenant owns that domain, as the poller's configuration says (`cs_cadence_poller.tenant_domains`, in the [Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). A call that names another domain throws a `TypeError`. The run's own domain, named or left out, is always allowed.

### Search attributes

The search attributes of a run are what Cadence indexes it by, so that runs can be found by them: attribute names, each with a value. Sous sends each value as JSON, as Cadence keeps it, and reads it back from JSON. A run starts with the search attributes its start names: the `searchAttributes` of a function's `cs.cadence.startWorkflow` ([Workflow Clients](Programming-Model-Workflow-Clients)), those of the options of `executeChild`, or those of the run it continues.

A Cadence cluster takes the names registered in it, each with a value of the type of the attribute. A cluster has these by default:

| Name | Value |
|---|---|
| `CustomKeywordField` | A string, which a query matches whole. |
| `CustomStringField` | A string, which a query matches by its words. |
| `CustomIntField` | An integer. |
| `CustomDoubleField` | A number. |
| `CustomBoolField` | `true` or `false`. |
| `CustomDatetimeField` | A string in RFC 3339, such as `"2026-05-01T12:00:00Z"`. |

An array of values of the type is taken too. An operator of Cadence registers other names; [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows#search-attributes) says how to list those of a cluster.

Cadence checks the attributes of an upsert when it takes the decision. For a name the cluster has not registered, a name Cadence keeps for itself, such as `WorkflowType`, or a value of another type than the attribute's, it fails the decision task: the history of the run has a `DecisionTaskFailed` event with the cause `BAD_SEARCH_ATTRIBUTES` and what was wrong, such as `NoSuchField is not a valid search attribute key`. The function cannot catch it, since it happens after the function ran. Cadence records none of the decisions of that task and schedules it again, so the run stays where it was, as it does for a bug (see [Failures](#failures)). The same goes for the `searchAttributes` of `continueAsNew`, with the cause `BAD_CONTINUE_AS_NEW_ATTRIBUTES`.

A workflow reads and sets search attributes; it does not find runs by them. Listing and counting runs is done with the tools of Cadence, on a Cadence with advanced visibility (see [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows#search-attributes)). The memo of a run is not part of the workflow API: a function gives it at the start and reads it in a description.

### Returning

The value the function returns, or the value its promise resolves to, closes the run as completed, with the value as JSON.

`console.log` and `console.error` are bound; the executor keeps their lines for the run and does not ship them anywhere.

## Deterministic code

Replayed against the same history, the function must schedule the same activities, timers and side effects, in the same order.

- **Time and randomness come from the API.** `cs.workflow.now()` instead of `Date.now()` or `new Date()`; `cs.workflow.random()` instead of `Math.random()`; `cs.workflow.sideEffect` for any other value that must not change between replays.
- **Waiting comes from the API.** `cs.workflow.sleep` instead of `setTimeout`; `waitForSignal` for input from outside the run.
- **I/O belongs to activities.** The executor binds no I/O. The linter also refuses a bare `fetch(`.
- **Order must not depend on anything outside the history.** Iterate over sorted keys when the order decides what is scheduled.

The [Determinism Linter](Development-Tools-Determinism-Linter) refuses the usual offenders at publish. At replay, the executor checks every activity against the history, and fails the decision task when the activity type at an ID differs from the history's; it checks a local activity against its marker the same way. Other divergences, such as a different order of timers, go unseen; a workflow that changes its decisions needs a new version that running runs do not use (see [Versions and replay](#versions-and-replay)).

## Failures

A workflow can end a decision task, or a run, in four ways, and they mean different things.

**Completing.** The function returns: the run completes with the value.

**Failing the run.** The function calls `cs.workflow.fail(reason, details)` and does not catch it: the run closes as failed. This is the way to end a run whose outcome is a failure, such as an order that was not approved.

**Canceling the run.** The function calls `cs.workflow.canceled(details)` and does not catch it: the run closes as canceled. This is the way to end a run that someone asked to cancel (see [Canceling the run](#canceling-the-run)).

**Failing the decision task.** The function throws or rejects with anything else, the history contradicts it, or it passes the executor's limits (10,000 API calls, 5 seconds of its own code a run; the time it waits for local activities does not count). The poller answers `RespondDecisionTaskFailed`, Cadence records `DecisionTaskFailed`, and schedules the decision task again. The run does not close: it stays where it was until a decision succeeds, someone terminates it, or its execution timeout ends it. This is the answer to a bug. A new version of the workflow fixes the runs that start after it, and a run whose first decision fails; a run that completed its first decision keeps its version, and moves to the fix when it is reset to its first decision (see [Versions and replay](#versions-and-replay)).

An activity that fails rejects its promise, and so does a local activity. A workflow that does not catch the rejection fails its decision task, again and again, since the replay rejects the same way each time. So a workflow catches the activity failures it expects and decides what follows:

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

## Cancellation

A cancel is decided, like every decision, at the point of the replay where the function calls it: what the history holds after that point does not change it, so every replay of the run cancels the same things.

### Canceling a timer

The promise that `sleep` returns has the method `cancel()`. It rejects the promise at once with an `Error` whose `kind` is `"canceled"` and whose `timerId` names the timer, and it cancels the timer:

- a timer whose `sleep` ran in the same decision task is never started: its `StartTimer` decision is dropped;
- a timer that Cadence started is canceled with a `CancelTimer` decision. A `TimerFired` that the history has for it after the cancel does not reach the workflow.

A cancel after the timer fired does nothing, and so does a second cancel. A canceled timer that the function awaits without a `catch` rejects the function, which fails the decision task, as an activity failure does.

```js
export default async function reminder(input, ctx) {
  const deadline = cs.workflow.sleep(24 * 3600 * 1000)
  const answer = await Promise.race([cs.workflow.waitForSignal("answer"), deadline.then(() => null)])
  deadline.cancel()
  if (answer === null) cs.workflow.fail("no_answer", {})
  return answer
}
```

### Canceling an activity

The promise that `scheduleActivity` returns has the method `cancel()`:

- an activity scheduled in the same decision task is never scheduled: its `ScheduleActivityTask` decision is dropped, and the promise rejects at once;
- an activity that Cadence scheduled is asked to cancel with a `RequestCancelActivityTask` decision. Cadence cancels at once an activity that no worker started. A Sous activity that runs learns of the cancellation from its next heartbeat, which throws `CS_CADENCE_CANCELED` (see [Cancellation](Event-Sources-Cadence-Activities#cancellation)); one that sends no heartbeats runs to its end.

The option `waitForCancellation` says what the promise of an activity asked to cancel waits for:

- `false`, the default, as in the Cadence Go client: the promise rejects at once with the `Error` of a canceled activity (`kind` and `reason` `"canceled"`, no `details`), and how the activity ends after that does not reach the workflow;
- `true`: the promise settles by how the activity ends. It rejects with `kind` `"canceled"` and the details of the cancellation when the activity ends canceled, and it resolves, or rejects with `"failed"` or `"timedOut"`, when the activity completes, fails or times out first.

A cancel after the activity ended does nothing, and so does a second cancel. This workflow asks several mirrors, takes the first answer, and cancels the other queries, waiting until they ended:

```js
export default async function search(input, ctx) {
  const queries = input.mirrors.map((mirror) => cs.workflow.scheduleActivity("Search", { mirror, q: input.q }, {
    heartbeatTimeoutSeconds: 10, waitForCancellation: true,
  }))
  const first = await Promise.any(queries)
  for (const query of queries) query.cancel()
  await Promise.allSettled(queries)
  return JSON.parse(first.body)
}
```

### Canceling the run

Someone outside the run asks Cadence to cancel it, with any Cadence client or the Cadence CLI (`RequestCancelWorkflowExecution`). Cadence records `WorkflowExecutionCancelRequested` and sends a decision task; the run goes on until the workflow ends it. The request reaches the workflow at its point of the replay:

- `cs.workflow.cancelRequested()` returns a promise that resolves with `{ cause, identity }` once the run is asked to cancel, at once when it was already;
- `cs.workflow.isCancelRequested()` says whether it was, at this point of the replay. A request that the history holds further on does not count yet, so that every replay decides what the first one did.

The workflow honors the request as it sees fit: it cancels what it started, runs the activities that clean up, and ends the run with `cs.workflow.canceled(details)`, which closes it as canceled with `details` as JSON (`CancelWorkflowExecution`). It may complete or fail the run instead. Cadence closes a run as canceled whether or not someone asked to cancel it, and so does `canceled`.

```js
export default async function order(input, ctx) {
  const reserved = await cs.workflow.scheduleActivity("Reserve", input)
  const payment = cs.workflow.scheduleActivity("Charge", input, { waitForCancellation: true })
  const first = await Promise.race([payment, cs.workflow.cancelRequested()])
  if (!cs.workflow.isCancelRequested()) return { charged: JSON.parse(first.body) }
  payment.cancel()
  await Promise.allSettled([payment])
  await cs.workflow.scheduleActivity("Release", JSON.parse(reserved.body))
  cs.workflow.canceled({ cause: first.cause })
}
```

## Composition patterns

**Sequence.** Await one activity, then schedule the next with its result.

**Parallel activities.** `Promise.all` schedules every activity in the same decision task and waits for all:

```js
const [stock, price] = await Promise.all([
  cs.workflow.scheduleActivity("ReserveStock", { orderId: input.orderId }),
  cs.workflow.scheduleActivity("PriceOrder", { orderId: input.orderId }),
])
```

When one rejects, `Promise.all` rejects with it. The other activities are not canceled unless the workflow cancels them (see [Canceling an activity](#canceling-an-activity)).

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

Versions are immutable, and a run keeps the version it started with. The first decision of a run records the version of the workflow function that ran, in a `SousVersion` marker of its history; every later decision task and query of the run replays the history against that version, whatever the binding's `activity_map` names then. Moving an alias, or publishing a new version under it, changes nothing for the runs already started: a new version that schedules different activities, in a different order, does not break them.

A new run takes the version the binding names when it starts: a new start, or a run that continues as new. To move a run that started to a new version, such as a fix for a run whose decisions fail, reset it to its first decision with Cadence's reset (`cadence workflow reset --workflow_id <id> --reset_type FirstDecisionCompleted --reason <why>`). The reset starts a new run under the same workflow ID, with the same input, whose history keeps the events before the first decision completed and none of what came after: no marker of the version, so its first decision takes the version the binding names then, and no end of an activity, so the workflow schedules its activities again and they run again. The signals the run received after that point are given to the new run too, unless the reset skips them (`--skip_signal_reapply`). A run that started before Sous recorded the marker has none, and runs the version the binding names at each decision task. [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows#versions-of-a-run) describes the checks of the version of a run.

## Where to read next

- [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows): the workflow binding, the decision loop and its failure answers.
- [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities): activity bindings, heartbeats and cancellation.
- [Workflow Clients](Programming-Model-Workflow-Clients): starting a workflow, and talking to its runs, from a function.
- [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow): a workflow with parallel activities, a timer and a signal.
- [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow): a workflow from scratch on a local Cadence.
- [Determinism Linter](Development-Tools-Determinism-Linter): the publish-time check.
