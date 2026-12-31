# Programming Model: Workflows

A **workflow** is code that decides which activities run, in what order, and what to do with their results. Use one when a process has several steps, must survive restarts, or waits for hours or days.

Sous runs workflows on Cadence, a workflow service that keeps the history of every run. This page explains how a workflow runs, lists the API you write it with (`cs.workflow`), and shows how to handle failures, cancellation and new versions. [Cadence Workflows](Event-Sources-Cadence-Workflows) covers the operational side: the binding, the decision loop and its limits.

## A first workflow

A workflow is a `cs-js` function with `"cadence": { "kind": "workflow" }` in its manifest:

```js
export default async function workflow(input, ctx) {
  const result = await cs.workflow.scheduleActivity("Charge", { amount: input.amount })
  return JSON.parse(result.body)
}
```

To run it, you need:

1. The workflow function, published with a role of the Cadence poller: `--invoke-cadence-roles role:cadence`. The **Cadence poller** is the `cadence` role of `cs-server`, which takes tasks from Cadence.
2. A function for the activity type `Charge`, published with the same flag.
3. Two **worker bindings**, which tell the poller what to run for a Cadence task list: one of kind `workflow` for the workflow, and one of kind `activity` for `Charge`.
4. Something that starts a run: a function that calls [`cs.cadence.startWorkflow`](Programming-Model-Workflow-Clients), any Cadence client, or the Cadence CLI.

[Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) does all of this step by step on a local Cadence. `cs fn test` cannot run a workflow, because `cs.workflow` exists only in the poller.

## Activities and workflows

| | Activity | Workflow |
|---|---|---|
| What it is | One invocation of an ordinary function | The code that schedules activities and waits for them |
| I/O | Everything its manifest grants | None: `cs.kv`, `cs.codeq`, `cs.http` and `cs.log` do not exist |
| Runs on | An invoker | The Cadence poller, in process |
| How often its code runs | Once per attempt | From the start, at every decision |
| Runtimes | `cs-js`, `cs-python`, `cs-wasm` | `cs-js` only |

An activity sees `ctx.trigger.type` `"cadence"` and finds its input in `event.input`. See [Cadence Activities](Event-Sources-Cadence-Activities).

A workflow's only effects are **decisions**, which Cadence records in the run's history. A workflow can:

- schedule or cancel an activity;
- start or cancel a timer;
- record a value;
- start a child workflow;
- signal or cancel another run;
- set the run's search attributes;
- complete, fail or cancel the run, or continue it as new.

## Replay

Cadence does not keep a workflow's memory. It keeps the run's **history**, a list of events such as `WorkflowExecutionStarted`, `ActivityTaskCompleted`, `TimerFired` and `WorkflowExecutionSignaled`.

When the run needs a decision, Cadence sends a **decision task** with the whole history. The poller then:

1. runs your function from the start, with the run's input;
2. replays the events in order. The end of an activity settles the promise you await for it, a fired timer settles its `sleep`, and a signal settles a `waitForSignal`;
3. collects what your function does that the history does not have yet. Those are the new decisions.

A run with two activities in sequence takes three decision tasks:

| Decision task | What the function does |
|---|---|
| 1 | Runs up to the first activity and schedules it |
| 2 | Runs from the start. The first activity resolves from the history. The function schedules the second |
| 3 | Runs from the start. Both resolve, the function returns, and the run completes |

Only the history survives between decision tasks. So a process can crash between two decisions and lose nothing. It is also why a workflow must be **deterministic**: with the same history, it must make the same calls in the same order.

## Deterministic code

| For | Use | Not |
|---|---|---|
| The time | `cs.workflow.now()` | `Date.now()`, `new Date()`, `performance.now()` |
| Random numbers | `cs.workflow.random()` | `Math.random()`, `crypto.getRandomValues()` |
| Any other value that must not change between replays | `cs.workflow.sideEffect(fn)` | |
| Waiting | `cs.workflow.sleep(ms)` | `setTimeout`, `setInterval`, `setImmediate` |
| Input from outside the run | `cs.workflow.waitForSignal(name)` | |
| I/O | An activity | `fetch(` |

When the order of a loop decides what you schedule, iterate over sorted keys. The order must not depend on anything outside the history.

Two checks help you:

- **At publish**, the [Determinism Linter](Development-Tools-Determinism-Linter) rejects the calls in the last column.
- **At replay**, the poller compares some of your calls with the history and fails the decision task when they differ. [Determinism requirements](Event-Sources-Cadence-Workflows#determinism-requirements) lists what it compares.

Some changes go unseen, such as a different order of timers. You can still publish changed code safely, because a run keeps the version it started with (see [Versions and replay](#versions-and-replay)).

## The workflow API

Your function receives `(input, ctx)`:

- `input` is the run's input, decoded from JSON. An object arrives as it is, another JSON value as `{ value }`, and no input as `{}`.
- `ctx` is `{ workflow_id, run_id, workflow_type, domain, attempt }`. `attempt` counts the attempts of the decision task, from `0`.

The API is `cs.workflow`:

| Call | Does |
|---|---|
| [`scheduleActivity`](#scheduleactivityactivitytype-input-options) | Schedules an activity |
| [`executeLocalActivity`](#executelocalactivityactivitytype-input-options) | Runs a short activity inside the decision task |
| [`sleep`](#sleepms) | Waits for a durable timer |
| [`now`](#now), [`random`](#random), [`sideEffect`](#sideeffectfn) | Give values that do not change between replays |
| [`waitForSignal`](#waitforsignalname) | Waits for a signal |
| [`setQueryHandler`](#setqueryhandlerquerytype-fn) | Answers queries about the run |
| [`fail`](#failreason-details), [`canceled`](#canceleddetails), [`continueAsNew`](#continueasnewinput-options) | End the run |
| [`cancelRequested`, `isCancelRequested`](#cancelrequested-and-iscancelrequested) | Tell whether someone asked to cancel the run |
| [`executeChild`](#executechildworkflowtype-input-options) | Starts a child workflow |
| [`signalExternal`](#signalexternalworkflowid-runid-signalname-input-options), [`cancelExternal`](#cancelexternalworkflowid-runid-options) | Signal or cancel another run |
| [`searchAttributes`, `upsertSearchAttributes`](#searchattributes-and-upsertsearchattributesattributes) | Read and set the run's search attributes |

Every call that waits returns a promise. Write workflows with `async`/`await`, or return a promise from a plain function.

**Ending the run.** The value your function returns, or that its promise resolves to, completes the run, with the value as JSON. `fail`, `canceled` and `continueAsNew` end the run by throwing an error. If you catch that error and do not throw it again, the run does not end.

**Logging.** `console.log` and `console.error` work, but Sous does not store or send their lines anywhere.

### `scheduleActivity(activityType, input, options)`

Schedules an activity and returns a promise of its result, decoded from JSON. For a Sous activity, that is the function's response, `{ statusCode, headers, body }`, with your data in `body`. `input` is sent as JSON.

The activities of a run get the IDs `act-0`, `act-1`, ... in the order you schedule them. `cs.cadence.scheduleActivity` is an older name of the same call.

| Option | Meaning |
|---|---|
| `taskList` | The activity's task list. Default: the workflow's. |
| `scheduleToCloseTimeoutSeconds` | How long the activity may take from scheduling to its end, retries included. |
| `scheduleToStartTimeoutSeconds` | How long it may wait for a worker. |
| `startToCloseTimeoutSeconds` | How long one attempt may run. |
| `heartbeatTimeoutSeconds` | How long the activity may go without a heartbeat. Zero: it needs no heartbeats. |
| `retryPolicy` | `{ initialIntervalSeconds, backoffCoefficient, maximumIntervalSeconds, maximumAttempts, nonRetriableErrorReasons, expirationIntervalSeconds }`. Without it, Cadence does not retry the activity. |
| `waitForCancellation` | What the promise does after you cancel the activity. `false` (the default) rejects it at once. `true` settles it by how the activity ends. See [Canceling an activity](#canceling-an-activity). |

Without `scheduleToCloseTimeoutSeconds`, `scheduleToStartTimeoutSeconds` and `startToCloseTimeoutSeconds` each default to five minutes.

When the activity does not complete, the promise rejects with an `Error` that has these properties:

| Property | Value |
|---|---|
| `activityId` | `act-<n>` |
| `activityType` | The type you scheduled. |
| `kind` | `"failed"`, `"timedOut"` or `"canceled"`. |
| `reason` | For `failed`, the worker's reason. A Sous activity gives `"error"`, `"timeout"`, `"codec_encode_failed"` or a [resolution reason](Event-Sources-Cadence-Activities#resolution) such as `"role_missing"`. For `timedOut`, the timeout: `"START_TO_CLOSE"`, `"SCHEDULE_TO_START"`, `"SCHEDULE_TO_CLOSE"` or `"HEARTBEAT"`. For `canceled`, `"canceled"`. |
| `details` | The details, decoded from JSON. For a Sous function that failed, the invocation's error, `{ type, message }`. |

The promise has the method `cancel()` (see [Canceling an activity](#canceling-an-activity)).

### `executeLocalActivity(activityType, input, options)`

Runs a **local activity**: the poller invokes the function itself, inside the current decision task, and Cadence schedules nothing. The promise resolves to the same shape as `scheduleActivity`, `{ statusCode, headers, body }` for a Sous function.

```js
export default async function order(input, ctx) {
  const rate = await cs.workflow.executeLocalActivity("LookupRate", { currency: input.currency }, { startToCloseTimeoutSeconds: 2 })
  const charged = await cs.workflow.scheduleActivity("Charge", { amount: input.amount * JSON.parse(rate.body).rate })
  return JSON.parse(charged.body)
}
```

#### Local activity or activity

| | `executeLocalActivity` | `scheduleActivity` |
|---|---|---|
| Use it for | Short work that ends well within the decision task timeout: a lookup, a validation, a small write | Work that may take more than a few seconds, needs retries, heartbeats or cancellation, or runs on a worker that is not Sous |
| Cost | One history event and no task | An activity task, one more decision task and six history events |
| Cancel, retry policy, heartbeats | None | Yes |
| When no worker serves it | Fails at once | Waits for a worker |

#### Which function runs

It is the function that `scheduleActivity` would run for the same activity type and task list: the one that the activity binding of that task list, in the run's domain, maps the type to. The binding's codecs apply. The function runs on an invoker and sees `ctx.trigger.source.activityId` `local-<n>` and `ctx.trigger.source.local` `true`.

A new or changed binding counts from the poller's next refresh (`cs_cadence_poller.refresh_seconds`).

#### Options and time limit

| Option | Meaning |
|---|---|
| `taskList` | The task list whose activity binding maps the activity type. Default: the workflow's. |
| `startToCloseTimeoutSeconds` | How long the function may run. |

The options `retryPolicy`, `heartbeatTimeoutSeconds`, `scheduleToCloseTimeoutSeconds`, `scheduleToStartTimeoutSeconds` and `waitForCancellation` do not apply. If you pass one, the call throws a `TypeError` that names it, and nothing runs.

The function must end by the earliest of:

- its own timeout;
- `startToCloseTimeoutSeconds`;
- the end of the decision task, less a margin. The margin is a fifth of the decision task timeout, two seconds at most. The timeout is the one the run was started with, counted from when the poller took the task.

With a decision task timeout of ten seconds, the local activities of each decision task have eight.

#### When it fails

The promise rejects with an `Error` like that of an activity:

| Property | Value |
|---|---|
| `activityId` | `local-<n>` |
| `activityType` | The type you asked for. |
| `kind` | `"failed"` or `"timedOut"`. |
| `reason` | For `failed`: `"error"` when the function threw or could not run, `"codec_encode_failed"`, or a resolution reason such as `"role_missing"`. It is `"mapping_not_found"` when no activity binding of the task list maps the type. For `timedOut`: `"START_TO_CLOSE"`, whichever limit passed. |
| `details` | For `failed`, as for an activity. None for `timedOut`. |

#### What to know

- **Parallel calls run at once.** One that you ask for after a result runs in the same decision task.
- **To retry, call it again**, after a `sleep` if it should wait. Each try is a new local activity.
- **Heartbeats do nothing.** `cs.cadence.heartbeat` returns at once, and nothing extends the decision task.
- **Replays do not run it again.** The outcome, a result or a failure, is in the history as a `MarkerRecorded` event named `LocalActivity`.
- **Await what you start.** When your function ends, local activities that have not started do not run. One that is running goes on to its end, and its outcome is lost.
- **Queries never run one.**
- **Make it safe to run twice.** If the decision task fails or times out, the next attempt asks for the local activity again. When its activation finished, the invoker returns the recorded outcome and does not run the function. When it did not finish, for example because its process died, the function runs again.

### `sleep(ms)`

Returns a promise that resolves when a Cadence timer fires. The duration is rounded up to whole seconds, and is at least one second. Timers get the IDs `timer-0`, `timer-1`, ...

The promise has the method `cancel()` (see [Canceling a timer](#canceling-a-timer)).

### `now()`

Returns the workflow's time, in milliseconds since the epoch. It is the time of the decision task in which the workflow first reached that point, so every replay reads the same value.

### `random()`

Returns a number in `[0, 1)`. The generator is seeded with the run ID, so every replay of a run draws the same numbers.

### `sideEffect(fn)`

Calls `fn` the first time the workflow reaches this point, records the value as JSON in the history (a `MarkerRecorded` event named `SideEffect`) and returns it. Replays read the recorded value and do not call `fn`.

`fn` must return its value, not a promise. The linter still flags a banned call inside `fn`. Mark that line with `cs-determinism-allow` (see [Determinism Linter](Development-Tools-Determinism-Linter#how-false-positives-are-handled)).

### `waitForSignal(name)`

Returns a promise of the input of the run's next signal of that name, decoded from JSON. Signals that arrive before you wait are kept in order, and each wait takes the next one.

### `setQueryHandler(queryType, fn)`

Answers the queries of type `queryType` with what `fn` returns, as JSON. `fn` receives the query's arguments, decoded from JSON. A **query** lets a client read a run's state without changing it.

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

Sous replays the history first and then calls the handler, so the answer reflects the run after its last event.

- A later call for the same type replaces `fn`.
- Types that start with `__` belong to Cadence. Setting one throws a `TypeError`. Every workflow answers `__stack_trace`, the query of `cadence workflow stack`, with what the run waits for.
- A handler must answer at once and change nothing. It may call only `now`, `random`, `setQueryHandler`, `isCancelRequested` and `searchAttributes`. Any other call of `cs.workflow` throws a `TypeError`.
- A query fails, and its client gets the reason, when the run has no handler for the type, or when the handler throws or returns a promise that rejects or has not settled.

[Queries](Event-Sources-Cadence-Workflows#queries) describes how queries reach the poller.

### `fail(reason, details)`

Ends the run as failed, with `reason` and `details` (as JSON). Without a `reason`, it is `workflow failed`.

### `canceled(details)`

Ends the run as canceled, with `details` (as JSON), whether or not someone asked to cancel it.

### `cancelRequested()` and `isCancelRequested()`

`cancelRequested()` returns a promise that resolves with `{ cause, identity }`, why and who, once someone asks Cadence to cancel the run. `isCancelRequested()` returns whether someone has asked, at this point of the replay. See [Canceling the run](#canceling-the-run).

### `executeChild(workflowType, input, options)`

Starts a **child workflow**, a separate run whose end Cadence reports to this one. It returns a promise of the child's result, decoded from JSON. `input` is sent as JSON. The child can be any Cadence workflow. A Sous child needs a workflow binding on its task list.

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

| Option | Meaning |
|---|---|
| `workflowId` | The child's workflow ID. Default: `<runId>-child-<n>`, with the parent's run ID. |
| `domain` | The child's domain. Default: the run's. See [Domains](#domains). |
| `taskList` | The child's task list. Default: the run's. |
| `executionStartToCloseTimeoutSeconds` | How long the child's run may take. Default: the run's. |
| `taskStartToCloseTimeoutSeconds` | How long each decision task of the child may take. Default: the run's. |
| `parentClosePolicy` | What happens to the child when the parent closes first: `"terminate"` (the default), `"requestCancel"` or `"abandon"`. |
| `workflowIdReusePolicy` | Whether the child may use the workflow ID of an earlier run: `"allowDuplicateFailedOnly"`, `"allowDuplicate"`, `"rejectDuplicate"` or `"terminateIfRunning"`. Default: Cadence's, `allowDuplicateFailedOnly`. |
| `retryPolicy` | How Cadence retries the child when it fails, written as for an activity. Without it, Cadence does not retry. |
| `cronSchedule` | A cron schedule on which Cadence starts the child again. |
| `searchAttributes` | The [search attributes](#search-attributes) the child starts with. Default: none. A child does not inherit its parent's. |

"The run's" values are those the parent started with.

The promise has three more members:

| Member | Meaning |
|---|---|
| `started` | A promise of `{ workflowId, runId }`, which resolves when the child has started. |
| `signal(name, input)` | Signals the child once it has started. Resolves when Cadence has delivered the signal. |
| `cancel()` | Asks Cadence to cancel the child once it has started. Resolves when Cadence has recorded the request in the child. The child decides how it ends. |

When the child does not complete, the result promise rejects with an `Error` that has these properties:

| Property | Value |
|---|---|
| `workflowId`, `runId` | The child. `runId` is empty when the child did not start. |
| `workflowType` | The type you started. |
| `kind` | `"startFailed"`, `"failed"`, `"canceled"`, `"timedOut"` or `"terminated"`. |
| `reason` | For `startFailed`, Cadence's cause: `"WORKFLOW_ALREADY_RUNNING"` when an open run has the child's workflow ID. For `failed`, the reason the child gave, for example to `cs.workflow.fail`. For `timedOut`, `"START_TO_CLOSE"`. For `canceled` and `terminated`, the same as `kind`. |
| `details` | What the child gave with its failure or its cancellation, decoded from JSON. |

When the child cannot start, `started`, `signal` and `cancel` reject with the same `Error`.

### `signalExternal(workflowId, runId, signalName, input, options)`

Sends the signal `signalName`, with `input` as JSON, to another run. The promise resolves when Cadence has delivered it. An empty `runId` means the current run of `workflowId`. `options.domain` names that run's domain (see [Domains](#domains)). Default: the run's own.

When Cadence cannot deliver the signal, the promise rejects with an `Error` that has `workflowId`, `runId`, `signalName`, `kind` (`"failed"`) and `reason`. The reason is `"UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION"` when the run does not exist, and `"WORKFLOW_ALREADY_COMPLETED"` when it has closed.

### `cancelExternal(workflowId, runId, options)`

Asks Cadence to cancel another run. The promise resolves when Cadence has recorded the request in that run, which then decides how it ends. `runId` and `options.domain` work as for `signalExternal`.

When Cadence cannot deliver the request, the promise rejects with an `Error` that has `workflowId`, `runId`, `kind` (`"failed"`) and `reason`, Cadence's cause.

### `continueAsNew(input, options)`

Closes the run and starts a new one under the same workflow ID, with `input` (as JSON) and an empty history. Use it in workflows that run without end, so that the history, and the cost of each replay, stay small.

| Option | Default |
|---|---|
| `workflowType`, `taskList`, `executionStartToCloseTimeoutSeconds`, `taskStartToCloseTimeoutSeconds` | Those the run started with. |
| `searchAttributes` | The run's current ones, including those the workflow set. An object you pass replaces them all, and an empty object leaves the new run with none. |

### `searchAttributes()` and `upsertSearchAttributes(attributes)`

`searchAttributes()` returns the run's search attributes at this point of the replay, as a new object: those the run started with and those you have set since.

`upsertSearchAttributes(attributes)` sets the attributes you name and leaves the others as they are. `attributes` is an object with at least one attribute name. Anything else, including an empty object, throws a `TypeError`. A value of `null` does not remove an attribute: Cadence keeps it as `null`.

```js
export default async function order(input, ctx) {
  cs.workflow.upsertSearchAttributes({ CustomKeywordField: "charging", CustomIntField: input.items.length })
  await cs.workflow.scheduleActivity("Charge", { amount: input.amount })
  cs.workflow.upsertSearchAttributes({ CustomKeywordField: "charged" })
  return cs.workflow.searchAttributes()
}
```

### Search attributes

**Search attributes** are names with values that Cadence indexes a run by, so that you can find it later. A run gets them from:

- its start: the `searchAttributes` of [`cs.cadence.startWorkflow`](Programming-Model-Workflow-Clients), of `executeChild`, or of the run it continues;
- its own code: `upsertSearchAttributes`.

Cadence accepts only the names registered in its cluster, each with a value of the right type. A cluster has these by default:

| Name | Value |
|---|---|
| `CustomKeywordField` | A string, which a query matches whole. |
| `CustomStringField` | A string, which a query matches by its words. |
| `CustomIntField` | An integer. |
| `CustomDoubleField` | A number. |
| `CustomBoolField` | `true` or `false`. |
| `CustomDatetimeField` | A string in RFC 3339, such as `"2026-05-01T12:00:00Z"`. |

An array of values of the type is accepted too. A Cadence operator can register other names.

**A wrong attribute blocks the run.** Cadence checks an upsert after your function has run, so you cannot catch the error. It rejects a name that is not registered, a name it reserves, such as `WorkflowType`, and a value of the wrong type. It then records a `DecisionTaskFailed` event with the cause `BAD_SEARCH_ATTRIBUTES` and a message such as `NoSuchField is not a valid search attribute key`. None of that task's decisions are recorded, and Cadence schedules it again, as after a bug (see [Failures](#failures)). For `continueAsNew`, the cause is `BAD_CONTINUE_AS_NEW_ATTRIBUTES`.

A workflow cannot search for runs, and cannot read or set a run's memo. [Cadence Workflows](Event-Sources-Cadence-Workflows#search-attributes) shows how to list the registered names and how to find runs with Cadence's tools.

### Domains

A Cadence **domain** is what keeps workflows apart from each other. `executeChild`, `signalExternal` and `cancelExternal` can name a domain other than the run's only when your tenant owns it. An operator assigns domains in `cs_cadence_poller.tenant_domains` ([Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). Any other domain throws a `TypeError`. The run's own domain is always allowed.

## Failures

A decision task or a run can end in four ways:

| How | What your function does | Result |
|---|---|---|
| The run completes | Returns | The run closes as completed, with the value |
| The run fails | Calls `cs.workflow.fail(reason, details)` | The run closes as failed. Use it when failure is the outcome, such as an order that was not approved |
| The run is canceled | Calls `cs.workflow.canceled(details)` | The run closes as canceled |
| The decision task fails | Throws anything else, contradicts the history, or passes a [limit](Event-Sources-Cadence-Workflows#limits) | The run stays open, and Cadence schedules the decision task again |

A failed decision task is the result of a bug. Cadence records `DecisionTaskFailed`, and the run stays where it was until a decision succeeds, someone terminates it, or its execution timeout ends it.

To fix the bug, publish a new version. The fix reaches runs that start later, and runs that have not completed their first decision. For any other run, [reset it](#versions-and-replay).

### Handle activity failures

An activity or a local activity that fails rejects its promise. If you do not catch the rejection, the decision task fails, and fails again at every retry, because each replay rejects the same way. Catch the failures you expect and decide what follows:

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

- Cadence retries an activity by the `retryPolicy` you give it. Sous never retries one itself. The workflow sees only the outcome of the last attempt.
- A Sous activity fails only when its function throws, passes its timeout or cannot run. A function that returns `statusCode` 500 **completes** its activity, so check `statusCode` in the result.

## Cancellation

A cancel takes effect at the point where your function calls it. Events that the history holds after that point do not change it, so every replay cancels the same things.

### Canceling a timer

Call `cancel()` on the promise that `sleep` returned. The promise rejects at once with an `Error` whose `kind` is `"canceled"` and whose `timerId` names the timer. If you await a canceled timer without a `catch`, the decision task fails.

```js
export default async function reminder(input, ctx) {
  const deadline = cs.workflow.sleep(24 * 3600 * 1000)
  const answer = await Promise.race([cs.workflow.waitForSignal("answer"), deadline.then(() => null)])
  deadline.cancel()
  if (answer === null) cs.workflow.fail("no_answer", {})
  return answer
}
```

A timer canceled in the decision task that starts it never starts. A cancel after the timer fired, or a second cancel, does nothing.

### Canceling an activity

Call `cancel()` on the promise that `scheduleActivity` returned. What happens depends on where the activity is:

| The activity | Effect of `cancel()` |
|---|---|
| Was scheduled in the same decision task | It is never scheduled, and the promise rejects at once |
| Has not been started by a worker | Cadence cancels it at once |
| Is running | A Sous function learns of it from its next heartbeat, which throws `CS_CADENCE_CANCELED` (see [Cancellation](Event-Sources-Cadence-Activities#cancellation)). A function that sends no heartbeats runs to its end |
| Has ended, or was canceled before | Nothing |

The option `waitForCancellation` of `scheduleActivity` decides when the promise settles:

- `false`, the default: it rejects at once with `kind` and `reason` `"canceled"` and no `details`. How the activity ends does not reach the workflow.
- `true`: it settles by how the activity ends. It rejects with `kind` `"canceled"` and the details of the cancellation when the activity ends canceled. It resolves, or rejects with `"failed"` or `"timedOut"`, when the activity completes, fails or times out first.

This workflow asks several mirrors, takes the first answer, cancels the other activities and waits until they have ended:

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

Someone outside the run asks Cadence to cancel it: a function with [`cs.cadence.cancelWorkflow`](Programming-Model-Workflow-Clients), any Cadence client, or the Cadence CLI. The request does not stop the run. Your workflow sees it and decides what to do:

1. Learn of the request, with `cancelRequested()` or `isCancelRequested()`.
2. Cancel what you started, and run the activities that clean up.
3. End the run with `cs.workflow.canceled(details)`. You can also complete or fail it instead.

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

A workflow that ignores the request goes on as if nobody had asked.

## Composition patterns

- **Sequence.** Await one activity, then schedule the next with its result.
- **Parallel activities.** `Promise.all` schedules every activity in the same decision task and waits for all of them. When one rejects, `Promise.all` rejects, but the others keep running unless you cancel them.

  ```js
  const [stock, price] = await Promise.all([
    cs.workflow.scheduleActivity("ReserveStock", { orderId: input.orderId }),
    cs.workflow.scheduleActivity("PriceOrder", { orderId: input.orderId }),
  ])
  ```

- **Durable wait.** `await cs.workflow.sleep(24 * 3600 * 1000)` waits for a day, and no process holds the run meanwhile.
- **Human in the loop.** `await cs.workflow.waitForSignal("approve")` waits until someone signals the run.
- **Polling.** Loop over an activity and a `sleep` until an outside system is done. Every round adds to the history, so limit the number of rounds.
- **Saga.** Register a compensation for each step that succeeds. When a later step fails, run the compensations in reverse order and fail the run.
- **Child workflows.** Give a part its own history and its own failures with `await cs.workflow.executeChild("Shipping", order)`. Start several at once with `Promise.all`. The parent close policy `terminate` stops a child from outliving its parent.
- **Endless loops.** Continue as new every so many rounds, and carry in the input what the next run needs.

## The workflow contract

You publish a workflow like any function. Its manifest and its code follow these rules:

- The manifest has `"cadence": { "kind": "workflow" }`. Without it, the poller refuses to run the function as a workflow.
- The manifest still needs the `capabilities` block, because every manifest does, but it grants a workflow nothing. Leave its lists empty.
- The manifest's `limits` do not apply. The poller has [its own limits](Event-Sources-Cadence-Workflows#limits).
- The version names a role of the poller in `authz.invoke_cadence_roles`. Set it with `--invoke-cadence-roles role:cadence` when you publish.
- All the code is in one file, `function.js`. The poller loads only the entry file, so a workflow cannot import other files.
- The code passes the determinism linter, which scans `function.js` and the `deps/*.js` files of the upload.

[The workflow function](Event-Sources-Cadence-Workflows#the-workflow-function) shows a complete manifest.

## Versions and replay

A run keeps the version it started with. Its first decision records the version, and every later decision task and query replays against it. So you can publish a version that schedules different activities, or move an alias, without breaking the runs in progress.

A new run uses the version that the binding names when it starts. That includes a run that continues as new.

To move a run in progress to a new version, for example to fix a run whose decisions fail, reset it to its first decision with the Cadence CLI:

```bash
cadence workflow reset --workflow_id <id> --reset_type FirstDecisionCompleted --reason <why>
```

> **Warning:** The new run does not remember the activities that already ended. It schedules them again, and they run again.

The reset ends the old run and starts a new one, with the same workflow ID and the same input. Signals that the old run received after its first decision are sent to the new run too, unless you pass `--skip_signal_reapply`.

[Versions of a run](Event-Sources-Cadence-Workflows#versions-of-a-run) describes what the poller checks before it runs a version.

## Next steps

- [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow): write and run a workflow on a local Cadence.
- [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow): parallel activities, a timer and a signal in one workflow.
- [Workflow Clients](Programming-Model-Workflow-Clients): start a workflow, and talk to its runs, from a function.
- [Cadence Workflows](Event-Sources-Cadence-Workflows): bind a workflow to a task list, and find out why a decision fails.
- [Cadence Activities](Event-Sources-Cadence-Activities): bind activities, send heartbeats and handle cancellation.
