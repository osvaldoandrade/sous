# Programming Model: Workflows

A workflow is the code that decides which activities run, in what order, and what to do with their results. Sous runs workflows on Cadence: Cadence keeps the state of each run as a history of events, and Sous replays the workflow function against that history whenever the run needs a decision. A run can wait for hours or days, outlive restarts of every Sous process, and go on where it stopped.

A Sous workflow is a cs-js function published with `"cadence": { "kind": "workflow" }` in its manifest. The Cadence poller (the `cadence` role of `cs-server`) runs it for the decision tasks of a workflow binding, in process. Its activities are ordinary Sous functions, which the poller hands to an invoker for the activity tasks of an activity binding. [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows) describes the bindings and the decision loop; this page describes the model and the API.

## Activities and workflows

An **activity** is one invocation of a function: it may perform I/O, use every capability its manifest grants, take long, fail and be retried. From the function's point of view it is an invocation like any other, with `ctx.trigger.type` `"cadence"` and the input in `event.input`. See [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities).

A **workflow** performs no I/O. It schedules activities, waits for timers and signals, and returns a result. Its only effects are decisions that Cadence records in the history: schedule or cancel this activity, start or cancel this timer, record this value, complete, fail or cancel the run. The workflow executor binds no `cs.kv`, `cs.codeq`, `cs.http` or `cs.log`; the work that touches the world is done by activities.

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

A query is answered once the history is replayed, by the handlers the replay set, from the state it left: the run as it stands after the last event Cadence sent with the query. A handler answers at once and changes nothing in the run: in a handler, every function of `cs.workflow` but `now`, `random` and `setQueryHandler` throws a `TypeError`, because it would decide or wait. A query fails, and its client gets the reason as the error of its query, when the run has no handler for its type, or when the handler throws or returns a promise that rejects or has not settled. Every workflow answers `__stack_trace`, the query of `cadence workflow stack`, with what it waits for. [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows#queries) describes how queries reach the poller.

### `fail(reason, details)`

Throws an error that, when the workflow function ends with it, closes the run as failed, with `reason` and `details` (as JSON). A `catch` that swallows it also swallows the failure.

### `cancelRequested()`

Returns a promise that resolves once someone asks Cadence to cancel the run, with `{ cause, identity }`: why, and who asked. See [Canceling the run](#canceling-the-run).

### `isCancelRequested()`

Whether someone asked to cancel the run, at the point of the replay where the function calls it.

### `canceled(details)`

Throws an error that, when the workflow function ends with it, closes the run as canceled, with `details` (as JSON), whether or not someone asked to cancel it. A `catch` that swallows it also swallows the cancellation.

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

A workflow can end a decision task, or a run, in four ways, and they mean different things.

**Completing.** The function returns: the run completes with the value.

**Failing the run.** The function calls `cs.workflow.fail(reason, details)` and does not catch it: the run closes as failed. This is the way to end a run whose outcome is a failure, such as an order that was not approved.

**Canceling the run.** The function calls `cs.workflow.canceled(details)` and does not catch it: the run closes as canceled. This is the way to end a run that someone asked to cancel (see [Canceling the run](#canceling-the-run)).

**Failing the decision task.** The function throws or rejects with anything else, the history contradicts it, or it passes the executor's limits (10,000 API calls, 5 seconds a run). The poller answers `RespondDecisionTaskFailed`, Cadence records `DecisionTaskFailed`, and schedules the decision task again. The run does not close: it stays where it was until a decision succeeds, someone terminates it, or its execution timeout ends it. This is the answer to a bug. A new version of the workflow fixes the runs that start after it, and a run whose first decision fails; a run that completed its first decision keeps its version (see [Versions and replay](#versions-and-replay)), and is terminated and started again.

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

## The workflow contract

A workflow is published like any function. Its manifest differs from an activity's in three ways:

1. It says `"cadence": { "kind": "workflow" }`. Without it, the poller refuses to run the function as a workflow.
2. Its capabilities grant nothing. The arrays must be present, because every manifest is validated against the same schema, but the executor binds no capability API.
3. The determinism linter runs on its `function.js` and its `deps/*.js` files at publish.

The executor loads only the entry file of the bundle, so a workflow cannot import other files. The version must name a role of the poller in `authz.invoke_cadence_roles`, as an activity's does (`--invoke-cadence-roles role:cadence`).

Workflows run in cs-js only.

## Versions and replay

Versions are immutable, and a run keeps the version it started with. The first decision of a run records the version of the workflow function that ran, in a `SousVersion` marker of its history; every later decision task and query of the run replays the history against that version, whatever the binding's `activity_map` names then. Moving an alias, or publishing a new version under it, changes nothing for the runs already started: a new version that schedules different activities, in a different order, does not break them.

A new run takes the version the binding names when it starts: a new start, or a run that continues as new. To move running runs to a new version, let them end, or terminate them and start them again. A run that started before Sous recorded the marker has none, and runs the version the binding names at each decision task. [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows#versions-of-a-run) describes the checks of the version of a run.

## Where to read next

- [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows): the workflow binding, the decision loop and its failure answers.
- [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities): activity bindings, heartbeats and cancellation.
- [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow): a workflow with parallel activities, a timer and a signal.
- [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow): a workflow from scratch on a local Cadence.
- [Determinism Linter](Development-Tools-Determinism-Linter): the publish-time check.
