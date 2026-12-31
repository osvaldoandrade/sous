# Event Sources: Cadence Workflows

The Cadence poller runs a Sous workflow for the decision tasks of a Cadence task list. It replays the workflow function against the run's history and returns to Cadence the decisions that the function makes. The **Cadence poller** is the `cadence` role of `cs-server`.

This page covers the operational side: how to bind a workflow, what the poller does with each task, what reaches Cadence, and why a decision fails. To write a workflow, read [Programming Model: Workflows](Programming-Model-Workflows).

## Before you start

- A process runs the `cadence` role and reaches Cadence (see [How Sous reaches Cadence](Event-Sources-Cadence-Activities#how-sous-reaches-cadence)).
- An operator has given your tenant a Cadence domain in `cs_cadence_poller.tenant_domains` (see [Domains](Event-Sources-Cadence-Activities#domains)).

[Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) sets up both on your machine.

## The workflow function

A workflow is a `cs-js` function whose manifest says `"cadence": { "kind": "workflow" }`:

```json
{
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

```js
export default async function order(input, ctx) {
  const charged = await cs.workflow.scheduleActivity("Charge", { amount: input.amount })
  await cs.workflow.sleep(60000)
  const approval = await cs.workflow.waitForSignal("approve")
  return { charge: JSON.parse(charged.body), approvedBy: approval.by }
}
```

- **Capabilities** must be in the manifest and grant nothing. A workflow has no `cs.kv`, `cs.codeq`, `cs.http` or `cs.log`.
- **Limits** must be in the manifest and do not apply. The poller has [its own](#limits).

Publish it with a role of the poller:

```bash
./bin/cs fn create order-workflow
./bin/cs publish order-workflow <dir> --alias prod --invoke-cadence-roles role:cadence
```

The control plane runs the [Determinism Linter](Development-Tools-Determinism-Linter) at publish.

## The workflow binding

A **worker binding** ties a Cadence domain and task list to functions. With `"kind": "workflow"`, the poller polls the task list for decision tasks, and `activity_map` maps workflow types to workflow functions:

```json
{
  "name": "orders-workflows",
  "kind": "workflow",
  "domain": "orders",
  "tasklist": "orders",
  "worker_id": "sous-orders-workflows",
  "activity_map": {
    "OrderWorkflow": { "function": "order-workflow", "alias": "prod" }
  },
  "pollers": { "activity": 2 }
}
```

The workflow's activities need a second binding. Unless `scheduleActivity` names a `taskList`, they go to the workflow's own task list, which can have one binding of each kind:

```json
{
  "name": "orders-activities",
  "domain": "orders",
  "tasklist": "orders",
  "worker_id": "sous-orders-activities",
  "activity_map": {
    "Charge": { "function": "charge", "alias": "prod" }
  }
}
```

The same two bindings with the CLI:

```bash
./bin/cs worker create orders-workflows --kind workflow --domain orders --tasklist orders \
  --worker-id sous-orders-workflows --activity OrderWorkflow=order-workflow@prod --pollers 2
./bin/cs worker create orders-activities --domain orders --tasklist orders \
  --worker-id sous-orders-activities --activity Charge=charge@prod
```

[Worker bindings](Event-Sources-Cadence-Activities#worker-bindings) describes every field. For a workflow binding:

- `pollers.activity` is the number of long polls for decision tasks.
- `limits.max_inflight_tasks` limits the decision tasks in flight in one poller process. A poll loop finishes its decision task before it polls again, so a process runs at most the smaller of the two numbers at once.
- `input_codec` and `output_codec` are not used.
- `domain` must be your tenant's. The control plane refuses another with `403 CS_AUTHZ_DENIED`. The poller takes no task for a stored binding whose tenant does not own its domain.

## The decision loop

For every decision task, the poller:

1. **Polls** the domain and the task list, with the binding's `worker_id` as its identity. The task carries the run's whole history.
2. **Resolves the function.** The first decision looks up the workflow type in `activity_map`. Later decisions use the version that the first one recorded (see [Versions of a run](#versions-of-a-run)).
3. **Reads the bundle**, checks its digest and, for a signed version, its signature. It refuses a function whose manifest does not say it is a workflow.
4. **Replays.** It runs the function from the start in a new JavaScript runtime and delivers the history's events in order. A call that the history already has is matched to it. A call that the history does not have is a new decision.
5. **Runs the local activities** that have no outcome in the history (see [Local activities](#local-activities)).
6. **Answers** with `RespondDecisionTaskCompleted` and the new decisions, in the order the function made them. If the run could not decide, it answers `RespondDecisionTaskFailed` (see [Failure answers](#failure-answers)).

A function that waits for something still answers its task, with the decisions it has made so far, which may be none. Cadence sends a new decision task when the next event arrives.

```mermaid
sequenceDiagram
  participant C as Cadence
  participant P as Cadence poller
  participant E as workflow executor
  participant A as activity binding
  C-->>P: decision task 1 (history: started)
  P->>E: replay the function
  E-->>P: ScheduleActivityTask act-0
  P->>C: RespondDecisionTaskCompleted
  C-->>A: activity task act-0
  A->>C: RespondActivityTaskCompleted
  C-->>P: decision task 2 (history: + act-0 completed)
  P->>E: replay the function: act-0 resolves from the history
  E-->>P: CompleteWorkflowExecution
  P->>C: RespondDecisionTaskCompleted
```

## Decisions

What each call sends to Cadence, and what you then see in the run's history:

| The function calls | Decision | Events in the history |
|---|---|---|
| `scheduleActivity(type, input, options)` | `ScheduleActivityTask`, with the ID `act-<n>` | `ActivityTaskScheduled`, then `ActivityTaskCompleted`, `Failed`, `TimedOut` or `Canceled` |
| `cancel()` of an activity | `RequestCancelActivityTask` | `ActivityTaskCancelRequested`. Then `ActivityTaskCanceled` at once, with the details `ACTIVITY_ID_NOT_STARTED`, when no worker had started it. Also `RequestCancelActivityTaskFailed` when it ended before the decision task started |
| `executeLocalActivity(type, input, options)` | `RecordMarker` named `LocalActivity`, once the function has ended | `MarkerRecorded` |
| `sleep(ms)` | `StartTimer`, with the ID `timer-<n>` | `TimerStarted`, then `TimerFired` |
| `cancel()` of a timer | `CancelTimer` | `TimerCanceled`, or `CancelTimerFailed` when the timer fired before the decision task started |
| `sideEffect(fn)` | `RecordMarker` named `SideEffect`, with the value | `MarkerRecorded` |
| `executeChild(type, input, options)` | `StartChildWorkflowExecution`, with the control `child-<n>` | `StartChildWorkflowExecutionInitiated`, then `ChildWorkflowExecutionStarted` or `StartChildWorkflowExecutionFailed`, then `ChildWorkflowExecutionCompleted`, `Failed`, `Canceled`, `TimedOut` or `Terminated` |
| `signalExternal(...)`, or `signal(name, input)` of a child | `SignalExternalWorkflowExecution`, with the control `signal-<n>` | `SignalExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionSignaled` or `SignalExternalWorkflowExecutionFailed` |
| `cancelExternal(...)`, or `cancel()` of a child | `RequestCancelExternalWorkflowExecution`, with the control `cancel-<n>` | `RequestCancelExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionCancelRequested` or `RequestCancelExternalWorkflowExecutionFailed` |
| `upsertSearchAttributes(attributes)` | `UpsertWorkflowSearchAttributes`, with each value as JSON | `UpsertWorkflowSearchAttributes` |
| Returns, or its promise resolves | `CompleteWorkflowExecution`, with the value as JSON | `WorkflowExecutionCompleted` |
| `fail(reason, details)`, uncaught | `FailWorkflowExecution` | `WorkflowExecutionFailed` |
| `canceled(details)`, uncaught | `CancelWorkflowExecution` | `WorkflowExecutionCanceled` |
| `continueAsNew(input, options)`, uncaught | `ContinueAsNewWorkflowExecution` | `WorkflowExecutionContinuedAsNew`, and a new run |
| `waitForSignal(name)` | None | `WorkflowExecutionSignaled`, when someone signals the run |
| `cancelRequested()`, `isCancelRequested()` | None | `WorkflowExecutionCancelRequested`, when someone asks to cancel the run |
| `now()`, `random()`, `searchAttributes()`, `setQueryHandler(type, fn)` | None | Nothing |

Each `<n>` counts the calls of its kind in one run, from `0`, in the order the function makes them. That is how a replay finds a call in the history.

A timer or an activity that is canceled in the decision task that starts it leaves no trace: the poller drops both decisions.

## Local activities

A local activity is a function that the poller runs during the decision task, without an activity task in Cadence. [`executeLocalActivity`](Programming-Model-Workflows#executelocalactivityactivitytype-input-options) describes the call, its time limit and when to use it. This is what happens on the operational side:

- **Order.** Local activities run after the replay, all at once. The marker of each comes before the decisions that the function makes with its result.
- **Binding.** The poller looks among the bindings it polls for the tenant's activity binding on the run's domain and the task list. Without one, or when it does not map the type, the local activity fails with `mapping_not_found`.
- **Invocation.** It is like that of an activity task, with `trigger.type` `cadence`. The source has the `activityId` `local-<n>`, `attempt` `0` and `local` `true`. It carries no task token, so its heartbeats record nothing.
- **Concurrency.** It does not count against `limits.max_inflight_tasks` of the activity binding, because the decision task already holds a slot of the workflow binding.
- **Timeout.** The invoker stops the function at its time limit. The poller waits for the outcome half a margin longer, and then records `timedOut` with the reason `START_TO_CLOSE`.
- **Retried decision tasks.** The activation ID is a UUID v5 of the tenant, the domain, the run ID, the ID `local-<n>`, the task list, the activity type and the SHA-256 of the input. So the next attempt of a decision task continues the same activation, and the invoker answers one that finished from its record.

The marker's details are JSON:

```json
{"id":"local-0","activityType":"LookupRate","result":{"statusCode":200,"body":"..."}}
```

```json
{"id":"local-1","activityType":"LookupRate","kind":"failed","reason":"error","details":{"type":"Exception","message":"..."}}
```

A result or details that are not JSON are stored in base64, as `resultBase64` or `detailsBase64`.

## Calls to other runs

- **A child** starts in the run's domain, on its task list and with its timeouts, unless the options name others. Its parent close policy is `TERMINATE` by default.
- **A signal or a cancel request of a child** goes out once the child has started. It carries `childWorkflowOnly`, so Cadence refuses it unless the target is a child of this workflow. It names no run ID, so it reaches the current run of the child's workflow ID.
- **`signalExternal` and `cancelExternal`** go out at once, to the run they name, or to the current run of the workflow ID when the run ID is empty.

A cancel request only asks. The target run gets a `WorkflowExecutionCancelRequested` event and decides how it ends.

### Domains

A workflow can name a domain other than its run's only when the tenant of its binding owns it, by `cs_cadence_poller.tenant_domains` ([Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). For any other domain, the call throws a `TypeError`: `executeChild: the domain "<domain>" is not one this workflow may use`. The error fails the decision task unless the function catches it.

## Continue as new

The new run has the same workflow ID and an empty history. Its `WorkflowExecutionStarted` event names the run it continues, in `continued_execution_run_id`. The poller copies the run's workflow type, task list, timeouts and search attributes into the decision, unless the options of [`continueAsNew`](Programming-Model-Workflows#the-workflow-api) name others.

## Search attributes

Cadence indexes a run by its search attributes. [Programming Model: Workflows](Programming-Model-Workflows#search-attributes) describes how a workflow sets them and the default names.

List the names registered in a cluster:

```bash
cadence cluster get-search-attr
```

An operator registers a new one with `cadence admin cluster add-search-attr`.

### When Cadence checks them

| Moment | A wrong name or type |
|---|---|
| An upsert | The decision task fails with the cause `BAD_SEARCH_ATTRIBUTES`, and Cadence schedules it again. The run stays open |
| A continuation as new | The same, with the cause `BAD_CONTINUE_AS_NEW_ATTRIBUTES` |
| The start of a run by a client, such as `cs.cadence.startWorkflow` | The start is refused with `CS_VALIDATION_FAILED` (see [Workflow Clients](Programming-Model-Workflow-Clients)) |
| The start of a child | Nothing. Cadence 1.4.6 does not check, and the child starts with the attributes as they are |

For the first two, the poller logs nothing, because Cadence had accepted its answer. Look for the `DecisionTaskFailed` event in the run's history. Its details say what was wrong, such as `NoSuchField is not a valid search attribute key`.

### Finding runs

Sous has no call that lists or counts runs. Use Cadence's tools:

```bash
cadence workflow list --query 'CustomKeywordField = "charged"'
```

This needs a Cadence with **advanced visibility**, which indexes the runs in Elasticsearch, OpenSearch or Pinot. With basic visibility, such as that of `make cadence-up`:

- Search attributes are still stored with each run. Workflows read and set them, and descriptions show them.
- Listing or counting by a query fails with `Operation is not supported`.
- Each upsert makes Cadence's history service log `Fail to process task`, with `Error writing to visibility: Operation is not supported`. It repeats at growing intervals while the run is open. The run itself is not affected.

## Payloads

Sous encodes every payload that a workflow sends as JSON, and decodes every payload it receives from JSON.

| Payload | What the workflow sees |
|---|---|
| The run's input | A JSON object as it is, another JSON value as `{ "value": ... }`. No input, or input that is not JSON, as `{}` |
| `ctx` | `{ workflow_id, run_id, workflow_type, domain, attempt }`. `attempt` is that of the decision task |
| The result of an activity, a local activity or a child; a signal's input; a query's arguments; a search attribute | The decoded value. A string when the payload is not JSON, and `undefined` when it is empty |

- The result of a Sous activity is the function's response, `{ statusCode, headers, body }`, with the data in `body`. The workflow gets that object only when the activity's binding keeps the `json` output codec.
- A Sous child gets the input of `executeChild` as its own `input`, and its result is the value it returned.

## Queries

A client queries a run with `QueryWorkflow` of the Cadence API, with [`cs.cadence.queryWorkflow`](Programming-Model-Workflow-Clients), or with `cadence workflow query` and `cadence workflow stack`. The workflow answers with the handlers it set with [`setQueryHandler`](Programming-Model-Workflows#setqueryhandlerquerytype-fn).

A query reaches the poller through the long polls of the workflow binding, in one of two ways:

| | When | How the poller answers |
|---|---|---|
| As a query task | The run is closed, no decision task is pending or running, or the client asked for eventual consistency, the default | It replays the history, runs the handler and answers `RespondQueryTaskCompleted`. It drops the decisions of the replay and runs no local activity |
| With a decision task | The client asked for strong consistency (`QUERY_CONSISTENCY_LEVEL_STRONG`) while a decision task was pending or running | It answers in `RespondDecisionTaskCompleted`, along with the decisions |

Strong queries need the dynamic setting `history.EnableConsistentQueryByDomain` in Cadence. The Cadence of `make cadence-up` turns it on. Without it, Cadence refuses a strong query.

A query fails, and the client gets the message, when:

| Cause | Message |
|---|---|
| The run has no handler for the type | `unknown query type "<type>"; the workflow answers <types>` |
| The handler throws, makes a call that decides or waits, returns a promise that rejects or has not settled, or returns a value that is not JSON | `query "<type>" failed: ...` |
| The workflow cannot be resolved or replayed | The same error that fails a decision task (see [Failure answers](#failure-answers)). The poller logs it |

A query never fails a decision task and never adds a decision.

Every workflow answers `__stack_trace`, the query of `cadence workflow stack`. The answer has one line for each thing the run waits for, such as `activity act-1 (Charge)`, `local activity local-0 (LookupRate)`, `timer timer-0` and `signal approve`. It is empty once the function has returned.

## Failure answers

When a run cannot decide, the poller:

- answers `RespondDecisionTaskFailed` with the cause `WORKFLOW_WORKER_UNHANDLED_FAILURE` and the error as details;
- logs `workflow <type> of run <id> could not decide: ...`.

Cadence records `DecisionTaskFailed` and schedules the decision task again. The run stays open until a decision succeeds, someone terminates it, or its execution timeout ends it.

| Cause | What to do |
|---|---|
| The function throws, or its promise rejects, with anything but the errors of `fail`, `canceled` and `continueAsNew`. An activity failure that you do not catch counts | Fix the code |
| The history contradicts the code (`workflow: nondeterministic ...`). See [Determinism requirements](#determinism-requirements) | Fix the code |
| The function names a domain that its tenant does not own, and does not catch the `TypeError` | Fix the code, or give the tenant the domain |
| The function passes a [limit](#limits) | Fix the code, or continue as new sooner |
| The source does not load or has no default export, or the function returns a value that is not JSON | Fix the code |
| `mapping_not_found`: the workflow type is not in `activity_map` | Update the binding |
| `role_missing`: the version does not allow the poller | Publish with `--invoke-cadence-roles role:cadence` |
| `function_not_runnable`, `resolve_version_failed` or `version_not_found`: the function is deleted, or its version does not resolve | Correct the binding or the alias |
| The bundle does not match its digest or its signature, or its manifest does not say `workflow` | Publish the function again |

The next attempt succeeds once the cause is gone, with one exception. A run that has completed its first decision keeps its version, so a **new version** does not reach it. Reset such a run to its first decision (see [Versions and replay](Programming-Model-Workflows#versions-and-replay)).

A run that should fail by design calls `cs.workflow.fail(reason, details)`. The run closes as failed. Whether Cadence starts it again depends on the retry policy that the run was started with.

## Determinism requirements

Every replay must make the same calls of the workflow API, in the same order, as the run that wrote the history. Sous checks this twice.

**At publish**, the [Determinism Linter](Development-Tools-Determinism-Linter) refuses `Date.now`, `new Date()`, `performance.now`, `Math.random`, `crypto.getRandomValues`, `setTimeout`, `setInterval`, `setImmediate` and a bare `fetch(`, with `422 CS_WORKFLOW_NON_DETERMINISTIC`. [Deterministic code](Programming-Model-Workflows#deterministic-code) lists the replacements.

**At replay**, the poller compares these calls with the history. A difference fails the decision task:

| Call | What must match | Message |
|---|---|---|
| Activity | The activity type | `workflow: nondeterministic activity at act-<n>: history had "<type>", code requested "<type>"` |
| Local activity | The activity type | `workflow: nondeterministic local activity at local-<n>: ...` |
| Child workflow | The workflow type | `workflow: nondeterministic child workflow at child-<n>: ...` |
| Signal to another run | The signal name | `workflow: nondeterministic signal at signal-<n>: ...` |
| Cancel request to another run | The workflow ID | `workflow: nondeterministic cancel request at cancel-<n>: ...` |
| Upsert of search attributes | The attribute names | `workflow: nondeterministic search attributes at upsert-<n>: history had "<names>", code upserts "<names>"` |

> **Warning:** Any other difference goes unseen, and the run may misbehave. Examples are another order of calls with the same types, other timers, or another branch.

A new version under an alias cannot cause such a difference, because a run keeps the version it started with.

## Versions of a run

The first decision that the poller completes for a run records which version ran. It is a marker named `SousVersion`, which comes before the function's own decisions. Its details name the function and the version:

```json
{"function":"order-workflow","version":3}
```

Every later decision task and query of the run uses that version, whatever the binding names. If the first decision fails, nothing is recorded, and the next attempt resolves the binding again.

Each time, the poller checks that:

- the binding still maps the workflow type;
- the function is not deleted;
- the version allows the poller;
- the bundle matches its digest and, for a signed version, its signature.

A run whose version fails a check fails its decision tasks and its queries until the cause is gone or someone terminates it.

A new run resolves the binding at its first decision. That includes a run that continues as new, and the run that a reset to the first decision starts.

A run that started before Sous recorded this marker has none. It uses the version that the binding names at each decision task.

## Limits

| Limit | Value |
|---|---|
| Calls of the workflow API in one decision task | 10,000, counted over the whole replay. `now`, `random`, `searchAttributes`, `isCancelRequested`, `setQueryHandler`, `fail` and `canceled` do not count |
| Time of the function's own code in one decision task | 5 seconds. The time it waits for local activities does not count |

- Start workflows with a decision task timeout (`TaskStartToCloseTimeout`) above 5 seconds.
- Every decision task replays the whole history, so decisions get slower as the history grows. Use [continue as new](#continue-as-new) in long workflows.
- The poller loads only the bundle's entry file. A workflow cannot import other files.
- Workflows run in `cs-js` only.
- `console.log` and `console.error` work, but their lines are not stored or sent anywhere.
- Sticky execution is not supported.

## Observability

A decision task is not an activation: it leaves no activation record and no invocation metric. The record is the run's history in Cadence, where a `DecisionTaskFailed` event carries the error.

The activities of a workflow are activations, with `trigger.type` `cadence` and the run's IDs in `trigger.source`. So are its local activities, which also have `local` `true` there.

The poller logs these warnings about workflows:

| Warning | Meaning |
|---|---|
| `cadence decision poll failed: ...` | A long poll failed. The poller polls again after 200 ms |
| `worker binding <tenant>/<namespace>/<name> is not polled: ...` | The binding's tenant does not own its domain. `cs_cadence_bindings_unowned` counts these (see [Cadence Activities](Event-Sources-Cadence-Activities#observability)) |
| `workflow <type> of run <id> could not decide: ...` | The decision task failed, for the reason given |
| `respond decision completed failed: ...`, `respond decision failed failed: ...` | The answer to Cadence failed |
| `the local activity <id> of run <id> (activation <id>) did not end with its decision task` | The poller stopped waiting for a local activity and timed it out |
| `query <query type> of workflow <type> of run <id> could not be answered: ...` | The workflow could not be resolved or replayed. The client got the reason |
| `respond query task completed failed: ...` | The answer to a query task failed |

## Next steps

- [Programming Model: Workflows](Programming-Model-Workflows): the workflow API, failures and cancellation.
- [Cadence Activities](Event-Sources-Cadence-Activities): bind activities, send heartbeats and handle cancellation.
- [Workflow Clients](Programming-Model-Workflow-Clients): start a workflow from a function, and signal, query or cancel its runs.
- [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) and [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow): workflows from start to end.
