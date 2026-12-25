# Event Sources: Cadence Workflows

A Sous workflow is a cs-js function that the Cadence poller runs for the decision tasks of a Cadence task list. On every decision task the poller replays the function against the history of the run and answers Cadence with the decisions the function makes past the end of that history: schedule an activity, start a timer, record a value, complete or fail the run. The activities it schedules are ordinary Sous functions, run by an activity binding (see [Cadence Activities](Event-Sources-Cadence-Activities)), or activities of any other Cadence worker.

This page is the operational side: the workflow binding, the decision loop, the decisions, the failure answers and the limits. [Programming Model: Workflows](Programming-Model-Workflows) describes the workflow API, `cs.workflow`, and how to write a workflow.

## The workflow function

A workflow is published like any function, with `"cadence": { "kind": "workflow" }` in its manifest:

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

The `cadence.kind` makes the control plane run the [Determinism Linter](Development-Tools-Determinism-Linter) at publish. The poller refuses to run a function whose manifest does not say it is a workflow. The version's `authz.invoke_cadence_roles` must name a role of the poller, as for an activity: `cs publish ... <dir> --invoke-cadence-roles role:cadence`. The capabilities are required by the manifest schema and grant nothing: the workflow executor binds no `cs.kv`, `cs.codeq`, `cs.http` or `cs.log`. The limits do not apply either; the executor has [limits of its own](#limits).

```js
export default async function order(input, ctx) {
  const charged = await cs.workflow.scheduleActivity("Charge", { amount: input.amount })
  await cs.workflow.sleep(60000)
  const approval = await cs.workflow.waitForSignal("approve")
  return { charge: JSON.parse(charged.body), approvedBy: approval.by }
}
```

## The workflow binding

A worker binding with `"kind": "workflow"` makes the poller long-poll the task list for decision tasks instead of activity tasks. Its `activity_map` maps workflow types to workflow functions. Bindings are managed through the [REST API](Developers-REST-API#110-cadence-worker-bindings); the fields are described in [Cadence Activities](Event-Sources-Cadence-Activities#worker-bindings).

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

- `pollers.activity` is the number of long polls for decision tasks.
- `limits.max_inflight_tasks` bounds the decision tasks in flight in one poller process. A poll loop runs the decision task it took before it polls again, so a process runs at most the smaller of the two numbers at once.
- `input_codec` and `output_codec` are not used by a workflow binding.

A workflow's activities go to the workflow's own task list unless `scheduleActivity` names another (`taskList`). The same task list may have one activity binding, which runs those activities, next to the workflow binding:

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

## The decision loop

Each poll loop of a workflow binding (`pollDecisionLoop` in `internal/roles/poller/decision.go`) does this for every decision task:

1. **Poll.** `PollForDecisionTask` on the binding's domain and task list, named by its `worker_id`. The frontend client reads every page of the run's history, so the task carries the whole history. Sous does not use sticky execution.
2. **Resolve.** The workflow type is looked up in `activity_map` and resolved as an activity is (see [Cadence Activities](Event-Sources-Cadence-Activities#resolution)), with one more check: the function must not be deleted. The alias is resolved again on every decision task.
3. **Read the bundle.** The bundle comes through the same resolver as the invoker's. It is used only when it matches the version's digest and, for a signed version, while its signature verifies. The poller reads its manifest, refuses a function whose `cadence.kind` is not `workflow`, and takes the entry file named by the manifest.
4. **Replay.** The executor (`internal/cadence/workflow`) runs the function from the start in a fresh JavaScript runtime, with the run's input and context. Then the events of the history reach the function in their order: each event that ends something (an activity, a timer) settles the promise the function awaits for it, and each signal is handed to its wait. Every API call the function makes that the history already has is matched to it; every call the history does not have yet is a new decision.
5. **Answer.** `RespondDecisionTaskCompleted` with the new decisions, in the order the function made them; the closing of the run comes last. When the run could not decide, `RespondDecisionTaskFailed` (see [Failure answers](#failure-answers)).

A function waiting for something the history has not ended yet (an activity, a timer, a signal) answers the task with the decisions it made so far, which may be none. Cadence sends a new decision task when the next event arrives, and the function is replayed from the start again.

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

| The function calls | Decision | What the history then holds |
|---|---|---|
| `cs.workflow.scheduleActivity(type, input, options)` | `ScheduleActivityTask`, with the ID `act-0`, `act-1`, ... in the order of the calls | `ActivityTaskScheduled`, then `ActivityTaskCompleted`, `Failed`, `TimedOut` or `Canceled` |
| `cs.workflow.sleep(ms)` | `StartTimer`, with the ID `timer-0`, `timer-1`, ..., for `ms` rounded up to whole seconds, at least one | `TimerStarted`, then `TimerFired` |
| `cs.workflow.sideEffect(fn)` | `RecordMarker` named `SideEffect`, whose details hold the value `fn` returned | `MarkerRecorded` |
| `cs.workflow.waitForSignal(name)` | none | `WorkflowExecutionSignaled`, when someone signals the run |
| `cs.workflow.now()`, `cs.workflow.random()` | none | nothing |
| returns a value, or a promise that resolves | `CompleteWorkflowExecution`, with the value as JSON | `WorkflowExecutionCompleted` |
| `cs.workflow.fail(reason, details)`, uncaught | `FailWorkflowExecution`, with the reason and the details as JSON | `WorkflowExecutionFailed` |
| `cs.workflow.executeChild(type, input, options)` | `StartChildWorkflowExecution`, with the control `child-0`, `child-1`, ... in the order of the calls | `StartChildWorkflowExecutionInitiated`, then `ChildWorkflowExecutionStarted` or `StartChildWorkflowExecutionFailed`, then `ChildWorkflowExecutionCompleted`, `Failed`, `Canceled`, `TimedOut` or `Terminated` |
| `cs.workflow.signalExternal(...)`, or `signal(name, input)` of a child | `SignalExternalWorkflowExecution`, with the control `signal-0`, `signal-1`, ...; a child's with `childWorkflowOnly` | `SignalExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionSignaled` or `SignalExternalWorkflowExecutionFailed` |
| `cs.workflow.cancelExternal(...)`, or `cancel()` of a child | `RequestCancelExternalWorkflowExecution`, with the control `cancel-0`, `cancel-1`, ...; a child's with `childWorkflowOnly` | `RequestCancelExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionCancelRequested` or `RequestCancelExternalWorkflowExecutionFailed` |
| `cs.workflow.continueAsNew(input, options)`, uncaught | `ContinueAsNewWorkflowExecution`, with the input as JSON | `WorkflowExecutionContinuedAsNew`, and a new run |

An activity scheduled with no timeout gets five minutes to start and five to run (schedule-to-start and start-to-close). The options of `scheduleActivity`, including the retry policy, are listed in [Programming Model: Workflows](Programming-Model-Workflows#the-workflow-api).

## Calls to other runs

A workflow reaches other runs with three decisions: it starts a child (`StartChildWorkflowExecution`), signals a run (`SignalExternalWorkflowExecution`) and asks Cadence to cancel one (`RequestCancelExternalWorkflowExecution`). Each call has a name in the run, `child-<n>`, `signal-<n>` or `cancel-<n>`, numbered in the order the function makes the calls of its kind, and its decision carries the name in its `control` field. Cadence copies the control into the `...Initiated` event it records for the decision, and links the events that follow to that event by its ID. So a replay finds each call in the history by its name: it does not decide the call again, and settles its promise by the events that follow. A history that has another workflow type under the name of a child, another signal name under the name of a signal, or another workflow ID under the name of a cancel request contradicts the code, and fails the decision task (`workflow: nondeterministic child workflow at child-<n>: ...`, `nondeterministic signal at signal-<n>: ...`, `nondeterministic cancel request at cancel-<n>: ...`).

- **A child** starts in the run's domain, on the run's task list and with the run's execution and decision task timeouts, as the run's `WorkflowExecutionStarted` event has them, unless the options of `executeChild` name others. Its workflow ID is `<runId>-child-<n>` unless the options name one, and its parent close policy is `TERMINATE`, as the Go client starts children, unless the options say `abandon` or `requestCancel`. A Sous child is run by the workflow binding of its task list, like any workflow.
- **The signal and the cancel request of a child** go once the child started (`ChildWorkflowExecutionStarted`), with `childWorkflowOnly`, which makes Cadence refuse them unless the run they reach is a child of the workflow. They name no run ID, so they reach the current run of the child's workflow ID.
- **`signalExternal` and `cancelExternal`** go at once, to the run they name, or to the current run of the workflow ID when the run ID is empty.

A cancel request only asks: the run that gets it has a `WorkflowExecutionCancelRequested` event, and decides how it ends.

### Domains

Cadence knows no tenants. A workflow may name a domain other than its run's, in `executeChild`, `signalExternal` and `cancelExternal`, only when the tenant of its binding owns that domain, by `cs_cadence_poller.tenant_domains` (see the [Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). A call that names another domain throws a `TypeError`: `executeChild: the domain "<domain>" is not one this workflow may use`, which fails the decision task unless the function catches it. A tenant that the configuration leaves out reaches the domain of its runs alone.

## Continue as new

`cs.workflow.continueAsNew(input, options)` throws an error; when the function ends with it, the poller answers with a `ContinueAsNewWorkflowExecution` decision, after the decisions the function made before. Cadence closes the run with `WorkflowExecutionContinuedAsNew` and starts a new run under the same workflow ID, whose `WorkflowExecutionStarted` event names the run it continues (`continued_execution_run_id`). The decision names the run's workflow type, and its task list and timeouts as its `WorkflowExecutionStarted` event has them, unless the options name others. The new run starts with a history of its own: a workflow that runs for ever continues as new now and then, so that the cost of its decision tasks stays bounded.

## Payloads

- **Input.** The function's `input` is the input of `WorkflowExecutionStarted`, decoded from JSON. A JSON object is passed as it is, another JSON value as `{ "value": ... }`, and no input as `{}`.
- **Context.** `ctx` is `{ workflow_id, run_id, workflow_type, domain, attempt }`, where `attempt` is the attempt of the decision task.
- **Activity input.** The value given to `scheduleActivity` is sent as JSON.
- **Activity result.** The result payload is decoded from JSON. A payload that is not JSON is passed as a string, and an empty one as `undefined`. The result of a Sous activity is the function's response, `{ statusCode, headers, body }`, so the data is in `body`. The workflow gets that object only when the activity's binding keeps the `json` output codec.
- **Signal input.** Decoded like an activity result.
- **Result.** The value the function returns is encoded as JSON.
- **Child input and result.** The input given to `executeChild` is sent as JSON, and the result of the child is decoded like an activity result. A Sous child gets the input as its own `input`, and its result is the value it returned.
- **Signals sent.** The input given to `signalExternal`, or to `signal` of a child, is sent as JSON.
- **Continuation input.** The input given to `continueAsNew` is the input of the new run, as JSON.

## Failure answers

A run that cannot decide fails its decision task: the poller answers `RespondDecisionTaskFailed` with the cause `WORKFLOW_WORKER_UNHANDLED_FAILURE` and the error as details, and logs `workflow <type> of run <id> could not decide: ...`. Cadence records `DecisionTaskFailed` and schedules the decision task again. The run stays open until a decision succeeds, someone terminates it, or its execution timeout ends it. This happens when:

- the function throws, or its promise rejects, with anything other than what `cs.workflow.fail` or `cs.workflow.continueAsNew` throws; an activity failure that the function does not catch is such a rejection;
- the history contradicts the code: at an activity ID, the history has another activity type than the one the function schedules there;
- the history contradicts the code at a child workflow, a signal or a cancel request (see [Calls to other runs](#calls-to-other-runs)), or the function names a domain its tenant does not own (see [Domains](#domains)) and does not catch the `TypeError`;
- the function makes more than 10,000 calls of the workflow API in one run, or runs for more than 5 seconds;
- the source does not load, has no default export, or returns a value that cannot be encoded as JSON;
- the workflow type is not in `activity_map`, the function is deleted, the version does not resolve or does not allow the poller (`role_missing`), the bundle does not verify, or its manifest does not say it is a workflow.

A fix to the function's code, or to its binding, lets the next attempt of the decision task succeed.

A run that ends by design calls `cs.workflow.fail(reason, details)`: the poller answers with a `FailWorkflowExecution` decision and the run closes as failed. Whether Cadence starts the workflow again is up to the retry policy the run was started with.

## Determinism requirements

Every replay of a run must make the same calls of the workflow API, in the same order, as the run that wrote the history. Two mechanisms hold workflows to that:

- **At publish**, the [Determinism Linter](Development-Tools-Determinism-Linter) refuses a workflow that calls `Date.now`, `new Date()`, `performance.now`, `Math.random`, `crypto.getRandomValues`, `setTimeout`, `setInterval`, `setImmediate` or a bare `fetch(`, with `422 CS_WORKFLOW_NON_DETERMINISTIC`. The workflow API has the deterministic replacements: `cs.workflow.now()`, `cs.workflow.random()`, `cs.workflow.sideEffect(fn)` and `cs.workflow.sleep(ms)`.
- **At replay**, the executor checks each activity against the history. An activity whose type differs from the one the history has at its ID fails the decision task with `workflow: nondeterministic activity at act-<n>: history had "<type>", code requested "<type>"`.
- **At replay** too, it checks each child workflow, signal and cancel request against the history, by its name in the run (see [Calls to other runs](#calls-to-other-runs)).

The replay checks see only those types, signal names and workflow IDs. A change that keeps the types but changes their order, or the timers, or the branches taken, replays without an error and may misbehave. A workflow binding that names an alias moves running runs to the new version at their next decision task; pin a version, or publish the change under a new workflow type, when a new version would decide differently.

## Limits

- One run of the function, one decision task, may make at most 10,000 calls of the workflow API and run for at most 5 seconds. Keep the decision task timeout that the workflow is started with (`TaskStartToCloseTimeout`) above that.
- The executor loads only the entry file of the bundle. A workflow cannot import other files.
- Every decision task replays the whole history, so the cost of a decision grows with the history of the run.
- Workflows run in cs-js only.
- `console.log` and `console.error` work; the executor keeps their lines for the run, and they are not shipped anywhere.
- Not supported: queries, cancelling a timer or an activity from the workflow, search attributes, sticky execution, local activities.

## Observability

A decision task is not an activation: it leaves no activation record and no invocation metric. The history of the run in Cadence is the record; a `DecisionTaskFailed` event carries the error. The poller's warnings:

- `cadence decision poll failed: ...`: a long poll failed; it is repeated after 200 ms.
- `workflow <type> of run <id> could not decide: ...`: the decision task was failed, with the reason.
- `respond decision completed failed: ...` and `respond decision failed failed: ...`: the answer to Cadence failed.

The activities of a workflow are activations, with `trigger.type` `cadence` and the run's IDs in `trigger.source`.

## Related pages

- [Programming Model: Workflows](Programming-Model-Workflows): the workflow API, replay and failure handling.
- [Cadence Activities](Event-Sources-Cadence-Activities): activity bindings, heartbeats and cancellation.
- [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow) and [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow): workflows end to end.
- [Determinism Linter](Development-Tools-Determinism-Linter): the publish-time check.
