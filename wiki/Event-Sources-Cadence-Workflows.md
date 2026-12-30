# Event Sources: Cadence Workflows

A Sous workflow is a cs-js function that the Cadence poller runs for the decision tasks of a Cadence task list. On every decision task the poller replays the function against the history of the run and answers Cadence with the decisions the function makes past the end of that history: schedule or cancel an activity, start or cancel a timer, record a value, start a child workflow, signal another run or ask Cadence to cancel it, set search attributes of the run, complete, fail or cancel the run, or continue it as new. It also answers the queries of the run. The activities it schedules are ordinary Sous functions, run by an activity binding (see [Cadence Activities](Event-Sources-Cadence-Activities)), or activities of any other Cadence worker. The poller runs a workflow's [local activities](#local-activities) itself, within the decision task.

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

A worker binding with `"kind": "workflow"` makes the poller long-poll the task list for decision tasks instead of activity tasks. Its `activity_map` maps workflow types to workflow functions. Bindings are managed through the [REST API](Developers-REST-API#110-cadence-worker-bindings); the fields are described in [Cadence Activities](Event-Sources-Cadence-Activities#worker-bindings). A workflow binding names a domain of its tenant, as an activity binding does: one of the domains that `cs_cadence_poller.tenant_domains` gives the tenant (see [Domains](Event-Sources-Cadence-Activities#domains)). The control plane refuses another with `403 CS_AUTHZ_DENIED`, and the poller takes no decision task of a stored binding whose tenant does not own its domain.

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
2. **Resolve.** The workflow type is looked up in `activity_map` and resolved as an activity is (see [Cadence Activities](Event-Sources-Cadence-Activities#resolution)), with one more check: the function must not be deleted. A run keeps the version its first decision resolved, which that decision records in a `SousVersion` marker before the decisions of the function (see [Versions of a run](#versions-of-a-run)).
3. **Read the bundle.** The bundle comes through the same resolver as the invoker's. It is used only when it matches the version's digest and, for a signed version, while its signature verifies. The poller reads its manifest, refuses a function whose `cadence.kind` is not `workflow`, and takes the entry file named by the manifest.
4. **Replay.** The executor (`internal/cadence/workflow`) runs the function from the start in a fresh JavaScript runtime, with the run's input and context. Then the events of the history reach the function in their order: each event that ends something (an activity, a timer) settles the promise the function awaits for it, and each signal is handed to its wait. Every API call the function makes that the history already has is matched to it; every call the history does not have yet is a new decision.
5. **Run the local activities.** The local activities the function asked for whose outcome the history does not have run now, all at once, and the function goes on with each outcome as it comes (see [Local activities](#local-activities)).
6. **Answer.** `RespondDecisionTaskCompleted` with the new decisions, in the order the function made them; the closing of the run comes last. When the run could not decide, `RespondDecisionTaskFailed` (see [Failure answers](#failure-answers)).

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
| `cancel()` of the promise of `scheduleActivity` | `RequestCancelActivityTask`; none when the activity ended, or when its `ScheduleActivityTask` is a decision of the same task, which is dropped instead | `ActivityTaskCancelRequested`, then `ActivityTaskCanceled` at once when no worker started the activity; also `RequestCancelActivityTaskFailed` when the activity ended before the decision task started |
| `cs.workflow.executeLocalActivity(type, input, options)` | `RecordMarker` named `LocalActivity`, once the function of the local activity ended in this decision task, whose details hold its outcome | `MarkerRecorded` |
| `cs.workflow.sleep(ms)` | `StartTimer`, with the ID `timer-0`, `timer-1`, ..., for `ms` rounded up to whole seconds, at least one | `TimerStarted`, then `TimerFired` |
| `cancel()` of the promise of `sleep` | `CancelTimer`; none when the timer fired, or when its `StartTimer` is a decision of the same task, which is dropped instead | `TimerCanceled`, or `CancelTimerFailed` when the timer fired before the decision task started |
| `cs.workflow.sideEffect(fn)` | `RecordMarker` named `SideEffect`, whose details hold the value `fn` returned | `MarkerRecorded` |
| `cs.workflow.waitForSignal(name)` | none | `WorkflowExecutionSignaled`, when someone signals the run |
| `cs.workflow.now()`, `cs.workflow.random()` | none | nothing |
| `cs.workflow.setQueryHandler(type, fn)` | none | nothing; the run answers the queries of that type (see [Queries](#queries)) |
| returns a value, or a promise that resolves | `CompleteWorkflowExecution`, with the value as JSON | `WorkflowExecutionCompleted` |
| `cs.workflow.fail(reason, details)`, uncaught | `FailWorkflowExecution`, with the reason and the details as JSON | `WorkflowExecutionFailed` |
| `cs.workflow.cancelRequested()`, `cs.workflow.isCancelRequested()` | none | `WorkflowExecutionCancelRequested`, when someone asks to cancel the run |
| `cs.workflow.canceled(details)`, uncaught | `CancelWorkflowExecution`, with the details as JSON | `WorkflowExecutionCanceled` |
| `cs.workflow.executeChild(type, input, options)` | `StartChildWorkflowExecution`, with the control `child-0`, `child-1`, ... in the order of the calls | `StartChildWorkflowExecutionInitiated`, then `ChildWorkflowExecutionStarted` or `StartChildWorkflowExecutionFailed`, then `ChildWorkflowExecutionCompleted`, `Failed`, `Canceled`, `TimedOut` or `Terminated` |
| `cs.workflow.signalExternal(...)`, or `signal(name, input)` of a child | `SignalExternalWorkflowExecution`, with the control `signal-0`, `signal-1`, ...; a child's with `childWorkflowOnly` | `SignalExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionSignaled` or `SignalExternalWorkflowExecutionFailed` |
| `cs.workflow.cancelExternal(...)`, or `cancel()` of a child | `RequestCancelExternalWorkflowExecution`, with the control `cancel-0`, `cancel-1`, ...; a child's with `childWorkflowOnly` | `RequestCancelExternalWorkflowExecutionInitiated`, then `ExternalWorkflowExecutionCancelRequested` or `RequestCancelExternalWorkflowExecutionFailed` |
| `cs.workflow.continueAsNew(input, options)`, uncaught | `ContinueAsNewWorkflowExecution`, with the input as JSON | `WorkflowExecutionContinuedAsNew`, and a new run |
| `cs.workflow.upsertSearchAttributes(attributes)` | `UpsertWorkflowSearchAttributes`, with each value as JSON | `UpsertWorkflowSearchAttributes` |
| `cs.workflow.searchAttributes()` | none | nothing |

An activity scheduled with no timeout gets five minutes to start and five to run (schedule-to-start and start-to-close). The options of `scheduleActivity`, including the retry policy, are listed in [Programming Model: Workflows](Programming-Model-Workflows#the-workflow-api).

## Local activities

A local activity is an activity that Cadence never sees as one: the poller runs its function during the decision task in which the workflow asks for it (`cs.workflow.executeLocalActivity`), and the history keeps the outcome alone, in a marker. [Programming Model: Workflows](Programming-Model-Workflows#executelocalactivityactivitytype-input-options) describes the call and when to use it. What the poller does (`internal/roles/poller/local.go`):

- **When.** Once the history is replayed, the local activities the function asked for and the history has no marker of run at once. As each ends, its `RecordMarker` decision joins the decisions of the task and its promise settles, so the decisions the function makes with a result come after the marker of that result, in the order a replay finds them. A local activity the function asks for then runs too. The poller answers the task when none is left, or when the function ended: it starts none after that, and leaves to itself one that runs.
- **Which function.** The one an activity task of the same type would run: among the bindings the poller polls, the activity binding of the workflow's tenant on the run's domain and on the task list the call names, or else the run's. Its `activity_map` names the function, which is resolved as for an activity task (see [Cadence Activities](Event-Sources-Cadence-Activities#resolution)), and its `input_codec` and `output_codec` apply. Without such a binding, or when it does not map the type, the local activity fails with the reason `mapping_not_found`; a version that does not resolve fails it with the reason an activity task gets.
- **The invocation.** It is the invocation of an activity task, on the same invoker, with `trigger.type` `cadence` and the event `cadence.activity`; the source has the `activityId` `local-<n>`, the `attempt` `0` and `local` `true`. It carries no task token, so `cs.cadence.heartbeat` records nothing in it. The limit `limits.max_inflight_tasks` of the activity binding does not count it: it runs within the decision task, which holds a slot of the workflow binding.
- **The time.** The function must end by the earliest of its own timeout, the `startToCloseTimeoutSeconds` of the call, and the decision task's time: the `TaskStartToCloseTimeout` the run started with, counted from when the long poll returned the task, less a margin of a fifth of it, two seconds at most. The invoker stops a function at that time, and the poller waits for the outcome half the margin longer. A local activity whose function was stopped, or that has no outcome when the poller stops waiting, times out: `timedOut`, with the reason `START_TO_CLOSE`.
- **The outcome.** The result is the function's response in the binding's output codec, as for an activity task. A function that failed fails the local activity with the reason `error` and the invocation's error as details, as `RespondActivityTaskFailed` would carry them.
- **The marker.** Its details are JSON: the ID and the activity type, and the outcome, such as `{"id":"local-0","activityType":"LookupRate","result":{"statusCode":200,"body":"..."}}` or `{"id":"local-1","activityType":"LookupRate","kind":"failed","reason":"error","details":{"type":"Exception","message":"..."}}`. A result or details that are not JSON are kept in base64, as `resultBase64` or `detailsBase64`.
- **A decision task tried again.** The activation ID of a local activity is a UUID v5 of the tenant, the domain, the run ID, the ID `local-<n>`, the task list, the activity type and the SHA-256 of the input. A decision task that failed or timed out recorded nothing, so its next attempt asks for the same local activities, which continue their activations: the invoker answers one that finished from its record, as it answers an activity task delivered again, and the function does not run twice.

## Calls to other runs

A workflow reaches other runs with three decisions: it starts a child (`StartChildWorkflowExecution`), signals a run (`SignalExternalWorkflowExecution`) and asks Cadence to cancel one (`RequestCancelExternalWorkflowExecution`). Each call has a name in the run, `child-<n>`, `signal-<n>` or `cancel-<n>`, numbered in the order the function makes the calls of its kind, and its decision carries the name in its `control` field. Cadence copies the control into the `...Initiated` event it records for the decision, and links the events that follow to that event by its ID. So a replay finds each call in the history by its name: it does not decide the call again, and settles its promise by the events that follow. A history that has another workflow type under the name of a child, another signal name under the name of a signal, or another workflow ID under the name of a cancel request contradicts the code, and fails the decision task (`workflow: nondeterministic child workflow at child-<n>: ...`, `nondeterministic signal at signal-<n>: ...`, `nondeterministic cancel request at cancel-<n>: ...`).

- **A child** starts in the run's domain, on the run's task list and with the run's execution and decision task timeouts, as the run's `WorkflowExecutionStarted` event has them, unless the options of `executeChild` name others. Its workflow ID is `<runId>-child-<n>` unless the options name one, and its parent close policy is `TERMINATE`, as the Go client starts children, unless the options say `abandon` or `requestCancel`. It starts with the search attributes the options name, and with none without them. A Sous child is run by the workflow binding of its task list, like any workflow.
- **The signal and the cancel request of a child** go once the child started (`ChildWorkflowExecutionStarted`), with `childWorkflowOnly`, which makes Cadence refuse them unless the run they reach is a child of the workflow. They name no run ID, so they reach the current run of the child's workflow ID.
- **`signalExternal` and `cancelExternal`** go at once, to the run they name, or to the current run of the workflow ID when the run ID is empty.

A cancel request only asks: the run that gets it has a `WorkflowExecutionCancelRequested` event, and decides how it ends.

### Domains

Cadence knows no tenants. A workflow may name a domain other than its run's, in `executeChild`, `signalExternal` and `cancelExternal`, only when the tenant of its binding owns that domain, by `cs_cadence_poller.tenant_domains` (see the [Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). A call that names another domain throws a `TypeError`: `executeChild: the domain "<domain>" is not one this workflow may use`, which fails the decision task unless the function catches it. A tenant that the configuration leaves out reaches the domain of its runs alone.

## Continue as new

`cs.workflow.continueAsNew(input, options)` throws an error; when the function ends with it, the poller answers with a `ContinueAsNewWorkflowExecution` decision, after the decisions the function made before. Cadence closes the run with `WorkflowExecutionContinuedAsNew` and starts a new run under the same workflow ID, whose `WorkflowExecutionStarted` event names the run it continues (`continued_execution_run_id`). The decision names the run's workflow type, and its task list and timeouts as its `WorkflowExecutionStarted` event has them, unless the options name others. It names the search attributes of the run too, those of its start with those its upserts set, because Cadence gives the new run only the search attributes the decision names; the option `searchAttributes` names others in their place, and an empty object none. The new run starts with a history of its own: a workflow that runs for ever continues as new now and then, so that the cost of its decision tasks stays bounded.

## Search attributes

A run has search attributes, by which Cadence indexes it: attribute names, each with a value that Cadence keeps as JSON. It starts with those its start names, and its workflow reads and sets them ([Programming Model: Workflows](Programming-Model-Workflows#search-attributes) describes the API). What reaches Cadence:

- **An upsert**, `cs.workflow.upsertSearchAttributes(attributes)`, is an `UpsertWorkflowSearchAttributes` decision with the attributes the call names. Cadence records an `UpsertWorkflowSearchAttributes` event and merges them into those of the run. The upserts of a run have no ID: the n-th upsert of the function is the n-th such event of the history. A replay decides nothing for an upsert the history has, and takes its values from the event. A history that has other attribute names at that place contradicts the code, and fails the decision task (`workflow: nondeterministic search attributes at upsert-<n>: history had "<names>", code upserts "<names>"`).
- **A read**, `cs.workflow.searchAttributes()`, asks Cadence nothing: the executor takes the search attributes of the `WorkflowExecutionStarted` event and merges in those of the upserts the function made up to there.
- **A child and a continuation** carry search attributes in their decisions (see [Calls to other runs](#calls-to-other-runs) and [Continue as new](#continue-as-new)).

Cadence takes the names registered in its cluster, each with a value of the type of the attribute. `cadence cluster get-search-attr` lists them, and an operator registers one with `cadence admin cluster add-search-attr`. It checks them at different moments:

- **At an upsert and at a continuation**, when it takes the decisions of the task. For a name the cluster has not registered, a name Cadence keeps for itself or a value of another type, it fails the decision task: it records `DecisionTaskFailed` with the cause `BAD_SEARCH_ATTRIBUTES`, or `BAD_CONTINUE_AS_NEW_ATTRIBUTES` for a continuation, and what was wrong as details, such as `NoSuchField is not a valid search attribute key`, and schedules the decision task again. It had accepted the answer of the poller, so the poller logs nothing: the failure is in the history of the run. The run stays open, as after any failed decision (see [Failure answers](#failure-answers)).
- **At the start of a run by a client**, such as `cs.cadence.startWorkflow`: the start is refused, and the function gets `CS_VALIDATION_FAILED` ([Workflow Clients](Programming-Model-Workflow-Clients)).
- **At the start of a child**, Cadence 1.4.6 checks nothing: the child starts with the attributes its decision names, whatever they are.

Search attributes are there to find runs, and Sous has no call that lists or counts runs. That is done with Cadence's own tools, such as `cadence workflow list --query 'CustomKeywordField = "charged"'`, and needs a Cadence with advanced visibility, which indexes the runs in Elasticsearch, OpenSearch or Pinot. A Cadence with basic visibility, such as that of `make cadence-up`, keeps the search attributes with each run: a description of the run shows them, a workflow reads and sets them, a child gets them and a continuation keeps them. But it refuses a list or a count by a query (`Operation is not supported`), and it cannot index an upsert: for each upsert, its history service logs the error `Fail to process task`, with `Error writing to visibility: Operation is not supported`, and logs it again, at growing intervals, while the run stays open. Nothing else of the run is held back by it.

## Payloads

- **Input.** The function's `input` is the input of `WorkflowExecutionStarted`, decoded from JSON. A JSON object is passed as it is, another JSON value as `{ "value": ... }`, and no input as `{}`.
- **Context.** `ctx` is `{ workflow_id, run_id, workflow_type, domain, attempt }`, where `attempt` is the attempt of the decision task.
- **Activity input.** The value given to `scheduleActivity` is sent as JSON.
- **Local activity input and result.** The value given to `executeLocalActivity` reaches the function as an activity input does, and the result reaches the workflow as an activity result does.
- **Activity result.** The result payload is decoded from JSON. A payload that is not JSON is passed as a string, and an empty one as `undefined`. The result of a Sous activity is the function's response, `{ statusCode, headers, body }`, so the data is in `body`. The workflow gets that object only when the activity's binding keeps the `json` output codec.
- **Signal input.** Decoded like an activity result.
- **Result.** The value the function returns is encoded as JSON.
- **Child input and result.** The input given to `executeChild` is sent as JSON, and the result of the child is decoded like an activity result. A Sous child gets the input as its own `input`, and its result is the value it returned.
- **Signals sent.** The input given to `signalExternal`, or to `signal` of a child, is sent as JSON.
- **Continuation input.** The input given to `continueAsNew` is the input of the new run, as JSON.
- **Search attributes.** Each value given to `upsertSearchAttributes`, or in the `searchAttributes` of `executeChild` and `continueAsNew`, is sent as JSON. `searchAttributes()` decodes each value like an activity result.

## Queries

A client asks a run a query with `QueryWorkflow` of the Cadence API, or with `cadence workflow query` and `cadence workflow stack` of the Cadence CLI. The workflow answers with the handlers it set with `cs.workflow.setQueryHandler` (see [Programming Model: Workflows](Programming-Model-Workflows#setqueryhandlerquerytype-fn)). A query reaches the poller in one of two ways, both through the long polls of the workflow binding:

- **A query task.** Cadence hands a query to a worker at once when the run is closed, when no decision task of the run is pending or running, or when the client asked for eventual consistency, the default. The long poll returns a task that carries the query. The poller resolves the workflow as for a decision task, replays the whole history, runs the handler and answers `RespondQueryTaskCompleted`. The decisions of the replay are dropped, and it runs no local activity: one the history has no marker of stays pending.
- **Queries on a decision task.** A query with strong consistency (`QUERY_CONSISTENCY_LEVEL_STRONG`) waits while a decision task of the run is pending or running, so that it sees every event before it, and Cadence hands it with the next decision task. The poller answers it in `RespondDecisionTaskCompleted`, along with the decisions. Cadence does this when the domain allows consistent queries (the dynamic setting `history.EnableConsistentQueryByDomain`, which the Cadence of `make cadence-up` turns on); otherwise it refuses a strong query.

The answer is the JSON of what the handler returned. A query fails, and the client gets the message as the error of its query, when:

- the run has no handler for its type: `unknown query type "<type>"; the workflow answers <types>`;
- the handler throws, calls a function of `cs.workflow` that decides or waits, returns a promise that rejects or has not settled, or returns what cannot be encoded as JSON: `query "<type>" failed: ...`;
- the workflow cannot be resolved or replayed, for any of the reasons that fail a decision task (see [Failure answers](#failure-answers)). The poller logs these.

A query never fails a decision task, and never adds a decision. Every workflow answers `__stack_trace`, the query of `cadence workflow stack`, with what the run waits for, one line each, such as `activity act-1 (Charge)`, `local activity local-0 (LookupRate)`, `timer timer-0` and `signal approve`; with nothing once its function has returned.

## Failure answers

A run that cannot decide fails its decision task: the poller answers `RespondDecisionTaskFailed` with the cause `WORKFLOW_WORKER_UNHANDLED_FAILURE` and the error as details, and logs `workflow <type> of run <id> could not decide: ...`. Cadence records `DecisionTaskFailed` and schedules the decision task again. The run stays open until a decision succeeds, someone terminates it, or its execution timeout ends it. This happens when:

- the function throws, or its promise rejects, with anything other than what `cs.workflow.fail`, `cs.workflow.canceled` or `cs.workflow.continueAsNew` throws; an activity failure that the function does not catch is such a rejection;
- the history contradicts the code: at an activity ID, the history has another activity type than the one the function schedules there, or the marker of a local activity has another activity type than the one the function asks for under its ID (`workflow: nondeterministic local activity at local-<n>: ...`);
- the history contradicts the code at a child workflow, a signal or a cancel request (see [Calls to other runs](#calls-to-other-runs)) or at an upsert of search attributes (see [Search attributes](#search-attributes)), or the function names a domain its tenant does not own (see [Domains](#domains)) and does not catch the `TypeError`;
- the function makes more than 10,000 calls of the workflow API in one run, or its code runs for more than 5 seconds, not counting the time it waits for local activities;
- the source does not load, has no default export, or returns a value that cannot be encoded as JSON;
- the workflow type is not in `activity_map`, the function is deleted, the version does not resolve or does not allow the poller (`role_missing`), the bundle does not verify, or its manifest does not say it is a workflow.

The next attempt of the decision task succeeds once the cause is gone: the binding maps the workflow type again, or, while the run has not completed its first decision, a new version fixes the code. A run that completed its first decision keeps its version (see [Versions of a run](#versions-of-a-run)): a fix of the code reaches the runs that start after it, and a run that keeps failing once it is reset to its first decision.

A run that ends by design calls `cs.workflow.fail(reason, details)`: the poller answers with a `FailWorkflowExecution` decision and the run closes as failed. Whether Cadence starts the workflow again is up to the retry policy the run was started with.

## Cancellation

A workflow cancels the timers and the activities it started, and honors a request to cancel its run; [Programming Model: Workflows](Programming-Model-Workflows#cancellation) describes the API. What reaches Cadence:

- A timer or an activity canceled in the decision task that starts it never does: the executor drops its decision.
- `CancelTimer` cancels a timer that runs (`TimerCanceled`). For a timer that fired before the decision task started, Cadence records `CancelTimerFailed`.
- `RequestCancelActivityTask` records `ActivityTaskCancelRequested`. Cadence cancels at once an activity that no worker started (`ActivityTaskCanceled`, with the details `ACTIVITY_ID_NOT_STARTED`) and sends a decision task; an activity that runs learns of the request from its next heartbeat (see [Cadence Activities](Event-Sources-Cadence-Activities#cancellation)). For an activity that ended before the decision task started, Cadence records `RequestCancelActivityTaskFailed` too.
- `RequestCancelWorkflowExecution`, which any Cadence client sends, records `WorkflowExecutionCancelRequested`, with its cause and the identity of the client, and sends a decision task, whose replay resolves `cancelRequested`. The run stays open until the workflow ends it. `CancelWorkflowExecution` closes it as canceled (`WorkflowExecutionCanceled`), whether or not someone asked.

A cancel is decided at the point of the replay where the function calls it, from what the history holds up to there, so every replay of the run makes the same cancel decisions, and none twice: the events Cadence recorded for a cancel decision tell the replays that it was made.

## Determinism requirements

Every replay of a run must make the same calls of the workflow API, in the same order, as the run that wrote the history. Two mechanisms hold workflows to that:

- **At publish**, the [Determinism Linter](Development-Tools-Determinism-Linter) refuses a workflow that calls `Date.now`, `new Date()`, `performance.now`, `Math.random`, `crypto.getRandomValues`, `setTimeout`, `setInterval`, `setImmediate` or a bare `fetch(`, with `422 CS_WORKFLOW_NON_DETERMINISTIC`. The workflow API has the deterministic replacements: `cs.workflow.now()`, `cs.workflow.random()`, `cs.workflow.sideEffect(fn)` and `cs.workflow.sleep(ms)`.
- **At replay**, the executor checks each activity against the history. An activity whose type differs from the one the history has at its ID fails the decision task with `workflow: nondeterministic activity at act-<n>: history had "<type>", code requested "<type>"`. A local activity is checked against its marker the same way.
- **At replay** too, it checks each child workflow, signal and cancel request against the history, by its name in the run (see [Calls to other runs](#calls-to-other-runs)), and each upsert of search attributes, by its place among the upserts (see [Search attributes](#search-attributes)).

The replay checks see only the activity types, the workflow types, signal names and workflow IDs of the calls to other runs, and the attribute names of the upserts. A change that keeps the types but changes their order, or the timers, or the branches taken, replays without an error and may misbehave. A run keeps the version it started with, so a new version under the alias of a binding reaches only the runs that start after it, never a run whose history it would replay differently (see [Versions of a run](#versions-of-a-run)).

## Versions of a run

A run keeps the version of the workflow function it started with. The poller answers the first decision task it completes for a run with one more decision, before those of the function: a `RecordMarker` named `SousVersion`, whose details name the function and the version that ran, such as `{"function":"order-workflow","version":3}`. From then on every decision task and query task of the run runs that version, whatever the binding names, by its alias or its number. The poller checks it as it checks the version a binding names: the binding must still map the workflow type, the function must not be deleted, the version must allow the poller, and its bundle must match its digest and, for a signed version, its signature. A run whose version fails a check fails its decision tasks, and its queries, until the cause is gone or someone terminates it.

The replay of the workflow ignores the marker. A decision task that fails records nothing, so the next attempt of the first decision of a run resolves the binding again. A run that started before Sous recorded the marker has none, and runs the version the binding names at each decision task. A new run takes the version the binding names when its first decision runs: a new start, or a run that continues as new, whose history starts empty, or the run that Cadence's reset to the first decision completed starts (`--reset_type FirstDecisionCompleted`), whose history stops before the marker. Its activities run again, since its history has none of their ends.

## Limits

- One run of the function, one decision task, may make at most 10,000 calls of the workflow API and run for at most 5 seconds. Keep the decision task timeout that the workflow is started with (`TaskStartToCloseTimeout`) above that. The time the function waits for its local activities does not count as its own, and is bounded by the decision task timeout (see [Local activities](#local-activities)).
- A local activity has no `cancel()`, no retry policy and no heartbeat, and the decision task is not extended for it.
- The executor loads only the entry file of the bundle. A workflow cannot import other files.
- Every decision task replays the whole history, so the cost of a decision grows with the history of the run.
- Workflows run in cs-js only.
- `console.log` and `console.error` work; the executor keeps their lines for the run, and they are not shipped anywhere.
- Not supported: sticky execution.

## Observability

A decision task is not an activation: it leaves no activation record and no invocation metric. The history of the run in Cadence is the record; a `DecisionTaskFailed` event carries the error. The poller's warnings:

- `cadence decision poll failed: ...`: a long poll failed; it is repeated after 200 ms.
- `worker binding <tenant>/<namespace>/<name> is not polled: ...`: the binding names a domain its tenant does not own, and the poller leaves it out; `cs_cadence_bindings_unowned` counts it (see [Cadence Activities](Event-Sources-Cadence-Activities#observability)).
- `workflow <type> of run <id> could not decide: ...`: the decision task was failed, with the reason.
- `respond decision completed failed: ...` and `respond decision failed failed: ...`: the answer to Cadence failed.
- `the local activity <id> of run <id> (activation <id>) did not end with its decision task`: the poller stopped waiting for the outcome of a local activity, and timed it out.
- `query <query type> of workflow <type> of run <id> could not be answered: ...`: the workflow of a query task could not be resolved or replayed; the query was answered as failed, with the reason.
- `respond query task completed failed: ...`: the answer to a query task failed.

The activities of a workflow are activations, with `trigger.type` `cadence` and the run's IDs in `trigger.source`. Its local activities are too, with `local` `true` there.

## Related pages

- [Programming Model: Workflows](Programming-Model-Workflows): the workflow API, replay and failure handling.
- [Cadence Activities](Event-Sources-Cadence-Activities): activity bindings, heartbeats and cancellation.
- [Workflow Clients](Programming-Model-Workflow-Clients): starting a workflow from a function, and signaling, querying, cancelling and terminating its runs.
- [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow) and [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow): workflows end to end.
- [Determinism Linter](Development-Tools-Determinism-Linter): the publish-time check.
