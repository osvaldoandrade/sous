# Programming Model: Workflows

A workflow in Sous is a piece of orchestration code that decides which functions to invoke, in what order, and what to do with their results.

It runs on top of an external Cadence cluster and inherits Cadence's durability guarantees: a workflow can pause for hours or days, survive process crashes and cluster failovers, and resume exactly where it left off without losing intermediate state.

The platform's role is to host the workflow handler, dispatch activity invocations through the same envelope every other trigger family uses, and bridge results back to Cadence so the workflow can advance.

Today only the activity half of that role works. The Cadence poller runs activities for any WorkerBinding. It runs a workflow handler only for a binding whose `kind` is `workflow`, and no binding can have that kind: neither `cs cadence worker create` nor the request body of `POST /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers` has a `kind` field, and the control plane stores every binding as an activity binding. A function published with `"cadence": { "kind": "workflow" }` is checked by the determinism linter, but nothing runs it. Until that changes, a workflow runs in a Cadence worker written with a Cadence client library, and Sous runs its activities; [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) shows how. The rest of this page describes the model and the executor that the poller runs for a workflow binding.

The poller does not use a Cadence client library either: it speaks a JSON-over-HTTP protocol (`POST /v1/poll-activity-task`, `/v1/poll-decision-task`, and the matching `respond` paths, in `internal/cadence/client.go`) to the address in `cs_cadence_poller.cadence.addr`. Sous does not ship a service that serves these paths; one must sit in front of the Cadence cluster.

The model rests on a clean separation between two roles.

An **activity** is a single function invocation: a unit of work that may succeed, fail, or time out, and that Cadence will retry according to a policy declared on the workflow side.

A **workflow** is the coordination logic above the activities: it schedules them, awaits their results, branches on outcomes, and ultimately returns a final value.

Activities run in the invoker just like any other Sous function. The Cadence poller hands each activity straight to the invoker and waits for its outcome; no queue sits in between.

Workflows run in a separate executor that produces Cadence decisions rather than side effects.

The distinction is enforced at every layer — activities have arbitrary capabilities, workflows do not — and the platform treats the two execution paths as distinct dispatch surfaces with distinct contracts.

This page introduces the workflow execution model conceptually and frames what the MVP supports today.

The detailed API surface, decision encoding, and history walking lives in the executor code at `internal/cadence/workflow/executor.go`.

The operational mechanics of polling, dispatching, and responding to Cadence live in [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities).

## Activities versus workflows

The model's most important rule is that activities and workflows are not interchangeable.

Activities have side effects; workflows do not.

Activities can fail; workflows cannot fail in the same sense.

Activities run once per attempt; workflow handlers re-run from the start every time a decision is needed.

These differences are not stylistic — they are baked into the durability mechanism.

An **activity** is a published Sous function invoked through a Cadence ActivityTask.

From the function's perspective an activity invocation is indistinguishable from an HTTP or schedule invocation: the same `InvocationRequest` envelope arrives, the same manifest is enforced, the same runtime executes the handler.

The only differences are the `trigger.source` block, which carries Cadence identifiers, and the principal, which is the poller's service identity.

Activities are where work actually happens: external HTTP calls, KV writes, codeQ publishes, anything that interacts with the world.

Activities are allowed to be slow, allowed to fail, and allowed to be retried.

The function's manifest enforces its capabilities the same way it does for any other trigger.

A **workflow** is a piece of orchestration code that decides which activities to schedule.

Its only output is a list of Cadence decisions. The executor emits two kinds: schedule this activity, and complete the workflow with this value. It has no decision that fails the workflow.

A workflow does not perform side effects directly.

It does not open HTTP connections, it does not write to `cs.kv`, it does not publish to codeQ.

It reads the workflow's history and produces decisions that will affect the world only after Cadence persists them.

Everything observable about a workflow's progress is a side effect of the activities it scheduled, not a side effect of the workflow handler itself.

The cleanest mental model is that an activity is a function call and a workflow is the program that strings function calls together.

The difference from an ordinary program is that the program is restartable: Cadence may replay it from the beginning at any time, and the program is required to produce the same sequence of decisions when it does.

## MVP scope: scheduleActivity only

The v0.1 MVP intentionally exposes a single workflow API: `cs.cadence.scheduleActivity`.

A workflow handler in the MVP can do exactly two things — schedule an activity and await its result, or return a final value.

There is no support yet for the broader Cadence surface:

- No **child workflows**. A workflow cannot start another workflow as a sub-execution.
- No **signals**. A workflow cannot receive external messages mid-flight.
- No **versioned patches**. A workflow's code cannot branch on a `GetVersion`-style marker; deterministic edits require redeploying as a new workflow type.
- No **timers** beyond what `scheduleActivity` provides. A workflow cannot `sleep` independent of an activity's progress.
- No **queries**. A workflow cannot expose synchronous read-only endpoints to external callers.

These are scheduled as follow-up work and tracked in the roadmap.

The MVP scope is narrow on purpose: it covers the activity-orchestration pattern — schedule an activity, await its result, decide the next step — which is the dominant use case for the platform's first Cadence-integrated tenants. Activities are scheduled one at a time; see [Composition patterns](#composition-patterns).

The executor itself is implemented at `internal/cadence/workflow/executor.go`; the package doc lists the deferred features that the E8.01 follow-up will land.

The MVP's narrow API surface has a real upside: it minimizes the determinism footprint.

With only one source of non-determinism (the activity result the workflow awaits), the rules a workflow author must follow are short and easy to lint mechanically.

## Replay: why determinism is non-negotiable

Cadence does not persist a workflow's in-memory state.

It persists a **history** — an ordered log of events such as `WorkflowExecutionStarted`, `ActivityTaskScheduled`, `ActivityTaskCompleted`, and so on — and rebuilds the workflow's in-memory state by re-running the workflow function from the start every time a new decision is needed.

This is called replay, and it is the keystone of Cadence's durability model.

Every time Cadence needs a workflow to make progress, it dispatches a **DecisionTask** to a worker.

The worker pulls the workflow's complete history, calls the workflow handler with the same input the workflow originally received, and lets the handler run again.

As the handler executes, each call to `scheduleActivity` is matched against the history:

- If the history already contains a completion event for that activity (the handler has run before and the activity has since finished), `scheduleActivity` returns the stored result immediately. The handler keeps going as if the activity had completed synchronously.
- If the history does not yet contain a completion, the call suspends: the executor records a `ScheduleActivityTask` decision (or notes that one is already in flight) and short-circuits the handler. The DecisionTask completes with the decision list, Cadence persists it, and the workflow waits for the activity result.

When the activity eventually completes, Cadence dispatches a new DecisionTask.

The worker runs the workflow handler from the beginning again.

This time the history contains the activity's completion, so the same `scheduleActivity` call resolves immediately, the handler advances past that point, and execution continues until it either schedules another activity or returns a final value.

The diagram shows that loop as the poller code runs it for a workflow binding; as said above, no such binding can be created yet.

```mermaid
sequenceDiagram
    participant CADENCE as Cadence cluster
    participant POLLER as Cadence poller
    participant EXEC as workflow executor
    participant INVOKER as Invoker
    participant ACT as activity function

    CADENCE->>POLLER: DecisionTask (history)
    POLLER->>EXEC: Execute(bundle, history)
    Note over EXEC: replay handler from start<br/>match scheduleActivity to history<br/>suspend on first unresolved call
    EXEC-->>POLLER: Decisions: [ScheduleActivityTask A]
    POLLER->>CADENCE: RespondDecisionTaskCompleted
    CADENCE->>POLLER: ActivityTask A
    POLLER->>INVOKER: InvocationRequest (trigger=cadence)
    INVOKER->>ACT: run handler
    ACT-->>INVOKER: result
    INVOKER-->>POLLER: InvocationResult
    POLLER->>CADENCE: RespondActivityTaskCompleted
    CADENCE->>POLLER: DecisionTask (history + A completed)
    POLLER->>EXEC: Execute(bundle, history')
    Note over EXEC: replay again<br/>A resolves from history<br/>handler returns value
    EXEC-->>POLLER: Decisions: [CompleteWorkflowExecution]
    POLLER->>CADENCE: RespondDecisionTaskCompleted
```

The diagram shows the core loop.

Two DecisionTasks, two replays of the same handler, two distinct decision lists.

The handler's source code did not change between the two replays — only the history grew, and the handler's path through it advanced.

This mechanism is what gives Cadence its durability: there is no in-memory state to lose, because in-memory state is rebuilt from the history every time.

A worker can crash mid-decision and the next DecisionTask runs cleanly on a different worker.

A workflow can wait three days for an activity and resume without any worker holding state in the meantime.

The mechanism is also why **determinism is a hard requirement**.

If the handler takes a different path through its code on the second replay than it did on the first, the matched decisions will not line up, and the workflow's state will diverge from the history.

The executor detects the plainest case: when the code asks for a different activity type at a position where the history recorded another, `scheduleActivity` throws a nondeterminism error naming both types.

There is no graceful recovery: a non-deterministic workflow is a broken workflow.

## Deterministic style

A deterministic workflow function obeys a short list of rules.

Each rule maps to a class of non-determinism the linter can catch ahead of publish; see [Determinism Linter](Development-Tools-Determinism-Linter) for the mechanical check.

- **Do not read the wall clock.** A workflow that calls `Date.now()` returns a different value on every replay. Anything that depends on time must come from an activity that returns the time, or from a future timer API.
- **Do not generate random values inline.** `Math.random()` returns a different value on every replay. Randomness must come from an activity that returns the value the workflow then uses.
- **Do not iterate over unordered collections.** `for (const k of Object.keys(map))` is allowed by the JavaScript spec to visit keys in different orders. Always sort before iterating.
- **Do not call non-deterministic host APIs.** A workflow handler does not have access to `cs.kv`, `cs.codeq`, `cs.http`, or any other side-effect API. The only platform API available inside a workflow is `cs.cadence.scheduleActivity`.
- **Do not depend on hardware or process state.** Hostname, PID, environment variables, and free memory all vary between workers. None of them belong in a workflow.
- **Do not perform I/O.** A workflow cannot open a socket, write to disk, or block on an external resource. Side effects belong in activities.

The platform pre-empts most of these by simply not binding the dangerous APIs into the workflow runtime.

`console.log` is allowed (the executor captures the lines for diagnostics) but the platform does not surface them to user-visible logs in v0.1 — they exist for the test harness and for a future log-shipping hook.

The determinism linter scans workflow source ahead of publish for the patterns above.

It is a coarse gate, not a proof, and a workflow can still be non-deterministic in ways the linter cannot see (for example, depending on the iteration order of a `Map` whose insertion order varies between replays).

Treat lint as the first line of defense and write replay tests as the second.

## What the executor actually runs

The workflow executor (see `internal/cadence/workflow/executor.go`) is stateless across calls.

Each DecisionTask produces a fresh `Executor.Execute` invocation: a new JavaScript runtime, a fresh `activation` state object that mirrors the history's resolved activities, and a single pass through the workflow handler.

The executor binds `cs.cadence.scheduleActivity` as the only platform API and provides a minimal `console` shim so the handler can emit diagnostic lines.

The handler is called with `(input, ctx)`:

- `input` is the payload from `WorkflowExecutionStarted` in the history, decoded from JSON. A JSON object is passed as it is, any other JSON value as `{ value }`, and a missing or undecodable payload as `{}`.
- `ctx` is `{workflow_id, run_id, workflow_type}` — the durable identifiers for the run.

`cs.cadence.scheduleActivity(type, input)` takes the activity type and a value that it sends, as JSON, as the activity's input. It has no third argument. When the history holds the activity's completion it returns the result, decoded from JSON; the result of an activity that Sous ran is `{ statusCode, headers, body }`, with the data in `body`.

Two outcomes are possible.

If the handler returns a value, the executor encodes it as JSON and emits a `CompleteWorkflowExecution` decision.

If the handler suspends on an unresolved `scheduleActivity`, the executor emits the `ScheduleActivityTask` decision for it, if the history does not already hold one, and returns.

The executor signals suspension by throwing an opaque marker from `scheduleActivity`. The marker is an exception like any other to user code, so a `try` / `catch` around `scheduleActivity` also catches the suspension; a `catch` block must rethrow every error it does not handle itself, or the workflow carries on past a suspension it should have stopped at.

The MVP guards against truly pending async patterns (timers, network promises): if the handler returns a pending promise that did not arise from `scheduleActivity`, the executor surfaces a clear "use cs.cadence.scheduleActivity" error to the operator.

The executor caps replay work with `MaxRunSteps` (default 10 000) so a malformed workflow cannot spin forever on a single DecisionTask.

In practice the DecisionTaskTimeout from Cadence catches runaways well below this cap; the executor's own limit exists for the corner cases.

## Failures and retries

A workflow handles failure at two layers: the activity layer and the workflow layer.

At the activity layer, an individual activity can fail.

In Cadence, the retry policy of an activity is chosen by the workflow that schedules it. The executor's `scheduleActivity` sets none: it takes no options, and the `ScheduleActivityTask` decision it emits carries only the activity ID, type and input. Retry-policy support is part of the E8.01 follow-up.

Cadence retries failed activities according to the policy, when there is one, without re-running the workflow handler between attempts.

Sous never retries an activity itself: the poller reports a failed invocation to Cadence as a failed activity, and does the same when the invoker refused the invocation for lack of room or could not be reached.

The workflow only sees the final outcome (success or terminal failure).

When an activity terminally fails, the workflow handler observes the failure as an exception thrown at the `scheduleActivity` call site.

The author can catch it, log it, schedule a compensating activity, or rethrow to fail the workflow.

At the workflow layer, the workflow itself can fail.

A workflow that throws an uncaught exception in the handler does not fail in Cadence.

The executor returns the exception as an error, and the poller logs it and answers the DecisionTask as completed with no decisions. The poller does the same when the workflow type is not mapped, its version cannot be resolved or read, or its version does not grant the poller's role.

The client has no `RespondDecisionTaskFailed` call yet; until it does, nothing tells Cadence that the decision failed.

The model's overall failure handling is straightforward: activities own retry, workflows own composition.

The executor itself is intentionally thin, because every additional behavior at the workflow layer is a behavior that has to survive replay.

## Composition patterns

The MVP's `scheduleActivity`-only surface still supports a useful set of composition patterns.

**Sequential pipeline.**

A workflow schedules activity A, awaits its result, then schedules activity B with A's output as input.

The pattern fits ETL-shaped work where each step depends on the previous step's output.

Cadence persists the intermediate result, so a worker crash between A and B does not lose A's work.

**No parallel fan-out.**

A workflow cannot schedule several activities at once.

`scheduleActivity` is synchronous, and a call for an activity the history has not seen suspends the handler on the spot, so the calls in `Promise.all([scheduleActivity(...), scheduleActivity(...), ...])` schedule only the first activity in that DecisionTask.

The executor emits one `ScheduleActivityTask` decision per DecisionTask, and N independent items take N round trips through Cadence, one after another.

**Conditional branch.**

A workflow inspects the result of one activity and decides which activity to schedule next.

The branch is deterministic on replay because both branches always see the same prior result.

This is the most common pattern in business orchestrations: "if payment succeeded, ship the order; if it failed, send a notification."

**Saga.**

A workflow schedules a sequence of activities, each of which may have a compensating activity that undoes its effect.

If a downstream activity fails, the workflow catches the failure and schedules the compensating activities in reverse order.

The saga pattern is how workflows model multi-step transactions that span systems with no global commit.

These patterns compose freely.

A real workflow might process a list of items one by one, conditionally branch on the aggregate result, then run a saga to clean up partial state on failure.

The executor does not see any of these patterns — it sees a list of `scheduleActivity` calls produced by the handler — but the workflow author can reason about them as familiar control-flow shapes.

## The workflow contract

A workflow, like an activity, is a published Sous function with a manifest.

The manifest declares the runtime, the entry, the handler, and the limits — the same fields a regular function declares.

The workflow's manifest differs from an activity's in three ways:

1. The capability arrays should be empty.

A workflow cannot read KV, publish to codeQ, or call HTTP — those side-effect APIs are not bound into the workflow runtime, whatever the manifest grants.

The arrays must still be present, as in every manifest, because publish validates every manifest against the same schema; that validation does not look at `cadence.kind`, so a workflow manifest that grants capabilities is accepted, and the grants have no effect.

2. The manifest says it is a workflow.

The control plane tells a workflow from an activity by the manifest's `cadence.kind`: `"workflow"`, or `"activity"`, which is also what a manifest without the field means. The publish request has no such field.

3. Determinism lint runs.

The determinism linter runs only when `cadence.kind` is `"workflow"`, and applies the rules described above to `function.js` and every `deps/*.js` file.

A bundle that publishes as an activity can still fail to lint as a workflow.

These constraints make the workflow's contract tight by construction.

A workflow that publishes successfully is a workflow that passed the linter's patterns.

The executor then keeps it side-effect-free at execution time by simply not exposing the APIs a side-effecting workflow would need.

## Workflow versions and replay

Workflow versions are immutable, like activity versions.

A workflow that was published at version 3 yesterday is exactly the same bytes today, regardless of what version 4 and 5 contain.

Replay needs more than that: a workflow that started against version 3 must continue replaying against version 3 for the rest of its life.

The poller does not hold it there.

Cadence stores the workflow's `workflow_type` in the history, and on every DecisionTask the poller looks that type up in the binding's `activity_map` (there is no separate `workflow_map`) and resolves the reference again.

When the reference names an alias, moving the alias moves running workflows too: their next DecisionTask replays the history against the new version.

Activities behave the same way, which is harmless for them, because an activity is a single attempt and the version that runs it is simply the one the alias names at that moment.

For a workflow, a new version that schedules different activities in a different order breaks the running executions at their next replay.

A workflow binding that names a version number rather than an alias, or a new version started under a new workflow type, avoids this.

## Where to read next

- [Determinism Linter](Development-Tools-Determinism-Linter) — the publish-time check that catches the common non-deterministic patterns before a workflow ships.
- [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities) — the operational counterpart: WorkerBinding shape, polling, heartbeats, and crash recovery.
- [Programming Model: Triggers and Schedules](Programming-Model-Triggers-and-Schedules) — how the Cadence trigger family fits alongside HTTP and schedule triggers.
- [Programming Model: Functions](Programming-Model-Functions) — the activity contract: what an activity function is, what its manifest enforces, how its versions and aliases work.
