# Development Tools: Determinism Linter

Cadence workflows are durable because they are replayed. Every time a worker picks up a new DecisionTask for a running workflow, the host reconstructs the workflow's decision history from the persisted event log and feeds it back through the workflow handler from the beginning. The handler does not know it is replaying — it sees the same events in the same order and produces the same sequence of decisions. The framework recognises decisions it has already recorded and skips re-applying them; new decisions are appended to the history. This is the mechanism that lets workflows survive worker restarts, crashes, and rolling deploys without losing state.

The replay model imposes one absolute requirement on the workflow handler: the same input must always produce the same sequence of decisions. Any call that observes state outside the decision history — wall-clock time, system entropy, the network, the filesystem, the host event loop — breaks the invariant. The handler that sees a different `Date.now()` on replay takes a different branch and schedules a different activity than the one history recorded in that place; the workflow executor in [`internal/cadence/workflow`](https://github.com/osvaldoandrade/sous/blob/main/internal/cadence/workflow) then fails the decision with `workflow: nondeterministic activity at act-<n>: history had "<type>", code requested "<type>"`. The failure surfaces hours or days after the offending publish, when the broken handler happens to be replayed.

The determinism linter, introduced in roadmap task E8.03, is the publish-time static analyzer that catches these violations before the bundle is accepted. It lives in `internal/cadence/determinism/`. The control plane (the `control` role of `cs-server`) runs `ScanWorkflow` against the JS source files of any bundle whose manifest declares `cadence.kind == "workflow"` and rejects the publish with `CS_WORKFLOW_NON_DETERMINISTIC` when violations are found. That is the only place it runs: the CLI has no command that runs the scanner on its own, so the check happens when `cs publish` (or `POST .../versions`) is called.

The workflow executor gives the handler the workflow API, `cs.workflow`: `scheduleActivity`, `executeLocalActivity`, `sleep`, `now`, `random`, `sideEffect`, `waitForSignal`, `setQueryHandler`, `fail`, `cancelRequested`, `isCancelRequested`, `canceled`, `signalExternal`, `cancelExternal`, `executeChild`, `continueAsNew`, `searchAttributes` and `upsertSearchAttributes`. The remediation messages in the banned-API table below name its replacements for the banned calls. A published workflow runs for the decision tasks of a worker binding of kind `workflow`. [Programming Model: Workflows](Programming-Model-Workflows) describes the API.

The linter is a contract enforcer, not a code reviewer. It does not understand the workflow's intent, does not propose remediations beyond the per-pattern message, and does not look at any code outside the bundle's JS sources. Its job is to catch the small, finite set of banned APIs that experience has shown to break replay; the bigger problem of "is this workflow well-designed" is left to human review. The narrow scope is the source of the linter's value — a publish-time check that takes milliseconds and never falsely passes a Date.now call is more useful than a long-running heuristic that flags 5% of clean workflows.

## Which APIs are banned

The banned-API table is in `internal/cadence/determinism/scan.go`, in the `bannedPatterns` slice. The v0.1 list covers the canonical sources of non-determinism in a JavaScript workflow handler:

`Date.now` reads the wall clock. Two replays of the same handler observe different values, so any branch that compares `Date.now()` to a stored timestamp drifts on replay. The table's message suggests `cs.workflow.now()`, the workflow's time, which every replay reads the same.

`Math.random` reads the system entropy pool. The same argument applies: every replay observes a different number. The table's message suggests `cs.workflow.sideEffect`, which records a value in the history; `cs.workflow.random()` gives numbers that every replay of a run draws the same.

`new Date()` with no arguments reads the wall clock, exactly like `Date.now()`. The regex is anchored to the no-arg form (`new Date(\s*)`); `new Date(input.startedAtMs)` is deterministic when the argument comes from history and is not flagged.

`setTimeout`, `setInterval`, and `setImmediate` schedule callbacks against the host event loop. A workflow waits through the decision history instead: `cs.workflow.sleep(ms)`, named in the table's message, starts a Cadence timer, and the history records when it fired.

`fetch` performs unmediated network I/O. Two replays of the same handler will see different responses (or the same response with a different `Date` header), and the network call is not recorded in history. The remediation is to delegate the I/O to an activity that the workflow schedules with `cs.workflow.scheduleActivity` — the activity result is what lands in history, and the workflow handler observes the same recorded result on every replay.

`performance.now` reads the monotonic clock. Same problem as `Date.now`, same remediation.

`crypto.getRandomValues` reads system entropy. Same problem as `Math.random`, same remediation: produce the value in an activity so it is recorded into history.

The patterns are pre-compiled regular expressions, not AST queries. A full JS AST walk via goja would catch a handful of additional false negatives (`globalThis.Date.now` aliased through a binding, for example) but would pay parser cost on every publish. The trade-off documented in `scan.go`'s package comment is intentional: regex scanning is cheap, the false-negative rate of a careful pattern set is low, and authors who genuinely need a banned API behind a deterministic wrapper have the per-line escape hatch described below.

## How the linter is invoked

The linter runs in one place, and automatically: the control plane invokes `ScanWorkflow` on every publish of a bundle whose manifest declares `cadence.kind == "workflow"` (`checkDeterminism` in [`internal/app/publish/manifest.go`](https://github.com/osvaldoandrade/sous/blob/main/internal/app/publish/manifest.go)). Violations produce an HTTP 422 error envelope with `code: CS_WORKFLOW_NON_DETERMINISTIC` and a `violations` array that gives, for each call site, the file path, the 1-indexed (line, column) pair, the banned pattern name, and the remediation hint. The publish is rejected — no version record is created, no draft is consumed, the author sees the diagnostic and fixes the handler.

There is no local command for the check. `cs publish` prints the control plane's error and exits `1`, so the diagnostic reaches the author through the publish itself. A failed publish leaves the draft as it was; after fixing the handler, the author uploads a new draft and publishes that.

## What scanning covers

The scanner walks the file map of the draft, as it was uploaded, and applies every banned pattern to every JS source it finds. `function.js` is always scanned. Files under `deps/` that end in `.js` are also scanned when the draft itself contains them. The scan runs before the control plane resolves the manifest's `imports` into `deps/`, so a dependency that is frozen at publish time is not scanned: a banned API reached through such a dependency passes the linter, and only replay catches it. `cs publish` uploads only `manifest.json`, the entry file and the files that imports name by path, so for a draft uploaded with the CLI the scan covers `function.js` alone.

Files outside the JS source set are skipped. `manifest.json` is not scanned (the regex would happily match the substring `Date.now` inside an unrelated comment). `lib/` and other non-`deps/` directories are not scanned. Non-`.js` files under `deps/` (README, TypeScript sources, source maps) are not scanned. The filter is conservative: anything that will not execute under the runtime is out of scope.

The scan is deterministic. File names are sorted alphabetically before iteration; violations within a file are sorted by (line, column, pattern name). Repeated runs of `ScanWorkflow` over the same input produce byte-identical output, which makes the publish-time diagnostic easy to diff against a local run.

## How false positives are handled

The linter has one escape hatch: the `cs-determinism-allow` line comment. Any line containing that substring suppresses every violation on the same line. The marker is line-scoped, so an opt-out on line 42 does not silence line 43 — reviewers can audit each exception independently.

```js
const correlationId = Math.random().toString(36); // cs-determinism-allow recorded via sideEffect downstream
```

The marker is intentionally heavyweight. The substring is long enough that it cannot appear by accident, the comment is on the same line as the violation so a code-review diff makes the opt-out visible, and the keyword `allow` makes the intent explicit. The expectation is that operators review each marker at PR time and document the justification in the comment — "history-derived input", "only reached in a branch that never runs on replay", or a similar one-liner that explains why the determinism rule is safe to bypass here.

Markers should be rare. A workflow that needs more than a handful of opt-outs is almost certainly fighting the replay model and is better refactored to push the non-deterministic logic into an activity. The escape hatch exists for the cases where the determinism is established by code the linter cannot statically see.

## What to do instead

The replacements share a single idea: anything that is not in the decision history must be recorded into history, or derived from it, before it is read. The workflow API (`cs.workflow`) does that:

- For wall-clock time, `cs.workflow.now()`: the time of the decision task in which the workflow reached the call, the same in every replay.
- For random numbers, `cs.workflow.random()`: a generator seeded by the run ID.
- For any other value that must not change between replays, `cs.workflow.sideEffect(fn)`: `fn` runs once and its value is recorded in the history. A banned call inside `fn` still needs the `cs-determinism-allow` marker.
- For waiting, `cs.workflow.sleep(ms)`: a durable Cadence timer.

For network and disk I/O, call an activity. Activities are the platform's unit of non-deterministic work — the poller runs them as ordinary function invocations, their results are recorded into history, and the workflow handler observes the activity result deterministically on every replay. `cs.workflow.scheduleActivity(activityType, input, options)` returns a promise that resolves with the recorded result once the history has it. The full pattern is documented in [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows).

A workflow handler that follows these conventions has no need for the escape hatch. It reads time and randomness from `cs.workflow`, and pushes I/O to activities. The determinism linter then has nothing to flag, the publish goes through clean, and the workflow replays correctly on every DecisionTask.

## Static analysis scope

The determinism linter is a static analysis. It catches the patterns it knows about — the entries in the banned table — and nothing else. It does not, and cannot, catch every source of non-determinism. A handler that reads from a global mutable variable, that depends on JavaScript's `Map` iteration order in a way that varies across engine versions, or that hashes a JSON object whose key order is not stable will all replay non-deterministically and the linter will not flag it. The runtime replayer is the safety net for everything the static scan misses; the linter's job is to catch the mechanical mistakes early, not to prove the workflow correct.

## Diagnostic format

When the linter fails a publish, the control plane answers HTTP 422 with the standard error envelope, extended with one `violations` array that has one entry per banned-API call site, across all scanned files. Each entry carries `file`, `line`, `column`, `pattern`, and `message`. The shape matches the `Violation` struct in `scan.go` and `writeDeterminismViolations` in the control plane:

```json
{
  "error": {
    "code": "CS_WORKFLOW_NON_DETERMINISTIC",
    "message": "workflow function contains 2 nondeterministic call(s); see violations[]",
    "request_id": "req_...",
    "violations": [
      {
        "file": "deps/utils.js",
        "line": 7,
        "column": 12,
        "pattern": "Math.random",
        "message": "Math.random() is nondeterministic; use cs.workflow.sideEffect for entropy."
      },
      {
        "file": "function.js",
        "line": 14,
        "column": 22,
        "pattern": "Date.now",
        "message": "Date.now() reads the wall clock; use cs.workflow.now() inside workflows."
      }
    ]
  }
}
```

The diagnostic is intentionally structured so that editor integrations, CI annotators, and the publishing agent can all parse it. The `file:line:column` triple is the GNU-standard error location; the `pattern` slug is a stable identifier the author can search for; the `message` is the remediation hint, which names the `cs.workflow` replacement (see [What to do instead](#what-to-do-instead)).

`cs publish` prints each violation on standard error as a line `field <file>:<line>:<column>: <pattern>: <message>`, after the code `CS_WORKFLOW_NON_DETERMINISTIC (422)`, and exits `1`; with `-o json` they are the `details` of the error. The publish-time check is silent on success — the bundle simply lands as a new version. The control plane writes no log line of its own for a scan.

## Examples of clean and dirty workflows

A clean workflow handler that the linter accepts. The executor calls it with the workflow's input and a context that carries `workflow_id`, `run_id` and `workflow_type`:

```js
export default async function remind(input, ctx) {
  const loaded = await cs.workflow.scheduleActivity("LoadOrder", { id: input.orderId });
  const order = JSON.parse(loaded.body);
  if (order.status === "pending") {
    await cs.workflow.sleep(60000);
    await cs.workflow.scheduleActivity("ReminderEmail", { id: order.id, requestId: ctx.run_id });
  }

  return { workflowId: ctx.workflow_id, orderId: order.id, checkedAt: cs.workflow.now() };
}
```

Every non-deterministic operation is routed through an activity or the workflow API, and the identifier comes from the context rather than from entropy. On the first decision task `scheduleActivity("LoadOrder", ...)` schedules the activity and the handler waits on its promise; on the next one the promise resolves with the result that history recorded (for a Sous activity, the function's response, whose data is in `body`). The value the handler returns becomes the workflow's result. The linter sees zero violations.

A dirty workflow handler that the linter rejects:

```js
export default async function (input) {
  const startedAt = Date.now();
  const id = Math.random().toString(36);

  const response = await fetch(`https://orders.internal/${input.orderId}`);
  const order = await response.json();

  if (order.status === "pending") {
    setTimeout(() => console.log("waiting"), 60_000);
  }

  return { statusCode: 200, body: JSON.stringify({ id, startedAt, orderId: order.id }) };
}
```

The linter reports four violations on this handler: `Date.now` on line 2, `Math.random` on line 3, `fetch` on line 5, and `setTimeout` on line 9. Each violation carries the remediation hint from the banned-API table. The author rewrites the handler to match the clean example above (`cs.workflow.now()`, `cs.workflow.random()`, an activity for the fetch, `cs.workflow.sleep`), uploads a new draft, and the publish proceeds.

## Linter performance

The scan is O(patterns × bytes) per file. With nine banned patterns and a typical workflow JS source of a few kilobytes, the scan takes microseconds. A bundle with twenty deps files runs to a millisecond at most. The cost is invisible on the publish hot path.

The performance budget is intentionally generous because the linter is on the critical path of every workflow publish. A future version that adds AST-based checks for the harder cases (aliased globals, dynamic property access) will pay parser cost, which is two orders of magnitude more expensive. The team has explicitly chosen to keep the v0.1 linter regex-based and accept the residual false-negative rate — the runtime replayer is the safety net that catches everything the static scan misses.

The scan is also memory-light. It allocates a single `[]int` for the newline index per file and a per-pattern slice of match offsets; the per-file working set is proportional to the source size and is freed when the function returns. Even a pathological bundle with hundreds of deps files stays under a megabyte of resident memory during the scan.

## Integration with the publish flow

Uploading a draft does not run the linter: the control plane stores the uploaded files without parsing the manifest. The check happens at publish. The control plane decodes the draft's files, checks their sha256 against the draft, and parses the manifest (a manifest that does not parse fails with `CS_VALIDATION_MANIFEST_INVALID`). It then inspects the `cadence` field. A manifest without a `cadence` block is treated as a non-workflow function; the determinism linter does not run. A manifest with `cadence.kind == "activity"` is a Cadence activity; the linter does not run because activities are non-deterministic by design — they exist precisely to wrap the I/O that workflows cannot perform.

A manifest with `cadence.kind == "workflow"` triggers the scan: the control plane calls `ScanWorkflow` on the draft's files. A non-empty result fails the publish with `CS_WORKFLOW_NON_DETERMINISTIC` and the violations array; no version is reserved and the draft is not consumed. An empty result lets the publish continue: the control plane resolves the manifest's imports, checks the signature, and stores the version.

Because the check runs at publish, a draft is held to the linter of the control plane that publishes it, not of the one that received the upload. Versions that are already published are never scanned again, so a banned pattern added to the table later does not reject them; runtime replay remains the safety net for those.

## Linter coverage and limitations

The linter scans JavaScript sources. The cs-python and cs-wasm runtimes do not currently support workflows; when they do, the linter will need a per-language banned-API table. The expectation is that the patterns are language-portable in spirit (Date.now, Math.random, fetch all exist in cs-python under different names) but the regex set will be different per language. The codebase is structured to make adding `ScanPythonWorkflow` and `ScanWasmWorkflow` straightforward — each is a new function next to `ScanWorkflow` with its own banned-pattern table.

The linter does not catch indirection through dynamic property access. A handler that writes `const d = global["Date"]["now"]()` evades the regex. The team has accepted this gap because the alternative — full AST analysis — is disproportionate to the threat. Workflow authors who write the dynamic-access pattern are deliberately bypassing the check, and the runtime replayer will reject the resulting non-determinism the first time the handler is replayed.

The linter does not catch indirection through user functions. A handler that uses a util module under `deps/` of the uploaded draft, which itself calls `Date.now()`, will produce a violation against the util module's file, not against the handler. This is the right behavior — the violation needs to be fixed where it occurs — but it does mean authors occasionally see the lint failure on a file they did not edit. The remediation is the same: take the value from the workflow's input, or push the call into an activity.

The linter does not catch type-system shenanigans. A handler that destructures `const { now } = Date` and calls `now()` would, in principle, evade a naïve check; the pattern `Date.now` does not appear in `now()`. The v0.1 regex set anchors `Date\.now\b` so a literal `Date.now` is the only form caught. Authors who write the destructured form are deliberately circumventing the check; the runtime replayer is the backstop, and code review is the human gate.

## Operator review at code-review time

The `cs-determinism-allow` escape hatch is the only way to suppress a violation without changing the handler. Its design assumes a human reviewer will look at every marker at PR time. The substring is long and specific (`cs-determinism-allow`) so the marker is searchable across the corpus, the line-scoped semantics mean each marker has to be justified independently, and the comment style is conventional (`// cs-determinism-allow <justification>`) so reviewers know what to look for.

The recommended PR-review checklist is short. Search the diff for `cs-determinism-allow`. For each match, read the comment that follows. Confirm the justification corresponds to an actual deterministic source — typically a history-derived input or activity result a few lines up. If the justification is missing or ambiguous, the marker is rejected and the author rewrites the code to avoid the banned API outright.

In practice, well-written workflows accumulate zero markers. Activities cover the legitimate needs for time, entropy and I/O, and the linter's patterns target the JS standard library's non-deterministic surface specifically. An author who finds themselves reaching for the marker more than once or twice per workflow is usually better served by moving that logic into an activity — or by asking the platform team for the missing host API rather than multiplying markers.

## CI integration

The standard Go test workflow exercises the linter through `internal/cadence/determinism/scan_test.go`. The tests cover the banned-pattern table, the line-scoped escape hatch, the deps directory traversal, and the deterministic output ordering. A PR that adds a new banned pattern is expected to add a corresponding test case; a PR that changes the escape-hatch semantics is expected to update the test coverage accordingly.

The control plane's tests cover the integration: a publish of a non-workflow bundle skips the linter, a publish of a workflow with violations returns the typed error, a publish of a clean workflow proceeds. The integration tests are in `internal/roles/control/` (`determinism_test.go` and `publish_workflow_test.go`); they exercise the draft-upload-and-publish path against a control plane started in the test.

There is no CLI command for the linter, so the CLI's tests do not cover it; the diagnostic reaches the author through the error that `cs publish` prints.

## The relationship to the workflow runtime

The linter is part of a layered defense. The first layer is the linter itself, running at publish time and catching the small finite set of banned APIs. The second layer is the workflow executor, running at every DecisionTask and checking each activity the code schedules against the activity that history recorded in the same place. The third layer is the operator review, running at PR time and catching the design-level non-determinism the linter cannot see.

Each layer has a different cost and a different coverage. The linter is cheap, automatic, and narrow. The runtime is expensive, automatic, and exact. The operator review is expensive, manual, and broad. The combination is what makes the workflow story practical — the linter handles the 80% of mistakes that are mechanical, the runtime handles the residual mechanical mistakes the linter misses, and the operator review handles the design-level mistakes that no static check can see.

For the full Cadence integration story — DecisionTasks, ActivityTasks, the replay model, the worker poll loop — see [Event Sources: Cadence Workflows](Event-Sources-Cadence-Workflows). The determinism linter is the publish-time gate; the workflow runtime is the execution-time gate. Both exist because replay correctness is non-negotiable, and the two together are what let the platform make the durability guarantee Cadence is designed to provide.
