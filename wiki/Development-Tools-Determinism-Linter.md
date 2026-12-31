# Development Tools: Determinism Linter

The determinism linter checks the code of a Cadence workflow when you publish it. If the code calls an API that breaks replay, such as `Date.now()`, the control plane rejects the publish with `CS_WORKFLOW_NON_DETERMINISTIC` and lists each call. Read this page when a publish fails with that code, or before you write a workflow.

## Why workflows must be deterministic

Cadence keeps a **history** of each workflow run: the activities it scheduled, the timers that fired, the results it received. For each new decision task, the Cadence poller **replays** the workflow: it runs the function from the beginning and feeds it the recorded results. This is how a run survives restarts, crashes and deployments.

Replay works only if the same history always leads to the same decisions. A call that reads the clock, random numbers or the network can return something else on each replay. The code may then take another branch and schedule an activity that the history does not have, and the decision task fails:

```text
workflow: nondeterministic activity at act-<n>: history had "<type>", code requested "<type>"
```

That failure can appear hours or days after the publish. The linter finds the common causes at the publish instead.

## Fix a rejected publish

This workflow has four banned calls:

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

1. Publish it. `cs publish` exits with `1` and prints the code `CS_WORKFLOW_NON_DETERMINISTIC (422)`, then one line for each call on standard error, in this form:

   ```text
   field <file>:<line>:<column>: <pattern>: <message>
   ```

   Here the calls are `Date.now` on line 2, `Math.random` on line 3, `fetch` on line 5 and `setTimeout` on line 9.

2. Replace each call with the one in [Banned APIs](#banned-apis). This version passes:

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

   The network request moved to the activity `LoadOrder`. The result of a Sous activity is the function's response, so the data is in `body`. The identifier comes from `ctx`, which holds `workflow_id`, `run_id` and `workflow_type`.

3. Run `cs publish` again. It uploads a new draft and publishes it. The rejected publish created no version and did not consume its draft.

You cannot run the linter on its own: the CLI has no command for it, and `cs fn test` does not run it.

## Banned APIs

| API | Why it breaks replay | Use instead |
|---|---|---|
| `Date.now` | Reads the clock | `cs.workflow.now()` |
| `new Date()` without arguments | Reads the clock | `cs.workflow.now()`. `new Date(value)` is allowed: it is deterministic when the value comes from the input or the history |
| `performance.now` | Reads the clock | `cs.workflow.now()` |
| `Math.random` | A new number on each replay | `cs.workflow.random()`, or `cs.workflow.sideEffect(fn)` |
| `crypto.getRandomValues` | New bytes on each replay | `cs.workflow.sideEffect(fn)`, or an activity |
| `setTimeout`, `setInterval`, `setImmediate` | Wait outside the history | `cs.workflow.sleep(ms)`, in a loop for repeated work |
| `fetch(` | The response is not in the history | An activity, with `cs.workflow.scheduleActivity` |

The replacements work because the history holds their value, or because the value is derived from it:

- `cs.workflow.now()` returns the time of the decision task in which the workflow first reached the call.
- `cs.workflow.random()` draws from a generator seeded by the run ID.
- `cs.workflow.sideEffect(fn)` runs `fn` once and records its value. A banned call inside `fn` still needs the [marker](#how-false-positives-are-handled).
- `cs.workflow.sleep(ms)` starts a durable Cadence timer.
- `cs.workflow.scheduleActivity(activityType, input, options)` returns a promise of the activity's result, which the history records. Use activities for all network and disk I/O.

[Workflows](Programming-Model-Workflows#the-workflow-api) describes the whole API.

## What it scans

The linter runs when the manifest has `cadence.kind` set to `workflow`. It does not run for activities or for functions without a `cadence` block, which may call any API.

| File of the draft | Scanned |
|---|---|
| `function.js` | Yes |
| `.js` files under `deps/` | Yes |
| Any other file, such as `manifest.json`, `lib/*.js` or a source map | No |

> **Note:** The scan runs before the control plane resolves the manifest's `imports`. A dependency that comes from a URL, or from a path outside `deps/`, is part of the workflow but is not scanned.

`cs publish` uploads only `manifest.json`, the entry file and the files that `imports` name by `path`. With the CLI, the scan therefore covers `function.js` and the imported `.js` files whose path is under `deps/`.

At a publish, the control plane checks the manifest first, then runs the linter, then resolves the imports, checks the signature and stores the version. Uploading a draft does not run the linter. Published versions are not scanned again.

## How false positives are handled

The linter matches text with regular expressions. It does not parse the code, so it also flags a banned name in a comment or a string, and calls such as `cs.http.fetch(`.

To allow one line, add the comment `cs-determinism-allow` to that same line, with the reason:

```js
const correlationId = cs.workflow.sideEffect(() => Math.random().toString(36)); // cs-determinism-allow recorded by sideEffect
```

The marker silences every violation on its line, and no other line. It is case-sensitive. Nothing checks the reason, so a person must.

When you review a workflow:

1. Search the change for `cs-determinism-allow`.
2. Read the reason on each line.
3. Confirm that the value comes from the history, the input or an activity's result, or that `sideEffect` records it.
4. If the reason is missing or unclear, ask for the code to change instead.

Most workflows need no marker outside `sideEffect`. If one needs several, move that logic into an activity.

## What it does not catch

A clean scan does not prove that a workflow is deterministic. The linter misses:

- **Indirect access**, such as `globalThis["Date"]["now"]()`, `const { now } = Date`, or `const f = fetch; f(url)`.
- **Other spellings**, such as `new Date` without parentheses.
- **Dependencies it does not scan.** See [What it scans](#what-it-scans).
- **Logic that changes between replays**, such as a decision based on a global variable that the code modifies.

The second check is the replay itself. The [executor](https://github.com/osvaldoandrade/sous/blob/main/internal/cadence/workflow) compares what the code asks for with what the history recorded in the same place, such as an activity's type, and fails the decision task when they differ. It does not compare everything: an activity with the same type and another input goes unnoticed. Code review has to find the rest.

A violation in a file under `deps/` is reported against that file, not against the code that calls it.

## The error response

The control plane returns HTTP 422 with the standard error envelope and a `violations` array, which has one entry for each call:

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

| Field | Meaning |
|---|---|
| `file` | The file's path in the draft |
| `line`, `column` | Where the call starts, counted from 1. The column counts bytes |
| `pattern` | The banned API, a stable name you can search for |
| `message` | What to use instead |

The entries are sorted by file, line, column and pattern, so the same code always gives the same list. With `cs publish -o json`, they are the `details` of the error.

The control plane writes no log line for a scan, and a publish that passes says nothing about it.

## Change the linter

For contributors to Sous:

- The banned APIs are the `bannedPatterns` slice in [`internal/cadence/determinism/scan.go`](https://github.com/osvaldoandrade/sous/blob/main/internal/cadence/determinism/scan.go). Add a case to `scan_test.go` with each new pattern.
- The publish calls the scanner from `checkDeterminism` in [`internal/app/publish/manifest.go`](https://github.com/osvaldoandrade/sous/blob/main/internal/app/publish/manifest.go). The tests of that path are `determinism_test.go` and `publish_workflow_test.go` in `internal/roles/control/`.
- The linter knows JavaScript only, because `cs-python` and `cs-wasm` do not support workflows. Another language needs its own table of patterns.

## Next steps

- [Building a Workflow](Tutorial-Building-a-Workflow): write, publish and run one.
- [Workflows](Programming-Model-Workflows): the workflow API in full.
- [Cadence Workflows](Event-Sources-Cadence-Workflows#determinism-requirements): how the poller runs and replays a workflow.
- [Error Codes](Reference-Error-Codes): the other codes a publish can return.
