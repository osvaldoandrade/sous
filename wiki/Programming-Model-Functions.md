# Programming Model: Functions

A **function** is the code you publish, with its manifest. This page explains what a function consists of, how it moves from upload to production, what limits it runs under, and what Sous records about each run.

If you have not published a function yet, start with [Getting Started](Developers-Getting-Started).

## What identifies a function

A function has a **tenant** (who owns it), a **namespace** (where it is grouped) and a name. The three together identify it in every API path and record.

To run it, you also say which code: a version number, or an alias that points at one.

Creating a function twice with the same runtime, entry and handler returns the existing function. Creating it with different ones fails with `CS_ALREADY_EXISTS`.

Deleting a function (`cs fn delete`) stops it on every path. The delete also removes its versions and aliases, the schedules and subscriptions that run it, and its activities in worker bindings. The name is then free. If you create a function under it again, version numbers continue from the old ones, so a number never names two different pieces of code.

## The bundle: source plus manifest

A bundle has two files: the code and `manifest.json`.

| Runtime | Entry file | What you upload |
|---|---|---|
| `cs-js` | `function.js` | JavaScript source, with the handler as its `default` export |
| `cs-python` | `function.py` | Python source |
| `cs-wasm` | `module.wasm` | A WebAssembly module that you compile first |

JavaScript and Python have no build step. Sous stores the bundle under the SHA-256 of its content.

The **manifest** declares the function's runtime, limits and capabilities:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": {
    "timeoutMs": 5000,
    "memoryMb": 128,
    "maxConcurrency": 10
  },
  "capabilities": {
    "kv": { "prefixes": ["orders/"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["orders.events"] },
    "http": { "allowHosts": ["api.example.com"], "timeoutMs": 3000 }
  }
}
```

Every field above is required except `runtime`, which is `cs-js` when you leave it out. The limits have no defaults in the manifest.

### Limits

| Field | Range | Meaning |
|---|---|---|
| `timeoutMs` | 1 to 900,000 | How long one run may take |
| `memoryMb` | 16 to 4096 | How much memory one run may hold, in MiB |
| `maxConcurrency` | 1 to 100 | How many runs of one version may go on at once in one invoker process |

A publish can set other values, with `--timeout-ms`, `--memory-mb` and `--max-concurrency`. The version keeps the values it was published with. [Resource budgets](#resource-budgets) explains what happens at each limit.

### Capabilities

A **capability** is something the manifest lets the function reach.

| Field | Required | Grants |
|---|---|---|
| `kv` | Yes | Keys of the key-value store (`cs.kv`) that start with one of `prefixes`, and the operations in `ops`: `get`, `set`, `del`, `incr`, `setIf` |
| `codeq` | Yes | Publishing to the codeQ topics in `publishTopics`. An entry that ends in `*` covers every topic with that beginning. Topics that start with `cs.` belong to Sous and are always refused |
| `http` | Yes | HTTP requests to the hosts in `allowHosts`, each at most `timeoutMs` long (1 to 30,000). A host must match exactly; there are no wildcards |
| `invoke` | No | Calling the functions in `functions`, at most 64. Each is a function of the caller's namespace, or `namespace/function` |
| `cadence` | No | Starting and talking to workflows in the Cadence domains in `domains`, at most 64. See [Workflow Clients](Programming-Model-Workflow-Clients) |

Use empty lists in the required sections to grant nothing. A function with only empty lists can compute and return a value, and nothing else.

Each Cadence domain must be one that the configuration gives your tenant (`cs_cadence_poller.tenant_domains`). A publish that names another fails with `CS_AUTHZ_DENIED`.

### Optional fields

| Field | Values | Meaning |
|---|---|---|
| `durability` | `sync` (default), `async` | When the activation of a synchronous call is written. See [Durability of activations](#durability-of-activations) |
| `sampling` | For example `{"mode": "tail", "tailOnError": true, "tailOnSlowMs": 250}` | Which activations are kept in full. See [Sampling of activations](#sampling-of-activations) |
| `logs` | `end` (default), `live` | Whether log lines are also written while the function runs. See [Live logs](#live-logs) |

A publish can override each of them in its configuration. The version keeps the values it was published with, and a [signature](Managing-Functions-Signing-and-SBOM) covers them when they are not the default.

> **Note:** The control plane ignores manifest fields it does not know. A misspelled optional field has no effect and gives no error.

[Schemas](Reference-Schemas) lists every field and rule.

### What the runtimes isolate

`cs-js` and `cs-wasm` treat your code as untrusted. It has no file system, no processes and no network of its own. Every effect goes through the host calls, `cs.*`, and each call is checked against the manifest.

`cs-python` runs the host's CPython as a separate process, with resource limits and an audit hook that refuses starting processes and opening sockets. It reaches the same host calls through [the module `cs`](Creating-Functions-Python#host-calls-the-module-cs). On Linux the interpreter runs in namespaces that keep it from the host's files, other processes and the network.

> **Warning:** Outside Linux, or with `cs_invoker_pool.isolation.python: none`, a Python function runs as the server's user and can read what that user can read. See [Security](Operators-Security#the-runtimes).

## Lifecycle: draft, version, alias

```mermaid
stateDiagram-v2
    [*] --> Draft: upload
    Draft --> Version: publish
    Draft --> [*]: expires
    Version --> Alias: point an alias at it
    Alias --> Alias: move to another version
    Version --> [*]: delete the function
```

A **draft** is an uploaded bundle that is not yet a version. You cannot change a draft; you upload another one. Several drafts of a function can exist at once, each with its own ID. A draft expires after 24 hours by default (`cs_control.limits.draft_ttl_seconds`).

A **version** is an immutable published bundle, numbered from 1. Its code and configuration never change. A publish that was abandoned can leave a gap in the numbers. You cannot delete a single version, only the whole function.

An **alias** is a name such as `prod`, `canary` or `staging` that points at one version. It is the only part of the lifecycle that moves. To release or roll back, move the alias:

```bash
cs alias set reconcile prod 13
```

`cs alias delete` removes an alias.

A call reads the alias either before or after the move, never in between. The process that moves the alias sees the change at once. Other processes keep what they read for up to `server.invocation_reads.cache_ttl_ms`, 1 second by default, so an invoker or gateway in another process may run the old version for that long. Runs already in progress finish on the version they started with.

[Versioning and Aliases](Managing-Functions-Versioning-and-Aliases) covers repeated publishes, promotion patterns and rollback.

## Two privilege layers: roles and capabilities

Two separate lists constrain each version:

| | Roles | Capabilities |
|---|---|---|
| Question | Who may start this version, and through which trigger? | What may this code reach while it runs? |
| Where you set it | The publish: `authz` in the version's configuration, or the `--invoke-*-roles` flags | `capabilities` in `manifest.json` |
| When it is checked | Before the function runs | At each host call |
| Who checks it | The gateway and the control plane for calls, the invoker for a schedule's tick, the Cadence poller for a task | The process that runs the function |
| Without an entry | Nobody may start the version | The call fails with `CS_RUNTIME_CAPABILITY_DENIED` |

The role lists are:

| Field in `authz` | CLI flag | Covers |
|---|---|---|
| `invoke_http_roles` | `--invoke-http-roles` | Calls through the gateway and through the API |
| `invoke_schedule_roles` | `--invoke-schedule-roles` | [Schedules](Event-Sources-Schedule) |
| `invoke_cadence_roles` | `--invoke-cadence-roles` | [Cadence tasks](Event-Sources-Cadence-Activities) |

One version can fill several lists and serve several triggers. [codeQ subscriptions](Event-Sources-codeQ-Topics) have no list: the action `cs:subscription:create` decides who can subscribe a function. For `cs.invoke`, the caller's `invoke` capability decides.

Both layers belong to the version. To change either, publish a new version.

By default a function runs in its own process. The invoker then checks each call the process hands it (keys, codeQ, `cs.invoke`, heartbeats and workflows) a second time, against the manifest of the stored bundle. An HTTP request to a host that is not listed is refused before any DNS lookup.

## What a publish checks

The control plane runs these steps in order. If one fails, no version appears.

1. **Find the draft.** A missing draft fails with `CS_NOT_FOUND`. So does an expired one, or with `CS_VALIDATION_FAILED` if it is not removed yet. A draft that was already published returns the version it became. If the request now asks for another configuration, it fails with `CS_IDEMPOTENCY_CONFLICT`.
2. **Validate the manifest.** An error fails with `CS_VALIDATION_MANIFEST_INVALID` and names the field, for example `unsupported runtime` or `timeoutMs out of range`. The manifest's runtime must be the function's, and capabilities repeated in `config.capabilities` must equal the manifest's; otherwise the publish fails with `CS_VALIDATION_FAILED`.
3. **Check a workflow for determinism.** Only when the manifest has `cadence.kind: "workflow"`. Forbidden calls fail with `CS_WORKFLOW_NON_DETERMINISTIC` and a list of violations.
4. **Freeze the imports and check the size.** Declared imports are fetched from the allowed mirrors and stored in the bundle. A bundle over `cs_control.limits.max_bundle_bytes` fails with `CS_BUNDLE_TOO_LARGE`.
5. **Check the signature.** An unsigned publish is accepted unless the installation sets `plugins.signing.required: true`. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).
6. **Reserve the number and store the version.** The bundle and the SBOM are written first, then the version, then the alias if you named one. If this step is interrupted, publish the same draft again to complete it; it keeps its number.
7. **Write the audit event** `function.publish`, with the principal, the version, the bundle's SHA-256 and the draft.

Things to know:

- **No step loads the code.** JavaScript that does not parse, or a `cs-wasm` module that does not start, fails at its first call.
- **A publish does not move an alias** unless you name one, with `--alias` or `alias` in the request.

## Calling another function

A function calls another function of its tenant with `cs.invoke(ref, event)` in `cs-js` and `cs-python`, or the import `cs_invoke` in `cs-wasm`, and waits for its answer. The ref is `function` or `namespace/function`, optionally followed by `@alias` or `@version`. Without either, the call runs the latest version.

The caller's manifest must list the function, next to its other capabilities:

```json
{
  "capabilities": {
    "invoke": { "functions": ["notify", "billing/charge"] }
  }
}
```

What the called function runs with:

- **Its own manifest, limits and secrets**, never the caller's.
- **No role check.** The caller's capability decides, and the called version's `authz` lists do not apply.
- **The principal** `function:<namespace>/<function>` of the caller, with no roles. If it needs the end user's identity, pass it in the event.
- **Its own activation**, with the trigger `invoke`. `trigger.source` holds the caller's activation (`parent_activation_id`), the first one of the chain (`root_activation_id`) and the `depth`. `GET /v1/tenants/{tenant}/activations/{id}/tree` returns the whole tree.

Three limits apply:

- **Deadline.** The called function must end by the caller's deadline, its own timeout or the timeout of the call, whichever comes first. It stops when the caller stops.
- **Depth.** A chain may be `cs_invoker_pool.limits.invoke_depth` calls deep, 8 by default. The next call fails with `CS_INVOKE_DEPTH_EXCEEDED`.
- **Room.** The caller keeps its place in the invoker while it waits, so the call does not wait for a place. Without room it fails at once with `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT`. A function that calls itself needs a `maxConcurrency` above 1.

If the called function fails, the call fails with `CS_INVOKE_FAILED` and carries the code that function chose. The [Host Contract](Reference-Host-Contract#calling-another-function) has the full contract and every error.

If the caller does not need the answer, publish to a codeQ topic that the other function subscribes to instead.

## The activation: the durable record

An **activation** is the record of one run of a function.

| It holds | It does not hold |
|---|---|
| The reference that was requested and the version that ran | The input event |
| The trigger's type and source | The caller's principal |
| The status, the start, the end and the duration | How much memory or processor time the run used |
| The result or the error | |
| The request ID, and the parent and root activations of a chain of calls | |

The function's log is stored next to it. Read them with:

```bash
cs activation get <activation_id>
cs logs <activation_id>
cs activation list --function reconcile
```

Who changed a function, its versions or its aliases is in the audit history, not in the activation.

### Status

| Status | Meaning |
|---|---|
| `queued` | An asynchronous API call was accepted and has not started |
| `running` | Queued work started, or a synchronous call with a [live log](#live-logs) is running |
| `success` | The function returned |
| `error` | The function failed, or the client of a synchronous call went away and that stopped it |
| `timeout` | The function did not end by its deadline |

The last three are final. A final record never changes, and work that arrives again under the same activation ID gets the stored outcome instead of another run. See [Idempotency](Programming-Model-Triggers-and-Schedules#idempotency).

A client that goes away stops a synchronous call; in `cs-js` the error type is then `Canceled`. It does not stop queued work, or a call through the gateway with an `Idempotency-Key`. Those can still end early, at the deadline or when the invoker stops.

### Retention

Activations are kept for `cs_control.limits.activation_ttl_seconds`, 7 days by default. Sous does not delete one earlier.

### Durability of activations

`durability` says when the activation of a synchronous call is written. Set it in the manifest, or as `config.durability` in the publish, which wins.

| Value | The caller gets the answer | Reading the activation right after |
|---|---|---|
| `sync` (default) | After the activation and its log are written | Finds it, if the [sampling](#sampling-of-activations) records it |
| `async` | As soon as the function returns | May return `404` for a few milliseconds |

`async` removes one durable write from the response time, about 7 ms on the reference machine. The invoker writes these activations in batches after answering.

> **Warning:** With `async`, an activation can be lost although its caller got an answer: when the invoker is killed, or when storage is down while the invoker writes. Keep `sync` if a client must read the activation.

With `async`, until the record is written, the activation is also missing from the lists, and its log reads without its end. With `sync`, a record that cannot be written fails the call.

These are always written as with `sync`, whatever the version says:

- a call with an `Idempotency-Key`, because a repeat gets the recorded outcome;
- a Cadence activity, because Cadence may deliver it again;
- queued work, which is also recorded when it starts.

For operators:

- The invoker holds up to 1024 activations or 32 MiB. When that queue is full, it writes before answering. `cs_invoker_activation_sync_fallbacks_total` counts those calls.
- When it stops, the invoker writes what it still holds, for up to 5 seconds.
- A failed write is tried again a few times, then logged and counted in `cs_invoker_activation_write_failures_total`.
- `cs_invoker_activation_lag_seconds` shows how late the records are. See [Observability](Operators-Observability).

### Sampling of activations

`sampling` says which activations are kept in full. Without it, all are. Set it in the manifest in camelCase, or as `config.sampling` in the publish in snake case, which wins.

| Mode | Fields | Keeps |
|---|---|---|
| `always` (default) | | Every activation |
| `head` | `headPerMinute` | The first ones of each minute. The others are not recorded |
| `tail` | `tailOnError`, `tailOnSlowMs` | A record of every activation, with the result and the log only for those that failed or were slow |
| `probabilistic` | `probability` | A share of the activations, chosen by their IDs |

The caller gets its answer whatever the policy keeps. An invalid policy fails the publish: with `CS_VALIDATION_MANIFEST_INVALID` in the manifest, or `CS_VALIDATION_FAILED` for `config.sampling`.

These are always kept in full:

- a call with an `Idempotency-Key`;
- a Cadence activity;
- an asynchronous API call, whose caller reads the outcome from the activation;
- queued work whose retry policy allows more than one attempt.

[Observability](Operators-Observability#activation-sampling) describes each mode in detail.

### Live logs

`logs` says when the function's log lines are written. Set it in the manifest, or as `config.logs` in the publish, which wins.

| Value | When the log can be read |
|---|---|
| `end` (default) | When the activation ends. Until then it reads as empty |
| `live` | While the function runs, and then whole at the end |

With `live`, follow a running function with `cs logs <activation_id> --follow`, or with `Follow` in the SDKs. A line shows within about a second.

How live lines are written:

- **Timing.** The invoker writes when 64 lines wait, or half a second after the first of them, with at least 100 ms between writes. The function never waits for these writes.
- **Content.** Lines have the form `[level] message`, with the values of the version's secrets removed. They stop where the log reaches `cs_invoker_pool.limits.max_log_bytes`; the truncation marker comes at the end.
- **At the end.** The whole log is stored with the activation, with the same lines at the same offsets, and the live copy is removed. A reader that was following continues without seeing a line twice.

What changes with `live`:

- **A synchronous call waits before it starts.** The invoker first records that it runs, which takes at most two seconds. The activation then reads as `running`.
- **Sampling keeps the whole log** of every activation that it records. An activation it does not record has no live log.
- **Cost.** A few more writes per activation, and about 8% on a warm call that logs three lines.

If something fails:

- **A live write fails.** The function continues and the lines go out with the next write. `cs_invoker_live_log_write_failures_total` counts it.
- **Queued work is delivered again** after its first run was lost. The log starts over, and readers see the run that wrote last.
- **The final state of a synchronous call cannot be stored.** The log ends after the lines it has, and the activation is not found. Readers learn this at once, or one minute after the function's deadline if the invoker died.

### An activation that is not found

`404 CS_NOT_FOUND` means only that no record exists now. It does not prove that the function did not run, or that it ended.

| What you look for | Why it can be missing |
|---|---|
| A synchronous call that is still running | It has no record until it ends, unless its log is live |
| A synchronous call that ended | The invoker stopped before writing, the write failed, the call was given up before the function started, or the sampling did not keep it |
| A call with `durability: async` | The record is not written yet, or its write failed after the caller got the answer |
| An expired activation | It returns `410 CS_ACTIVATION_TTL_EXPIRED` for a time, then `404` |

An asynchronous API call always has a record, `queued` before you get its ID. But `queued` or `running` does not prove that the function runs now. If the invoker stops, the queue may deliver the work again and the function may run again. If no delivery records an end, the record keeps its last status until it expires.

`Follow` without a cursor or a line read so far ends with `CS_NOT_FOUND` when the activation has no record. With either, it waits, even if the end will never be written. Set your own time limit if you cannot wait without one.

## Resource budgets

| Limit | At the limit | Response through the gateway |
|---|---|---|
| Timeout | The run is stopped and its activation has the status `timeout` | `504 CS_RUNTIME_TIMEOUT` |
| Memory | The run fails with the error type `MemoryLimitExceeded` | `500 CS_RUNTIME_MEMORY_LIMIT` |
| Concurrency | The call waits for a place, as described below | `429 CS_CONCURRENCY_LIMIT` |
| Processor time | The run fails with `CPULimitExceeded`. Derived from the timeout, as a backstop; you do not set it | |
| Call depth, `cs-js` only | Beyond 10,000 nested calls the run fails with `StackOverflow` | |

**Timeout.** For a synchronous call the time starts when the gateway or the API resolves the version, so waiting for a place counts. Queued work gets its whole timeout from the moment it has a place. Each request of `cs.http` is also bounded by `capabilities.http.timeoutMs`, so one slow host cannot use the whole budget.

**Memory.** How the limit is applied depends on the runtime:

| Runtime | What happens |
|---|---|
| `cs-js` | The process is ended when the function holds more than the limit. Memory it has released does not count |
| `cs-wasm` | The module's memory cannot grow past the limit: `memory.grow` returns -1. A module that handles this continues |
| `cs-python` on Linux | The allocation fails and Python raises `MemoryError`. A function that handles it continues |

The memory limit does not apply to `cs-js` functions with `cs_invoker_pool.isolation.mode: none`, nor to `cs-python` functions outside Linux. See [Limits of a running function](Operators-Capacity-and-Limits#limits-of-a-running-function).

**Concurrency.** When `maxConcurrency` runs of a version are going on in an invoker process:

- A synchronous call waits for a place until its deadline, then fails with `429 CS_CONCURRENCY_LIMIT`. The function did not run.
- Queued work goes back to its queue and returns after a pause that doubles from about a second up to five minutes. This does not count as a failed attempt.
- A `cs.invoke` call fails at once.

## Function patterns

| Pattern | What it needs | Notes |
|---|---|---|
| **Pure compute** | Empty capability lists | Computes a value from the event. No outside system can make it fail |
| **Cache or counter** | One `kv` prefix | `get` then `set` is not atomic: runs that overlap can overwrite each other. Use `incr` for a counter and `setIf` to change a value only if it is still the one you read. Both are atomic. See [Host Contract](Reference-Host-Contract#keys-and-values) |
| **Event publisher** | `codeq.publishTopics` | Turns one event into messages for other functions |
| **HTTP integration** | `http.allowHosts` | Calls an outside API and returns the result |
| **Cadence activity** | `invoke_cadence_roles` at publish | Does one step of a workflow. Durability and retries belong to the workflow |
| **Composition** | `invoke.functions` | Calls other functions and combines their answers. The activation tree shows the whole request |

## What to avoid

- **State in module variables.** `cs-js` and `cs-wasm` start every run fresh, so the value is gone. `cs-python` can [keep an interpreter](Creating-Functions-Python#kept-interpreters) for the next run of the same version, so the value may or may not be there. Keep state in `cs.kv`.
- **Broad capabilities.** Sous accepts very short key prefixes and a topic entry of `*`. Reject them in review when the function does not need them.
- **Behaviour that a function stores for itself.** A function that reads its own configuration from `cs.kv` changes without a new version, and the version no longer tells you what ran. Put configuration in the version.

## The same function on every runtime

All three runtimes are part of every `cs-server` and implement the same contract. `cs-python` also needs a `python3` on the invoker's `PATH`. For the same input, a function without host calls returns the same output on each, and host calls are checked in the same way. The [Parity Harness](Development-Tools-Parity-Harness) tests this.

A server that lacks the runtime of a version fails the call with `CS_RUNTIME_UNSUPPORTED`.

## The local development cycle

1. **Create.** `cs fn init <dir>` writes the code and a manifest from a template. The default template, `http-handler`, accepts HTTP and API calls only. `cs fn init --list` shows the others, and `--runtime` chooses `js`, `python` or `wasm`. Adjust the capabilities the template grants before you publish.
2. **Test.** `cs fn test <dir> --event event.json` runs the function on your machine, in the same runtime code as the server. `cs.kv`, `cs.codeq` and `cs.http` fail with a message that explains why, unless you add `--stack`.
3. **Publish.** `cs publish <function> <dir>` uploads a draft, publishes it and prints the version number.
4. **Promote.** `cs alias set <function> prod <version>` moves traffic to the new version.

## Next steps

- [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases): promote, roll back and publish safely.
- [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly): write the handler in your language.
- [Triggers and Schedules](Programming-Model-Triggers-and-Schedules): choose what starts the function.
- [Schemas](Reference-Schemas): look up a manifest field.
- [Workflows](Programming-Model-Workflows): combine functions into durable processes.
