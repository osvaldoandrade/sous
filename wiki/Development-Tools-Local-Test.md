# Development Tools: Local Test

The local test command is the canonical inner loop for SOUS function authors. When a developer types `cs fn test`, the CLI loads the function from the current directory and executes it through the same runtime adapter that the platform uses in production: goja for `cs-js`, a `python3 -I -S` subprocess for `cs-python`, and wazero for `cs-wasm`. No cluster is contacted, no draft is uploaded, and no activation is recorded. The author edits the handler, runs `cs fn test`, reads the result, and iterates — every cycle goes through the same bundle path, the same manifest validation, and the same host API surface the published version will hit.

The command lives in `cmd/cs-cli/main.go` under the `fnTest` function, which the command table in `cmd/cs-cli/commands.go` dispatches for `fn test`. It is intentionally short. It reads `manifest.json` and the entry file of the manifest's runtime (`function.js` for `cs-js`, `function.py` for `cs-python`, `module.wasm` for `cs-wasm`) from the bundle path, hands those two files to `bundle.BuildCanonical` so the developer exercises the exact tar layout the control plane will store, then constructs the runner of that runtime against an in-process `runtime.NewMemoryKV` and `runtime.NopCodeQ`. The runner executes one `api.InvocationRequest` and prints the resulting `runtime.ExecutionOutput` as indented JSON. The exit code is zero when the runner's `Status` field is `success`, `3` otherwise.

This design preserves the property that gives SOUS its agent-friendliness: the local result is the cluster result. The same bundle bytes hash to the same `sha256`. The same manifest is parsed by the same validator. The same host API surface is exposed by the same runtime code — for `cs-js`, `cs.log`, `cs.kv`, `cs.codeq`, `cs.http` and `cs.env` on the same goja VM. A handler that passes `cs fn test` locally and then fails when invoked through `cs fn invoke` indicates a real difference — a missing capability, a host network policy, a tenant quota, the memory limit that only the cluster applies to `cs-js` — not a runtime drift.

The command is the first thing an author runs after `cs fn init`. It is the last thing they run before `cs fn draft upload`. Every loop in between is `edit handler → cs fn test → read JSON → repeat`. The time budget per loop is sub-second on the cs-js path because the runner is in-process and the bundle build is deterministic. The cs-python path pays the subprocess startup cost, which lands in the low tens of milliseconds. The cs-wasm path is in-process again because wazero is a pure-Go runtime. None of these costs are visible to the author; the JSON output is on screen before they have moved their hands off the keyboard.

The runner is not a mock. It is the same runner code that backs the invoker (the `invoker` role of `cs-server`), instantiated with the same `runtime.MemoryKV` test double the parity harness uses. The CLI runs the function on the runtime that `manifest.runtime` names, as the invoker does: the call chain is `fnTest → readBundleDir → bundle.BuildCanonical → localRunner().Execute`, where `localRunner` wires the cs-js runner (`runtime.New`) with a registry that holds the cs-python and cs-wasm adapters (`python.New`, `wasm.New`), and the cs-js runner hands a function of either to its adapter. The CLI is a wrapper; the runtime is the same code the production invoker runs.

The decision to keep the runner in-process for cs-js and cs-wasm is deliberate. Both adapters are pure-Go libraries — goja for cs-js, wazero for cs-wasm — and both can be embedded into the CLI binary without extra system dependencies. The cs-python adapter is necessarily a subprocess because the cs-python guest needs a real Python interpreter; the adapter extracts the bundle into a fresh temporary directory, spawns `python3 -I -S` there with the function's resource limits, writes the request to its standard input, and reads the response from its standard output. The protocol is the same whether the CLI or the production invoker runs the adapter. This is the underlying reason for the parity guarantee: the same adapter code, the same wire protocol, the same fault handling, regardless of caller.

## Project layout

A SOUS function project is a directory with two required files and a conventional layout for ancillary test inputs:

```
reconcile/
  function.js           # required: handler source
  manifest.json         # required: schema, runtime, limits, capabilities
  fixtures/
    happy.json          # event JSON
    empty.json
    malformed.json
  README.md
```

The `manifest.json` filename and the entry filename of each runtime (`function.js`, `function.py`, `module.wasm`) are part of the bundle contract. They are non-negotiable. A `cs-js` project that swaps `function.js` for `index.js` will not load, and the local CLI reports `error: no function.js in <dir>` with a `next step:` line, and exits `1`, before the runner is invoked. Only those two files go into the bundle; `fixtures/` and `README.md` stay on disk.

The `fixtures/` directory is a convention adopted across the SOUS examples. The CLI does not parse this directory or auto-discover anything inside it; the convention exists so that `cs fn test --event fixtures/happy.json` is a stable idiom across projects. Authors who prefer a flat layout can keep `event.json` next to the handler. The CLI does not care where the event file lives.

For multi-runtime projects, the convention is to keep separate top-level files: `function.js` for the cs-js variant, `function.py` for the cs-python variant, and `module.wasm` for the cs-wasm variant. The manifest's `runtime` field selects which one the bundle uses, and `cs fn test` and `cs fn draft upload` read the entry file of that runtime and no other. To test another variant, swap the manifest (or keep one directory per variant) before running `cs fn test`.

## Running a single fixture

The minimal invocation reads the handler from the current directory and passes an empty event:

```
cs fn test
```

The output is a JSON document with the runner's full `ExecutionOutput`: status, response shape, error envelope, logs, truncation flag, timing, the error code, and the runtime. The struct has no JSON tags, so its top-level keys keep their Go names. A successful run of the `http-handler` template looks like this:

```json
{
  "Status": "success",
  "Result": {
    "statusCode": 200,
    "headers": {
      "content-type": "application/json"
    },
    "body": "{\"ok\":true,\"event\":{}}"
  },
  "Error": null,
  "Logs": [
    "[info] {\"activation_id\":\"5eca4147-f630-45d4-b560-a53de4d63bf0\",\"name\":\"h\",\"template\":\"http-handler\"}"
  ],
  "Truncated": false,
  "DurationMS": 1,
  "ResolvedCode": "",
  "Runtime": "cs-js"
}
```

The output is this JSON whether or not `-o json` is given.

To drive the handler with a real event, point `--event` at a JSON file:

```
cs fn test --event fixtures/happy.json
```

The CLI reads the file, parses it as JSON, and assigns it to `api.InvocationRequest.Event`. A cs-js handler receives it as its first argument, `event`; a cs-python handler finds it under `"event"` in the JSON document on its standard input; a cs-wasm module finds it under `"event"` in the request document the host writes into its memory before calling `handle`. A non-JSON file or a malformed payload surfaces as a parse error before the runner is invoked — the developer sees the error from `json.Unmarshal`, not a downstream type panic from inside the handler.

To run the handler from a different directory, use `--path`:

```
cs fn test --path ./services/reconcile --event ./fixtures/happy.json
```

This is the common pattern for monorepos that keep multiple functions under a shared top-level directory. The `--path` argument points at the bundle root, which is the directory containing `manifest.json` and the entry file of its runtime. The `--event` argument is resolved against the current working directory, not the bundle root, so authors can keep shared fixture files at the monorepo top level.

## Writing fixtures

A fixture is a single JSON document representing the `Event` field of `api.InvocationRequest`. The shape is whatever the handler expects:

```json
{
  "kind": "order.created",
  "order_id": "ord_01HZ",
  "amount_cents": 12500,
  "currency": "USD"
}
```

Authors typically keep three categories of fixture beside the handler.

A *happy path* fixture covers the canonical input the function was designed for. It is the first fixture written, the one referenced in the README, and the one CI runs on every PR.

*Edge cases* exercise empty maps, missing optional keys, and boundary numeric values. They are the fixtures that catch the off-by-one errors and the unhandled-null branches that production traffic eventually surfaces. Authors add them whenever they fix a bug — the fixture goes in beside the handler change, so the regression cannot recur.

*Adversarial inputs* test that the function refuses malformed payloads with a clean error, not a 500. They are the fixtures that exercise the validation layer: missing required fields, wrong types, oversized strings, deeply nested structures. The function should reject them with a typed `4xx` response, not crash the runtime.

Each fixture lives under `fixtures/` with a descriptive name and is invoked via `cs fn test --event fixtures/<name>.json`. The naming convention is freeform; common patterns are `happy.json`, `empty.json`, `malformed-missing-id.json`, `malformed-bad-currency.json`.

Fixtures intentionally do not carry expected outputs. `cs fn test` is a runner, not a comparator. To assert on output shape across runtimes, authors graduate the fixture to the parity harness, which does enforce a golden result. See [Parity Harness](Development-Tools-Parity-Harness) for the format.

## Asserting on outputs

The CLI is a thin wrapper. It prints the full `ExecutionOutput` and exits 0 on success or non-zero on error. Authors who want a richer assertion harness on top of `cs fn test` have two patterns to choose from.

The first pattern is shell-based. Pipe the CLI output through `jq` and compare the relevant field. This is the idiomatic approach for one-off smoke tests (the templates of `cs fn init` ship no test script; the script is the author's own):

```
result=$(cs fn test --event fixtures/happy.json)
status=$(echo "$result" | jq -r .Result.statusCode)
if [ "$status" != "200" ]; then
  echo "expected 200, got $status" >&2
  exit 1
fi
```

The advantage of the shell pattern is that the assertion is co-located with the fixture and runs in any environment that has `jq` and a shell. The disadvantage is that the assertion is opaque to Go's tooling — there is no `go test` integration, no per-fixture timing, no per-fixture failure aggregation. For one-off smoke tests this is fine; for anything load-bearing it is the wrong tool.

The second pattern is to write a Go test that calls the same `runtime.NewRunner` API. This is the approach the parity harness uses (see `internal/runtime/parity/parity.go`) and is recommended for any function with non-trivial assertion surface. The advantage is that the assertion lives in source control next to the handler, runs under `go test`, and produces a single failure line that points at the offending field. The disadvantage is that the assertion is Go-only, which is a barrier for non-Go contributors. Most teams resolve this by keeping the shell smoke tests for quick local iteration and the Go tests for the merge-blocking assertions in CI.

## Mock secrets in dev mode

The `cs fn test` command runs the function as tenant `local`, namespace `local`, with `Principal.Sub = "cli"` and `Principal.Roles = ["role:app"]`. The KV provider is an in-process `runtime.NewMemoryKV`, which means any keys the function writes during the test live only for the duration of the command and are discarded when the runner returns, and `cs.codeq.publish` sends nothing. This is the dev-mode default: no real database and no real codeQ. `cs.http.fetch` is real: a call to a host the manifest allows goes out over the network, with the private-IP guard on, but without the tenant's egress policy.

Secrets are not injected through the CLI. A cs-js function reads secrets with `cs.env.get(name)`, which under `cs fn test` returns `null` for every name; there is no `process` object and no marker variable that tells a local run apart (cs-python sets `CS_RUNTIME=cs-python` in its environment, in the cluster as well). The recommended pattern is to keep the secret-handling branch behind a value that the local fixture sets:

```json
{
  "secrets": {
    "stripe_api_key": "sk_test_local_only"
  },
  "kind": "order.created"
}
```

The handler reads `event.secrets.stripe_api_key` when present and falls back to `cs.env.get("STRIPE_KEY")` otherwise. The local run uses the inline value; the published version uses the secret the invoker resolves for the version. This split keeps real credentials out of fixture files and out of the CLI exit log.

The mock-secret pattern is a workaround. `cs fn test` has no flag that loads secrets from a file, so the fixture-inline pattern is the supported approach. Authors are expected to keep the inline values bounded — never commit a real production secret to a fixture file, even one named `local-only`.

## Mock KV state

The `runtime.NewMemoryKV` provider that backs `cs fn test` is a simple in-process map with the same `Get/Set/Del` surface as the CefasDB driver used in production. The runtime checks the key-prefix allowlist and the operation allowlist the manifest declares before it calls the provider, exactly as in production, so a function that tries to read a key outside its prefix allowlist gets the same typed `CS_RUNTIME_CAPABILITY_DENIED` error it would get in production. This applies to cs-js and to the `cs_kv_*` imports of cs-wasm; cs-python has no KV access in v0.1.

Fixtures that depend on pre-existing KV state — counters, idempotency tokens, cached lookups — supply that state through the event itself, then have the handler write it via `cs.kv.set` before reading it back. The result is a single self-contained invocation that does not depend on test order:

```json
{
  "_setup": {
    "ctr:reconcile:lock": "owner:cli-test"
  },
  "kind": "order.created"
}
```

The handler reads `event._setup` at the top of the function and primes the KV before running the real logic. The `_setup` field is a convention; the CLI does not interpret it. Authors who do not want to mix setup with payload can use a wrapper handler that takes a `{setup, event}` envelope and forwards the inner `event` to the production handler.

For multi-step flows that genuinely require KV state to persist across invocations, authors write a Go test against `runtime.NewRunner` directly. The CLI is deliberately a single-shot tool: each `cs fn test` invocation starts with an empty KV and discards it on exit. This is a feature, not a limitation — the deterministic empty-state start is what makes the fixture results reproducible across machines.

## Exit codes for CI integration

The CLI returns one of four exit codes, as [CLI](Developers-CLI) documents:

- `0` — the runner returned `Status == "success"`.
- `1` — client error: bad arguments, missing files, malformed fixture JSON.
- `2` — server error: reserved for control-plane commands that contact the API; not used by `cs fn test`.
- `3` — runtime error: the runner returned a non-success status (`error` or `timeout`).

CI pipelines can rely on exit code 0 as a green signal. Smoke tests that want to assert on the response body should not grep stdout — they should pipe the JSON through `jq` and check the specific field. The CLI never writes structured assertions to stderr; stderr carries only one `error:` line (and, for a harness error, a `next step:` line): the harness errors (file-not-found, JSON parse failure) that the developer needs to see before they look at the JSON output, and `error: runtime error: <status>` after the JSON of a run that did not succeed.

A typical CI block runs the same handler against every fixture under `fixtures/`:

```
set -e
for fx in fixtures/*.json; do
  echo "::group::$fx"
  cs fn test --event "$fx"
  echo "::endgroup::"
done
```

The loop short-circuits on the first non-zero exit, which is the common case for catching a regression. Pipelines that want to surface every failure (rather than the first) drop `set -e` and accumulate exit codes manually.

For matrix CI runs that exercise the function across multiple runtimes, the convention is to set `manifest.runtime` per matrix cell and re-run the same loop. The fixtures stay the same, the handler files change per runtime, and the exit code is the green/red signal the pipeline reports. The richer cross-runtime assertion (same response, same logs, same KV writes) is the job of the parity harness, not the local CLI.

## Failure modes and how to read them

The local CLI surfaces three classes of failure. Each has a distinct exit code and a distinct shape on stdout. Authors who learn to read the difference at a glance save themselves the most common debugging-cycle waste.

A *harness failure* is the CLI's own problem: a missing `manifest.json` or entry file, a manifest that is not JSON or names an unknown runtime, a fixture that does not parse as JSON, or an argument the CLI does not understand. These exit with code 1 and write the error to stderr (`error: no function.js in ./reconcile`, followed by a `next step:` line). They are fixed by correcting the working directory, the file name, or the command-line arguments. They do not indicate anything about the handler.

A *runtime failure* is the adapter's problem: a manifest that is JSON but fails validation, a syntax error in the handler, an unhandled exception, a panic inside the goja runtime, or a typed error returned by the handler itself. These exit with code 3 and write the full `ExecutionOutput` JSON to stdout. The `Status` field is `error`, `Error.type` describes the failure class (for example `Exception`), `Error.message` carries the underlying message, and `ResolvedCode` names the error code (for example `CS_RUNTIME_EXCEPTION`). Authors investigate by reading the JSON, locating the line number in the message, and editing the handler.

A *timeout failure* is the deadline's problem: the handler took longer than `manifest.limits.timeoutMs` to return. These exit with code 3 and write the `ExecutionOutput` JSON with `"Status": "timeout"` and `ResolvedCode` `CS_RUNTIME_TIMEOUT`. The fix is either to raise the manifest timeout (if the slow path is legitimate) or to lower the wall-clock cost of the handler (if the slow path is a bug). Authors who want to exercise the timeout path explicitly set a small `timeoutMs` in the manifest and confirm the JSON output carries `"Status": "timeout"` on the slow fixture.

The status values the runner can emit — `success`, `error`, `timeout` — are set on `ExecutionOutput` in `internal/runtime/runner.go`. Authors who want to assert on a specific status in CI should match the field exactly; the strings are stable and will not change without a major version bump.

## Iterating on the handler

The recommended inner loop is `edit → save → cs fn test → read JSON`. Each step is fast enough that the author can keep both terminals visible: the editor on the left, the shell on the right, the JSON output replaced on each invocation. The CLI does not have a watch mode today; authors who want one wrap `cs fn test` in `entr` or `watchexec`:

```
echo function.js manifest.json fixtures/happy.json | entr -c cs fn test --event fixtures/happy.json
```

This re-runs the test whenever any of the three files changes. The output is on screen within a second of the save. The pattern is the same as the rest of the SOUS toolchain: small composable commands, no built-in watcher, lean on Unix conventions for the developer experience.

For handlers that exercise multiple fixtures, authors typically chain them in a small shell wrapper:

```
for fx in fixtures/*.json; do
  printf "\n--- %s ---\n" "$fx"
  cs fn test --event "$fx" || echo "FAILED: $fx"
done
```

The wrapper runs every fixture, prints a banner before each, and notes failures inline. It is the local equivalent of the CI block above, but without the `set -e` short-circuit — authors usually want to see every fixture's output, not just the first failure.

## What the CLI does not do

The CLI does not validate the bundle against the publish-time policy. It does not check that `invoke_http_roles` is non-empty. It does not check that the function name is unique within the namespace. It does not run the determinism linter, which only the publish runs. Those checks are the control plane's job, and the local CLI deliberately skips them so authors can iterate without a deployment cycle. It does check that the manifest names a runtime it knows (`cs-js`, `cs-python` or `cs-wasm`), because it needs the runtime to find the entry file, and the runner validates the manifest the way the invoker does.

The CLI does not cache. Every invocation reads `manifest.json` and the entry file from disk, builds the canonical bundle from scratch, and constructs a fresh `runtime.Runner`. There is no daemon, no warm pool, no incremental compile. The decision is intentional: caching introduces a class of "works locally, fails in CI" bugs that are catastrophically expensive to debug, and the cost of a cold start is sub-second on every supported runtime.

The CLI does not exercise concurrency. The runner is single-threaded; the `maxConcurrency` field in the manifest is honored at the platform level by the invoker, not by the local CLI. Authors who want to test concurrent behavior — race conditions, lock contention, KV write conflicts — write Go tests against `runtime.NewRunner` directly and drive them with `t.Parallel`.

The CLI does not write logs to disk. The runner captures logs in-memory and writes them as part of the `ExecutionOutput` JSON. There is no invoker running locally, no Loki/Tempo equivalent, no persistent activation record. Authors who want to inspect logs across multiple invocations save the JSON output explicitly:

```
cs fn test --event fixtures/happy.json | tee logs/happy-$(date +%s).json
```

The CLI runs a cs-js or cs-wasm handler inside its own process. In the cluster the invoker by default runs every function in a function process of its own, which holds a cs-js function to its `memoryMb`; under `cs fn test` that limit does not apply, so a cs-js handler that holds too much passes locally and fails in the cluster with `MemoryLimitExceeded`. The limits that live in the runtime itself apply in both: the cs-js limit of 10,000 nested calls, the cs-wasm cap on linear memory, and the resource limits that the cs-python interpreter sets on its own process (memory on Linux only). The CLI also does not replace secret values by `[redacted]` in logs and errors, which the invoker does; under `cs fn test` there are no secrets to replace.

These are intentional limits. The local CLI is a fast iteration tool, not a production simulator. Production-fidelity testing is the job of an integration suite running against a real cluster, where the HTTP gateway, the invoker, codeQ with its schedules, the Cadence poller, and the persistence layer are all in the loop. The local CLI's value is that it is one command, one second, and one piece of JSON — the smallest possible unit of feedback the author can act on.

## When local test is not enough

The CLI runs the handler against an in-process runner with a memory KV and a no-op codeQ. It does not exercise the HTTP gateway, schedules and subscriptions, or the Cadence poller. The request it builds always has the trigger type `api` and an empty `ctx.trigger.source`, so a handler that reads the schedule's name or a subscription's topic from there sees nothing locally. A handler that passes `cs fn test` is correct under the runtime invariant — same bundle, same manifest, same host API — but the deployment path still has to validate authorization roles (`invoke_http_roles`, `invoke_schedule_roles`, `invoke_cadence_roles`), quota envelopes, and trigger-specific mapping. Authors who need to exercise the full path use `cs fn draft upload` followed by `cs fn invoke` against a dev cluster.

For cross-runtime correctness — the assertion that a `cs-js` handler and its `cs-python` equivalent agree on every observable byte — graduate the fixture to the [Parity Harness](Development-Tools-Parity-Harness). The local test command is the first line of defense; the parity harness is what catches drift between adapters.

Workflow handlers — code written against `cs.workflow` and published with `manifest.cadence.kind == "workflow"` — cannot be run locally. `cs fn test` runs every cs-js bundle as the invoker does, where `cs.workflow` does not exist and `cs.cadence.scheduleActivity` throws `CS_RUNTIME_CAPABILITY_DENIED`, so it does not exercise the replay model, the DecisionTask loop, or the activity completion flow. A workflow runs against a local Cadence instead; see [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow). The [Determinism Linter](Development-Tools-Determinism-Linter) catches the most common replay-breaking mistakes (`Date.now`, `Math.random`, `fetch`), but it runs only when the version is published; there is no local command for it.
