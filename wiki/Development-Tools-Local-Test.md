# Development Tools: Local Test

The local test command is the canonical inner loop for SOUS function authors. When a developer types `cs fn test`, the CLI loads the function from a directory and executes it through the same runtime adapter that the platform uses in production: goja for `cs-js`, a `python3 -I -S` subprocess for `cs-python`, and wazero for `cs-wasm`. No draft is uploaded and no activation is recorded, and unless the author asks for the services of a stack with `--stack`, nothing is contacted. The author edits the handler, runs `cs fn test`, reads the result, and iterates — every cycle goes through the same bundle path, the same manifest validation, and the same host API surface the published version will hit.

The command lives in [`internal/cli/cmd_fn_localtest.go`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/cmd_fn_localtest.go), and the runner it uses in [`internal/cli/localrun`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/localrun). It reads the function with [`internal/cli/fundir`](https://github.com/osvaldoandrade/sous/blob/main/internal/cli/fundir): `manifest.json`, the entry file of the manifest's runtime (`function.js`, `function.py` or `module.wasm`), and the files the manifest's imports name by path. It builds the canonical bundle with `bundle.BuildCanonical`, the same bundling step as a publish, and runs it.

This design preserves the property that gives SOUS its agent-friendliness: the local result is the cluster result. The same bundle bytes hash to the same `sha256`. The same manifest is parsed by the same validator. The same host API surface is exposed by the same runtime code — for `cs-js`, `cs.log`, `cs.kv`, `cs.codeq`, `cs.http` and `cs.env` on the same goja VM. A handler that passes `cs fn test` locally and then fails when invoked through `cs invoke` indicates a real difference — a missing capability, a host network policy, a tenant quota, the memory limit that only the cluster applies to `cs-js` — not a runtime drift.

The command is the first thing an author runs after `cs fn init`. It is the last thing they run before `cs publish`. Every loop in between is `edit handler → cs fn test → read the outcome → repeat`. The time budget per loop is sub-second on the cs-js path because the runner is in-process and the bundle build is deterministic. The cs-python path pays the subprocess startup cost, which lands in the low tens of milliseconds. The cs-wasm path is in-process again because wazero is a pure-Go runtime.

The runner is not a mock. It is the same runner code that backs the invoker (the `invoker` role of `cs-server`): `localrun` wires the cs-js runner (`runtime.New`) with a registry that holds the cs-python and cs-wasm adapters (`python.New`, `wasm.New`), which only `cmd/cs-cli` builds, as only `cmd/cs-server` does for the server. The cs-js runner hands a function of either runtime to its adapter, as in the invoker.

The decision to keep the runner in-process for cs-js and cs-wasm is deliberate. Both adapters are pure-Go libraries — goja for cs-js, wazero for cs-wasm — and both can be embedded into the CLI binary without extra system dependencies. The cs-python adapter is necessarily a subprocess because the cs-python guest needs a real Python interpreter; the adapter extracts the bundle into a fresh temporary directory, spawns `python3 -I -S` there with the function's resource limits, sends the request over a bridge of two pipes, serves the host calls of the function over it, and takes the value of the handler as the response. The protocol is the same whether the CLI or the production invoker runs the adapter.

## Without the platform

What the runtime gives a function besides its code comes from the services of the platform: `cs.kv` from CefasDB, `cs.codeq` from codeQ, `cs.http` from the network, under the egress policy of the tenant, the workflow API of Cadence (`cs.cadence.startWorkflow` and the calls beside it) from the Cadence of the installation, and `cs.invoke` from the invoker, which runs the other functions of the tenant. Offline, `cs fn test` has none of them, and does not pretend to: a call to `cs.kv`, `cs.codeq`, `cs.http` or Cadence throws an error that names the call, says that it is not available without the services of the platform, and names `--stack`, which gives the run those services. A call to `cs.invoke` says that `cs fn test` runs one function, and to deploy it. The checks of the manifest come first, as on the platform, so a call that the manifest does not allow still fails with `CS_RUNTIME_CAPABILITY_DENIED`, which is what the author needs to know first.

A handler whose path calls a service therefore fails offline at that call. Three ways keep such a handler testable: keep the logic that matters in functions that take values, and call the services at the edges; give the run the services of a stack with `--stack`; or run it deployed, on a dev stack, with `cs fn deploy` and `cs invoke`.

## On the services of a stack

```bash
make stack-up && make stack-config
cs fn test . --event fixtures/happy.json --stack .stack/run/sous.yaml --tenant acme-dev
```

`--stack <file>` names the configuration file of a Sous server: for the [local stack](Operators-Deployment-Docker-Compose), the file that `make stack-config` writes. The function still runs on this machine, in the process of `cs`, on the same runner. What changes is what the runner is wired with: instead of services that fail every call, the storage, the queue and the Cadence that file names, behind the adapters the invoker gives its own runner ([`internal/hostservices`](https://github.com/osvaldoandrade/sous/blob/main/internal/hostservices)). The program builds them in [`cmd/cs-cli/stack.go`](https://github.com/osvaldoandrade/sous/blob/main/cmd/cs-cli/stack.go), as `cs-server` builds its own, and closes them when the run ends.

| Call | Offline | With `--stack` |
| --- | --- | --- |
| `cs.kv` | fails: not available | the keys of the tenant in the storage of the stack, the ones its deployed functions see |
| `cs.codeq.publish` | fails: not available | a message on the tenant's topic, sent with the codeQ credential the installation keeps for the tenant; the platform's own topics are refused |
| `cs.http.fetch` | fails: not available | a real request, under the manifest's `allowHosts`, the egress policy of the tenant and the block of private addresses |
| `cs.invoke` | fails: one function runs | fails: one function runs |
| `cs.cadence.heartbeat` | fails: the run is no activity | fails: the run is no activity |
| `cs.cadence.startWorkflow` and the calls beside it | fail: not available | real workflows of the Cadence of `cs_cadence_poller.cadence.addr`, on the domains `cs_cadence_poller.tenant_domains` gives the tenant, as the invoker of the installation makes them; a file that names no Cadence fails them with `CS_CADENCE_UNAVAILABLE` |

The function runs as the tenant of `--tenant`, which defaults to `CS_TENANT` and then to the tenant of the profile in use, in the namespace of `--namespace`, which defaults as for every command. Without a tenant from any of them the command says to pass `--tenant`, and runs nothing. The checks of the manifest hold as offline, and the sizes of the result, of the error and of the log are those of the file (`cs_invoker_pool.limits`), as is how large a file of a cs-python function may grow in its scratch directory (`python_scratch_mb`).

Three things are worth knowing before the first run:

- **What the run does is real.** A key it sets stays in the storage of the stack, and a message it publishes is handled by whatever subscribes to the topic there. That is the point: a second run, and the deployed functions of the tenant, see what the first one did.
- **The file is the installation's.** It holds the credentials of the storage and of the queues, with which `cs` reaches them as the server does, and can run a function as any tenant. `--stack` is for a stack of one's own. A tenant of somebody else's installation has an API key, and tests with `cs fn deploy` and `cs invoke`.
- **The services must be reachable from this machine.** Those of `make stack-up` are. The Compose stack does not publish its CefasDB and its codeQ to the host.

Before the function runs, `cs` asks the storage and the queue whether they are there, as the readiness of a server does, and reads the egress policy of the tenant. A function is refused a private address as on the platform, so it cannot reach `localhost`, the gateway of the local stack included.

Every run exchanges the installation's keys for access tokens at Tikti, one for the storage and one for the queue, and the tenant's key when the function publishes: `cs` keeps no token of an installation between runs. Tikti limits the exchanges of a key, to 60 a minute by default and to 600 in the local stack, so a loop of more runs a minute than that is refused tokens: the command then ends with `2`, or its function fails at the publish.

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

The `manifest.json` filename and the entry filename of each runtime (`function.js`, `function.py`, `module.wasm`) are part of the bundle contract. They are non-negotiable. A `cs-js` project that swaps `function.js` for `index.js` will not load, and the CLI reports `error: no function.js in <dir>` with a `next step:` line, and exits `1`, before the runner is invoked. `fixtures/` and `README.md` stay on disk.

The `fixtures/` directory is a convention adopted across the SOUS examples. The CLI does not parse this directory or auto-discover anything inside it; the convention exists so that `cs fn test . --event fixtures/happy.json` is a stable idiom across projects.

For multi-runtime projects, the convention is to keep separate top-level files: `function.js` for the cs-js variant, `function.py` for the cs-python variant, and `module.wasm` for the cs-wasm variant. The manifest's `runtime` field selects which one the bundle uses, and `cs fn test` and `cs publish` read the entry file of that runtime and no other.

## Running a fixture

The minimal invocation runs the function in the current directory with the event `{}`:

```bash
cs fn test
```

The output is what `cs invoke` prints for an invocation on the platform: the activation, its status and its duration, then the status code, the headers and the body the function returned. The log of the run goes to standard error, a line each. With `-o json` the outcome is the `InvokeResult` of the API, the same object `cs invoke -o json` prints:

```json
{
  "activation_id": "5eca4147-f630-45d4-b560-a53de4d63bf0",
  "duration_ms": 1,
  "error": null,
  "result": {
    "statusCode": 200,
    "headers": {
      "content-type": "application/json"
    },
    "body": "{\"ok\":true,\"event\":{}}"
  },
  "status": "success"
}
```

To drive the handler with a real event, name the directory and point `--event` at a JSON file, or give the event inline with `--data`; `--event -` reads it from standard input:

```bash
cs fn test ./services/reconcile --event fixtures/happy.json
cs fn test ./services/reconcile --data '{"order_id":"ord_01HZ"}'
```

The CLI parses the event as JSON before the runner is invoked, so a malformed fixture is an error of the CLI, not a type panic inside the handler. A cs-js handler receives the event as its first argument; a cs-python handler receives it as its first argument too; a cs-wasm module finds it under `"event"` in the request document the host writes into its memory. The `--event` path is resolved against the current working directory, not the directory of the function.

The request is that of an activation of tenant `local`, namespace `local`, function `local`, with the principal `cli` and the role `role:app`; with `--stack`, the tenant and the namespace are those of the command. `--trigger` sets `ctx.trigger.type` — `api` by default, or `http`, `schedule`, `subscription`, `cadence` or `invoke` — with the keys of `ctx.trigger.source` that the platform sets for that trigger, such as `schedule_name` and `tick_id` for a schedule, or `parent_activation_id`, `root_activation_id` and `depth` 1 for a function that another called with `cs.invoke`. `--env NAME=VALUE`, repeated, gives the function its variables, which a cs-js function reads with `cs.env.get`.

## Writing fixtures

A fixture is a single JSON document, the event of the run. The shape is whatever the handler expects:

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

*Edge cases* exercise empty maps, missing optional keys, and boundary numeric values. They are the fixtures that catch the off-by-one errors and the unhandled-null branches that production traffic eventually surfaces.

*Adversarial inputs* test that the function refuses malformed payloads with a clean error, not a 500. The function should reject them with a typed `4xx` response, not crash the runtime.

Fixtures intentionally do not carry expected outputs. `cs fn test` is a runner, not a comparator. To assert on output shape across runtimes, authors graduate the fixture to the parity harness, which does enforce a golden result. See [Parity Harness](Development-Tools-Parity-Harness) for the format.

## Asserting on outputs

The first pattern is shell-based. Ask for JSON and compare the relevant field with `jq`:

```bash
result=$(cs fn test . --event fixtures/happy.json -o json)
status=$(echo "$result" | jq -r .result.statusCode)
if [ "$status" != "200" ]; then
  echo "expected 200, got $status" >&2
  exit 1
fi
```

The second pattern is to write a Go test that calls the runner, as the parity harness does (see `internal/runtime/parity/parity.go`), which keeps the assertion next to the handler and runs under `go test`.

## Secrets

The CLI resolves no secrets, with `--stack` or without: the secrets of a function are those of a version, which a local run does not have. A cs-js function reads its secrets with `cs.env.get(name)`, as it reads its variables, so `--env NAME=value` stands in for a secret in a local run: `cs fn test . --env STRIPE_KEY=sk_test_local_only`. Never pass a real production secret on a command line, which other users of the machine may see.

## Exit codes for CI integration

The CLI returns the exit codes that [CLI](Developers-CLI#exit-codes) documents:

- `0` — the function ran and succeeded.
- `1` — the CLI could not run it: bad arguments, a missing file, a malformed fixture.
- `3` — the function ran and failed: status `error` or `timeout`.

`2`, for a service that fails or cannot be reached, happens only with `--stack`, when the storage or the queue of the stack does not answer: without it `cs fn test` contacts nothing. A typical CI block runs the handler against every fixture:

```bash
set -e
for fx in fixtures/*.json; do
  echo "::group::$fx"
  cs fn test . --event "$fx"
  echo "::endgroup::"
done
```

## Failure modes and how to read them

A *harness failure* is the CLI's own problem: a missing `manifest.json` or entry file, a manifest that is not JSON or names an unknown runtime, a fixture that does not parse as JSON, or an argument the CLI does not understand. It exits `1` and writes the error to standard error (`error: no function.js in ./reconcile`, followed by a `next step:` line).

A *stack failure* happens with `--stack` alone, before the function runs. A file that is not the configuration of a Sous server, such as one whose TLS of Cadence names a file that holds no certificate, is the CLI's own problem and exits `1`, with what is wrong with it as the cause. Services that do not answer exit `2`, and the cause names the one that did not: the storage or the queue, at the address the file gives. Cadence is not asked before the run: a function that does not call it runs without it, and a call to a Cadence that does not answer fails with `CS_CADENCE_UNAVAILABLE`, which the function may catch.

A *runtime failure* is the function's problem: a manifest that is JSON but fails validation, a syntax error, an unhandled exception, a call to a service the run does not have, or a capability the manifest lacks. It exits `3`; the outcome on standard output has `status: error` and the `error` of the run, and standard error says which activation failed and why.

A *timeout* is the deadline's problem: the handler took longer than `manifest.limits.timeoutMs` (three seconds when the manifest says nothing) to return. It exits `3`, with `status: timeout`.

## What the CLI does not do

The CLI does not validate the bundle against the publish-time policy. It does not check that `invoke_http_roles` is non-empty. It does not run the determinism linter, which only the publish runs. Those checks are the control plane's job.

The CLI does not cache and does not exercise concurrency: each invocation reads the files, builds the bundle and runs the function once. The `maxConcurrency` of the manifest is honoured by the invoker, not here.

The CLI runs a cs-js or cs-wasm handler inside its own process. In the cluster the invoker by default runs every function in a function process of its own, which holds a cs-js function to its `memoryMb`; under `cs fn test` that limit does not apply, so a cs-js handler that holds too much passes locally and fails in the cluster with `MemoryLimitExceeded`. The limits that live in the runtime itself apply in both: the cs-js limit of 10,000 nested calls, the cs-wasm cap on linear memory, and the resource limits that the cs-python interpreter sets on its own process (memory on Linux only).

## When local test is not enough

The CLI does not exercise the HTTP gateway, schedules and subscriptions, or the Cadence poller, with `--stack` or without: a run on a stack reaches the storage, the queue and Cadence, not the Sous server, and leaves no activation behind. A handler that passes `cs fn test` is correct under the runtime invariant — same bundle, same manifest, same host API — but the deployment path still has to validate authorization roles (`invoke_http_roles`, `invoke_schedule_roles`, `invoke_cadence_roles`), quota envelopes, and trigger-specific mapping. Authors who need to exercise the full path use `cs fn deploy` followed by `cs invoke` against a dev cluster.

For cross-runtime correctness — the assertion that a `cs-js` handler and its `cs-python` equivalent agree on every observable byte — graduate the fixture to the [Parity Harness](Development-Tools-Parity-Harness).

Workflow handlers — code written against `cs.workflow` and published with `manifest.cadence.kind == "workflow"` — cannot be run locally. `cs fn test` runs every cs-js bundle as the invoker does, where `cs.workflow` does not exist and `cs.cadence.scheduleActivity` throws `CS_RUNTIME_CAPABILITY_DENIED`. A workflow runs against a local Cadence instead; see [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow). The [Determinism Linter](Development-Tools-Determinism-Linter) catches the most common replay-breaking mistakes, but it runs only when the version is published.
