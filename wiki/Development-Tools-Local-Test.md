# Development Tools: Local Test

`cs fn test` runs a function on your machine, from its directory, before you publish it. Nothing is uploaded, no activation is recorded, and by default no service is contacted. Use it while you write a function, and in CI to check the function against sample events.

The CLI contains the same runtime code as the server. It checks the manifest's limits and capabilities and builds the bundle as a publish does. [What differs from a deployed function](#what-differs-from-a-deployed-function) lists what a local run does not cover.

## Before you start

- Build the CLI with `make build`, which writes `bin/cs`, or install it. The examples assume that `cs` is on your `PATH`.
- For a `cs-python` function, have a `python3` on the `PATH`.
- For a `cs-wasm` function, build `module.wasm` first. See [WebAssembly](Creating-Functions-WebAssembly).

## Run a function

1. Create a function from a template:

   ```bash
   cs fn init reconcile
   ```

2. Run it with an event:

   ```bash
   cs fn test reconcile --data '{"order_id":"ord_01HZ"}'
   ```

   ```text
   [info] request {"activation_id":"f135dfd2-3454-4442-99d9-9b732c7874d1","name":"reconcile","template":"http-handler"}
   activation f135dfd2-3454-4442-99d9-9b732c7874d1: success in 1ms
   200
   content-type: application/json

   {"ok":true,"input":{"order_id":"ord_01HZ"}}
   ```

3. Edit the code and run the command again.

The first line is the function's log, which goes to standard error. The rest goes to standard output, in the format of `cs invoke`: the activation with its status and duration, the status code, the headers and the body.

With `-o json` you get the object that the API returns for a synchronous call:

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
    "body": "{\"ok\":true,\"input\":{}}"
  },
  "status": "success"
}
```

## Options

The argument is the function's directory. Without it, `cs fn test` runs the current directory.

| Flag | Default | Meaning |
|---|---|---|
| `--event <file>` | | File with the event, in JSON. `-` reads standard input. The path is relative to the current directory, not to the function's |
| `--data <json>` | | The event, inline. You cannot combine it with `--event` |
| `--trigger <type>` | `api` | What `ctx.trigger` says started the function: `api`, `http`, `schedule`, `subscription`, `cadence` or `invoke` |
| `--env NAME=VALUE` | | A variable of the function. Repeat the flag for more |
| `--stack <file>` | | Configuration file of a Sous server, whose services the function then reaches. See [On the services of a stack](#on-the-services-of-a-stack) |
| `--tenant <tenant>` | `CS_TENANT`, then the profile's | The tenant the function runs as. Only valid with `--stack` |
| `-n`, `--namespace <namespace>` | `CS_NAMESPACE`, then the profile's, then `default` | The namespace the function runs in. Used only with `--stack` |
| `-o`, `--output <format>` | `text` | `text`, `json`, `yaml` or `table` |

Without `--event` or `--data`, the event is `{}`. A `cs-js` or `cs-python` handler receives the event as its first argument. A `cs-wasm` module finds it under `"event"` in the request document that the host writes into its memory.

### What the function sees

| Field | Offline | With `--stack` |
|---|---|---|
| Tenant | `local` | The one of `--tenant` |
| Namespace | `local` | The one of `--namespace` |
| Function | `local` | `local` |
| Principal | `cli`, with the role `role:app` | The same |

`--trigger` also fills `ctx.trigger.source` with the keys the platform sets for that trigger. For example, `schedule` has `schedule_name` and `tick_id`, and `invoke` has `parent_activation_id`, `root_activation_id` and `depth` 1. It does not change the event: write the event in the shape that the trigger sends.

### Variables and secrets

The function reads the values of `--env` with `cs.env.get(name)`, in every runtime. A deployed function reads its secrets with the same call, so `--env` also stands in for a secret:

```bash
cs fn test . --env STRIPE_KEY=sk_test_local_only
```

`cs fn test` resolves no real secrets, not even with `--stack`: secrets belong to a published version. The log shows `[redacted]` in place of a value of `--env` of four characters or more, as it does for a secret.

> **Warning:** Never pass a production secret on a command line. Other users of the machine may see it.

## The files it reads

`cs fn test` and `cs publish` read the same files from the function's directory:

| File | Needed | Content |
|---|---|---|
| `manifest.json` | Always | The runtime, limits and capabilities |
| `function.js`, `function.py` or `module.wasm` | The one of the manifest's `runtime` | The code of a `cs-js`, `cs-python` or `cs-wasm` function |
| Files that the manifest's `imports` name by `path` | When the manifest has them | Dependencies of a `cs-js` function |

These names are fixed: a `cs-js` function in `index.js` does not load. One directory may hold `function.js`, `function.py` and `module.wasm` side by side; `runtime` selects which one runs. Other files stay on your disk.

## What works offline

Offline, a function has none of the platform's services. A call to one fails with an error that names the call and suggests `--stack`:

| Call | Offline | With `--stack` |
|---|---|---|
| `cs.kv` | Fails with `CS_STORAGE_READ_FAILED` or `CS_STORAGE_WRITE_FAILED` | Reads and writes the tenant's keys, the same ones its deployed functions see |
| `cs.codeq.publish` | Fails with `CS_CODEQ_PUBLISH_FAILED` | Publishes to the tenant's topic, with the codeQ credential that the installation keeps for the tenant. The platform's own topics are refused |
| `cs.http.fetch` | Fails with `CS_HTTP_FETCH_FAILED` | Makes a real request, under the manifest's `allowHosts`, the tenant's [egress policy](Operators-Security#egress-allowlists) and the block of private addresses |
| `cs.cadence.startWorkflow` and the other calls to workflows | Fail with `CS_CADENCE_UNAVAILABLE` | Start and talk to real workflows of the Cadence at `cs_cadence_poller.cadence.addr`, on the domains that `cs_cadence_poller.tenant_domains` gives the tenant. If the file names no Cadence, they fail with `CS_CADENCE_UNAVAILABLE` |
| `cs.cadence.heartbeat` | Fails: the run is not a Cadence activity | Fails for the same reason |
| `cs.invoke` | Fails with `CS_INVOKER_UNAVAILABLE`: `cs fn test` runs one function | Fails for the same reason |

The capability check comes first. A call that the manifest does not allow fails with `CS_RUNTIME_CAPABILITY_DENIED`, offline too.

You can test a function that uses these services in three ways:

- Keep the logic in functions that take and return values, and call the services at the edges.
- Give the run the services of a stack with `--stack`.
- Deploy it to a development stack with `cs fn deploy`, and call it with `cs invoke`. A function that uses `cs.invoke` needs this.

## On the services of a stack

With `--stack`, the function still runs on your machine, but its calls reach the storage, the queue and the Cadence of a Sous installation. For the [local stack](Operators-Deployment-Docker-Compose), use the file that `make stack-config` writes:

```bash
make stack-up && make stack-config
cs fn test . --event fixtures/happy.json --stack .stack/run/sous.yaml --tenant acme-dev
```

Run the `make` targets from the root of the Sous repository, and give `--stack` the path of the file from where you run `cs`.

Before the first run:

- **What the run does is real.** A key it sets stays in the stack's storage. A message it publishes reaches the subscriptions of the topic.
- **Use it only with a stack of your own.** The file holds the credentials of the installation's storage and queues, and with it `cs` can run a function as any tenant. On somebody else's installation, test with `cs fn deploy` and `cs invoke`.
- **The services must be reachable from your machine.** Those of `make stack-up` are. The Compose stack does not publish its CefasDB and codeQ to the host.
- **Private addresses are blocked**, as on the platform. The function cannot reach `localhost`, so it cannot call the local stack's gateway.
- **You need a tenant**, from `--tenant`, `CS_TENANT` or the profile. Without one, the command fails and runs nothing.

The sizes of the result, the error and the log are limited by the file's `cs_invoker_pool.limits`. Its `python_scratch_mb` limits the files that a `cs-python` function writes in its scratch directory.

Before the function runs, `cs` checks that the storage and the queue answer, and reads the tenant's egress policy. It does not check Cadence: a call to a Cadence that does not answer fails with `CS_CADENCE_UNAVAILABLE`, which the function can catch.

> **Note:** Each run exchanges the installation's keys for new access tokens at Tikti. Tikti limits the exchanges of a key to 60 a minute by default, and to 600 in the local stack. Above the limit, the command exits with `2`, or the function fails when it publishes.

## Keep sample events

A **fixture** is a JSON file that holds one event. The usual place is a `fixtures/` directory in the function's directory:

```text
reconcile/
  function.js
  manifest.json
  fixtures/
    happy.json
    empty.json
    malformed.json
  README.md
```

The shape is whatever your handler expects:

```json
{
  "kind": "order.created",
  "order_id": "ord_01HZ",
  "amount_cents": 12500,
  "currency": "USD"
}
```

Three kinds of fixture cover most handlers:

- **Happy path:** the input the function was written for.
- **Edge cases:** empty objects, missing optional keys, boundary numbers.
- **Bad input:** malformed payloads, which the function should reject with a `4xx` response instead of failing.

`fixtures/` is a convention only. The CLI does not look for it, so name the file with `--event`.

## Check the result

`cs fn test` does not compare the result with an expected one. Compare the fields you care about with `jq`:

```bash
result=$(cs fn test . --event fixtures/happy.json -o json)
status=$(echo "$result" | jq -r .result.statusCode)
if [ "$status" != "200" ]; then
  echo "expected 200, got $status" >&2
  exit 1
fi
```

To check that one behaviour is the same in several runtimes, contributors to Sous add a fixture with an expected result to the [Parity Harness](Development-Tools-Parity-Harness).

### In CI

Run the function with every fixture. The script stops at the first one that fails:

```bash
set -e
for fx in fixtures/*.json; do
  echo "::group::$fx"
  cs fn test . --event "$fx"
  echo "::endgroup::"
done
```

## Exit codes

| Code | Meaning |
|---|---|
| `0` | The function ran and succeeded. A `4xx` or `5xx` response that the function returns is a success |
| `1` | The CLI could not run the function: a wrong argument, a missing file, an event or a manifest that is not JSON, or a `--stack` file that is not a server configuration |
| `2` | With `--stack` only: the storage or the queue does not answer |
| `3` | The function ran and failed, with the status `error` or `timeout` |

[CLI](Developers-CLI#exit-codes) lists the exit codes of every command.

## What differs from a deployed function

- **Publish checks do not run.** A local run does not check the roles that may call the function, and does not run the [Determinism Linter](Development-Tools-Determinism-Linter).
- **Triggers are not exercised.** The gateway, schedules, subscriptions and the Cadence poller take no part, with or without `--stack`.
- **`imports` do not resolve.** The control plane adds the dependencies to the bundle when you publish. In a local run, a function whose code imports one fails with `CS_IMPORT_NOT_FOUND`. Test it with `cs fn deploy` and `cs invoke`.
- **`memoryMb` does not limit a `cs-js` function.** The CLI runs it in its own process. On the platform, where each function has its own process by default, a function that uses too much memory fails with `MemoryLimitExceeded`.
- **`maxConcurrency` has no effect.** Each command runs the function once.
- **Workflows do not run.** `cs.workflow` does not exist in a local run, and `cs.cadence.scheduleActivity` fails with `CS_RUNTIME_CAPABILITY_DENIED`. Run a workflow on a local Cadence: see [Building a Workflow](Tutorial-Building-a-Workflow).

These limits apply in both places: the manifest's `timeoutMs`, which is required, the 10,000 nested calls of `cs-js`, the memory cap of `cs-wasm`, and the resource limits of the `cs-python` process, whose memory limit works on Linux only.

To cover the whole path, including roles and quotas, use `cs fn deploy` and `cs invoke` on a development stack.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `no manifest.json in <dir>` | The directory is not a function's | Pass the function's directory, or create one with `cs fn init <dir>` |
| `no function.js in <dir>` | The entry file of the manifest's runtime is missing | Add it under that exact name. For `cs-wasm`, build `module.wasm` |
| `the manifest names an unknown runtime` | `runtime` has a wrong value | Use `cs-js`, `cs-python` or `cs-wasm` |
| `the event is not JSON` | The fixture or `--data` does not parse | Fix the JSON |
| `ManifestError` and exit code `3` | The manifest is JSON but breaks a rule. The message names it | Fix the field. The rules are in [Schemas](Reference-Schemas) |
| `cs.<call> is not available` | The function called a service offline | See [What works offline](#what-works-offline) |
| `CS_RUNTIME_CAPABILITY_DENIED` | The manifest does not allow the call | Add the capability to the manifest |
| `CS_IMPORT_NOT_FOUND` | The function uses `imports`, which a local run does not resolve | Deploy the function to test it |
| Status `timeout` | The function ran longer than `limits.timeoutMs` | Make it faster, or raise the limit |
| `cannot be used as the configuration of a Sous server` | The `--stack` file is missing or not valid. The `cause:` line shows why | Pass the file that `make stack-config` prints |
| `the services that <file> names do not answer` | The storage or the queue is down or unreachable. The `cause:` line names it | Start the stack with `make stack-up`, then repeat the command |

## Next steps

- [Local Dev to Publish](Tutorial-Local-Dev-to-Publish): take a function from the first edit to a published version.
- [CLI](Developers-CLI#running-a-function-here-cs-fn-test): `cs fn test` beside the other commands.
- [Host Contract](Reference-Host-Contract): every call that a function can make, and its errors.
- [Workflow Clients](Programming-Model-Workflow-Clients): the calls to Cadence that `--stack` makes possible.
