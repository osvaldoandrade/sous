# Developers: Getting Started

In about ten minutes you publish a function to a Sous that runs on your machine, and call it over HTTP.

This page does every step by hand, without Docker, so that you see each part. If you only want a running Sous, `make quickstart` does all of it in one command with Docker Compose, and publishes and calls [examples/hello](https://github.com/osvaldoandrade/sous/tree/main/examples/hello).

## Before you start

- Install the tools in [Prerequisites](Developers-Prerequisites): Go 1.26 or newer and what `make stack-up` needs.
- Run every command from the root of the repository.
- The IDs and version numbers in your output differ from the ones shown here.

[Using Sous](Developers-Using-Sous) explains the terms this page uses: draft, version, alias and activation.

## 1. Start the services

Sous needs three services: Tikti for identity, CefasDB for state and codeQ for queues. This command builds them from source and runs them in the background:

```bash
make stack-up
```

It ends with one line for each service, and one that names the file with the API key you log in with in step 4:

| Service | Address |
|---|---|
| Tikti | `http://127.0.0.1:18081` |
| CefasDB | `127.0.0.1:18083` |
| codeQ | `http://127.0.0.1:18082` |

If a line is missing, fix that first. The server of step 3 does not become ready without all three.

## 2. Build Sous and write its configuration

```bash
make build
make stack-config
```

`make build` writes two binaries to `bin/`: the server, `bin/cs-server`, and the CLI, `bin/cs`.

`make stack-config` writes `.stack/run/sous.yaml` and prints its path. The file is `config.example.yaml` with the addresses of the local services and the codeQ credentials of the development tenants. You do not need to edit it.

To use a Tikti, CefasDB or codeQ that runs elsewhere, copy `config.example.yaml` and set their addresses and your credentials. See [Tikti IAM](Enabled-Services-Tikti-IAM), [CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ).

## 3. Start the server

In a terminal of its own:

```bash
./bin/cs-server --config .stack/run/sous.yaml
```

`cs-server` is one binary, and `--roles` chooses what a process does. Without `--roles`, a process has the first three roles, which is a whole installation:

| Role | What it does | Listens on |
|---|---|---|
| `control` | The control plane: the [REST API](Developers-REST-API) that publishes and manages functions | `:8080` |
| `gateway` | The HTTP gateway: receives the HTTP calls to functions | `:8081` |
| `invoker` | Runs the functions. Takes asynchronous work from codeQ: asynchronous API calls, schedule ticks and subscription messages | `:8082`, for health and metrics |
| `cadence` | Polls Cadence. Not needed on this page | |

Check that every role reaches its services:

```bash
for port in 8080 8081 8082; do curl -s "http://localhost:$port/readyz"; echo; done
```

Each answer says `ready`. An error names the service that is missing. On macOS the invoker adds `cs-python: not isolated`, because only Linux has the namespaces that isolate Python functions. The control plane checks Tikti, CefasDB and codeQ. The gateway and the invoker check Tikti and CefasDB only, because synchronous calls do not use codeQ.

> **Note:** You can run the roles in separate processes with the same configuration, for example one with `--roles invoker` and one with `--roles control,gateway`. Then set `cs_invoker_pool.url` to where the invoker listens (`http://127.0.0.1:8082` on one machine). A process without the `invoker` role does not start without that setting. The `cadence` role needs a Cadence at `cs_cadence_poller.cadence.addr`.

## 4. Log in

`make stack-up` wrote an API key of the tenant `acme-dev` to `.stack/run/sous-acme-dev.credential`. Log the CLI in with it:

```bash
./bin/cs auth login \
  --api-url http://localhost:8080 \
  --credential-file .stack/run/sous-acme-dev.credential
```

```text
logged in to http://localhost:8080 as apikey:ak_... (tenant acme-dev), profile default
saved the profile to /home/me/.config/sous/config.json and its credential to /home/me/.config/sous/credentials.json
```

The CLI asks the control plane where Tikti is, exchanges the key there for an access token, and checks that the control plane accepts the token. Only then does it save the session. A login that fails saves nothing.

Things to know:

- **No tenant flag.** The tenant comes from the key.
- **Where the session is stored.** The login is the profile `default`, in the `sous` directory of your configuration directory: `$XDG_CONFIG_HOME/sous/` on Linux, `~/Library/Application Support/sous/` on macOS. The key is in `credentials.json`, which only you can read. [CLI](Developers-CLI#profiles) explains how to keep profiles for other installations.
- **You log in once.** A token lasts ten minutes, and the CLI replaces it before it expires.

`cs auth whoami` shows what the control plane reads in your token: the subject, the tenant, the API URL, the kind of login and the actions you may perform. Use it to confirm that the session works.

## 5. Create a function

```bash
./bin/cs fn init reconcile
ls reconcile
```

`cs fn init` writes a function from a template. The default template, `http-handler`, creates:

| File | Content |
|---|---|
| `function.js` | A `cs-js` handler that returns the event it receives. It accepts HTTP and API calls only |
| `manifest.json` | The function's limits and capabilities: the key-value store under the prefix `ctr:`, publishing to the codeQ topics `jobs.*` and HTTP requests to `api.example.com` |
| `cs.d.ts` | Type declarations for your editor |
| `README.md` | Notes on the template |

Edit `function.js` to do what you need. The manifest does not say who may call the function; you decide that when you publish, in step 7.

## 6. Test it on your machine

```bash
echo '{"hello":"world"}' > reconcile/event.json
./bin/cs fn test reconcile --event reconcile/event.json
```

```text
[info] request {"activation_id":"7906ea9f-5975-42c8-8e14-1fe902f6c673","name":"reconcile","template":"http-handler"}
activation 7906ea9f-5975-42c8-8e14-1fe902f6c673: success in 0s
200
content-type: application/json

{"ok":true,"input":{"hello":"world"}}
```

`cs fn test` runs the function in the same runtime code that the server uses. No server is involved. Without `--event`, the event is empty.

The output is the same as that of `cs invoke`: the activation with its status and duration, then the status code, the headers and the body that the function returned. The first line is the function's log, which goes to standard error. With `-o json` you get the same object as the API returns.

| Exit code | Meaning |
|---|---|
| `0` | The function succeeded |
| `3` | The function ran and failed |
| `1` | The directory or the event file cannot be read |

Run this way, the function is offline: a call to `cs.kv`, `cs.codeq` or `cs.http` fails with a message that explains why. To give it the real services, pass the configuration of step 2 and a tenant:

```bash
./bin/cs fn test reconcile --event reconcile/event.json --stack .stack/run/sous.yaml --tenant acme-dev
```

The function still runs on your machine, as the tenant `acme-dev`, but its calls reach the CefasDB and the codeQ of the stack. What it stores with `cs.kv` is what the published functions of `acme-dev` read, and what it publishes reaches their subscriptions. Only `cs.invoke` needs the function to be published. See [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack).

## 7. Publish it

Publishing has three parts: create the function, publish its code as a version, and point an alias at the version.

```bash
./bin/cs fn create reconcile
./bin/cs publish reconcile reconcile \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http
./bin/cs alias set reconcile dev 1
```

What each command does:

1. `cs fn create` registers the name `reconcile`.
2. `cs publish` uploads the directory as a **draft** and publishes the draft as a **version**. A draft is a temporary upload. A version never changes, and its number only goes up. The command prints the number: `1` the first time.
3. `cs alias set` points the **alias** `dev` at version 1. Triggers refer to the alias, so you release a new version by moving the alias. See [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias).

`--invoke-http-roles` says who may call the version through the gateway and the API. Without it, nobody can. Here it allows callers whose token carries the action `cs:function:invoke:http`, which the tokens of your API key do.

> **Note:** `cs fn deploy reconcile --alias dev --invoke-http-roles cs:function:invoke:http` does all three parts in one command, and creates the function when it does not exist.

## 8. Call it over HTTP

The HTTP gateway serves `POST /v1/web/{tenant}/{namespace}/{function}/{ref}`, where `{ref}` is an alias or a version:

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "Content-Type: application/json" \
  -d @reconcile/event.json \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/dev
```

`cs auth token` prints a valid access token of your session, so `curl` calls as the same principal as the CLI.

The gateway passes the call straight to the invoker, waits for the function and returns the status, the headers and the body that the function returned. Nothing is queued. [HTTP](Event-Sources-HTTP) describes this path in full.

If the call fails:

| Response | Cause | Fix |
|---|---|---|
| `403 CS_AUTHZ_ROLE_MISSING` | Your principal has no role in the version's `authz.invoke_http_roles[]` | Publish again with the right `--invoke-http-roles`, or use a token that has the role |
| `404 CS_NOT_FOUND` | The function, the alias or the version it points at does not exist | Check the alias with `cs alias list reconcile` |
| `429 CS_RATE_LIMITED` | The gateway's rate limit for the tenant is used up | Wait, or raise `cs_http_gateway.rate_limits` in the configuration |
| `429 CS_TENANT_INFLIGHT_LIMIT`, `429 CS_CONCURRENCY_LIMIT` | The invoker had no room. The function did not run | Repeat the request after the time in the `Retry-After` header |
| `503 CS_INVOKER_UNAVAILABLE` | The process that received the call has no `invoker` role and cannot reach the one in `cs_invoker_pool.url`. Only happens with roles in separate processes | Check that the `--roles invoker` process runs and that its `/readyz` says `ready` |

## 9. Read the activation

Every call produces an **activation**: the record of that run, with its status, its result and its log. The invoker writes it, and the control plane serves it. For a synchronous call, the record and the log are written before the caller gets the response, so you can read them at once.

The gateway does not return the activation ID. Calling through the CLI does:

```bash
./bin/cs invoke --event reconcile/event.json reconcile@dev
```

Then:

| Command | Shows |
|---|---|
| `./bin/cs logs <activation_id>` | The log of the activation |
| `./bin/cs logs <activation_id> --follow` | The log of an activation that has not ended, line by line, until it ends |
| `./bin/cs activation get <activation_id>` | The record: status, result and any error |
| `./bin/cs activation list --function reconcile` | The finished activations of the function, newest first |

[Functions: the activation](Programming-Model-Functions#the-activation-the-durable-record) lists the fields of the record.

### `cs invoke` and the gateway

`cs invoke` calls the control plane, at `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke`, not the gateway. The two paths differ in three ways:

| | Gateway (`curl`) | Control plane (`cs invoke`) |
|---|---|---|
| Action the token needs | `cs:function:invoke:http` | `cs:function:invoke:api` |
| Returns the activation ID | No | Yes |
| Asynchronous calls | No | Yes, with `--async` |

Both check the version's `authz.invoke_http_roles[]`, and both pass a synchronous call straight to the invoker. The activation records the principal that `cs auth login` stored.

With `--async`, the control plane puts the call on the codeQ topic `cs.invoke` and returns at once with the activation ID and the status `queued`. The invoker takes the call from the queue. You read the outcome from the activation.

## 10. Run a function on a schedule

The function of step 5 accepts HTTP and API calls only: a tick of a schedule makes it fail with `WRONG_TRIGGER`. Create a second function from the template for schedules, and let schedules call it:

```bash
./bin/cs fn init nightly --template scheduled-job
./bin/cs fn deploy nightly --alias dev --invoke-schedule-roles role:worker
./bin/cs schedule create nightly_every_30s --every 30s --function nightly@dev
```

`--invoke-schedule-roles role:worker` allows schedules to call the version. A schedule calls a function as the principal `sp:cs-scheduler`, which has the roles `role:worker` and `sp:cs-scheduler`. To send the function an event at each tick, add `--payload <file>` to `cs schedule create`.

The control plane registers the schedule as a rule on codeQ and stores it in CefasDB. codeQ puts a tick on the queue at every slot of the rule, and the invoker runs the function for each tick. There is no scheduler process.

After the first slot, list the runs:

```bash
./bin/cs activation list --function nightly
```

```text
ACTIVATION                             FUNCTION    VERSION   TRIGGER    STATUS    STARTED                DURATION   ERROR
78caf33d-e4ea-50e3-8ce4-f347f8088c59   nightly@1   1         schedule   success   2026-12-31T10:10:31Z   23ms       -
```

Things to know:

- The first tick comes at the first slot of the rule, not when you create the schedule.
- The ID of a tick's activation is derived from the schedule and from the codeQ task of the tick. Its trigger source names the schedule and the tick.
- The metric `cs_schedule_ticks_total`, on the server's `/metrics`, counts the ticks by outcome: `ran`, `skipped`, `retry`, `failed`.
- `./bin/cs schedule delete nightly_every_30s` stops the schedule.

[Schedule](Event-Sources-Schedule) covers overlap policies and what happens to ticks while a service is down.

## What happened

```mermaid
sequenceDiagram
  participant Dev as You
  participant CLI as cs CLI
  participant Ctrl as control plane
  participant KV as CefasDB
  participant GW as HTTP gateway
  participant Inv as invoker

  Dev->>CLI: cs publish reconcile reconcile
  CLI->>Ctrl: PUT /v1/.../draft
  Ctrl->>KV: persist draft
  Ctrl-->>CLI: drf_...

  CLI->>Ctrl: POST /v1/.../versions
  Ctrl->>KV: write bundle and SBOM, then the version
  Ctrl-->>CLI: version=1

  Dev->>CLI: cs alias set reconcile dev 1
  CLI->>Ctrl: PUT /v1/.../aliases/dev
  Ctrl->>KV: set alias pointer
  Ctrl-->>CLI: ok

  Dev->>GW: POST /v1/web/.../reconcile/dev
  GW->>GW: verify token with Tikti's signing keys
  GW->>KV: resolve alias->version, load authz
  GW->>Inv: invoke (direct, no queue)
  Inv->>KV: load bundle (cached by digest afterwards)
  Inv->>Inv: run the function
  Inv->>KV: record the activation and its log, in one write
  Inv-->>GW: result
  GW-->>Dev: function response

  Dev->>CLI: cs logs ID
  CLI->>Ctrl: GET /v1/.../activations/{id}/logs
  Ctrl->>KV: read chunks
  Ctrl-->>CLI: chunks
  CLI-->>Dev: rendered log lines
```

In words:

1. **Publish.** The CLI read `manifest.json` and `function.js`, encoded them in base64 and sent them to the control plane as a draft. The control plane computed a SHA-256 over the bundle and stored the draft in CefasDB for 24 hours. It then validated the manifest against its [schema](Reference-Schemas) and created version 1 from the draft, with the timeout, the memory limit and the role allowlists of your flags.
2. **Alias.** The control plane stored a record that points `dev` at version 1. The gateway reads this record on every call.
3. **Call.** The gateway verified your token with Tikti's signing keys and resolved `dev` to version 1. It checked your roles against `authz.invoke_http_roles[]` and passed an `InvocationRequest` to the invoker. The invoker loaded the bundle from CefasDB, or from its cache on later calls, and ran the function in the `cs-js` runtime, in the function's own process. It wrote the activation and its log in one write, and only then returned the result. codeQ was not involved.
4. **Log.** The CLI read the pages of the activation's log from the control plane and printed them.

Here the three roles are one process, so the gateway calls the invoker as a function call. When the invoker runs in its own process, the same call is an HTTP request to the invoker's listener.

## Change the function and release again

1. Edit `function.js`.
2. Run `cs fn test reconcile`. The handler behaves as it does on the server. What differs is that `cs.kv`, `cs.codeq` and `cs.http` are missing and no memory limit applies. With `--stack .stack/run/sous.yaml` only `cs.invoke` is missing.
3. Publish the next version with `cs publish`. Nothing is overwritten.
4. Move the alias with `cs alias set`. The next call to the alias runs the new version.
5. Call the function and read the activation with `cs logs`.

Every step can be undone on its own. Move the alias back to roll back a bad version. Upload another draft to replace a bad one. A failed call leaves an activation that records the failure.

To try a new version without touching production traffic, point a second alias, such as `canary`, at it. Move the production alias only when the new version has proved itself. This needs no feature flag in the function.

## Stop and clean up

Stop the server with Ctrl-C in its terminal. Then:

| Command | Effect |
|---|---|
| `make stack-down` | Stops the services. The functions, activations, accounts and queues stay in `.stack/run` |
| `make stack-reset` | Stops the services and deletes `.stack/run` |

After `make stack-reset`, the next `make stack-up` and `make stack-config` start from nothing, with new keys. Log in again with the new credential file.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `cs auth login` fails with `could not reach the control plane` | No server runs at the `--api-url` | Start the server (step 3) |
| `cs auth login`, or a command that worked before, fails with `Tikti refused the API key`; or a command returns `CS_AUTHN_INVALID_TOKEN` | The running Tikti did not issue the key: the stack was reset after the key was written or after you logged in | Log in again with the current `.stack/run/sous-acme-dev.credential` |
| `make stack-up` stops with `Tikti gave no API key for the sous client` | The stack was created by an older `hack/stack/stack.sh`, whose `sous` client does not accept API keys | `make stack-reset`, then `make stack-up` and `make stack-config`. This deletes the local functions and accounts |
| Queued work does not run: a call with `--async`, a schedule, a subscription | codeQ refuses the invoker's consumers. The server log has a line with `cannot consume topic` that ends with codeQ's reason | If the stack's codeQ is older than the one in `go.mod`, run `make stack-reset`, then `make stack-up`. Other causes are in [codeQ](Enabled-Services-codeQ#troubleshooting). Synchronous calls are not affected |
| `cs schedule create` returns `503 CS_CODEQ_UNAVAILABLE` and names the scope `codeq:schedules:manage` | The stack's API key for the installation's queues has neither that scope nor `codeq:admin` | `make stack-reset`, then `make stack-up` and `make stack-config` |
| `cs publish` returns `CS_VALIDATION_MANIFEST_INVALID` | The manifest breaks a rule. The message names the field, for example `timeoutMs out of range` | Fix the field. The rules are in [Schemas](Reference-Schemas) |
| `cs logs` exits at once with no output | The activation has not ended, so its log is not stored yet; or the function logged nothing | Use `--follow` to wait for the end. A function whose manifest has `"logs": "live"` shows its lines while it runs: see [Live logs](Programming-Model-Functions#live-logs) |

For the errors of the HTTP call, see the table in step 8. [Error Codes](Reference-Error-Codes) explains every `CS_*` code.

## Next steps

- **Use cron rules, time zones and overlap policies:** [Schedule](Event-Sources-Schedule) and `cs schedule create` in the [CLI](Developers-CLI).
- **Run it as a Cadence activity:** [Cadence Activities](Event-Sources-Cadence-Activities) and `cs worker create`.
- **Restrict who calls it and what it reaches:** [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) and [Security](Operators-Security).
- **Write in another language:** `cs fn init <name> --runtime python` or `--runtime wasm`, then the same test and publish commands. See [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly).
- **Look up a command or a route:** [CLI](Developers-CLI) and [REST API](Developers-REST-API).
