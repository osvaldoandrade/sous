# Developers: Getting Started

In about ten minutes a developer can publish a real function to a local Sous cluster and invoke it over HTTP. This walkthrough assumes the workstation already satisfies [Developers Prerequisites](Developers-Prerequisites) — Go 1.26 or newer and the tools `make stack-up` needs — and that the developer has the [Developers Using Sous](Developers-Using-Sous) mental model in mind for what an address, a draft, a version, and an alias actually mean.

With Docker, `make quickstart` does all of this in one command: it starts the services and Sous in Docker Compose, logs `bin/cs` in, and publishes and invokes [examples/hello](https://github.com/osvaldoandrade/sous/tree/main/examples/hello). The steps below do the same by hand, without Docker, so each part can be seen.

The path below is the same one used by the maintainers when they smoke-test a new build. Every command is run from the repository root. Output snippets are illustrative; identifiers like draft IDs, activation IDs, and version numbers will differ each run.

## 1. Start the dependency stack

The first step is the same one described under [Developers Prerequisites](Developers-Prerequisites). Tikti, CefasDB and codeQ are built from source and run as background processes, which keeps the developer's terminal free for the Sous server.

```bash
make stack-up
```

It ends with one line each for Tikti (`http://127.0.0.1:18081`), CefasDB (`127.0.0.1:18083`) and codeQ (`http://127.0.0.1:18082`), saying that they are ready, and a line that names the file with the API key that step 4 logs in with. If one is missing, the server started in step 3 will not become ready; resolve that first.

## 2. Build the binaries

`make build` compiles the two commands under `cmd/` into `bin/`: the server, `bin/cs-server`, and the CLI, which the Makefile installs as `bin/cs`. One server binary does every job of the platform; which of them a process does is chosen with `--roles` when it is started.

```bash
make build
ls bin
```

A fresh checkout typically completes the build in under a minute. After it succeeds, the developer writes the configuration that points the server at the local stack:

```bash
make stack-config
```

This prints the path of the file it wrote, `.stack/run/sous.yaml`. It is `config.example.yaml`, which is already wired for the addresses of the local CefasDB, Tikti and codeQ, plus the codeQ credentials of the development tenants. Nothing in it needs editing. Teams that use a central Tikti copy `config.example.yaml` instead and set its address and their credentials for CefasDB and codeQ; see [Tikti IAM](Enabled-Services-Tikti-IAM), [CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ).

## 3. Run the server

The Sous server is one binary, `cs-server`, and a process does the roles it is started with: `control` is the control plane, `gateway` is the HTTP gateway, `invoker` runs the functions, and `cadence` polls Cadence. Without `--roles` a process has the first three, which is a whole installation. For local development one terminal is enough:

```bash
./bin/cs-server --config .stack/run/sous.yaml
```

Each role keeps its own listener. The control plane binds `:8080` and exposes the lifecycle REST API documented under [Developers REST API](Developers-REST-API). The HTTP gateway binds `:8081` and serves the public invoke surface defined in `internal/roles/gateway/main.go`. The invoker binds `:8082` for health and metrics; it runs the invocations that the control plane and the gateway hand to it, and it takes from codeQ the work that nobody waits for: API calls in async mode, the ticks of schedules and the messages of subscriptions. There is no scheduler process: codeQ produces the ticks of schedules, and the invoker runs the function for each tick.

To confirm that the server reaches CefasDB, Tikti and codeQ, ask each listener. The control plane checks all three; the gateway and the invoker check CefasDB and Tikti, since the calls whose callers wait do not use codeQ:

```bash
for port in 8080 8081 8082; do curl -s "http://localhost:$port/readyz"; echo; done
```

Every answer should say `ready`. An error names the dependency that is missing.

The roles can also run in separate processes: one started with `--roles invoker` and another with `--roles control,gateway`, both with the same configuration, in which `cs_invoker_pool.url` says where the invoker is reached (`http://127.0.0.1:8082` on one machine). A process without the `invoker` role refuses to start without that setting. The Cadence poller is the role `cadence`, on its own or added to the list, and needs a Cadence at `cs_cadence_poller.cadence.addr`; a developer who has no plans to exercise Cadence triggers leaves it out. The default roles are sufficient for the HTTP and schedule paths covered below.

## 4. Authenticate the CLI

`make stack-up` wrote an API key of the tenant `acme-dev` to `.stack/run/sous-acme-dev.credential`. It carries the same actions as the development user. The CLI logs in with it:

```bash
./bin/cs auth login \
  --api-url http://localhost:8080 \
  --credential-file .stack/run/sous-acme-dev.credential
```

The `--api-url` flag points the CLI at the local control plane. The CLI asks it where Tikti is, exchanges the key there for an access token, and asks the control plane whether it accepts that token. Only then does it store the session, and it reports:

```
logged in to http://localhost:8080 as apikey:ak_... (tenant acme-dev), profile default
saved the profile to /home/me/.config/sous/config.json and its credential to /home/me/.config/sous/credentials.json
```

The tenant comes from the key, so there is no tenant to pass. The login is the profile `default`, kept in the directory `sous` of the user's configuration directory, which Go's `os.UserConfigDir` gives: `$XDG_CONFIG_HOME/sous/` on Linux, `~/Library/Application Support/sous/` on macOS. Its key is in `credentials.json`, which only the user can read. Tokens of the key last ten minutes and the CLI replaces them before they expire, so this step is done once; [CLI](Developers-CLI#profiles) tells how to keep profiles of other installations.

`cs auth whoami` asks the control plane how it reads the token and prints the subject, the tenant, the API URL, the kind of login and the actions the token grants. It is a quick way to confirm that the session works.

## 5. Scaffold a function

The CLI ships a small library of templates embedded under `internal/cli/templates/files/`. The default template `http-handler` produces a `cs-js` `function.js` that echoes the inbound event and a `manifest.json` that grants KV under the prefix `ctr:`, codeQ publish on `jobs.*` and outbound HTTP to `api.example.com`. Who may invoke the function is not in the manifest: the role allowlists come with `cs publish` in step 7. That is the simplest path to a working HTTP invoke.

```bash
./bin/cs fn init reconcile
ls reconcile
```

The generated directory contains `function.js`, `manifest.json`, and a `README.md`. The developer is free to replace `function.js` with the real handler before publishing.

## 6. Test the function on this machine

Before publishing, the developer can exercise the same runtime code that the invoker runs in-cluster. `cs fn test <dir>` reads `manifest.json` and the entry file of the runtime the manifest names (`function.js` here; `function.py` for `cs-python`, `module.wasm` for `cs-wasm`) from the supplied directory, builds a canonical bundle, and invokes the runtime against an empty event by default. Passing `--event` swaps in real input. Run this way the function is offline, with none of the services of the platform: a call to `cs.kv`, `cs.codeq` or `cs.http` fails, and says so.

```bash
echo '{"hello":"world"}' > reconcile/event.json
./bin/cs fn test reconcile --event reconcile/event.json
```

The output is the outcome as `cs invoke` prints it: the activation, its status and duration, then the status code, the headers and the body the function returned; `-o json` prints the same object as the API, and the log of the run goes to standard error. The exit code matches the outcome: `0` for success, `3` when the function failed, `1` when the directory or the event file cannot be read. This is the loop a developer iterates in while developing; no server is involved.

A function that keeps keys, publishes or makes requests gets the real services with `--stack`, which takes the configuration file written in step 2. The function still runs here, in the process of `cs`, as the tenant of `--tenant`, and its calls reach the CefasDB and the codeQ of the stack:

```bash
./bin/cs fn test reconcile --event reconcile/event.json --stack .stack/run/sous.yaml --tenant acme-dev
```

What it stores under `cs.kv` is what the deployed functions of `acme-dev` read, and what it publishes reaches their subscriptions; see [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack). Of what a function calls, only `cs.invoke` needs it deployed.

## 7. Publish a draft and promote it to a version

Once the function behaves locally, the developer uploads it as a draft and publishes the draft as a version. The platform keeps the two apart, because drafts are TTL-bounded uploads and versions immutable artifacts (see [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias)); `cs publish` does both, with the limits and role allowlists the function needs:

```bash
./bin/cs fn create reconcile
./bin/cs publish reconcile reconcile \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http \
  --invoke-schedule-roles role:worker
```

`cs fn deploy reconcile` does the same in one command, and creates the function when it does not exist.

The HTTP allowlist names an action that the tokens of the API key carry. The schedule allowlist names a role of the principal that schedules invoke as (`sp:cs-scheduler`, with the roles `role:worker` and `sp:cs-scheduler`), which the schedule below needs.

The response returns the new version number. The developer then points an alias at the version so trigger configs can refer to it by a stable name:

```bash
./bin/cs alias set reconcile dev 1
```

After this point, the function is reachable through every trigger family that has a role allowlist matching the principal making the call. The HTTP path is the most direct.

## 8. Invoke the function over HTTP

The HTTP gateway serves `POST /v1/web/{tenant}/{namespace}/{function}/{ref}`. With the alias `dev` pointing at version 1, a developer can invoke the function with a single `curl`:

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "Content-Type: application/json" \
  -d @reconcile/event.json \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/dev
```

`cs auth token` prints a valid access token of the session, so the `curl` acts as the same principal as the CLI. The gateway hands the invocation straight to the invoker, waits for the function, and responds with the status, headers and body that the function returned. Nothing is queued on this path. The same call shape is documented end-to-end under [HTTP](Event-Sources-HTTP).

If the response is `403 CS_AUTHZ_ROLE_MISSING`, the principal does not carry a role in `authz.invoke_http_roles[]`. If the response is `404 CS_NOT_FOUND`, the function, the alias or the version it points at does not exist. If the response is `429 CS_RATE_LIMITED`, the gateway's per-tenant token bucket is empty; the relevant knobs are `cs_http_gateway.rate_limits` in `config.example.yaml`. A `429 CS_TENANT_INFLIGHT_LIMIT` or `429 CS_CONCURRENCY_LIMIT` means that the invoker had no room for the call: the function did not run, and the response's `Retry-After` header says when to repeat the request.

## 9. Read the activation record

Every invocation produces an activation record, which the invoker writes and the control plane serves. For a call whose caller waits, the record and its log are written before the caller is answered, so they can be read back at once. `cs logs <id>` prints the log of the activation; `cs activation get <id>` prints the record itself, with the status, the result and any reported error. The gateway does not return the `activation_id`; `cs activation list --function reconcile` lists the finished activations newest first, and invoking through the CLI returns the id:

```bash
./bin/cs invoke --event reconcile/event.json reconcile@dev
```

The function's log lines can also be tailed live with `--follow`.

```bash
./bin/cs logs <activation_id>
```

For an activation that has not ended yet, `--follow` prints its lines as they come and stops when it ends:

```bash
./bin/cs logs <activation_id> --follow
```

The activation schema, including the fields the invoker records on success and on failure, is documented under [Functions: the activation](Programming-Model-Functions#the-activation-the-durable-record).

## End-to-end flow

The whole publish-then-invoke sequence touches every Sous component once. The diagram below shows the path a single invocation takes from the developer's curl to the activation that ends up readable through `cs logs`.

```mermaid
sequenceDiagram
  participant Dev as Developer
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

The control plane, the gateway and the invoker are roles of the one `cs-server` process started in step 3; the call from the gateway to the invoker is a function call there. When the invoker runs in a process of its own, the same call is an HTTP request to the invoker's listener.

## What just happened, end to end

It is worth narrating what the platform did during the steps above, because the same pattern repeats for every future function.

When the developer ran `cs publish`, the CLI first read `manifest.json` and `function.js`, base64-encoded the two files, and PUT them to the control plane as a draft. The control plane computed a canonical SHA-256 over the bundle, stored the draft in CefasDB with an expiry of 24 hours, and returned a draft identifier.

Then the CLI published the draft: the control plane validated the manifest against the schema enumerated in [Schemas](Reference-Schemas) and materialised an immutable version record from the draft, attaching the timeout, memory ceiling, and role allowlists from the CLI flags. The version number was assigned monotonically. The draft was marked as consumed and expires on its own.

When the developer ran `cs alias set`, the control plane wrote a small alias record that points the name `dev` at version 1. The HTTP gateway treats this record as authoritative on every invocation.

When the developer issued the `curl`, the HTTP gateway verified the bearer token with Tikti's signing keys, built a principal, resolved the alias to version 1, intersected the principal's roles with `authz.invoke_http_roles[]`, and handed an `InvocationRequest` straight to the invoker. The invoker took a place for the invocation, loaded the bundle from CefasDB (or from its cache, on a later call), executed the function in the `cs-js` runtime in a process of the function's own, and wrote the final state of the activation and its log to CefasDB in one write. Only then did it return the `InvocationResult` to the gateway, which answered the developer's `curl`. codeQ was not involved: it carries only the work that nobody waits for.

When the developer ran `cs logs`, the CLI read the pages of the log of the activation from the control plane and printed its lines.

## A second pass: invoke through the CLI

The HTTP gateway is the most visible invoke surface, but the CLI exposes an equivalent path through the control plane. The control-plane invoke endpoint is `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke`; the CLI command that hits it is `cs invoke`.

```bash
./bin/cs invoke --event reconcile/event.json reconcile@dev
```

The response carries the `activation_id`, the status and the function's result. Like the gateway, the control plane hands a synchronous call straight to the invoker. With `--async` it puts the invocation on the codeQ topic `cs.invoke` instead and answers at once with the `activation_id` and the status `queued`; the invoker takes it from the queue, and the outcome is read from the activation. In this version it is queued and not run: the codeQ that Sous needs refuses the consumers of the invoker, so queued work waits ([codeQ](Enabled-Services-codeQ#the-consumers-are-refused)). The calls above, whose callers wait, are not affected. The principal recorded on the activation is whatever `cs auth login` stored. Both paths check `authz.invoke_http_roles[]`; the difference is the action the token needs: `cs:function:invoke:http` for the gateway, `cs:function:invoke:api` for the CLI path.

A developer who can invoke through both surfaces with the same function and observes identical activations has confirmed the platform's "single execution fabric" property: the trigger is metadata on the activation, not a code path inside the runtime.

## A third pass: schedule the function

For completeness, here is what wiring a schedule looks like once the function is published. The schedule fires on an interval and records its own trigger source on the activation:

```bash
./bin/cs schedule create reconcile_every_30s \
  --every 30s \
  --function reconcile@dev \
  --payload reconcile/event.json
```

The control plane registers the schedule as a rule on codeQ and stores the record in CefasDB. codeQ's own cron then puts a tick on the queue at every slot of the rule, and the invoker, which is already running from step 3, takes each tick and runs the function. The first tick comes at the first slot of the rule, not at the moment the schedule is created. In this version the schedule is registered and its ticks wait on the queue, for the reason given above for `--async`.

Activations produced by a schedule are readable through the same `cs logs <id>` command used for HTTP invocations, and the trigger source on the activation identifies the schedule by name and the tick by its ID. Their ids are derived from the schedule and the codeQ task of the tick, and Sous does not list them; the metric `cs_schedule_ticks_total` on the server's `/metrics` counts the ticks by what became of them (`ran`, `skipped`, `retry`, `failed`).

The schedule lifecycle, including overlap policies and what happens to ticks while a service is down, is documented under [Schedule](Event-Sources-Schedule).

## Tearing the stack down

Once the developer is done experimenting, the stack can be stopped cleanly:

```bash
# stop the server (Ctrl-C in its terminal)
make stack-down
```

The functions, activations, accounts and queues are in `.stack/run` and survive `make stack-down`. To wipe state entirely:

```bash
make stack-reset
```

It stops the stack and deletes `.stack/run`. The next `make stack-up` and `make stack-config` start from a clean slate, with new keys. The API key of the CLI is one of them: log in again with the new credential file.

## Troubleshooting the walkthrough

A small number of failure modes are common during the first walkthrough.

- **`cs auth login` fails.** A login that fails stores nothing, and its message names the cause and the next step. `could not reach the control plane` means that the server is not running at the `--api-url`. `Tikti refused the API key` means that the running Tikti did not issue the key, for example because it is a copy from before a `make stack-reset`: log in with the current `.stack/run/sous-acme-dev.credential`. `cs auth whoami` shows what the CLI is logged in as.
- **A command that worked before fails with `Tikti refused the API key`, or returns `CS_AUTHN_INVALID_TOKEN`.** The stack was reset after the login, so the key of the session no longer exists. Log in again.
- **`make stack-up` stops with `Tikti gave no API key for the sous client`.** The stack was created by an older version of `hack/stack/stack.sh`, whose `sous` client does not accept API keys. Run `make stack-reset`, then `make stack-up` and `make stack-config`. This deletes the local functions and accounts.
- **The `curl` returns `503 CS_INVOKER_UNAVAILABLE`.** The process that took the call has no `invoker` role and could not reach the one named in `cs_invoker_pool.url`. This only happens when the roles run in separate processes: check that the process started with `--roles invoker` is running and that its `/readyz` says `ready`.
- **Queued work does not run: an invocation with `--async`, a schedule, a subscription.** The log of the server says `cannot consume topic cs.invoke of this installation, retrying:` and ends with `forbidden: the token has no eventTypes`. codeQ lets a token work on tasks only when it names their commands, and the token of the stack's API key names none. This is the state of this version, not a fault of the stack: see [codeQ](Enabled-Services-codeQ#the-consumers-are-refused). Calls that wait for their answer are not held up.
- **`cs schedule create` returns `503 CS_CODEQ_UNAVAILABLE` with a message that names the scope `codeq:schedules:manage`.** The API key of the local stack for the installation's queues has neither that scope nor `codeq:admin`. Run `make stack-reset`, then `make stack-up` and `make stack-config`.
- **The publish call returns `CS_VALIDATION_MANIFEST_INVALID`.** The manifest is validated at publish and the rules are strict; the message identifies the offending field (for example `timeoutMs out of range`). The reference is in [Schemas](Reference-Schemas).
- **The `curl` returns `404 CS_NOT_FOUND`.** The function, the alias or the version it points at does not exist. Confirm the alias with `cs alias list reconcile`.
- **The `curl` returns `403 CS_AUTHZ_ROLE_MISSING`.** The principal's roles do not intersect `authz.invoke_http_roles[]`. Republish with the correct `--invoke-http-roles` flag, or re-issue the token with the missing role.
- **`cs logs` exits immediately with no output.** The activation has not ended yet, so its log is not stored yet, or it logged nothing; `--follow` waits for it to end. A function whose manifest says `"logs": "live"` has its lines shown while it runs (see [Live logs](Programming-Model-Functions#live-logs)). The CLI flag set is described in [Developers CLI](Developers-CLI).

The platform's full error model, including the meaning of every `CS_*` code, lives under [Error Model](Reference-Error-Codes).

## Common next steps

A developer who has reached this point has the full developer loop working: scaffold, test, publish, alias, invoke, inspect. The natural next directions are:

- Wire a schedule trigger that fires the same function on an interval — see [Schedule](Event-Sources-Schedule) and `cs schedule create` in [Developers CLI](Developers-CLI).
- Wire a Cadence Activity binding — see [Cadence Integration](Event-Sources-Cadence-Activities) and `cs worker create`.
- Tighten role allowlists, set per-version capability allowlists, and rotate signing keys — see [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) and [Security](Operators-Security).
- Move beyond `function.js` into the other runtimes — `cs fn init <name> --runtime python` or `--runtime wasm`, then the same test and publish commands; see [JavaScript](Creating-Functions-JavaScript) for the reference contract, and [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly).

The full surface of CLI subcommands lives under [Developers CLI](Developers-CLI); the REST endpoints invoked by every CLI call live under [Developers REST API](Developers-REST-API).

## Iterating on a published function

The loop a developer settles into once the platform is running tends to look like this:

1. Edit `function.js` locally.
2. Run `cs fn test .` to exercise the runtime offline. The runtime code is the cluster's, so the handler behaves the same; what differs is that `cs.kv`, `cs.codeq` and `cs.http` are not there, and no memory limit applies. With `--stack .stack/run/sous.yaml` the three are those of the stack, and `cs.invoke` alone is missing.
3. Upload a fresh draft and publish it as a new version with `cs publish`. The new version number is monotonic; nothing is overwritten.
4. Move the relevant alias with `cs alias set`. Traffic that targets the alias picks up the new version on the next invocation.
5. Invoke through the chosen trigger surface and read the resulting activation with `cs logs`.

The iteration is small because every step is independently reversible. A bad version can be rolled back by moving the alias; a bad draft can be ignored and replaced by another draft upload; a bad invocation produces an activation that records the failure for post-mortem.

A developer who wants to keep production traffic stable while exploring a new behaviour typically introduces a second alias (`canary`, `experimental`) and points it at the new version. The production alias only moves once the new version is proven through the secondary trigger. This is the canonical canary pattern on Sous, and it does not require any feature flagging in the function itself.
