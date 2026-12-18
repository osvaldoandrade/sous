# Developers: Getting Started

In about ten minutes a developer can publish a real function to a local Sous cluster and invoke it over HTTP. This walkthrough assumes the workstation already satisfies [Developers Prerequisites](Developers-Prerequisites) — Go 1.26 or newer and the tools `make stack-up` needs — and that the developer has the [Developers Using Sous](Developers-Using-Sous) mental model in mind for what an address, a draft, a version, and an alias actually mean.

The path below is the same one used by the maintainers when they smoke-test a new build. Every command is run from the repository root. Output snippets are illustrative; identifiers like draft IDs, activation IDs, and version numbers will differ each run.

## 1. Start the dependency stack

The first step is the same one described under [Developers Prerequisites](Developers-Prerequisites). Tikti, CefasDB and codeQ are built from source and run as background processes, which keeps the developer's terminal free for the four Sous daemons.

```bash
make stack-up
```

It ends with one line each for Tikti (`http://127.0.0.1:18081`), CefasDB (`127.0.0.1:18083`) and codeQ (`http://127.0.0.1:18082`), saying that they are ready, and a line that names the file with the API key that step 4 logs in with. If one is missing, the daemons started in step 3 will not become ready; resolve that first.

## 2. Build the binaries

`make build` compiles every command under `cmd/` into `bin/`. The Makefile target is reproduced verbatim from `Makefile` and emits six artefacts: the four daemons (`cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-scheduler`), the optional Cadence poller (`cs-cadence-poller`), and the CLI binary, which the Makefile installs as `bin/cs`.

```bash
make build
ls bin
```

A fresh checkout typically completes the build in under a minute. After it succeeds, the developer writes the configuration that points the daemons at the local stack:

```bash
make stack-config
```

This prints the path of the file it wrote, `.stack/run/sous.yaml`. It is `config.example.yaml`, which is already wired for the addresses of the local CefasDB, Tikti and codeQ, plus the codeQ credentials of the development tenants. Nothing in it needs editing. Teams that use a central Tikti copy `config.example.yaml` instead and set its address and their credentials for CefasDB and codeQ; see [Tikti IAM](Enabled-Services-Tikti-IAM), [CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ).

## 3. Run the four daemons

Sous separates the control plane (`cs-control`) from the data-plane ingress (`cs-http-gateway`), the scheduler (`cs-scheduler`), and the execution fabric (`cs-invoker-pool`). Each is a standalone binary with its own port, and during local development each one runs in its own terminal so its stdout is easy to read.

In four terminal panes, run:

```bash
./bin/cs-control --config .stack/run/sous.yaml
```

```bash
./bin/cs-http-gateway --config .stack/run/sous.yaml
```

```bash
./bin/cs-invoker-pool --config .stack/run/sous.yaml
```

```bash
./bin/cs-scheduler --config .stack/run/sous.yaml
```

`cs-control` binds `:8080` and exposes the lifecycle REST API documented under [Developers REST API](Developers-REST-API). `cs-http-gateway` binds `:8081` and serves the public invoke surface defined in `cmd/cs-http-gateway/main.go`. `cs-invoker-pool` binds `:8082` for health and metrics, but its functional contract is to lease `InvocationRequest` envelopes from codeQ and answer them with `InvocationResult` envelopes. `cs-scheduler` serves only health and metrics, on `:8083`; it ticks once a second by default (see `cs_scheduler.tick_ms` in `config.example.yaml`) and emits scheduled invocations through codeQ.

To confirm that the daemons reach CefasDB, Tikti and codeQ, ask each one:

```bash
for port in 8080 8081 8082 8083; do curl -s "http://localhost:$port/readyz"; echo; done
```

Every answer should say `ready`. An error names the dependency that is missing.

A developer who has no plans to exercise Cadence triggers can skip `cs-cadence-poller`. The remaining four daemons are sufficient for the HTTP and schedule paths covered below.

## 4. Authenticate the CLI

`make stack-up` wrote an API key of the tenant `acme-dev` to `.stack/run/sous-acme-dev.credential`. It carries the same actions as the development user. The CLI logs in with it:

```bash
./bin/cs auth login \
  --api-url http://localhost:8080 \
  --credential-file .stack/run/sous-acme-dev.credential
```

The `--api-url` flag points the CLI at the local `cs-control`. The CLI asks it where Tikti is, exchanges the key there for an access token, and asks `cs-control` whether it accepts that token. Only then does it store the session, and it reports:

```
logged in to http://localhost:8080 as apikey:ak_... (tenant acme-dev)
saved the session to /home/me/.config/code-sous/auth.json
```

The tenant comes from the key, so there is no tenant to pass. The session is the file `auth.json` under the user's configuration directory, which `os.UserConfigDir` computes in `cmd/cs-cli/auth.go`: `$XDG_CONFIG_HOME/code-sous/` on Linux, `~/Library/Application Support/code-sous/` on macOS. It holds the key, and only the user can read it. Tokens of the key last ten minutes and the CLI replaces them before they expire, so this step is done once.

`cs auth whoami` asks `cs-control` how it reads the token and prints the subject, the tenant, the API URL, the kind of login and the actions the token grants. It is a quick way to confirm that the session works.

## 5. Scaffold a function

The CLI ships a small library of templates embedded under `internal/cli/templates/files/`. The default template `http-handler` produces a `function.js` that echoes the inbound event and a `manifest.json` whose role allowlist is wired for the role `role:app`. That is the simplest path to a working HTTP invoke.

```bash
./bin/cs fn init reconcile
ls reconcile
```

The generated directory contains `function.js`, `manifest.json`, and a `README.md`. The developer is free to replace `function.js` with the real handler before publishing.

## 6. Test the function offline

Before publishing, the developer can exercise the same `cs-js` runtime that `cs-invoker-pool` runs in-cluster. `cs fn test --path <dir>` reads `function.js` and `manifest.json` from the supplied directory, builds a canonical bundle, and invokes the runtime against an empty event by default. Passing `--event` swaps in real input.

```bash
echo '{"hello":"world"}' > reconcile/event.json
./bin/cs fn test --path reconcile --event reconcile/event.json
```

The output is the runtime's full `InvocationResult` envelope, including `status`, `result`, `logs`, and any reported errors. The exit code matches the runtime status: `0` for success, non-zero for runtime errors. This is the loop a developer iterates in while developing; no daemons are involved.

## 7. Publish a draft and promote it to a version

Once the function behaves locally, the developer uploads it as a draft and promotes the draft to a published version. The CLI splits this into two calls — `cs fn draft upload` and `cs fn publish` — because the platform treats drafts as TTL-bounded uploads and versions as immutable artifacts (see [Concepts Function Lifecycle](Concepts-Function-Lifecycle)).

```bash
./bin/cs fn create reconcile
./bin/cs fn draft upload --path reconcile reconcile
```

Flags may go before or after the function name; both orders work. The response to the upload includes a draft identifier of the form `drf_...`. Feed that identifier into `cs fn publish` along with the limits and role allowlists the function needs:

```bash
./bin/cs fn publish \
  --draft drf_... \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http \
  --invoke-schedule-roles role:worker \
  reconcile
```

The HTTP allowlist names an action that the tokens of the API key carry. The schedule allowlist names the role of the scheduler, which the schedule below needs.

The response returns the new version number. The developer then points an alias at the version so trigger configs can refer to it by a stable name:

```bash
./bin/cs fn alias set --version 1 reconcile dev
```

After this point, the function is reachable through every trigger family that has a role allowlist matching the principal making the call. The HTTP path is the most direct.

## 8. Invoke the function over HTTP

`cs-http-gateway` serves `POST /v1/web/{tenant}/{namespace}/{function}/{ref}`. With the alias `dev` pointing at version 1, a developer can invoke the function with a single `curl`:

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "Content-Type: application/json" \
  -d @reconcile/event.json \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/dev
```

`cs auth token` prints a valid access token of the session, so the `curl` acts as the same principal as the CLI. The gateway responds with the status, headers and body that the function returned. The same call shape is documented end-to-end under [HTTP Invoke Path](HTTP-Invoke-Path).

If the response is `403 CS_AUTHZ_ROLE_MISSING`, the principal does not carry a role in `authz.invoke_http_roles[]`. If the response is `400 CS_VALIDATION_FAILED`, the alias either does not exist or points at a version the gateway cannot resolve. If the response is `429 CS_RATE_LIMITED`, the gateway's per-tenant token bucket is empty; the relevant knobs are `cs_http_gateway.rate_limits` in `config.example.yaml`.

## 9. Read the activation record

Every invocation produces an activation record, which `cs-invoker-pool` writes and `cs-control` serves. The CLI exposes the record through `cs fn logs --activation <id>`, which is the canonical way to inspect the result, the logs, and any reported error in detail. The gateway does not return the `activation_id`; invoking through the CLI does:

```bash
./bin/cs fn invoke --event reconcile/event.json reconcile@dev
```

The function's log lines can also be tailed live with `--follow`.

```bash
./bin/cs fn logs --activation <activation_id> --format pretty
```

For a function that is being exercised repeatedly, `--follow` plus a generous `--since` window streams new log chunks as they arrive:

```bash
./bin/cs fn logs --activation <activation_id> --follow --since 5m
```

The activation schema, including the fields `cs-invoker-pool` records on success and on failure, is documented under [Concepts Invocations and Activations](Concepts-Invocations-and-Activations).

## End-to-end flow

The whole publish-then-invoke sequence touches every Sous component once. The diagram below shows the path a single invocation takes from the developer's curl to the activation that ends up readable through `cs fn logs`.

```mermaid
sequenceDiagram
  participant Dev as Developer
  participant CLI as cs CLI
  participant Ctrl as cs-control
  participant KV as CefasDB
  participant GW as cs-http-gateway
  participant CQ as codeQ
  participant Inv as cs-invoker-pool

  Dev->>CLI: cs fn draft upload reconcile
  CLI->>Ctrl: PUT /v1/.../draft
  Ctrl->>KV: persist draft
  Ctrl-->>CLI: drf_...

  Dev->>CLI: cs fn publish reconcile --draft drf_...
  CLI->>Ctrl: POST /v1/.../versions
  Ctrl->>KV: write bundle and SBOM, then the version
  Ctrl-->>CLI: version=1

  Dev->>CLI: cs fn alias set reconcile dev --version 1
  CLI->>Ctrl: PUT /v1/.../aliases/dev
  Ctrl->>KV: set alias pointer
  Ctrl-->>CLI: ok

  Dev->>GW: POST /v1/web/.../reconcile/dev
  GW->>GW: verify token with Tikti's signing keys
  GW->>KV: resolve alias->version, load authz
  GW->>CQ: publish InvocationRequest
  CQ->>Inv: deliver InvocationRequest
  Inv->>KV: load bundle, record activation as running
  Inv->>Inv: run the function
  Inv->>KV: record final state, then logs and result
  Inv->>CQ: answer the task
  GW->>KV: poll result by request_id
  KV-->>GW: result
  GW-->>Dev: 200 + function response

  Dev->>CLI: cs fn logs --activation act_...
  CLI->>Ctrl: GET /v1/.../activations/{id}/logs
  Ctrl->>KV: read chunks
  Ctrl-->>CLI: chunks
  CLI-->>Dev: rendered log lines
```

## What just happened, end to end

It is worth narrating what the platform did during the steps above, because the same pattern repeats for every future function.

When the developer ran `cs fn draft upload`, the CLI assembled the bundle, base64-encoded the files, and PUT them to `cs-control`. `cs-control` computed a canonical SHA-256 over the bundle, stored the draft in CefasDB with an expiry of 24 hours, and returned a draft identifier.

When the developer ran `cs fn publish`, `cs-control` validated the manifest against the schema enumerated in [Schemas](Schemas) and materialised an immutable version record from the draft, attaching the timeout, memory ceiling, and role allowlists from the CLI flags. The version number was assigned monotonically. The draft was marked as consumed and expires on its own.

When the developer ran `cs fn alias set`, `cs-control` wrote a small alias record that points the name `dev` at version 1. The HTTP gateway treats this record as authoritative on every invocation.

When the developer issued the `curl`, `cs-http-gateway` verified the bearer token with Tikti's signing keys, built a principal, resolved the alias to version 1, intersected the principal's roles with `authz.invoke_http_roles[]`, and published an `InvocationRequest` to codeQ. `cs-invoker-pool` leased that envelope, loaded the bundle from CefasDB, recorded the activation as running, executed the function in the `cs-js` runtime, recorded the final state, stored the logs and the `InvocationResult` under the `request_id`, and answered the codeQ task with it. The gateway, which was polling CefasDB for that `request_id`, returned the result to the developer's `curl`.

When the developer ran `cs fn logs`, the CLI requested the activation record and its log chunks from `cs-control` and rendered them locally.

## A second pass: invoke through the CLI

The HTTP gateway is the most visible invoke surface, but the CLI exposes an equivalent path through `cs-control`. The control-plane invoke endpoint is `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke`; the CLI command that hits it is `cs fn invoke`.

```bash
./bin/cs fn invoke --event reconcile/event.json reconcile@dev
```

The response carries the `activation_id`, the status and the function's result. The principal recorded on the activation is whatever `cs auth login` stored. Both paths check `authz.invoke_http_roles[]`; the difference is the action the token needs: `cs:function:invoke:http` for the gateway, `cs:function:invoke:api` for the CLI path.

A developer who can invoke through both surfaces with the same function and observes identical activations has confirmed the platform's "single execution fabric" property: the trigger is metadata on the activation, not a code path inside the runtime.

## A third pass: schedule the function

For completeness, here is what wiring a schedule looks like once the function is published. The schedule fires on an interval and records its own trigger source on the activation:

```bash
./bin/cs schedule create \
  --every 30 \
  --fn reconcile@dev \
  --payload reconcile/event.json \
  reconcile_every_30s
```

The schedule is stored in CefasDB and read by `cs-scheduler`, which is already running from step 3. The next tick that matches the interval enqueues an `InvocationRequest` through codeQ.

Activations produced by the scheduler are readable through the same `cs fn logs --activation <id>` command used for HTTP invocations. The trigger source on the activation identifies the schedule by name.

The schedule lifecycle, including overlap policies and catch-up behaviour, is documented under [Scheduler](Scheduler).

## Tearing the stack down

Once the developer is done experimenting, the stack can be stopped cleanly:

```bash
# stop the daemons (Ctrl-C in each terminal)
make stack-down
```

The functions, activations, accounts and queues are in `.stack/run` and survive `make stack-down`. To wipe state entirely:

```bash
make stack-reset
```

It stops the stack and deletes `.stack/run`. The next `make stack-up` and `make stack-config` start from a clean slate, with new keys. The API key of the CLI is one of them: log in again with the new credential file.

## Troubleshooting the walkthrough

A small number of failure modes are common during the first walkthrough.

- **`cs auth login` fails.** A login that fails stores nothing, and its message names the cause and the next step. `could not reach the control plane` means that `cs-control` is not running at the `--api-url`. `Tikti refused the API key` means that the running Tikti did not issue the key, for example because it is a copy from before a `make stack-reset`: log in with the current `.stack/run/sous-acme-dev.credential`. `cs auth whoami` shows what the CLI is logged in as.
- **A command that worked before fails with `Tikti refused the API key`, or returns `CS_AUTHN_INVALID_TOKEN`.** The stack was reset after the login, so the key of the session no longer exists. Log in again.
- **`make stack-up` stops with `Tikti gave no API key for the sous client`.** The stack was created by an older version of `hack/stack/stack.sh`, whose `sous` client does not accept API keys. Run `make stack-reset`, then `make stack-up` and `make stack-config`. This deletes the local functions and accounts.
- **The `curl` returns `504 CS_CODEQ_CORRELATION_TIMEOUT`.** No executor answered in time. Check that `cs-invoker-pool` is running and that its `/readyz` says `ready`.
- **The publish call returns `CS_VALIDATION` complaining about `manifest.json`.** The manifest schema is strict; the message identifies the offending field. The reference is in [Schemas](Schemas).
- **The `curl` returns `400 CS_VALIDATION_FAILED`.** Either the alias does not exist or the alias points at a version that is not reachable through HTTP. Confirm the alias with a GET against `/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases`.
- **The `curl` returns `403 CS_AUTHZ_ROLE_MISSING`.** The principal's roles do not intersect `authz.invoke_http_roles[]`. Republish with the correct `--invoke-http-roles` flag, or re-issue the token with the missing role.
- **`cs fn logs --follow` exits immediately with no output.** The activation may already be terminal; rerun without `--follow` and pass a wider `--since` window. The CLI flag set is described in [Developers CLI](Developers-CLI).

The platform's full error model, including the meaning of every `CS_*` code, lives under [Error Model](Error-Model).

## Common next steps

A developer who has reached this point has the full developer loop working: scaffold, test, publish, alias, invoke, inspect. The natural next directions are:

- Wire a schedule trigger that fires the same function on an interval — see [Scheduler](Scheduler) and `cs schedule create` in [Developers CLI](Developers-CLI).
- Wire a Cadence Activity binding — see [Cadence Integration](Cadence-Integration) and `cs cadence worker create`.
- Tighten role allowlists, set per-version capability allowlists, and rotate signing keys — see [Concepts Capabilities and Isolation](Concepts-Capabilities-and-Isolation) and [Security](Security).
- Move beyond `function.js` into the other runtimes — see [Runtime cs-js](Runtime-cs-js) for the reference contract.

The full surface of CLI subcommands lives under [Developers CLI](Developers-CLI); the REST endpoints invoked by every CLI call live under [Developers REST API](Developers-REST-API).

## Iterating on a published function

The loop a developer settles into once the platform is running tends to look like this:

1. Edit `function.js` locally.
2. Run `cs fn test --path .` to exercise the runtime offline. The runtime contract is identical to the cluster runtime, so behaviour observed locally matches behaviour observed in production.
3. Upload a fresh draft with `cs fn draft upload`.
4. Publish a new version with `cs fn publish`. The new version number is monotonic; nothing is overwritten.
5. Move the relevant alias with `cs fn alias set`. Traffic that targets the alias picks up the new version on the next invocation.
6. Invoke through the chosen trigger surface and read the resulting activation with `cs fn logs`.

The iteration is small because every step is independently reversible. A bad version can be rolled back by moving the alias; a bad draft can be ignored and replaced by another draft upload; a bad invocation produces an activation that records the failure for post-mortem.

A developer who wants to keep production traffic stable while exploring a new behaviour typically introduces a second alias (`canary`, `experimental`) and points it at the new version. The production alias only moves once the new version is proven through the secondary trigger. This is the canonical canary pattern on Sous, and it does not require any feature flagging in the function itself.
