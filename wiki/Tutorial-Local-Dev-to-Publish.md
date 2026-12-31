# Tutorial: From Local Dev to First Publish

In about fifteen minutes you take a function from an empty directory to a published version that answers HTTP requests. The function, `reconcile`, accepts a POST, writes a log line and returns JSON.

[Getting Started](Developers-Getting-Started) covers the same loop with fewer explanations. This tutorial stops at each step to show what the manifest allows, what a local test proves and what happens during a call. [Promote Through Aliases](Tutorial-Promote-Through-Aliases) continues from where it ends.

## Before you start

- Install Go 1.26 or newer, `git`, `redis-server`, `openssl`, `curl` and `python3`. See [Prerequisites](Developers-Prerequisites).
- Clone the repository, and run every command from its root.
- The IDs in your output differ from the ones shown here. The first build of the local services takes a few extra minutes.

## 1. Start the services

Sous needs three services: CefasDB for storage, Tikti for identity and codeQ for queues. This command builds pinned releases of them and runs them as local processes:

```bash
make stack-up
```

It ends with one line for each service that is ready, and one that names the file with your API key:

| Service | Address |
|---|---|
| Tikti | `127.0.0.1:18081` |
| codeQ | `127.0.0.1:18082` |
| CefasDB | `127.0.0.1:18083` |

The command also creates a development tenant, `acme-dev`, with a user, a codeQ credential and an API key for the CLI. A **tenant** owns functions, schedules and aliases. Two tenants can each have a function with the same name.

If a service is not ready, read its log before you continue, for example `.stack/run/cefasdb.log`.

## 2. Build Sous and write its configuration

```bash
make build
```

This writes two programs to `bin/`: the server, `cs-server`, and the CLI, `cs`. Then write the server's configuration:

```bash
make stack-config
```

The command writes `.stack/run/sous.yaml` and prints its path. The file holds the addresses of the local services and the codeQ credentials of the development tenants. You do not need to edit it.

For a real installation, see [Tikti IAM](Enabled-Services-Tikti-IAM), [CefasDB](Enabled-Services-CefasDB) and [codeQ](Enabled-Services-codeQ).

## 3. Start the server

Run this in a terminal of its own:

```bash
./bin/cs-server --config .stack/run/sous.yaml
```

The server prints `cs-server <version>: roles control,gateway,invoker`. These are the three roles that a process has by default, each with its own port:

| Role | Port | What it does |
|---|---|---|
| Control plane (`control`) | `:8080` | Publishes and manages functions, aliases, schedules and worker bindings. The CLI talks to it |
| HTTP gateway (`gateway`) | `:8081` | Receives HTTP calls to functions, checks the caller and passes the call to the invoker |
| Invoker (`invoker`) | `:8082` | Runs the functions, each in its own process, and records every run |

In another terminal, check that each role reaches its services:

```bash
for port in 8080 8081 8082; do curl -s "http://localhost:$port/readyz"; echo; done
```

Each answer says `ready`.

There is no scheduler process: codeQ produces the ticks of schedules, and the invoker runs them. The fourth role, `cadence`, runs only when `--roles` names it; [Building a Workflow](Tutorial-Building-a-Workflow) uses it. To run the roles in separate processes, see [Architecture](Operators-Architecture).

## 4. Log in

```bash
./bin/cs auth login --credential-file .stack/run/sous-acme-dev.credential
```

```text
logged in to http://localhost:8080 as apikey:ak_... (tenant acme-dev), profile default
saved the profile to /home/me/.config/sous/config.json and its credential to /home/me/.config/sous/credentials.json
```

The file holds the API key that `make stack-up` created. The CLI exchanges it at Tikti for an access token and saves the session only if the control plane accepts the token. The tenant comes from the key, so you do not pass one. A token lasts ten minutes, and the CLI replaces it before it expires.

On macOS the profile is in `~/Library/Application Support/sous/`.

Check the session:

```bash
./bin/cs auth whoami
```

The output names the tenant `acme-dev` and lists the actions that your token grants.

## 5. Create the function

```bash
./bin/cs fn init reconcile --template http-handler
```

```text
dir:      reconcile
runtime:  cs-js
template: http-handler
files:    README.md,cs.d.ts,function.js,manifest.json
```

`cs fn init` writes a template into the directory `reconcile/`. If the directory already has files with these names, the command overwrites them. `cs fn init --list` shows the other templates.

Two of the files make up the function. The other two, `README.md` and the type declarations `cs.d.ts`, are for you and your editor and are not published.

### The code: `function.js`

The default export is an `async` function that receives `(event, ctx)` and returns a response: `{ statusCode, headers, body, isBase64Encoded }`. The template logs one line with `cs.log.info`, and returns its input as JSON.

It accepts HTTP and API calls only. With any other trigger, such as a schedule, it fails with its own code `WRONG_TRIGGER`.

The runtime reads the ES module as you wrote it. There is no `package.json`, build step or transpiler.

### The rules: `manifest.json`

The **manifest** says how much the function may use and what it may reach. A **capability** is one thing it may reach. Anything the manifest does not list is refused with `CS_RUNTIME_CAPABILITY_DENIED`.

| Field | What it controls |
|---|---|
| `limits.timeoutMs` | How long a run may take. At the limit the runtime interrupts the function, with no chance to clean up, and the run ends with the status `timeout` |
| `limits.memoryMb` | How much memory a run may use. The invoker ends a function that passes it, with the error type `MemoryLimitExceeded` |
| `limits.maxConcurrency` | How many runs of the version may happen at once |
| `capabilities.kv.prefixes` | Which keys `cs.kv`, the tenant's key-value store, may touch. A key must start with one of the prefixes |
| `capabilities.kv.ops` | Which operations are allowed: `get`, `set`, `del`, `incr`, `setIf` |
| `capabilities.codeq.publishTopics` | Which codeQ topics the function may publish to. A name may end in `*` |
| `capabilities.http.allowHosts` | Which hosts `cs.http.fetch` may call. Names must match exactly, with no wildcards. Local and private addresses are refused |

For example, with `prefixes: ["ctr:"]` and `ops: ["get"]` a function can read keys that start with `ctr:`, and cannot write them.

Keep the lists as narrow as the function allows. A list that is too narrow fails with a clear error in a local test. Nothing warns you about one that is too wide. A tenant can also have its own [egress allowlist](Operators-Security#egress-allowlists), which applies on top of `allowHosts`.

## 6. Test it on your machine

Write an event, then run the function with it:

```bash
cat > event.json <<'JSON'
{ "message": "hello" }
JSON
./bin/cs fn test reconcile --event event.json
```

```text
[info] request {"activation_id":"b7f051c4-f868-442b-af0a-df6e37df32c1","name":"reconcile","template":"http-handler"}
activation b7f051c4-f868-442b-af0a-df6e37df32c1: success in 0s
200
content-type: application/json

{"ok":true,"input":{"message":"hello"}}
```

The first line is the function's log, which goes to standard error. The rest is the outcome: the status, then the response.

`cs fn test` runs the function with the same runtime code as the server, in every language. It catches syntax errors, imports that do not load and missing capabilities in milliseconds, before you publish.

A local test does not cover everything:

| Difference | What to do about it |
|---|---|
| **No services.** A call to `cs.kv`, `cs.codeq` or `cs.http` fails | Add `--stack .stack/run/sous.yaml --tenant acme-dev` to use those of the local stack. See [Local Test](Development-Tools-Local-Test#on-the-services-of-a-stack) |
| **No access check.** The function runs as the principal `cli` with the role `role:app`, in the tenant `local`. Nothing checks the version's role lists | Call the published function through the gateway, as in step 8 |
| **No memory limit** | Test memory use on the published function |
| **One run at a time** | If the function writes shared state, call the published function concurrently. A `cs.kv.get` followed by a `cs.kv.set` is not atomic, so two runs at once can lose an update |

## 7. Publish it

```bash
./bin/cs fn create reconcile
./bin/cs publish reconcile reconcile \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http
./bin/cs alias set reconcile prod 1
```

The commands do this:

1. `cs fn create` registers the name `reconcile`.
2. `cs publish` uploads `function.js` and `manifest.json` as a **draft**, a temporary upload that expires after 24 hours by default. It then publishes the draft as a **version**, and prints the version's number: `1` the first time.
3. `cs alias set` points an **alias**, the name `prod`, at version 1. Callers use the alias. You release or roll back by moving it.

A version never changes: its code, limits and role lists are fixed when you publish. To change any of them, publish another version.

The flags set the version's configuration:

- `--timeout-ms` and `--memory-mb` replace the manifest's limits. Without them, the version uses the manifest's.
- `--invoke-http-roles` says who may call the version through the gateway and the API. Without it, nobody can. Here it names the action `cs:function:invoke:http`, which your API key's tokens carry.

The local configuration does not require a signature (`plugins.signing.required` is `false`), so you do not need `--sign-key`.

## 8. Call it over HTTP

```bash
curl -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "content-type: application/json" \
  -d '{"message":"hello from curl"}' \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/prod
```

```json
{"ok":true,"input":{"message":"hello from curl"}}
```

The URL names the tenant, the namespace (`default`), the function and the alias. A version number works in place of the alias. `cs auth token` prints a valid token of your session.

What happened between the request and the response:

1. The gateway verified your token and checked that its tenant is the one in the URL.
2. It resolved `prod` to version 1 and checked your roles against the version's list.
3. It passed the call straight to the invoker. Nothing was queued.
4. The invoker checked that it had room for the call. It loaded the code from CefasDB, or from its cache, and ran the function.
5. It wrote the record and the log of the run to CefasDB, and only then returned the result.

When the invoker has no room, because it or the tenant already runs as many functions as allowed, the call fails at once with `429` and `Retry-After: 1`. If you interrupt `curl` while the function runs, the invoker interrupts the function too. [HTTP](Event-Sources-HTTP) describes this path in full.

## 9. Read the activation

Every run leaves an **activation**: a record of its status, result, duration and log. The gateway returns only the function's response, so call through the CLI to get the activation's ID:

```bash
./bin/cs invoke --event event.json reconcile@prod
```

The first line of the output is `activation <id>: success in ...`. With that ID:

```bash
./bin/cs activation get <activation_id> -o json
./bin/cs logs <activation_id>
```

The first command shows the record: the status (`success`, `error` or `timeout`), the version that ran, the duration and either the result or the error. The second prints the log.

The record exists as soon as you have the response. It expires after `cs_control.limits.activation_ttl_seconds`, 7 days by default, and the size of results and logs is capped. If you must keep outcomes longer, have the function store them elsewhere, for example by publishing them to a codeQ topic that a consumer saves.

## How the parts connect

```mermaid
flowchart LR
  CLI[cs CLI] -->|REST| CTRL
  Caller[curl] -->|HTTP| GW
  subgraph SRV[cs-server]
    CTRL[control plane :8080]
    GW[HTTP gateway :8081]
    INV[invoker :8082]
  end
  GW -->|invoke| INV
  CTRL -->|synchronous invoke| INV
  CTRL -->|reads, writes| KV[(CefasDB)]
  CTRL -->|audit events| LDG[audit sink]
  GW -->|resolve alias| KV
  INV -->|load code, record run| KV
  CTRL -.->|async calls, schedule rules| Q[codeQ]
  Q -.->|queued calls, ticks, messages| INV
```

This tutorial did not use the dashed lines. They carry asynchronous work: API calls with `--async`, ticks of schedules and messages of subscriptions.

Every function follows the loop you ran: create, test locally, publish a version, point an alias at it, call it and read the activation.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `403 CS_AUTHZ_RESOURCE_MISMATCH` | The tenant in the URL, after `/v1/web/`, is not your token's tenant | Correct the URL, or log in with a key of that tenant. `cs auth whoami` shows yours |
| `403 CS_AUTHZ_ROLE_MISSING` | Your token has none of the roles in the version's `--invoke-http-roles` | Publish again with a role that your token has |
| The activation has the status `error` and names `CS_RUNTIME_CAPABILITY_DENIED` | The function used a key, topic or host that its manifest does not list | Add it to the manifest and publish a new version |
| You changed the Go code of Sous and nothing is different | The running `cs-server` is still the old program | Run `make build`, stop the server with Ctrl-C and start it again. The services keep running |

## Next steps

- [Promote Through Aliases](Tutorial-Promote-Through-Aliases): release version 2 of this function, and roll it back.
- [Building a Workflow](Tutorial-Building-a-Workflow): run a Cadence workflow made of Sous functions.
- [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases): the rules for drafts, versions and aliases.
- [CLI](Developers-CLI): every command and flag.
