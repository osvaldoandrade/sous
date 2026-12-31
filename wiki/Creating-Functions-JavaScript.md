# Creating Functions: JavaScript

`cs-js` is the JavaScript runtime of Sous. You write one file, `function.js`, that exports a handler, and a `manifest.json` that sets the function's limits and what it may reach. This page takes you from a first function to the full reference of what the runtime gives your code.

`cs-js` runs on [goja](https://github.com/dop251/goja), a JavaScript interpreter written in Go. It is not Node: there is no `npm install`, no file system and no `process`. Your function reaches the outside only through the global object `cs`.

## Write and run your first function

You need the `cs` CLI ([Prerequisites](Developers-Prerequisites)). No server is involved until you publish.

1. Create a directory `hello` with this `function.js`:

   ```js
   export default async function handle(event, ctx) {
     cs.log.info("greeting", event.name);
     return { greeting: `Hello, ${event.name}` };
   }
   ```

2. Add this `manifest.json`:

   ```json
   {
     "schema": "cs.function.script.v1",
     "runtime": "cs-js",
     "entry": "function.js",
     "handler": "default",
     "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 4 },
     "capabilities": {
       "kv": { "prefixes": [], "ops": [] },
       "codeq": { "publishTopics": [] },
       "http": { "allowHosts": [], "timeoutMs": 1000 }
     }
   }
   ```

3. Run it:

   ```bash
   cs fn test hello --data '{"name":"ada"}'
   ```

   ```text
   [info] greeting ada
   activation ec7c0293-4471-4f04-8430-b347d4a96e7f: success in 0s
   200
   content-type: application/json

   {"greeting":"Hello, ada"}
   ```

The first line is the function's log. The rest is the **activation**, the record of this run: its ID, status and duration, then the response.

To start from a template instead, run `cs fn init <dir>`. `cs fn init --list` shows the templates for HTTP, schedules, codeQ messages and Cadence activities. To publish the function and call it over HTTP, follow [Getting Started](Developers-Getting-Started).

## The files of a function

| File | What it is |
|---|---|
| `function.js` | Your code, as an ES module in UTF-8. The name is fixed: the runtime always reads `function.js` |
| `manifest.json` | The runtime, the limits, the capabilities and the imports. Keep `"entry": "function.js"` |
| Files that `imports` names with `path` | Modules that your function [imports](#import-modules) |

`cs publish` and `cs fn deploy` upload these files and nothing else from the directory. The control plane adds two things when the manifest declares imports: the modules under `deps/`, and `import-map.json`, which maps each import to its file and its digest.

```text
reconcile/
├── function.js
├── manifest.json
├── deps/
│   ├── zod.js
│   └── lib_internal.js
└── import-map.json
```

The whole bundle, `deps/` included, can have up to 16 MiB. The control plane stores it as a tar archive with sorted names and zeroed timestamps. [Packages](Managing-Functions-Packages) describes the bundle and the publish in full.

## The handler

`function.js` exports one default function. The runtime calls it with the event and the context:

```js
export default async function handle(event, ctx) {
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ok: true }),
  };
}
```

- The handler can be `async` or not, and its name does not matter.
- `export default function`, `export default async function`, an arrow function and `export default myFunction` all work.
- The default export must be a function. An object such as `export default { handle }` fails with `default handler not found`.
- The default export must be the only `export` in `function.js`. A named export is a syntax error there.
- CommonJS does not work: `module.exports = ...` fails with `module is not defined`.
- `await` every promise you create. The runtime does not report the rejection of a promise that you neither await nor catch.

### The event

`event` depends on the trigger, which is what started the function:

| `ctx.trigger.type` | Started by | `event` |
|---|---|---|
| `http` | A request to the [HTTP gateway](Event-Sources-HTTP) | The request: `version` (`"2.0"`), `routeKey` (`"$default"`), `rawPath`, `rawQueryString`, `headers`, `requestContext.http` (`method`, `path`), `body`, `isBase64Encoded` |
| `api` | A call to the control plane's `:invoke`, synchronous or asynchronous | The `event` field of the request body |
| `schedule` | A tick of a [schedule](Event-Sources-Schedule) | The schedule's `payload`, the same on every tick |
| `subscription` | A message of a [codeQ topic](Event-Sources-codeQ-Topics) | The message decoded from JSON, or a string when it is not JSON |
| `cadence` | A [Cadence activity](Event-Sources-Cadence-Activities) | `type` (`"cadence.activity"`), `cadence` (the same keys as `ctx.trigger.source`), and `input` (`raw_base64`, `codec`, `content_type`). `codec` is the binding's `input_codec`, `json` by default |
| `invoke` | Another function, with [`cs.invoke`](#csinvoke) | The event of that call, or `null` |

Two events carry base64 that you decode yourself:

```js
// An HTTP request: the body is always base64.
const order = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body)));
// A Cadence activity: the input as Cadence delivered it.
const input = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)));
```

The gateway leaves the `Authorization` header out of `event.headers`. The verified caller is in `ctx.principal`.

The runtime does not validate `event`. Check it at the top of the handler.

Cadence workflows have a different handler, `(input, ctx)`, and a different API. See [Cadence Workflows](Event-Sources-Cadence-Workflows).

### The response

| The handler returns | The response |
|---|---|
| `undefined` or `null` | `200` with no body |
| An object whose `statusCode` is a number | That HTTP response. Other fields are dropped |
| Anything else: a string, a number, an array, an object without a numeric `statusCode` | `200` with the value as JSON and `content-type: application/json` |

The fields of an HTTP response:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `statusCode` | integer, 100 to 599 | required | The status the HTTP gateway sends |
| `headers` | object of strings | none | The headers the gateway sends. Do not rely on the case of their names |
| `body` | string | empty | The body. Encode objects with `JSON.stringify` |
| `isBase64Encoded` | boolean | `false` | Set it when `body` is base64. The gateway sends the decoded bytes, which is how you return an image or a PDF |

`return { ok: true }` responds with `{"ok":true}`. `return { body: "x" }` has no `statusCode`, so it responds with `{"body":"x"}`, not `x`. A response with a wrong type, such as an object in `body` or a number in a header, fails with the error type `ValidationError`.

### Status code and success are different things

Any response is a success, whatever its `statusCode`. A run fails only when the handler throws, returns something that is not a valid response, or is stopped at a limit. This matters when no HTTP client reads the status:

- **Queued work** (an asynchronous API call, a schedule tick, a subscription message) is not retried when you return a `5xx`. To have it retried, throw. The [retry policy](Managing-Functions-Retries) must also allow it: by default it makes one attempt, and it lists timeouts but not exceptions.
- **A Cadence activity** completes when you return a `5xx`. To make it fail, throw.
- **Synchronous calls** are never retried by Sous. The caller decides.

## The ctx object

`ctx` says which run this is, who called and how much time is left:

```js
{
  activation_id: "7906ea9f-5975-42c8-8e14-1fe902f6c673",
  deadline_ms: 1730000003000,
  tenant: "t_abc123",
  namespace: "payments",
  function: "reconcile",
  ref: { alias: "prod", version: 17 },
  trigger: { type: "http", source: { path: "/v1/web/t_abc123/payments/reconcile/prod", traceparent: "" } },
  principal: { sub: "user:123", roles: ["role:app"] },
}
```

| Field | Meaning |
|---|---|
| `activation_id` | The ID of this run. Use it with `cs logs` and `cs activation get` |
| `deadline_ms` | When the run must end, in Unix milliseconds |
| `tenant`, `namespace`, `function` | Whose function this is, and its name |
| `ref` | The alias the caller used and the version that runs |
| `trigger` | What started the run: `type` and `source` |
| `principal` | Who called: `sub`, and `roles` |

New fields may appear. These do not go away.

**Activation IDs.** Each request gets a new ID. These cases derive it instead, so that the same work keeps the same ID:

- A gateway request with an `Idempotency-Key`: from the key and the request.
- A schedule tick, a subscription message or a Cadence activity: from the tick, the message or the task. A second delivery continues the same activation.
- A retry of queued work: each attempt is an activation of its own, listed as a child of the first.

**The deadline.** For a synchronous call, the time starts when the call is accepted, so waiting for a free place counts. For queued work, it starts when the function starts. `ctx.deadline_ms - Date.now()` is the time you have left.

### trigger.source

| `trigger.type` | Keys of `trigger.source` |
|---|---|
| `http` | `path`; `traceparent` (the request's header, or empty); `parent_activation_id` when another function sent the request |
| `api` | `path`, `mode` (`"sync"` or `"async"`) |
| `schedule` | `schedule_name`, `tick_id` |
| `subscription` | `binding`, `topic`, `envelope_id` (the message's ID on codeQ), `delivery` (how many times codeQ delivered it, from 1) |
| `cadence` | `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `workflowType`, `attempt` (from 0), and `local: true` in a [local activity](Programming-Model-Workflows#executelocalactivityactivitytype-input-options) |
| `invoke` | `parent_activation_id` (the caller's activation), `root_activation_id` (the first of the chain), `depth` (how many calls deep, from 1) |

Queued work also has `attempt`, from 1, and from the second attempt on `retry_of`, the activation ID of the first.

Test `ctx.trigger.type`, not the shape of `event`, to accept only some triggers:

```js
if (ctx.trigger.type !== "http") return { statusCode: 405 };
```

### principal

| Trigger | `principal.sub` | `principal.roles` |
|---|---|---|
| `http`, `api` | The caller's subject | The scopes and roles of the caller's [Tikti](Enabled-Services-Tikti-IAM) token |
| `schedule` | `sp:cs-scheduler` | `role:worker`, `sp:cs-scheduler` |
| `subscription` | `subscription:<binding>` | `role:subscription` |
| `cadence` | `sp:cs-cadence-poller` | `role:cadence`, `sp:cs-cadence-poller` |
| `invoke` | `function:<namespace>/<function>` | none |

Sous checks the version's role allowlists before your code runs. Use `principal.roles` for finer checks, such as an option that only `role:admin` may use.

## The cs object

`cs` is a global. Everything your function does outside its own memory goes through it:

| Member | What it does | Manifest capability |
|---|---|---|
| [`cs.log`](#cslog) | Writes to the activation's log | none |
| [`cs.kv`](#cskv) | Reads and writes the tenant's key-value store | `kv` |
| [`cs.codeq`](#cscodeq) | Publishes to codeQ topics | `codeq` |
| [`cs.http`](#cshttp) | Makes HTTP requests | `http` |
| [`cs.env`](#csenv) | Reads secrets | none |
| [`cs.cadence`](#cscadence) | Sends heartbeats, starts workflows and talks to them | `cadence`, for workflows |
| [`cs.invoke`](#csinvoke) | Calls another function | `invoke` |

The calls return their value directly, not a promise. `await cs.kv.get(key)` works too, and gives the same value. A call that fails throws a [`CsError`](#failing-with-a-code).

The [host contract](Reference-Host-Contract#host-calls) lists every call with the error codes it can fail with.

### cs.log

`cs.log.info`, `cs.log.warn` and `cs.log.error` each write one line, `[level] message`. There is no `console` and no `debug` level.

```js
cs.log.info("starting reconcile");                       // [info] starting reconcile
cs.log.warn({ retries: 3, account: event.accountId });   // [warn] {"account":"a-1","retries":3}
cs.log.info("charged", 1000, { currency: "usd" });       // [info] charged 1000 {"currency":"usd"}
cs.log.error("downstream failed:", err);                 // [error] downstream failed: {"message":...}
```

- A string is written as it is, and any other value as JSON. Several values are joined by a space.
- An `Error` is written with its `name`, `message`, `stack`, own fields (such as `code`) and `cause`, also inside an object.
- A value that JSON cannot hold, such as a function, is written as `null`. An object that contains itself shows `"[Circular]"` there.
- Errors are written in full only within the first 64 levels and 10,000 values of a call.
- The log can have up to 1 MiB (`cs_invoker_pool.limits.max_log_bytes`). The line that passes the limit is cut, later lines are dropped, and the activation is marked `result_truncated: true`.
- Values of the version's secrets are replaced by `[redacted]`. See the warning in [cs.env](#csenv).

Read the log with `cs logs <activation_id>`, or `GET /v1/tenants/{tenant}/activations/{id}/logs`. It is stored when the run ends. To read lines while the function runs, set `"logs": "live"` in the manifest: see [Live logs](Programming-Model-Functions#live-logs).

### cs.kv

A key-value store, kept in CefasDB. All functions of a tenant share one key space, and no function sees another tenant's keys.

```js
cs.kv.get(key);                                           // the stored value | null
cs.kv.set(key, value, { ttlSeconds: 60 });                // value JSON-encoded
cs.kv.del(key);
cs.kv.incr(key, 1, { ttlSeconds: 60 });                   // the sum, atomically
cs.kv.setIf(key, value, { ifAbsent: true, ttlSeconds: 30 }); // true when it wrote
cs.kv.setIf(key, value, { equals: expected });            // true when it wrote
```

| Call | Behaviour |
|---|---|
| `get` | Returns the value decoded from JSON, or `null` when the key has none. A stored empty string returns `""` |
| `set` | Stores the value as JSON. Without `ttlSeconds`, or with `0`, the key stays until you delete it |
| `del` | Deletes the key. Deleting a missing key is not an error |
| `incr` | Adds a whole number (1 by default) to the integer under the key, and returns the sum. A missing key counts as 0 |
| `setIf` | Stores the value only when the condition holds, and returns whether it did. Give `ifAbsent: true` or `equals`, not both |

The manifest must allow both the operation and the key, or the call throws `CS_RUNTIME_CAPABILITY_DENIED`:

- `kv.ops` lists the operations by the names above.
- `kv.prefixes` lists the prefixes that keys may start with, up to 64. With an empty list, the function reaches no key.

> **Warning:** A `get` followed by a `set` is not atomic. Two runs that overlap can read the same value, and one update is lost. `maxConcurrency: 1` does not prevent it, because the limit applies to each invoker separately. Use `incr` or `setIf`.

**Counters with `incr`.** Concurrent increments all count. `ttlSeconds` applies only when the call creates the key, so a counter with a lifetime counts in a fixed window, such as a rate limit. The call throws `CS_VALIDATION_FAILED` when the value is not an integer or the sum passes 2^53-1 in either direction.

**Locks and safe updates with `setIf`.** `ifAbsent` with `ttlSeconds` is a lock that expires. `equals` writes only if nobody changed the value since you read it: read, compute the next value, call `setIf`, and start over when it returns `false`. Values are compared as JSON, so key order, spaces and the way a number is written do not matter.

Both throw `CS_STORAGE_CAS_FAILED` when the key keeps changing. Calling again may succeed.

Each call is a round trip to the database, and a write returns once it is stored. A value can have up to 3.5 MiB as JSON. See [Keys and values](Reference-Host-Contract#keys-and-values).

### cs.codeq

Publishes a message to a codeQ topic of the tenant:

```js
await cs.codeq.publish("jobs.reconcile.completed", { account: event.accountId });
```

- The topic must match an entry of `codeq.publishTopics`, up to 64. An entry is a full topic or ends in `*`: `jobs.*` matches `jobs.foo` and `jobs.bar.baz`.
- `*` works only at the end. `jobs.*.completed` matches nothing but that literal text, so list each topic instead.
- Topics that start with `cs.` belong to Sous and are always denied.
- Without a codeQ credential for the tenant, the call throws `CS_CODEQ_NOT_CONNECTED`.

Pass a value, not an encoded string: Sous wraps it in the message envelope. Keep messages small, and put large state in `cs.kv`. codeQ stores the whole payload and sends it again on every redelivery.

A function cannot read a topic with `cs.codeq`. To consume a topic, create a [subscription](Event-Sources-codeQ-Topics).

### cs.http

Makes an HTTP request to a host that the manifest allows:

```js
const resp = await cs.http.fetch("https://api.example.com/v1/charge", {
  method: "POST",
  headers: { authorization: `Bearer ${cs.env.get("STRIPE_KEY")}` },
  body: { amount: 1000, currency: "usd" },   // sent as JSON
  timeoutMs: 1500,
});
if (!resp.ok) throw new CsError("CHARGE_FAILED", "the charge answered " + resp.status, { retryable: resp.status >= 500 });
const charge = await resp.json();
```

Options, all optional:

| Option | Default | Meaning |
|---|---|---|
| `method` | `GET` | The HTTP method |
| `headers` | none | An object of strings |
| `body` | none | A string or bytes (`ArrayBuffer`, typed array, `DataView`) are sent as they are. Any other value is sent as JSON, with `content-type: application/json` unless you set a content type |
| `timeoutMs` | the manifest's `http.timeoutMs` | A shorter timeout for this request. It cannot raise the manifest's, which can be up to 30000 |

The result:

| Member | Meaning |
|---|---|
| `status` | The status code |
| `ok` | `true` for a status from 200 to 299 |
| `headers` | The headers, with names in lower case. Repeated headers are joined with a comma |
| `body`, `isBase64Encoded` | The body in base64, and `true` |
| `text()` | The body as UTF-8 text |
| `json()` | The body parsed as JSON. Throws a `SyntaxError` when it is not JSON |
| `bytes()`, `arrayBuffer()` | The body as a `Uint8Array` or an `ArrayBuffer` |

Before sending, and again at each redirect, Sous checks the host in this order:

1. **The tenant's egress policy**, which the operator controls. A denied host throws `CS_EGRESS_DENIED`. See [Egress allowlists](Operators-Security#egress-allowlists).
2. **The manifest's `http.allowHosts`.** A host that is not listed throws `CS_RUNTIME_CAPABILITY_DENIED`. The match is exact, whatever the case: `example.com` does not cover `api.example.com`.
3. **Private addresses.** Loopback, private and link-local addresses throw `CS_RUNTIME_CAPABILITY_DENIED`, also when a public name resolves to one.

Other failures and limits:

- A request that cannot be completed (name not resolved, connection or TLS failure, timeout, more than 5 redirects) throws `CS_HTTP_FETCH_FAILED`. Trying again may succeed.
- A response body over 16 MiB, or a URL that is not `http` or `https`, throws `CS_RUNTIME_CAPABILITY_DENIED`.
- A body that JSON cannot hold, such as a function, throws `CS_VALIDATION_FAILED` before anything is sent.
- The request also ends at the function's deadline.
- There is no streaming and no helper for multipart bodies.

Sous keeps idle connections for up to 30 seconds and reuses them for later requests to the same host.

**Calls to other functions through the gateway.** When the operator lists the gateway's hosts in `cs_invoker_pool.parent_activation_hosts`, requests to them carry `X-CS-Parent-Activation`, which links the two activations in `cs activation tree`. Sous sets the header itself and never sends it to any other host. To call a function without HTTP, use [`cs.invoke`](#csinvoke).

### cs.env

Reads the secrets of the version:

```js
const apiKey = cs.env.get("STRIPE_KEY");   // string | null
const names  = cs.env.list();              // ["STRIPE_KEY", "WEBHOOK_SECRET"]
```

`get` returns `null` for a name the version does not have. `list` returns the names, sorted. There is no `set`.

You name the secrets when you publish, with `--secret`, not in the manifest:

| `--secret` | Reads |
|---|---|
| `NAME` | The secret stored under `NAME` |
| `NAME=provider/path` | The secret stored at that path |
| `NAME=provider/path#json-field:key` | One field of a secret that holds a JSON object |

The invoker reads the values from the [secret provider](Enabled-Services-Vault-Secrets) once for each run. A secret that does not exist fails the run before your code starts. Sous does not store the values in the bundle, the database or the activation.

> **Warning:** Do not log secrets. Sous replaces their exact values by `[redacted]` in the log and in error messages, but not a value shorter than four characters, or one that you encoded, cut or hashed.

To check that a secret is configured, log whether it is there: `cs.log.info({ stripeConfigured: cs.env.get("STRIPE_KEY") !== null })`.

### cs.cadence

**Heartbeats.** In a Cadence activity, a heartbeat records progress and keeps an activity with a heartbeat timeout alive:

```js
cs.cadence.heartbeat({ done: 40, total: 100 });
```

- When the workflow has asked to cancel the activity, the call throws `CS_CADENCE_CANCELED`. If you let it through, the activity ends as canceled.
- When the heartbeat cannot be recorded, it throws `CS_CADENCE_HEARTBEAT_FAILED`.
- Under any other trigger, it throws `CS_RUNTIME_CAPABILITY_DENIED`.
- Call it as often as you like. Sous sends Cadence at most `cs_cadence_poller.heartbeat.max_per_second` for each activity, and the other calls return at once.

See [Heartbeats](Event-Sources-Cadence-Activities#heartbeats).

**Workflows.** Under any trigger, a function can start workflows and talk to them:

```js
const run = cs.cadence.startWorkflow({ domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "orders",
  input: { total: 7 }, executionStartToCloseTimeoutSeconds: 3600 });   // {workflowId, runId}
cs.cadence.signalWorkflow({ domain: "orders", workflowId: "order-7", signalName: "paid", input: { amount: 7 } });
const state = cs.cadence.queryWorkflow({ domain: "orders", workflowId: "order-7", queryType: "state" });
const result = cs.cadence.workflowResult({ domain: "orders", workflowId: "order-7", runId: run.runId, timeoutMs: 2000 });
```

The calls are `startWorkflow`, `signalWorkflow`, `signalWithStartWorkflow`, `queryWorkflow`, `cancelWorkflow`, `terminateWorkflow`, `describeWorkflow` and `workflowResult`. Each takes one object. The domain must be in the manifest's `cadence.domains` and belong to the tenant, or the call throws `CS_RUNTIME_CAPABILITY_DENIED`. A failure of Cadence has its own code: `CS_ALREADY_EXISTS` when an open run holds the workflow ID, `CS_RUNTIME_TIMEOUT` when a result is not there in time. [Workflow Clients](Programming-Model-Workflow-Clients) describes them all.

`cs.cadence.scheduleActivity` always throws here. Only a [workflow](Programming-Model-Workflows) can schedule activities.

### cs.invoke

Calls another function of the tenant and waits for its response:

```js
const res = cs.invoke("billing/charge@prod", { amount: 7 }, { timeoutMs: 2000 });
res.statusCode;    // 200, or whatever status the function answered
res.json();        // its body decoded from JSON, null when it answered nothing
res.text();        // its body as text
res.activationId;  // the activation that ran it
```

The first argument is `function` or `namespace/function`, and optionally `@alias` or `@version`: `notify`, `notify@3`, `billing/charge@prod`. Without a namespace, Sous uses the caller's. Without an alias or version, it runs the latest version.

List the functions you call in the manifest. Any other call throws `CS_RUNTIME_CAPABILITY_DENIED`:

```json
{
  "capabilities": {
    "kv": { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http": { "allowHosts": [], "timeoutMs": 1000 },
    "invoke": { "functions": ["notify", "billing/charge"] }
  }
}
```

- The called function runs as its own activation, a child of yours, with its own manifest, limits and secrets. Its role allowlists do not apply: your manifest decides.
- It must end by the earliest of your deadline, its own timeout and `timeoutMs`. It stops when your function stops.
- Any response is a result, also one with status 500. You can return it as your own: `return cs.invoke("render@prod", event)`.
- When it fails, the call throws `CS_INVOKE_FAILED`. When it runs out of time, `CS_RUNTIME_TIMEOUT`. If it failed with [a code of its own](#failing-with-a-code) and you do not catch the error, your function fails with that code too.
- A chain of calls can go 8 deep (`cs_invoker_pool.limits.invoke_depth`). The next call throws `CS_INVOKE_DEPTH_EXCEEDED`.
- The call does not wait for a free place. Without room it throws `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT` at once.
- A function that calls itself needs a `maxConcurrency` above 1, because the caller keeps its place while it waits.

The full rules are in [Calling another function](Reference-Host-Contract#calling-another-function).

### Failing with a code

Throw a `CsError` to fail with a code of your own. It is a global, and also `cs.CsError`:

```js
const order = cs.kv.get("orders:" + event.id);
if (order === null) {
  throw new CsError("ORDER_MISSING", "no such order: " + event.id, { retryable: false });
}
```

- **Code:** a letter, then up to 63 letters, digits, `_`, `.` or `-`. Codes that start with `CS_` belong to Sous.
- **`retryable`:** `false` means queued work is never retried. `true` means it is retried while the retry policy has attempts left. Without it, the policy decides.
- **`cause`:** the error that led to this one, as in `Error`.

The constructor throws `CS_VALIDATION_FAILED` for a code or a `retryable` that it cannot accept. You can extend the class:

```js
class OrderMissing extends CsError {
  constructor(id) { super("ORDER_MISSING", "no such order: " + id, { retryable: false }); }
}
```

A `cs.*` call that fails also throws a `CsError`, with a `CS_*` code, a `retryable` and the message `CODE: what happened`. Tell failures apart by `code`, not by the text:

```js
try {
  cs.kv.incr("ctr:" + id);
} catch (e) {
  if (e.code === "CS_STORAGE_CAS_FAILED") return { statusCode: 409 };  // the key kept changing
  throw e;
}
```

### Base64 and UTF-8

Request bodies, activity inputs and `cs.http.fetch` responses arrive in base64. `cs-js` has the standard helpers for them, which behave as in browsers, Node, Deno and Bun:

| Global | What it does |
|---|---|
| `atob(base64)`, `btoa(bytes)` | Convert base64 to a string of bytes (characters U+0000 to U+00FF) and back. Throw an `InvalidCharacterError` for other input |
| `new TextEncoder().encode(text)` | Returns the UTF-8 bytes of the text as a `Uint8Array`. A lone surrogate becomes U+FFFD |
| `new TextDecoder(label, { fatal, ignoreBOM }).decode(bytes, { stream })` | Returns the text of UTF-8 bytes. Another label throws a `RangeError`. Invalid bytes become U+FFFD, or throw a `TypeError` with `fatal`. A byte order mark is removed unless `ignoreBOM`. With `stream: true`, a sequence cut at the end waits for the next call |
| `Uint8Array.fromBase64(base64, { alphabet, lastChunkHandling })` | Returns the bytes. `alphabet` is `base64` or `base64url`. `lastChunkHandling` is `loose` (padding optional, the default), `strict` (padding required, spare bits zero) or `stop-before-partial` (an unpadded last chunk is left out). Whitespace is skipped. Other input throws a `SyntaxError` |
| `bytes.toBase64({ alphabet, omitPadding })` | Returns a `Uint8Array` as base64 |

```js
// The body of an HTTP request, as JSON.
const order = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body)));
// Bytes as the response.
return { statusCode: 200, headers: { "content-type": "image/png" }, body: png.toBase64(), isBase64Encoded: true };
```

## Declare capabilities

A **capability** is something the manifest lets the function reach. A function has only what its manifest declares, and a published version keeps its capabilities unchanged.

```json
{
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"],            "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["jobs.*"] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 1500 }
  }
}
```

`kv`, `codeq` and `http` are required, with empty lists for what you do not use. `http.timeoutMs` is required too. `invoke` and `cadence` are optional: without them, the function can call no function and no workflow. The publish rejects a manifest that breaks these rules. [Schemas](Reference-Schemas) has every field.

Each of these throws at the call:

| Call | Code | When |
|---|---|---|
| `cs.kv.*` | `CS_RUNTIME_CAPABILITY_DENIED` | The operation is not in `kv.ops`, or no entry of `kv.prefixes` starts the key |
| `cs.codeq.publish` | `CS_RUNTIME_CAPABILITY_DENIED` | No entry of `codeq.publishTopics` matches, or the topic starts with `cs.` |
| `cs.http.fetch` | `CS_RUNTIME_CAPABILITY_DENIED` | The host is not in `http.allowHosts`, or its address is private |
| `cs.http.fetch` | `CS_EGRESS_DENIED` | The tenant's egress policy denies the host |
| `cs.cadence.*` | `CS_RUNTIME_CAPABILITY_DENIED` | `heartbeat` outside a Cadence activity, `scheduleActivity`, or a domain that is not in `cadence.domains` or not the tenant's |
| `cs.invoke` | `CS_RUNTIME_CAPABILITY_DENIED` | The function is not in `invoke.functions` |

You can catch a denial, but fixing the manifest is better: a caught denial hides a mistake in the publish. Capabilities are one of two layers. The other is who may call the function: see [roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

## Limits

You set three limits in the manifest, under `limits`. A publish can override them with `--timeout-ms`, `--memory-mb` and `--max-concurrency`.

| Limit | Range | What happens at the limit |
|---|---|---|
| `timeoutMs` | 1 to 900000 | The run stops, with status `timeout` |
| `memoryMb` | 16 to 4096 | The function's process ends, with error type `MemoryLimitExceeded` |
| `maxConcurrency` | 1 to 100 | Further calls wait or go back to the queue |

Sous sets the others:

| Limit | Value | What happens at the limit |
|---|---|---|
| Nested calls | 10,000 | The run fails with error type `StackOverflow` |
| Processor time | Twice the time left until the deadline, in whole seconds rounded up, plus 2 seconds | The process ends, with error type `CPULimitExceeded`. The timeout normally comes first |
| Response | 256 KiB as JSON (`max_result_bytes`) | The end of the body is cut. Status and headers are kept |
| Error message | 64 KiB (`max_error_bytes`) | The message is cut |
| Log | 1 MiB (`max_log_bytes`) | Later lines are dropped |

The last three are settings of the operator, under `cs_invoker_pool.limits`. A run whose response, error or log was cut is marked as truncated. A cut base64 body still decodes.

**Timeout.** The deadline stops a loop, and it stops a `cs.*` call that is waiting. A `try`/`catch` does not stop it. A `cs.http.fetch` that runs out of its own shorter `timeoutMs` is an error you can catch, not a timeout of the function.

**Memory.** Sous counts what the function holds, not garbage. It checks every 2 ms, so a shorter spike can pass. The function cannot catch this failure, but the lines it logged before are kept.

**Concurrency.** The limit applies to one version in one invoker process. With several invokers, multiply it by their number. When all places are taken:

- A synchronous call waits until its deadline, then gets `429 CS_CONCURRENCY_LIMIT` with `Retry-After: 1`. The function did not run.
- Queued work goes back to its queue for a while. This uses no retry attempt.

A function that calls itself through the gateway needs a `maxConcurrency` above the depth of its recursion. Otherwise the inner call waits for the outer one until it times out.

**Cancellation.** When the caller of a synchronous call disconnects, the function stops, with status `error` and type `Canceled`. The exception is a gateway request with an `Idempotency-Key`: it runs to its end, so the client can ask again with the same key and get that result.

Each function runs in its own process by default. With `cs_invoker_pool.isolation.mode: none`, functions run inside the invoker, and the memory and processor limits do not apply. [Capacity and Limits](Operators-Capacity-and-Limits) covers the limits of the invoker and of a tenant.

## What the JavaScript runtime has

Available: the language's own built-ins (`Object`, `Array`, `Map`, `Set`, `Date`, `Math`, `JSON`, `Promise`, `RegExp`, `Proxy`, `BigInt`, typed arrays and the rest), `async`/`await`, classes with private fields, generators, `?.` and `??`.

Not available:

| Missing | Use instead |
|---|---|
| `console` | `cs.log` |
| `fetch`, `XMLHttpRequest`, `WebSocket`, `net`, `tls` | `cs.http.fetch` |
| `process`, `process.env` | `cs.env.get(name)` |
| `require`, `import()`, Node modules, native modules | [Imports](#import-modules) in the manifest |
| `fs` and any file access | `cs.kv` |
| `setTimeout`, `setInterval`, `setImmediate`, `queueMicrotask` | There is no event loop. Split the work with a schedule or a Cadence workflow |
| `Buffer` | `Uint8Array` and the [helpers](#base64-and-utf-8) |
| `URL`, `URLSearchParams`, `Blob`, `File`, `FormData`, `Request`, `Response`, `Headers` | Build strings yourself, with `encodeURIComponent` |
| `crypto`, `crypto.subtle` | Compute signatures in a service you call, or use an API that accepts a bearer token |
| `structuredClone`, `Intl` | — |
| `for await`, async generators, top-level `await` | `await` inside the handler |

- `Math.random` is not safe for cryptography.
- `Date` reads the server's clock.
- When the promise that the handler returns can no longer settle, the run fails with `pending promise is not supported`.
- Sous encodes the values you return, store or publish. It does not use `JSON.stringify`: an `undefined` field becomes `null`, a `Map` an array of pairs, a `Set` an array, and a `Date` a string in the server's time zone. Convert such values yourself.

## Import modules

There is no build step and no download when a function runs. You declare each import in the manifest, and the control plane copies the modules into the bundle when you publish.

1. Declare the module, from a file of your function (`path`) or from a mirror (`url`):

   ```json
   {
     "imports": {
       "util": { "path": "lib/util.js" },
       "zod": { "url": "https://mirror.example.com/zod.js", "integrity": "sha256-<base64>" }
     }
   }
   ```

2. Import it in `function.js`, in any of these forms:

   ```js
   import x from "spec";
   import * as ns from "spec";
   import { a, b as c } from "spec";
   import x, { a } from "spec";
   import "spec";
   ```

3. Publish.

Rules for the manifest:

- Each import has either `url` or `path`, not both. A manifest can have 128 imports, and a name 256 characters.
- `url` works only for hosts that the operator lists in `cs_control.publish.imports.allowed_mirrors`. The list is empty by default.
- `integrity` uses `sha256-` or `sha384-`. Without it, the control plane computes the digest at publish. The runtime checks the module against the digest before it runs it.
- Each module can have up to 4 MiB (`max_bytes_per_import`), and the whole bundle 16 MiB.

A module can use these exports:

```js
export default <expr>;
export const NAME = <expr>;
export let NAME = <expr>;
export var NAME = <expr>;
export function NAME(...) { ... }
export async function NAME(...) { ... }
export class NAME { ... }
export { a, b as c };
```

Limits of modules:

- **All modules share one scope with `function.js`.** Two files that declare the same top-level name fail with `Identifier '...' has already been declared`. This includes importing `NAME` from a module that has `export const NAME`: write `import { NAME as other }` or `import * as ns`. Wrapping a module's private code in a function avoids the clash.
- **An exported function or class is not visible by its name inside its own module.** When other code of the module uses it, declare it without `export` and add `export { name as publicName }` at the end.
- **Re-exports do not work:** `export { x } from "spec"` and `export * from "spec"` are syntax errors.
- **Circular imports work** only if a module does not read the other's exports while it loads.
- **`cs fn test` does not resolve imports.** Only a publish prepares them, so a function with imports fails locally with `CS_IMPORT_NOT_FOUND`. Test it by publishing it to a development alias.

An import that the manifest does not declare fails the run with `CS_IMPORT_NOT_FOUND`. See [Packages](Managing-Functions-Packages) for the publish and the mirrors.

## Cold-start

Each run evaluates `function.js` in a fresh JavaScript runtime. Nothing you leave in a global or in a module-level variable is there in the next run, even when the process is reused. Keep state in `cs.kv`.

What Sous does reuse makes later runs of a version faster:

| Reused | How long |
|---|---|
| The bundle read from CefasDB | In the invoker's cache, up to `cs_invoker_pool.cache.bundles_max` bundles and `bytes_max` bytes |
| The compiled code | In each process, up to `cs_invoker_pool.cache.code_bytes_max` (128 MiB by default) |
| The unpacked files, the manifest and the digests of a bundle | In each process, up to 64 bundles and 64 MiB |
| The function's process | Up to one minute without calls. Otherwise the invoker uses a spare process, or starts one, which takes a few milliseconds |

The first run of a version is the slow one, because it compiles the source: about 26 ms for a function of 220 KB, against less than 1 ms later. To keep it short, keep your code and its imports small. Code at the top level runs on every call, so do expensive work only when the handler needs it.

`cs_invoker_cold_starts_total` counts the runs that had to read their bundle from storage. `cs_cache_hits_total{cache="code"}` and `cs_cache_misses_total{cache="code"}` count the lookups of compiled code, and `cs_invoker_cache_items` and `cs_invoker_cache_bytes` show the size of the bundle cache. See [Observability](Operators-Observability).

## Determinism for workflow handlers

This section applies only to a workflow: a function whose manifest has `cadence.kind: "workflow"`. Cadence replays a workflow from its history, so the code must do the same thing every time. The publish checks for calls that would break this, and fails with `CS_WORKFLOW_NON_DETERMINISTIC`:

| Not allowed | Why | Use instead |
|---|---|---|
| `Date.now` | Reads the clock | `cs.workflow.now()` |
| `new Date()` without arguments | Reads the clock | `new Date(cs.workflow.now())` |
| `performance.now` | Reads the clock | `cs.workflow.now()` |
| `Math.random` | Random | `cs.workflow.random()` |
| `crypto.getRandomValues` | Random | `cs.workflow.random()` or `cs.workflow.sideEffect` |
| `setTimeout` | Real-time timer | `await cs.workflow.sleep(ms)` |
| `setInterval` | Real-time timer | A loop around `cs.workflow.sleep` |
| `setImmediate` | Yields to an event loop | `await` a `cs.workflow` promise |
| `fetch(` | Network access | An activity that makes the request. Workflows have no `cs.http` |

The check searches the text of `function.js` and of the `.js` files under `deps/` in the upload. It does not understand the code:

- It also finds a name in a comment.
- It does not scan modules that the publish copies in from `imports`.
- It misses names built at run time, and `crypto.randomUUID` and `queueMicrotask`.

To accept one line, end it with `// cs-determinism-allow`, in that exact case. See [Determinism Linter](Development-Tools-Determinism-Linter) and [the workflow API](Programming-Model-Workflows#the-workflow-api).

## Test on your machine

`cs fn test <dir>` runs the function on the same runtime code as the server, with the same capability checks and the manifest's timeout. A denied call fails the same way as in production.

| Flag | Use it to |
|---|---|
| `--data`, `--event` | Give the event, inline or from a file |
| `--trigger` | Set `ctx.trigger.type`: `api` (the default), `http`, `schedule`, `subscription`, `cadence` or `invoke` |
| `--env NAME=VALUE` | Give `cs.env` a value |
| `--stack`, `--tenant` | Reach the real services of a stack, as a tenant |

Without `--stack`, the run is offline: a call to `cs.kv`, `cs.codeq`, `cs.http` or a Cadence workflow passes the capability check and then fails with `is not available`. The function runs as tenant `local`, called by `cli` with the role `role:app`.

With `--stack <file>`, those calls reach the services that the server configuration names, and the tenant's egress policy applies. What you store and publish is real. See [the CLI](Developers-CLI#on-the-services-of-a-stack---stack).

These differ from a published function in both cases:

- `cs.invoke` and `imports` do not work.
- There is no memory limit and no processor limit.
- Nobody checks who may call the function.
- Secrets come from `--env`, not from the secret provider.

After you publish, run a smoke test on a staging alias before you move the production alias.

To reproduce a production failure, read the activation with `cs activation get <activation_id>` and its log with `cs logs <activation_id>`. Then write the event to a file and run it with `cs fn test`.

## Types for an editor

`cs fn init` writes `cs.d.ts` next to `function.js`. It declares the handler, `ctx`, the event of each trigger, `CsError` and `cs`. The first lines of the template make your editor use it:

```js
// @ts-check
/// <reference path="./cs.d.ts" />
```

To share the types across a project, install the npm package [`@osvaldoandrade/sous-function`](https://github.com/osvaldoandrade/sous/tree/main/sdk/function/typescript), which contains only these types:

```bash
npm install --save-dev @osvaldoandrade/sous-function
```

Name it in `tsconfig.json`, or in `jsconfig.json` for JavaScript:

```json
{ "compilerOptions": { "target": "ES2022", "lib": ["ES2022"], "types": ["@osvaldoandrade/sous-function"], "strict": true } }
```

Keep `types` to this package alone, because `@types/node` declares globals that a function does not have. For a single file, start it with `/// <reference types="@osvaldoandrade/sous-function" />` instead. You need TypeScript 5.7 or newer.

```ts
const handler: CsHandler<CsHttpEvent> = (event, ctx) => {
  const body = new TextDecoder().decode(Uint8Array.fromBase64(event.body));
  if (ctx.trigger.type === "http" && ctx.trigger.source.parent_activation_id) {
    cs.log.info("called by", ctx.trigger.source.parent_activation_id);
  }
  return { statusCode: 200, body };
};
export default handler;
```

Sous runs JavaScript only. Compile TypeScript to `function.js` before `cs fn test` and `cs publish`.

## Example: an HTTP handler

This function charges a customer through an outside API, counts the charges and publishes a message.

`function.js`:

```js
export default async function handle(event, ctx) {
  cs.log.info({ activation: ctx.activation_id, path: event.rawPath });

  // The gateway sends the body in base64.
  const body = event.body ? JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body))) : {};
  if (!body.accountId) {
    return { statusCode: 400, body: JSON.stringify({ error: "missing accountId" }) };
  }

  const counterKey = `ctr:charges:${body.accountId}`;
  const before = (await cs.kv.get(counterKey)) || 0;

  const resp = await cs.http.fetch("https://api.example.com/v1/charge", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: `Bearer ${cs.env.get("STRIPE_KEY")}`,
    },
    body: JSON.stringify({ amount: body.amount, currency: "usd" }),
    timeoutMs: 1500,
  });

  if (!resp.ok) {
    cs.log.error("the charge failed", { status: resp.status, accountId: body.accountId });
    return { statusCode: 502, body: JSON.stringify({ error: "downstream failed" }) };
  }

  await cs.kv.set(counterKey, Number(before) + 1, { ttlSeconds: 86400 });
  await cs.codeq.publish("jobs.charges.completed", { accountId: body.accountId });

  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ok: true, count: Number(before) + 1 }),
  };
}
```

`manifest.json`:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": {
    "timeoutMs": 3000,
    "memoryMb": 64,
    "maxConcurrency": 4
  },
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["jobs.charges.*"] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 1500 }
  }
}
```

- The manifest declares exactly what the code uses.
- The secret is named at publish: `--secret 'STRIPE_KEY=payments/stripe#json-field:api_key'`.
- The counter is approximate, because `get` then `set` can lose an increment. For an exact count, use `cs.kv.incr` and add `incr` to `ops`.

To test it, save a request as `event.json`. The body is `{"accountId":"acc_1","amount":1000}` in base64:

```json
{"rawPath":"/charge","isBase64Encoded":true,"body":"eyJhY2NvdW50SWQiOiJhY2NfMSIsImFtb3VudCI6MTAwMH0="}
```

```bash
cs fn test charge --trigger http --event charge/event.json
```

Offline, the run stops at the first `cs.kv.get`, with `CS_STORAGE_READ_FAILED` and exit code `3`. Add `--stack` and `--tenant` to go further.

## Example: a scheduled job

This function takes items from the key-value store and publishes each one to codeQ. A cursor records where the next run continues.

`function.js`:

```js
export default async function handle(event, ctx) {
  const batchSize = (event && event.batchSize) || 25;
  cs.log.info({ tick: ctx.activation_id, batchSize });

  const cursorKey = "ctr:sweep:cursor";
  let cursor = (await cs.kv.get(cursorKey)) || "0";
  let pushed = 0;

  for (let i = 0; i < batchSize; i++) {
    const itemKey = `ctr:item:${Number(cursor) + i}`;
    const item = await cs.kv.get(itemKey);
    if (item === null) break;

    await cs.codeq.publish("jobs.sweep.item", { id: itemKey, payload: item });
    pushed++;
  }

  await cs.kv.set(cursorKey, String(Number(cursor) + pushed));
  cs.log.info({ pushed, nextCursor: Number(cursor) + pushed });

  return { statusCode: 200, body: JSON.stringify({ pushed }) };
}
```

`manifest.json`:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": {
    "timeoutMs": 30000,
    "memoryMb": 128,
    "maxConcurrency": 1
  },
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["jobs.sweep.*"] },
    "http":  { "allowHosts": [], "timeoutMs": 1000 }
  }
}
```

Publish it with `--invoke-schedule-roles role:worker`, then run it every minute:

```bash
cs schedule create sweep --every 60s --function sweep@prod --overlap skip --data '{"batchSize":50}'
```

The `--data` value is the `event` of every tick. `--overlap skip`, the default, skips a tick while the last run is still going, so a slow run does not pile up. See [Schedule](Event-Sources-Schedule).

## Example: a Cadence activity

This function charges an account as a Cadence activity. A worker binding connects the activity type `chargeAccount` to the function: see [Cadence Activities](Event-Sources-Cadence-Activities#worker-bindings).

`function.js`:

```js
export default async function handle(event, ctx) {
  if (ctx.trigger.type !== "cadence") {
    return { statusCode: 400, body: JSON.stringify({ error: "wrong trigger" }) };
  }

  // The poller does not decode the Activity input: event.input.raw_base64
  // holds the bytes Cadence delivered, here a JSON object.
  const { accountId, amount } = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)));
  cs.log.info({ activity: event.cadence.activityType, accountId });

  const lockKey = `ctr:lock:${accountId}`;
  // Of activations at once, one takes the lock.
  if (!cs.kv.setIf(lockKey, ctx.activation_id, { ifAbsent: true, ttlSeconds: 30 })) {
    cs.log.warn({ accountId, locked: true });
    return { statusCode: 409, body: JSON.stringify({ error: "locked" }) };
  }

  // Tell Cadence the activity is alive; throws once the workflow cancels it.
  cs.cadence.heartbeat({ accountId, step: "locked" });

  const resp = await cs.http.fetch("https://api.example.com/v1/charge", {
    method: "POST",
    headers: { authorization: `Bearer ${cs.env.get("STRIPE_KEY")}` },
    body: JSON.stringify({ accountId, amount }),
    timeoutMs: 5000,
  });

  await cs.kv.del(lockKey);

  return {
    statusCode: resp.status,
    body: JSON.stringify({ accountId, status: resp.status }),
  };
}
```

The capabilities in `manifest.json`:

```json
{
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"],            "ops": ["setIf", "del"] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 5000 }
  }
}
```

- **The `409` and a `5xx` complete the activity.** The workflow must read `statusCode` in the result. To have Cadence retry the activity by its own policy, throw instead.
- **The lock expires after 30 seconds.** A charge that takes longer, or a run that failed before `del`, lets another run in. The outside API must still reject a duplicate charge.
- **A canceled activity throws at the heartbeat**, and leaves the lock to expire.

## Error propagation

When a run fails, the activation has a status, an error type and a message:

| Cause | Status | Error type | Gateway response |
|---|---|---|---|
| The handler threw, or a `cs.*` call failed and was not caught | `error` | `Exception` | `500 CS_RUNTIME_EXCEPTION` |
| The return value is not a valid [response](#the-response), or JSON cannot hold it | `error` | `ValidationError` | `500 CS_RUNTIME_EXCEPTION` |
| The tenant's egress policy denied a request | `error` | `EgressDenied` | `500 CS_RUNTIME_EXCEPTION` |
| An import is not in the bundle | `error` | `ImportError` | `500 CS_RUNTIME_EXCEPTION` |
| A heartbeat reported that the activity was canceled | `error` | `ActivityCanceled` | none |
| The deadline passed | `timeout` | `Timeout` | `504 CS_RUNTIME_TIMEOUT` |
| The caller stopped waiting | `error` | `Canceled` | none |
| Too much memory | `error` | `MemoryLimitExceeded` | `500 CS_RUNTIME_MEMORY_LIMIT` |
| Too much processor time | `error` | `CPULimitExceeded` | `500 CS_RUNTIME_EXCEPTION` |
| Too many nested calls | `error` | `StackOverflow` | `500 CS_RUNTIME_EXCEPTION` |
| The function's process ended for another reason | `error` | `RuntimeCrashed` | `500 CS_RUNTIME_EXCEPTION` |
| The runtime itself failed | `error` | `RuntimePanic` | `500 CS_RUNTIME_EXCEPTION` |

- **Your own code.** A `CsError` you throw is an `Exception` whose error also has your `code` and `retryable`.
- **The text decides nothing.** `throw new Error("timeout")` is an `Exception`, not a `Timeout`.
- **The stack is in the message.** The error's `stack` field stays empty.
- **The log is kept.** Lines written before the failure are stored, also after a timeout or a memory failure.
- **A failure ends only its own run.** The invoker and the other functions go on.

Only queued work is retried. A retry policy can name a failure by your code, by its error type or by `CS_RUNTIME_TIMEOUT` and `CS_RUNTIME_EXCEPTION`. See [What counts as a failure](Managing-Functions-Retries#what-counts-as-a-failure) and [Error Codes](Reference-Error-Codes#runtime-http-200-500-or-504-depending-on-path).

## Troubleshooting

Start with `cs activation get <activation_id>` for the error, and `cs logs <activation_id>` for the log.

| Message | Cause | Fix |
|---|---|---|
| `kv prefix not allowed` | No entry of `kv.prefixes` starts the key. `ctr:` covers `ctr:account:1`, not `counter:account:1` | Fix the prefix or the key |
| `kv op not allowed` | The operation is not in `kv.ops` | Add it: `get`, `set`, `del`, `incr` or `setIf` |
| `codeq topic not allowed` | No entry of `codeq.publishTopics` matches the topic | Add the topic, or a pattern that ends in `*` |
| `http host not allowed` | The host is not in `http.allowHosts` | Add the exact host. There are no wildcards |
| `CS_EGRESS_DENIED: egress denied: ...` | The tenant's egress policy denies the host | Ask the operator to change the [policy](Operators-Security#egress-allowlists). The manifest cannot override it |
| `private ip denied` | The host resolves to a private, loopback or link-local address | Do not call internal services directly. Call a function with `cs.invoke`, or through the gateway |
| `import "x" not declared in manifest.imports` | The import is missing from the manifest, or you ran `cs fn test`, which does not resolve imports | Add it to `imports` and publish again |
| `Identifier 'x' has already been declared` | Two modules, or a module and `function.js`, declare the same top-level name | Rename one. See [Import modules](#import-modules) |
| `invalid error code` | A `CsError` code starts with `CS_` or has characters that are not allowed | Choose your own code, such as `ORDER_MISSING` |
| `pending promise is not supported` | The handler returned a promise that nothing resolves | Remove what waits for a timer or a callback |
| `runtime timeout` | The deadline passed: a long loop, a slow service, or too little time | Raise `timeoutMs` (up to 900000), split the work, or shorten the `timeoutMs` of the request so that you can handle its failure |
| `default handler not found` | There is no `export default`, or it is not a function | Export a function as default |
| `ReferenceError: module is not defined` | The file uses `module.exports` | Use `export default` |
| `SyntaxError: ...` | TypeScript syntax, a second `export` in `function.js`, or the words `export default` in a comment above an arrow function or name that you export | Compile TypeScript first, keep one export, reword the comment |
| `ReferenceError: <name> is not defined` | The code uses a Node or browser global | See [What the JavaScript runtime has](#what-the-javascript-runtime-has) |
| `the invocation was canceled: its caller stopped waiting` | The client disconnected | Nothing is wrong with the function. A client that must get the result sends an `Idempotency-Key` and asks again with it |
| `the function used more memory than its limit of N MB` | The function holds too much: a large array, a whole response | Hold less, or raise `memoryMb` (up to 4096) |
| `the function nested more than 10000 calls` | Recursion that does not end, or is too deep | Fix it, or use a loop |
| `the process that ran the function ended unexpectedly` | The process ended for a reason that is not a limit | Give the operator the activation ID. The server's log has the output of the process |
| `[redacted]` in a log or an error | The text had the value of a secret | Log something else |
| `ManifestError` | The stored manifest cannot be read | Publish the version again. If it happens again, the operator should check CefasDB |

[Error Codes](Reference-Error-Codes) lists every `CS_*` code.

## Observability

**Activations.** Each run leaves a record with its trigger, version, times, status, and result or error. For a synchronous call it is written before the caller gets the response, unless the version uses [`durability: async`](Programming-Model-Functions#durability-of-activations). An asynchronous API call is `queued` when accepted. Queued work is `running` when it starts. A [sampling policy](Operators-Observability#activation-sampling) can keep fewer records.

**Metrics.** The invoker counts and times every run, so you do not need to log for that:

| Metric | Labels |
|---|---|
| `cs_invocations_total` | `tenant`, `trigger`, `runtime`, `status`; also `namespace` and `function` with `server.metrics.function_labels: true` |
| `cs_invocation_duration_seconds` | `tenant`, `trigger` |
| `cs_invoker_cold_starts_total` | `runtime` |

**Call trees.** `cs activation tree <activation_id>` shows the runs that a run started, with `cs.invoke` or through the gateway. See [Tracing](Operators-Observability#tracing).

## Good practice

- **Declare capabilities first.** Write the manifest with the least the function needs, and let `cs fn test` show what is missing.
- **Validate the event.** Return a `4xx` for bad input. An unchecked event ends as an exception, which is harder to diagnose.
- **Watch the deadline.** Compute the time left from `ctx.deadline_ms`, and stop a long job early instead of timing out.
- **Make effects safe to repeat.** Queued work can run more than once. Before a charge or an email, claim a key with `cs.kv.setIf("idem:" + id, "1", { ifAbsent: true, ttlSeconds: 86400 })`, and skip the work when it returns `false`. A run that fails after the claim is then skipped on retry, so delete the key when the effect did not happen. Where a duplicate does harm, also give the outside API an idempotency key.
- **Compute, then commit.** Gather the inputs first, and do one `cs.kv.set` or `cs.codeq.publish` at the end. With several effects, a timeout can leave some of them done.
- **Log at the start, the end and the errors.** A log line in a hot loop can use up the whole log limit.
- **Keep dependencies few.** Two checks by hand can replace a validation library of 500 KB.
- **Pass plain values.** Strings, numbers, booleans, arrays and objects survive `cs.kv`, `cs.codeq` and the response unchanged.

## Next steps

- [HTTP](Event-Sources-HTTP), [Schedule](Event-Sources-Schedule), [codeQ Topics](Event-Sources-codeQ-Topics) and [Cadence Activities](Event-Sources-Cadence-Activities): connect the function to a trigger.
- [Local Dev to Publish](Tutorial-Local-Dev-to-Publish): follow a function from your machine to production.
- [Retries](Managing-Functions-Retries): decide what happens when queued work fails.
- [Vault Secrets](Enabled-Services-Vault-Secrets): store the secrets that `cs.env` reads.
- [Host Contract](Reference-Host-Contract): look up a call, an error code or an event field.
