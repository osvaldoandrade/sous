# Creating Functions: JavaScript

The cs-js runtime is the reference JavaScript execution surface for Sous. It is a [goja](https://github.com/dop251/goja) interpreter embedded in `cs-server` — there is no separate Node binary and no JIT. When an invocation of a `cs-js` function reaches the invoker (the `invoker` role of `cs-server`) — directly from the HTTP gateway, the control plane or the Cadence poller when a caller waits for the answer, or from codeQ when nobody does — the invoker takes the canonical tar from its bundle cache or reads it from CefasDB and, by default, hands it to a function process: a process of its own for that version of the function, which is `cs-server` started again by the invoker. There `Runner.Execute` (`internal/runtime/runner.go`) evaluates the publisher's `function.js` in a fresh goja runtime. With `cs_invoker_pool.isolation.mode: none` the same happens inside the invoker. Every host capability — KV, codeQ, HTTP, secrets, Cadence — is bound into that goja runtime as a Go-backed function on a single global object named `cs`.

The choice of goja over a Node subprocess is deliberate. A traditional Node-subprocess model carries a per-invocation tax: process spawn, JavaScript engine warm-up, module resolution against `node_modules`, IPC framing for every host call. For Sous-sized workloads — short-lived, capability-gated handlers — that tax is a poor trade. goja is a pure-Go ECMAScript implementation that runs inside a Go process: the function's process, which the invoker keeps ready or keeps from an earlier invocation, or the invoker itself. The start of an activation is dominated by source parsing rather than process creation, host calls are Go function dispatch (in a function process, `cs.kv` and `cs.codeq` calls cross a pipe to the invoker), and there is no language-level concurrency that could escape the interpreter. The result is a start-up cost that follows the size of the source, and deterministic timing for workflow handlers (no JIT warm-up to perturb replay).

Isolation is enforced at the interpreter boundary and, by default, also by the process: a function process runs one version of one function of one tenant, is held to the function's memory, and when it ends only its invocation fails. goja has no syscall surface: there is no `fs`, no `child_process`, no native module loader, and no networking primitive that the runtime did not explicitly install. Every privileged operation — reading KV, publishing to codeQ, opening an outbound HTTP request, reading a secret — flows through a Go host hook bound to a property on `cs`, and every host hook consults the manifest's `capabilities` block before reaching the underlying provider. A denial surfaces as a thrown `CsError` with the code of the denial, which propagates back to the runner as `InvocationResult.error` with `CS_RUNTIME_CAPABILITY_DENIED` (or `CS_EGRESS_DENIED` for the tenant-level egress matcher). The privilege boundary is therefore declared in source control (the manifest) and enforced at execution time by the same code that runs in the cluster and in the `cs fn test` local runner.

The rest of this page is the contract a JavaScript author writes against: the handler signature, the shape of the `cs` context, the capability model, the runtime limits, the JavaScript surface that is intentionally not present, and the worked examples. Operators looking for the tenant-level egress allowlist and signing controls should read [Operators Security](Operators-Security); authors who want to understand how the bundle is built and frozen should read [Managing Functions Packages](Managing-Functions-Packages).

## Bundle anatomy

A cs-js function lives on disk as a directory the author edits and on the wire as a canonical tar archive the control plane assembles at publish time. The minimum on-disk shape is two UTF-8 files:

```
reconcile/
├── function.js      # the handler, ES module
└── manifest.json    # the contract: limits, capabilities, imports
```

`function.js` is the entrypoint contract; the file name is fixed and cannot be overridden in v0.1. The `manifest.json` file's `entry` field is `"function.js"` for every cs-js bundle, and the schema's `entry` regex (`^[a-zA-Z0-9._/-]+$`) accepts other names but the runtime does not consult `entry` — it reads `files["function.js"]` directly in `Runner.Execute`. Authors should keep `entry: "function.js"` for forward compatibility.

When the bundle declares `imports`, the control plane adds two more pieces at publish time: a `deps/` subtree holding the frozen bytes for each declared dep, and an `import-map.json` at the bundle root mapping each specifier to a `deps/<safe-name>` path plus an SRI digest. The frozen bundle therefore looks like:

```
reconcile/
├── function.js
├── manifest.json
├── deps/
│   ├── zod.js
│   └── lib_internal.js
└── import-map.json
```

The publisher uploads only `function.js` plus `manifest.json` (and any local files the manifest's `imports` block references with `path:`). The control plane fetches `url:` deps from a curated mirror, verifies (or computes) each SRI digest, writes the bytes into the canonical tar, and emits `import-map.json`. The resulting tar is canonicalised (filenames sorted, timestamps zeroed) before it is stored in CefasDB. The on-the-wire shape is intentionally identical to the on-disk shape so a debugging operator can `tar xf` a bundle and read it like a directory.

The 16 MiB bundle cap applies to the *frozen* bundle, including `deps/**` and `import-map.json`. Publishers should size deps with that cap in mind; a Node-style "ship `node_modules/`" approach blows the cap quickly and is not the intended pattern.

## Handler contract

A cs-js function exports exactly one default async function. The minimal HTTP handler is six lines:

```js
export default async function handle(event, ctx) {
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ok: true }),
  };
}
```

The function name is irrelevant — the runtime resolves the handler by looking at the `default` export, not by name. `export default async function () { ... }` and `export default function handle() { ... }` are both accepted. The transform that wires `export default` to the runtime's invocation point lives in `transformESModule` (see `internal/runtime/runner.go`); it recognises named, anonymous, and `const __cs_default = ...` shapes and assigns the result to a hidden `globalThis.__cs_default` slot that the runner reads back after evaluation.

The transform is line-oriented and intentionally conservative. The three regexes it understands cover:

- `export default async function handle(` → `async function handle(` + assignment to `globalThis.__cs_default`.
- `export default async function (` (anonymous) → `const __cs_default = async function (` + assignment.
- `export default <expr>` (everything else) → `const __cs_default = <expr>` + assignment.

Anything else — re-exports of the default binding, default exports of a `class`, default exports of a destructured binding — falls back to the generic `export default <expr>` branch. The fallback usually does the right thing for simple cases (`export default myFn`, `export default { handle }`) and fails loudly with a goja syntax error for exotic shapes. Authors who hit the failure path should rewrite to one of the three canonical forms above.

The handler takes two arguments. `event` is the JSON payload that came in on the `InvocationRequest`; its shape depends entirely on the trigger that produced the request. `ctx` is the platform context — see the next section. Either argument may be ignored: a handler that returns a static health-check payload can take no arguments at all. goja passes JavaScript `undefined` for arguments the handler does not declare.

What the handler returns becomes the response by the rule every runtime keeps (`runtime.ResponseOf`, the `response` of the [host contract](Reference-Host-Contract#response)):

- `undefined` or `null` answers `200` with no body.
- An object whose `statusCode` is a number is an HTTP response: `statusCode` (an integer from 100 to 599), `headers` (an object of strings), `body` (a string) and `isBase64Encoded`. Its other fields are dropped.
- Any other value — a string, a number, an array, an object without a numeric `statusCode` — answers `200` with the value as JSON in the body and `content-type: application/json`. `return { ok: true }` answers `{"ok":true}`; `return { body: "x" }` answers `{"body":"x"}`, not `x`.
- An answer that breaks the rule, such as a `body` that is not a string or a header whose value is a number, fails the invocation with error type `ValidationError`.

The handler is invoked through `goja.AssertFunction` and may return either a plain value or a `Promise`. A synchronous return is wrapped automatically; an `async function` returns a Promise that the runner awaits via the `awaitValue` helper in `runner.go`. A Promise that is still in the `Pending` state when control returns to Go is rejected — goja runs to completion within the calling goroutine, so a pending promise means the handler resolved by exhausting the script's synchronous microtask queue without ever entering a host call that would have driven the loop forward. In practice this means handlers must `await` every Promise they create; "fire-and-forget" patterns silently lose work.

The shape of `event` depends on the trigger:

- **HTTP trigger** (`trigger.type === "http"`): `event` is an object the HTTP gateway built from the inbound request: `{ version: "2.0", routeKey: "$default", rawPath, rawQueryString, headers, requestContext: { http: { method, path } }, body, isBase64Encoded: true }`. The body always arrives base64-encoded, and the `Authorization` header is left out of `headers` (the verified caller is in `ctx.principal`). The gateway side is documented in [HTTP](Event-Sources-HTTP).
- **API invocation** (`trigger.type === "api"`): `event` is the `event` field of the request body sent to the control plane's `:invoke` endpoint, in sync or async mode.
- **Schedule trigger** (`trigger.type === "schedule"`): `event` is the `payload` field configured on the `ScheduleRecord`, unchanged on every tick. The schedule and the tick are named in `ctx.trigger.source` (see [Schedule](Event-Sources-Schedule)).
- **Subscription** (`trigger.type === "subscription"`): `event` is the message taken from the topic, decoded from JSON; a message that is not JSON arrives as a string. See [codeQ Topics](Event-Sources-codeQ-Topics).
- **Cadence activity** (`trigger.type === "cadence"`): `event` is an object the Cadence poller builds (`internal/roles/poller`): `{ type: "cadence.activity", cadence: { domain, tasklist, workflowId, runId, activityId, activityType, workflowType, attempt }, input: { raw_base64, codec, content_type } }`. The activity input is not decoded: `input.raw_base64` holds the bytes Cadence delivered, base64-encoded, and `codec` is the binding's `input_codec` (`json` by default). A handler that needs the input decodes it with the [helpers](#base64-and-utf-8): `JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)))`. Workflow handlers receive `(input, ctx)` instead; see [Cadence Workflows](Event-Sources-Cadence-Workflows).

The runner enforces no schema on `event` beyond "must be JSON-serialisable". Validation is the function author's responsibility; the determinism linter does not look at `event`.

The handler's return value is mapped to a `FunctionResponse` by the runner. A returned object is `JSON.stringify`-ed and the result is unmarshalled into the `FunctionResponse` Go struct in `internal/domain/invocation.go`; recognised fields are `statusCode` (integer, defaults to `200`), `headers` (string map, defaults to `{}`), `body` (string), and `isBase64Encoded` (boolean). Returning a non-object value — a string, a number, `true`, an array — is also legal: the runner JSON-encodes it into the `body` field and stamps `statusCode = 200`. Returning `undefined` or `null` yields a `200` response with an empty body.

The `statusCode` field is what the HTTP gateway forwards as the response status. It does not decide whether the invocation succeeded: a handler that returns a response, whatever its `statusCode`, ends with the activation status `success`. An invocation fails when the handler throws (status `error`) or runs past its deadline (status `timeout`). That distinction matters outside HTTP:

- The Cadence poller completes the Activity when the status is `success` and fails it otherwise (or answers it as canceled when the function ended on a cancellation); it does not look at `statusCode`.
- The retry policy applies to failed invocations of queued work only: an API call in async mode, a tick of a schedule, a message of a subscription. A returned `5xx` is not a failure and is not retried. A handler that wants its work repeated must fail, by throwing, and the failure must be on the policy's `retryable_errors` list, which by default names timeouts and not exceptions. Callers that wait (HTTP, a synchronous API call, a Cadence activity) are never retried by Sous. See [Retries and dead letters](Managing-Functions-Retries).

The `isBase64Encoded` flag tells the HTTP gateway to base64-decode the body before writing it onto the response. A handler that returns a binary payload (PDF, image, protobuf) should set `body` to the base64-encoded bytes and `isBase64Encoded: true`; a handler that returns text should leave `isBase64Encoded` unset (it defaults to `false`) and write plain text into `body`. The flag matches the shape of the HTTP gateway's request envelope so the round trip is symmetric.

The `headers` map's keys are forwarded verbatim — the gateway does not lowercase them, but the underlying Go `http.Header` does its own canonicalisation when writing the response, so authors should not rely on case being preserved. The gateway strips a few headers that are platform-controlled (`Connection`, `Transfer-Encoding`, `Server`) so a handler cannot smuggle them into the response.

## Types for an editor

The runtime gives a function its globals, so a function imports nothing, but an editor needs their declarations. `internal/runtime/types/cs.d.ts` declares everything a cs-js function gets:

- the handler, `CsHandler<E>`;
- the event of each trigger, `CsEvents`, with `CsHttpEvent` and `CsCadenceEvent` for the two the host contract shapes;
- `CsContext`, whose `trigger` is a union that checking `ctx.trigger.type` narrows to the source of that type;
- `CsResponse` and `CsError`;
- the helpers;
- the global `cs`.

`cs fn init` writes the file next to `function.js`, whose `// @ts-check` and `/// <reference path="./cs.d.ts" />` make an editor check the calls.

The npm package [`@osvaldoandrade/sous-function`](https://github.com/osvaldoandrade/sous/tree/main/sdk/function/typescript) ships the same file, with no code that runs. It keeps the declarations of every function of a project in one place. Install it, then name it in the `types` of `tsconfig.json`, or of `jsconfig.json` for JavaScript:

```sh
npm install --save-dev @osvaldoandrade/sous-function
```

```json
{ "compilerOptions": { "target": "ES2022", "lib": ["ES2022"], "types": ["@osvaldoandrade/sous-function"], "strict": true } }
```

A single file may start with `/// <reference types="@osvaldoandrade/sous-function" />` instead. Restrict `types` to the package: `@types/node` declares `TextEncoder` and `TextDecoder` otherwise, and a function does not run on Node. The declarations need TypeScript 5.7 or newer.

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

A function written in TypeScript still runs as JavaScript, so compile it to `function.js` before `cs fn test` and `cs publish`. Tests keep the declarations true:

- `internal/runtime/types` fails when the runtime gives a function a global, a host call or a field of `ctx` that `cs.d.ts` does not declare, or the other way round;
- it fails when the events and sources of `cs.d.ts` differ from the triggers of [the host contract](Reference-Host-Contract#triggers-and-their-events), or when the package's copy differs from `cs.d.ts`;
- `npm test` in `sdk/function/typescript` type-checks examples against the package, with and without the DOM library.

## The ctx object

`ctx` is the platform-provided context object. The runner builds it from the `InvocationRequest` and a per-activation capability surface; the data fields are populated unconditionally, the capability namespaces are populated based on what the manifest declared. The shape is built in `runJS` in `runner.go`:

```js
{
  activation_id: "act_01HXY...",
  deadline_ms: 1730000003000,
  tenant: "t_abc123",
  namespace: "payments",
  function: "reconcile",
  ref: { alias: "prod", version: 17 },
  trigger: { type: "http", source: { path: "/v1/web/t_abc123/payments/reconcile/prod", traceparent: "" } },
  principal: { sub: "user:123", roles: ["role:app"] },
}
```

These fields are stable: the invoker will add new fields over time, but the v0.1 fields will never be removed without a manifest schema bump. Functions can rely on `activation_id` for log correlation, on `deadline_ms` for sub-budgeting their own work, and on `principal.roles` for in-handler authorisation checks beyond the role allowlists configured on the function version.

`activation_id` is the identifier of this run, set by whatever built the `InvocationRequest`. The HTTP gateway and the control plane's `:invoke` endpoint generate a new one per request, except that a gateway request with an `Idempotency-Key` gets an id derived from the key and the request, so a repeated request names the same activation. For a tick of a schedule, a message of a subscription and a Cadence activity the id is derived from the tick, the message or the task token, so the same work delivered again continues the same activation instead of starting a second one. Queued work that is retried is the exception to "one id per piece of work": every attempt is an activation of its own, the later ones with ids derived from the first and listed as its children (see [Retries and dead letters](Managing-Functions-Retries)). The id identifies the stored activation record. Logs emitted through `cs.log.*` are tagged with this id; the `/activations/{id}` endpoint dereferences it. Authors who want their handler logs to correlate with an external trace ID can include the activation id in their downstream calls via a header.

`deadline_ms` is a Unix-millisecond timestamp: the moment the invocation was accepted plus the timeout of the function version. When a caller waits (HTTP, a synchronous API call, a Cadence activity), the gateway, the control plane or the Cadence poller sets it when it takes the call, so time spent waiting in line for the function's `maxConcurrency` counts against it. For queued work (an async API call, a tick, a subscription message) the invoker sets it when the function starts, so the function gets its whole timeout however long the message waited. A handler that wants to budget its own work can compute `remaining = ctx.deadline_ms - Date.now()` and bail out when `remaining` falls below a safety margin. (Note: `Date.now()` is forbidden in workflow handlers, and there is no deterministic clock helper for them yet; see [Determinism for workflow handlers](#determinism-for-workflow-handlers).)

`principal.sub` is the subject the function is invoked as: the caller's subject for an HTTP or API invocation, `sp:cs-scheduler` for a tick of a schedule, `subscription:<binding>` for a message of a subscription, `sp:cs-cadence-poller` for a Cadence trigger, and `function:<namespace>/<function>`, with no roles, for a function that another called with [`cs.invoke`](#csinvoke). `principal.roles` is the list of roles attached to that subject; for HTTP and API invocations it is the scopes and roles of the caller's verified Tikti access token (see [Tikti IAM](Enabled-Services-Tikti-IAM)), for the other triggers it is a fixed set (`role:worker` and `sp:cs-scheduler` for schedules, `role:subscription` for subscriptions, `role:cadence` and `sp:cs-cadence-poller` for Cadence). The function's `VersionAuthz` configuration already gates which roles can invoke through which trigger; the values exposed to user code are informational and let a handler do finer-grained checks (e.g., "only role:admin can pass `force: true`").

`ref` carries the alias the gateway resolved (when invoked through `/v1/web/.../<alias>`) and the concrete version the alias pointed at. Functions that want to log "this is version 17 running under alias prod" can include both. `function` and `namespace` are the canonical identifiers; `tenant` is the resolved tenant id, either a lowercase name such as `acme-dev` or of the form `t_<lowercase-id>` (`tenantPattern` in `internal/domain/names.go`); under `cs fn test` it is `local`, or the tenant of `--tenant` with `--stack`.

`trigger.type` is one of `"http"`, `"api"`, `"schedule"`, `"subscription"`, `"cadence"`, or `"invoke"` for a function that another called with [`cs.invoke`](#csinvoke). The values are stable and authors should pattern-match on them rather than infer from the shape of `event`. A defensive handler that wants to refuse non-HTTP invocations starts with `if (ctx.trigger.type !== "http") return { statusCode: 405 }`.

`trigger.source` is an object that says where the invocation came from. Its keys depend on the trigger:

| `trigger.type` | Keys of `trigger.source` |
| --- | --- |
| `http` | `path` (the request path), `traceparent` (the request's header of that name, empty when absent), and `parent_activation_id` when the request came from another function |
| `api` | `path`, `mode` (`"sync"` or `"async"`) |
| `schedule` | `schedule_name`, `tick_id` |
| `subscription` | `binding`, `topic`, `envelope_id` (the id of the message on codeQ), `delivery` (how often codeQ has handed the message out, starting at 1) |
| `cadence` | `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `workflowType`, `attempt` (`0` for the first), and `local` (`true`) when the function runs as a [local activity](Programming-Model-Workflows#executelocalactivityactivitytype-input-options) of a workflow |
| `invoke` | `parent_activation_id` (the activation of the calling function), `root_activation_id` (the first activation of the chain of calls), `depth` (how many calls of `cs.invoke` lead to this one from there, `1` for a function an HTTP request's function called) |

Queued work (an async API call, a tick of a schedule, a message of a subscription) also carries `attempt`, the number of the attempt starting at 1, and from the second attempt on `retry_of`, the activation id of the first attempt. A handler can use `ctx.trigger.source.attempt` to tell a first run from a retry. The retry policy itself is not passed to the function.

Layered on top of the data fields, the runner binds a single global `cs` object whose properties are capability namespaces, and one function, `cs.invoke`. Each namespace is created unconditionally — the property exists even when the manifest grants no operations — and each method on the namespace performs its own permission check before reaching the underlying provider. The six namespaces and the function below are exhaustively those installed by `bindLog`, `bindKV`, `bindCodeQ`, `bindHTTP`, `bindCadence`, `bindEnv` and `bindInvoke` (`internal/runtime/bind_*.go`). Next to them `cs.CsError` is the class a function [fails with a code of its own](#failing-with-a-code) with, also a global, and the globals of the [helpers](#base64-and-utf-8) handle base64 and UTF-8.

Each `cs.*` method is a thin adapter over the host of the invocation, `runtime.Host` (`internal/runtime/host*.go`), which every runtime shares: it checks the call against the manifest, confines it to the tenant, takes the secrets out of the log and fails with a typed error whose code the [host contract](Reference-Host-Contract#host-calls) lists. The runner builds one host per invocation in `executeJS` (`runner.go`) and binds it in `bindSurface`: a fresh `csObj := rt.NewObject()`, then `bindErrors` and `bindEncoding`, then `bindLog`, `bindKV`, `bindCodeQ`, `bindHTTP`, `bindCadence`, `bindEnv` and `bindInvoke` with the host, and finally `rt.Set("cs", csObj)`. Every binding is per-activation: the closures captured by each `cs.*` method are fresh on each `Execute` call, so a misbehaving handler cannot mutate the capability surface seen by a sibling activation. The cost is a handful of pointer assignments per call, which the cold-start phase absorbs without measurable impact.

### cs.log

Structured logging. Three levels are bound: `info`, `warn`, `error`. Each writes the line `[level] message` to the activation's log through `Host.Log`, the same line every runtime writes: a string is the message as it is, and any other value is the message as JSON. A call takes any number of values and writes them on one line, joined by a space, each by that rule; a call with none writes an empty message.

```js
cs.log.info("starting reconcile");                       // [info] starting reconcile
cs.log.warn({ retries: 3, account: event.accountId });   // [warn] {"account":"a-1","retries":3}
cs.log.info("charged", 1000, { currency: "usd" });       // [info] charged 1000 {"currency":"usd"}
cs.log.error("downstream failed:", err);                 // [error] downstream failed: {"message":...}
```

An `Error`, wherever it is in a value, is written as its `name`, `message` and `stack`, with its own fields, such as the `code` and `retryable` of a `CsError`, and its `cause`: `{"code":"CS_STORAGE_UNAVAILABLE","message":"CS_STORAGE_UNAVAILABLE: ...","name":"CsError","retryable":true,"stack":"CsError: ...\n\tat ..."}`. An object that holds itself is written with `"[Circular]"` where it holds itself. A call reads 10,000 values inside objects and arrays, and 64 levels deep; past that a value is written as goja exports it, where an `Error` is `{}`.

The collector caps total log bytes at the runner's `maxLogBytes` (default 1 MiB; set by `cs_invoker_pool.limits.max_log_bytes`). When the cap is reached the in-flight line is truncated, subsequent lines are dropped, and the activation record is stamped with `result_truncated: true`. The implementation is `logCollector` in `internal/runtime/log.go`. In a function process each line is passed to the invoker as it is written, so the lines written before a process was ended at a limit are kept. Logs are written to CefasDB when the handler has returned and surface through the `GET /activations/{id}/logs` endpoint. Every value of the version's secrets is replaced by `[redacted]` in them, by the runtime before it cuts a line to the limit, so that a cut leaves no part of a secret behind; see [Secrets](Enabled-Services-Vault-Secrets).

There is no `debug` level in v0.1. Authors who want a noisier development trace should write through `cs.log.info` and filter at retrieval time; the `level` label is preserved in each line. The values are read by `logMessage` (`internal/runtime/bind_log.go`), and the serialiser of a value that is not a string is `JSONString` (defined in `internal/runtime/providers.go`), which falls back to the literal string `"null"` for any value that fails `json.Marshal`, such as a function, rather than an error, so a misbehaving log call never poisons the rest of the activation. Authors who want to log structured fields alongside a human-readable message can pass both: `cs.log.info("starting reconcile", { account: id })`.

### cs.kv

A key-value store, kept in CefasDB in production. Each tenant has its own key space, which all of its functions share. Five operations are bound:

```js
cs.kv.get(key);                                           // the stored value | null
cs.kv.set(key, value, { ttlSeconds: 60 });                // value JSON-encoded
cs.kv.del(key);
cs.kv.incr(key, 1, { ttlSeconds: 60 });                   // the sum, atomically
cs.kv.setIf(key, value, { ifAbsent: true, ttlSeconds: 30 }); // true when it wrote
cs.kv.setIf(key, value, { equals: expected });            // true when it wrote
```

Each call runs two guards, in the host of the invocation (`Host.KVGet` and the others, `internal/runtime/host_calls.go`). First the operation guard: `kv.ops` in the manifest must contain the name of the call — `"get"`, `"set"`, `"del"`, `"incr"` or `"setIf"` — or the call throws `CS_RUNTIME_CAPABILITY_DENIED`. Second the prefix guard: the key must start with one of `kv.prefixes`; an empty prefix list means "no KV access" even when ops are declared. `get` returns `null` for missing keys (so callers can distinguish "absent" from "empty string"); `set` JSON-encodes the value and accepts an optional `{ ttlSeconds }` option; `del` is idempotent.

Each call is a round trip to the database, and `set` and `del` return once the change is stored. If the database cannot be reached, the call throws. A value can have up to 3.5 MiB after encoding; `set` throws for a larger one.

**A `get` followed by a `set` is not atomic**: two activations that overlap can both read the old value, and one of the two updates is lost. `max_concurrency: 1` does not prevent this, because it applies to each invoker replica separately. Two calls are atomic instead:

- `cs.kv.incr(key, by, { ttlSeconds })` adds `by`, a whole number, 1 when left out, to the integer under the key, 0 when it has none, and returns the sum. Increments at once all count. The value must be a JSON integer, and the sum stays within 2^53-1 either way, the largest a JavaScript number holds exactly; otherwise the call throws `CS_VALIDATION_FAILED`. `ttlSeconds` is how long a key it creates lives: a key that has a value keeps its expiry, so a counter with a lifetime counts in a fixed window, a rate limit for example.
- `cs.kv.setIf(key, value, condition)` stores the value only where the key has no value (`{ ifAbsent: true }`) or only where it holds a value equal to `equals`, and returns whether it did. Values are compared as JSON: the order of the keys of an object, the spaces and the way a number is written do not matter. `ifAbsent` with a `ttlSeconds` is a lock that expires; `equals` is a compare-and-swap: read a value, compute the next one, and write it only if nobody wrote in between, trying again when the call returns `false`.

Both read the key and write it on the condition that it did not change in between, and try again when it did; a key that keeps changing makes them give up after a bounded number of tries with `CS_STORAGE_CAS_FAILED`, and calling again may succeed. The [host contract](Reference-Host-Contract#keys-and-values) states the rules.

The `get` path decodes the stored bytes back into a JS value (trying `JSON.parse` first, falling back to the raw string), and returns the result. A missing key returns `null`; a key that exists with the empty string returns the empty string, not null — authors who want a distinct "configured-as-empty" semantics need to encode it explicitly (e.g., store the JSON object `{ "value": "" }`). The `set` path JSON-encodes the value once via the same `JSONString` helper used by the log collector; a value that fails to marshal stores the literal `"null"` rather than aborting the activation, so a misbehaving callsite degrades to a write of `null` rather than a silent capability denial. The `ttlSeconds` option is the only `set` option in v0.1; passing `0` or omitting it means "no TTL" and the key persists until explicitly deleted.

Authors should keep prefixes short and meaningful. `"ctr:"` for counters, `"sess:"` for sessions, `"idem:"` for idempotency keys is the conventional shape; the prefix is purely a capability gate, not a storage layout, so a function with `"ctr:"` in the manifest can read or write any key under that prefix. Multi-prefix manifests are fine — `prefixes: ["ctr:", "sess:"]` lets a single handler touch both surfaces — but the upper bound is 64 prefixes per manifest (enforced by `Manifest.Validate` in `internal/domain/manifest.go`).

### cs.codeq

Outbound publish to a codeQ topic, gated by an allow-list of topic patterns:

```js
await cs.codeq.publish("jobs.reconcile.completed", { account: event.accountId });
```

The matcher in `bindCodeQ` (`runner.go`) supports literal topics (`"jobs.reconcile.completed"`) and trailing-wildcard patterns (`"jobs.*"`). Anything that does not match panics with `CS_RUNTIME_CAPABILITY_DENIED`. The publish itself is a single call into the `CodeQProvider` interface in `internal/runtime/providers.go`; the production wiring is the `internal/plugins/messaging/codeq` package. The message goes to the queues of the tenant the function runs for, with the tenant's own codeQ credential; without one the call throws `CS_CODEQ_NOT_CONNECTED`. Topics that start with `cs.` are always refused. There is no subscribe surface on `cs.codeq`: from inside a handler a function can only publish. A function consumes a topic through a subscription binding, which makes it the worker of that topic. See [codeQ Topics](Event-Sources-codeQ-Topics) for envelope shape and topic conventions.

The payload is serialised by the codeQ provider into the canonical envelope (`schema`, `id`, `ts_ms`, `tenant`, `type`, `body`). The handler should pass a JS value; the provider takes care of the envelope. A handler that wants to fan out work to a downstream consumer should publish a small, self-describing object — e.g., `{ accountId, eventVersion: 1, occurredAt: ctx.activation_id }` — and let the consumer dereference any heavy state through KV. Pushing large payloads directly through codeQ works but is rarely the right design: codeQ stores the whole payload and sends it again on every redelivery.

The matcher accepts at most one trailing `*`. Patterns like `"jobs.*.completed"` are *not* glob-aware in v0.1: the matcher treats the embedded `*` as a literal character, so the pattern matches only the literal string `"jobs.*.completed"`. Authors who want more expressive matching should declare multiple patterns: `["jobs.charges.completed", "jobs.refunds.completed"]` rather than `"jobs.*.completed"`. The upper bound is 64 topics per manifest.

### cs.http

Outbound HTTP with a synchronous fetch surface:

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

The shape returned is `{ status, ok, headers, body, isBase64Encoded: true }` — the body is always base64-encoded so binary responses round-trip unmolested, and `ok` is whether `status` is from 200 to 299. The answer also has the methods of a `Response` of the Fetch API that read the body: `text()` decodes it as UTF-8, without a byte order mark and with U+FFFD for bytes that are not UTF-8; `json()` parses that text, and throws a `SyntaxError` when it is not JSON; `bytes()` returns a `Uint8Array` and `arrayBuffer()` an `ArrayBuffer`, each a copy of its own. They return their value at once, since the request has already been made; `await res.json()`, as code written for the Fetch API has it, works the same. A request that cannot be completed — the host cannot be resolved or does not answer, the connection or TLS fails, there are too many redirects, or the request runs out of its timeout — throws `CS_HTTP_FETCH_FAILED`, which repeating may cure. Three guards run on every call, in order: (1) the tenant-level egress matcher (when one has been stamped onto the context by `WithEgressMatcher`) rejects any host the operator has not allow-listed for the tenant, surfacing `CS_EGRESS_DENIED`; (2) the manifest's `http.allowHosts` list rejects any host the publisher did not declare, surfacing `CS_RUNTIME_CAPABILITY_DENIED`; (3) the private-IP block (`egress.HostBlocked`, and again when the connection is dialed) rejects RFC 1918 addresses, link-local addresses, and loopback so a leaked SSRF cannot reach in-cluster services. The private-IP guard is on by default, also under `cs fn test --stack`, and only Go code that builds a runner can disable it, for unit tests that target a loopback `httptest.Server`; an offline `cs fn test` makes no request at all. The request timeout is the minimum of `http.timeoutMs` from the manifest (up to 30000) and the optional `timeoutMs` option on the call, and the request ends at the function's deadline in any case (`runtime.FetchTimeout`). Operators tune the egress matcher through `EgressPolicy` documents — see [Operators Security](Operators-Security).

The supported options on the second argument are `method` (defaults to `"GET"`), `headers` (string map), `body`, and `timeoutMs` (clamped to the manifest cap). Every option may be left out, or set to `null` or `undefined`, and the second argument itself too: `cs.http.fetch(url, { method: "POST", body: "x" })`, `cs.http.fetch(url, { headers: {} })` and `cs.http.fetch(url, {})` each keep the defaults of what they do not name. `body` is sent by what it is: a string as it is; the bytes of an `ArrayBuffer`, a typed array or a `DataView` as they are; any other value — an object, an array, a number, a boolean — as JSON, with `content-type: application/json` unless `headers` names a content-type of its own. A value JSON cannot hold, such as a function, throws `CS_VALIDATION_FAILED` before anything is sent, and one whose encoding throws, such as a `BigInt`, throws what it threw. Multi-part uploads, streaming bodies, and HTTP/2 server-push are out of scope; the underlying transport is the standard Go `*http.Client`, with no timeout of its own: each request carries its deadline in its context, as above, so a call may take up to the 30 seconds `http.timeoutMs` allows. The client is built once per function process (with `isolation.mode: none`, once per runtime of the invoker) and keeps the connections it opened: the next request to the same host, in the same invocation or in a later one in that process, goes out on an idle connection instead of opening one and repeating the TLS handshake. Up to 16 idle connections per host and 64 in all are kept, each for at most 30 seconds, so a handler that sends several requests to one API at once reuses them too.

Response decoding is always base64. The runner does this because the byte stream is otherwise lost when goja converts a Go `[]byte` to a JS string — non-UTF-8 bytes mojibake silently. A handler that needs the response as text or JSON calls `text()` or `json()`, and one that needs its bytes `bytes()`; handlers expecting binary can also pass the base64 string directly into a downstream KV write or codeQ publish without ever materialising the bytes. Response headers are lower-cased and joined with commas (`Set-Cookie: a; ...` from a server that sends two headers becomes a single comma-joined string in `headers["set-cookie"]`) — this matches the conventional Go `http.Header.Get` behaviour and is the shape the gateway's response synthesiser expects.

The runner adds an `X-CS-Parent-Activation` header, through `observability.InjectParentHeader`, to the requests that go to the installation's own HTTP gateway, so a downstream cs function reached through it can link its activation back to the parent. Which hosts are the gateway's is the operator's setting `cs_invoker_pool.parent_activation_hosts` (see [Configuration Reference](Operators-Configuration-Reference)); with none set, no request carries the header. The value is always the calling activation, whatever the function set. A request to any other host never carries the header, also after a redirect and also when the function set it itself, so third-party APIs never see the activations of a tenant.

### cs.env

Read a secret resolved at activation start.

```js
const apiKey = cs.env.get("STRIPE_KEY");   // string | null
const names  = cs.env.list();              // ["STRIPE_KEY", "WEBHOOK_SECRET"]
```

`cs.env` exposes the per-activation env map stamped onto `context.Context` by `runtime.WithEnv`. The invoker resolves each `VersionConfig.Secrets` reference against the configured secret provider (Vault, or the `memory` driver for local dev) once per activation; Sous does not store the resolved values in the bundle, the database, or the activation result. `cs.env.get` returns `null` for unknown names so a function can distinguish "operator hasn't configured this yet" from "value is the empty string". `cs.env.list` returns the declared names sorted, so an init step can verify the secret surface without leaking material. See [Vault Secrets](Enabled-Services-Vault-Secrets) for the provider integration and the on-the-wire reference grammar.

The map is read-only by convention. `cs.env` does not expose a `set` method, and the underlying Go map is shallow-copied before being placed on the context — a misbehaving handler that tries to mutate the env through some prototype-pollution trick cannot reach the in-memory copy the invoker uses for the next activation. The map is also activation-scoped: the invoker builds a fresh map for each invocation and discards it when `Execute` returns, so a function that wants to memoize a derived value (e.g., a parsed JWT) must do so in module scope and accept that the memo is lost between activations.

The reference grammar parsed by `internal/plugins/secrets.ParseRef` accepts three shapes:

```
NAME                              -> resolves "NAME" against the default provider/path
NAME=provider/path                -> explicit provider and path
NAME=provider/path#json-field:key -> extracts a JSON field from the resolved value
```

The `#json-field:` suffix is useful when a single secret object holds multiple values (e.g., Vault's `kv/payments/stripe` returns `{ api_key, webhook_secret }`). The handler then reads `cs.env.get("API_KEY")` and gets just the `api_key` field rather than the entire JSON blob.

Authors should not log secret material. The runner replaces every value of the version's secrets by `[redacted]` in log lines and error messages before they are recorded (see [cs.log](#cslog)), but only the values as they are: a secret of fewer than four characters, or one the handler encoded, sliced or hashed before logging it, reaches the activation log buffer, which is persisted to CefasDB, where operators with the right capabilities could read it. The convention is to never pass `cs.env.get(...)` to `cs.log.*`; if a handler needs to confirm a secret is configured, it should log its presence (`cs.log.info({ stripeConfigured: cs.env.get("STRIPE_KEY") !== null })`) rather than its value.

### cs.cadence

Cadence-aware affordances. The runtime the invoker runs binds two methods for activities (`bind_cadence.go`), and eight that start and talk to workflows (`bind_workflows.go`).

```js
cs.cadence.heartbeat({ done: 40, total: 100 });   // a Cadence activity only
cs.cadence.scheduleActivity(type, input);         // always throws: workflows only
```

`heartbeat(details)` records `details`, as JSON, as the progress of the Cadence activity the function runs as (`RecordActivityTaskHeartbeat`), and returns `undefined`. The invoker records it, at most `cs_cadence_poller.heartbeat.max_per_second` times a second for one activity; a call that comes sooner returns at once. A heartbeat keeps an activity with a heartbeat timeout alive. Once the workflow requested the cancellation of the activity, the call throws an error with the code `CS_CADENCE_CANCELED`; a function that does not catch it, or throws it again, ends canceled. A heartbeat that cannot be recorded throws `CS_CADENCE_HEARTBEAT_FAILED`. Under any trigger other than `cadence` (HTTP, API, schedule, subscription), the call throws `CS_RUNTIME_CAPABILITY_DENIED`. See [Heartbeats](Event-Sources-Cadence-Activities#heartbeats).

```js
const run = cs.cadence.startWorkflow({ domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "orders",
  input: { total: 7 }, executionStartToCloseTimeoutSeconds: 3600 });   // {workflowId, runId}
cs.cadence.signalWorkflow({ domain: "orders", workflowId: "order-7", signalName: "paid", input: { amount: 7 } });
const state = cs.cadence.queryWorkflow({ domain: "orders", workflowId: "order-7", queryType: "state" });
const result = cs.cadence.workflowResult({ domain: "orders", workflowId: "order-7", runId: run.runId, timeoutMs: 2000 });
```

`startWorkflow`, `signalWorkflow`, `signalWithStartWorkflow`, `queryWorkflow`, `cancelWorkflow`, `terminateWorkflow`, `describeWorkflow` and `workflowResult` each take one object, with the members the [host contract](Reference-Host-Contract#host-calls) names, and act on the workflows of a domain that the manifest lists in `capabilities.cadence.domains` and that is one of the tenant's. They work under any trigger. A domain the manifest does not list throws `CS_RUNTIME_CAPABILITY_DENIED`; what Cadence refuses or fails throws its own code, such as `CS_ALREADY_EXISTS` for a workflow ID an open run holds, or `CS_RUNTIME_TIMEOUT` for a result still not there when the wait ends. See [Workflow Clients](Programming-Model-Workflow-Clients).

`scheduleActivity` always throws `CS_RUNTIME_CAPABILITY_DENIED` here: scheduling is for workflows, which run in the workflow executor (`internal/cadence/workflow`) with their own API, `cs.workflow`, where `cs.cadence.scheduleActivity` is another name of `cs.workflow.scheduleActivity`. See [Programming Model: Workflows](Programming-Model-Workflows).

### cs.invoke

Call another function of the tenant and wait for its answer.

```js
const res = cs.invoke("billing/charge@prod", { amount: 7 }, { timeoutMs: 2000 });
res.statusCode;    // 200, or whatever status the function answered
res.json();        // its body decoded from JSON, null when it answered nothing
res.text();        // its body as text
res.activationId;  // the activation that ran it
```

The ref is `function`, `namespace/function`, and `@alias` or `@version` after it: `notify`, `notify@3`, `billing/charge@prod`. A function without a namespace is one of the caller's namespace; one without an alias or a version runs the latest version. The function must be listed in the manifest's `capabilities.invoke.functions`, by name or as `namespace/function`; any other call throws `CS_RUNTIME_CAPABILITY_DENIED`:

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

The called function runs as an activation of its own, with its own manifest, limits and secrets, as a child of the caller's in the tree of activations. It sees the trigger `invoke` and the caller as its principal (`function:<namespace>/<function>`, no roles); its own `authz` does not apply. It runs until the earliest of the caller's deadline, its own timeout and `timeoutMs`, and stops when the caller stops. The result is what it answered under the [response rule](Reference-Host-Contract#response): a function that returns `{ ok: true }` answers `statusCode` 200 and the body `{"ok":true}`, which `json()` gives back; an answer with status 500 is a result too. `json()` and `text()` are not fields of the result, so a function may return it as its own response: `return cs.invoke("render@prod", event)` answers what `render` answered.

A called function that failed throws `CS_INVOKE_FAILED`, with its activation in the message; one that ran out of time throws `CS_RUNTIME_TIMEOUT`. A failure the called function chose keeps its code and its word on retrying: a caller that lets it through fails with that code. A chain of calls goes at most `cs_invoker_pool.limits.invoke_depth` deep (8 by default) and the call past it throws `CS_INVOKE_DEPTH_EXCEEDED`, so functions that call each other end. The caller keeps its place in the invoker while the called function runs, so a call that finds no room throws `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT` at once instead of waiting; a function that calls itself needs a `maxConcurrency` above 1. The whole contract is in [Calling another function](Reference-Host-Contract#calling-another-function).

### Failing with a code

`CsError` is the class a function fails with a code of its own with: a global, which is also `cs.CsError`.

```js
const order = cs.kv.get("orders:" + event.id);
if (order === null) {
  throw new CsError("ORDER_MISSING", "no such order: " + event.id, { retryable: false });
}
```

The invocation fails as an `Exception` whose error carries the code and `retryable` (see [the host contract](Reference-Host-Contract#failures-a-function-chooses)), and queued work honours the word on retrying: `retryable: false` is never repeated, `retryable: true` is repeated while its retry policy has attempts left, and without it the policy decides. A code is a letter followed by up to 63 letters, digits, `_`, `.` or `-`; codes that start with `CS_` are the platform's. The constructor throws `CS_VALIDATION_FAILED` for a code it cannot take, or a `retryable` that is not a boolean, so a mistake shows where the error is made. `new CsError(code, message, { retryable, cause })` is an `Error` whose `name` is `CsError`, with the own fields `code` and `retryable`, which cannot be changed once it is made; `retryable` is absent when it is not given, and `cause` is kept as an `Error` keeps it. It may be thrown from a function or an async one, and a class that extends it fails the same way: `class OrderMissing extends CsError { constructor(id) { super("ORDER_MISSING", "no such order: " + id, { retryable: false }) } }`.

A host call that fails throws a `CsError` too, with the code of the platform: `code` is one of the codes the [host contract](Reference-Host-Contract#host-calls) lists (a service that fails without a code fails the call with the code of the call's failure, such as `CS_STORAGE_READ_FAILED` for `cs.kv.get`, and `CS_INTERNAL` is left for an error nothing gave a code to), `retryable` what the contract says of the code, and the message `CODE: what happened`. A function tells failures apart by their code, not their text:

```js
try {
  cs.kv.incr("ctr:" + id);
} catch (e) {
  if (e.code === "CS_STORAGE_CAS_FAILED") return { statusCode: 409 };  // the key kept changing
  throw e;
}
```

A host error the function lets through, or throws again, fails the invocation as it would have had the function not caught it: `CS_EGRESS_DENIED` as `EgressDenied`, `CS_CADENCE_CANCELED` as `ActivityCanceled`, any other as an `Exception` without a code of the function's. A `CsError` with a code of the platform cannot be made with the constructor.

### Base64 and UTF-8

The bodies a function handles come in base64: the event of the HTTP trigger, the input of a Cadence activity, the answer of `cs.http.fetch`; and a response with `isBase64Encoded` carries base64. goja has none of the helpers other JavaScript runtimes have for them, so cs-js gives a function the standard ones, under their names and with the behaviour their standards define, so that code that uses them runs unchanged in other runtimes that have them: browsers, Node, Deno and Bun all have `atob`, `btoa`, `TextEncoder` and `TextDecoder`, and engines are adding `Uint8Array.fromBase64` and `toBase64`, which a polyfill gives the others. A helper of Sous's own would tie the code to Sous.

| Global | What it does |
| --- | --- |
| `atob(base64)`, `btoa(bytes)` | Base64 to a string of bytes, each a character from U+0000 to U+00FF, and back. They throw an `Error` named `InvalidCharacterError` for what is not base64, or a character past U+00FF. |
| `new TextEncoder().encode(text)` | The UTF-8 bytes of the text, as a `Uint8Array`; a lone surrogate is U+FFFD. |
| `new TextDecoder(label, { fatal, ignoreBOM }).decode(bytes, { stream })` | The text of UTF-8 bytes (an `ArrayBuffer`, a typed array or a `DataView`). Only UTF-8: another label throws a `RangeError`. Bytes that are not UTF-8 are U+FFFD, or a `TypeError` with `fatal`; a byte order mark at the start is left out unless `ignoreBOM`; with `stream: true` a sequence cut at the end waits for the next call. |
| `Uint8Array.fromBase64(base64, { alphabet, lastChunkHandling })` | The bytes of base64, as a `Uint8Array`, the base64 of ECMAScript (the arraybuffer-base64 proposal). ASCII whitespace is skipped; `alphabet` is `base64` or `base64url`; `lastChunkHandling` is `loose` (a last chunk with or without its padding), `strict` (only with it, and with spare bits that are zero) or `stop-before-partial` (a last chunk without its padding is left out). It throws a `SyntaxError` for what is not base64. |
| `bytes.toBase64({ alphabet, omitPadding })` | A `Uint8Array` as base64. |

```js
// The body of an HTTP request, as JSON.
const order = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body)));
// Bytes as the response.
return { statusCode: 200, headers: { "content-type": "image/png" }, body: png.toBase64(), isBase64Encoded: true };
```

`internal/runtime/bind_encoding.go` binds them, and `internal/runtime/types/cs.d.ts` declares them as TypeScript's `lib.dom.d.ts` does, so an editor checks them with or without the DOM library. `Buffer`, `URL` and the other Node and Web globals are still absent (see [What is blocked](#what-is-blocked)).

## Capability enforcement

Capabilities are declared in the function manifest at publish time and bound to the published version forever. The shape is constrained by the JSON Schema in `spec/cs.function.script.v1.json` and the strongly-typed validator in `internal/domain/manifest.go`:

```json
{
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"],            "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["jobs.*"] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 1500 }
  }
}
```

The control plane validates this block at publish time, rejects unknown ops, and persists it as part of the `VersionRecord`. At runtime the invoker re-parses the manifest and threads it into `Runner.Execute`, which validates the structural shape a second time (defense in depth: a corrupted stored bundle cannot widen the privilege surface) before binding the per-call host hooks. The double-validate is intentional and is documented in [Concepts Capabilities and Isolation](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

The semantics are default-deny. A capability namespace that is absent from the manifest binds the host hook with an empty allow-list, so the very first call from user code panics. The denials are:

| Surface          | Code                       | When                                                                      |
| ---------------- | -------------------------- | ------------------------------------------------------------------------- |
| `cs.kv.*`        | `CS_RUNTIME_CAPABILITY_DENIED`    | Op not in `kv.ops`, or key prefix not in `kv.prefixes`.                   |
| `cs.codeq.*`     | `CS_RUNTIME_CAPABILITY_DENIED`    | Topic not matched by any entry in `codeq.publishTopics`.                  |
| `cs.http.fetch`  | `CS_RUNTIME_CAPABILITY_DENIED`    | Host not in `http.allowHosts`, or host resolves to a private IP.          |
| `cs.http.fetch`  | `CS_EGRESS_DENIED`         | Host blocked by the tenant-level EgressPolicy (operator-controlled).      |
| `cs.cadence.*`   | `CS_RUNTIME_CAPABILITY_DENIED`    | `heartbeat` outside a cadence trigger, or `scheduleActivity` in activity. |
| `cs.cadence.*`   | `CS_RUNTIME_CAPABILITY_DENIED`    | A call to a workflow whose domain is not in `cadence.domains`, or is not the tenant's. |
| `cs.invoke`      | `CS_RUNTIME_CAPABILITY_DENIED`    | Function not in `invoke.functions`, or the manifest has no `invoke`.      |

Each denial is raised through `cserrors.New(code, message)` and surfaces in goja as a JavaScript `Error` whose `message` carries the code prefix. The runner's error classification block (in `Runner.Execute`) maps the prefix back onto `ExecutionOutput.ResolvedCode`, which the invoker carries in the `InvocationResult.error` envelope — see [Error Codes](Reference-Error-Codes) for the full mapping. Authors who want to handle a denial in user code rather than fail the activation can wrap the call in `try` / `catch`:

```js
try {
  await cs.http.fetch(url, opts);
} catch (e) {
  if (String(e).includes("CS_RUNTIME_CAPABILITY_DENIED")) {
    cs.log.warn({ skipped: url });
    return { statusCode: 204 };
  }
  throw e;
}
```

Defensive `catch` blocks are an escape hatch, not a recommendation. The intended pattern is to declare the right capabilities in the manifest and let denials fail loudly; silently swallowing a denial in production tends to hide a misconfigured publish.

## Resource limits

Three limits land in the manifest's `limits` block, and the platform adds a few that the manifest does not name: processor time, call depth and the size of results and logs.

**Wall-clock timeout** (`limits.timeoutMs`, 1–900000). Every invocation carries a deadline, `request.deadline_ms`, which is the timeout of the function version counted from the moment described under `deadline_ms` above. `Runner.Execute` arms a `time.AfterFunc` that calls `rt.Interrupt(runtime.ErrDeadlineExceeded)` on the goja runtime when the deadline fires. The interrupt is co-operative — goja checks it between bytecode operations — so a tight CPU loop stops at the deadline; a blocking host call (KV, HTTP) stops when its own context ends. The runner reports status `timeout` with code `CS_RUNTIME_TIMEOUT` only when the deadline of the invocation is what stopped the function: the interrupt, or a host call that ended because the invocation's own context did. A host call that ran out of a shorter time of its own, such as a `cs.http.fetch` past its `timeoutMs`, fails with an exception the handler can catch, and the function does not time out because of it. The text of an error never makes a timeout: `throw new Error("payment gateway timeout")` is an `Exception`.

**Cancellation.** When the caller of an invocation stops waiting — an HTTP client that disconnects, for example — the context of the invocation ends and the runner interrupts the goja runtime the same way, without waiting for the deadline. The activation is recorded with status `error` and error type `Canceled`; a function that reaches its deadline still ends with status `timeout` and type `Timeout`. There is one exception: a request to the HTTP gateway that carries an `Idempotency-Key` runs to its end even when its client disconnects, so that the client can ask again with the same key and get the answer of that one run. Queued work has no caller that could leave.

**Memory** (`limits.memoryMb`, 16–4096). The control plane checks the range and stores the value with the version as its `memory_mb`, unless the publish request sets `memory_mb` itself (`cs publish sent <dir> --memory-mb`, only when the flag is given). goja has no heap cap of its own, so the limit is kept by the function's process: a guard looks every 2 ms at the memory the process holds beyond what it held when the invocation began, the request included. Over the limit, it collects the garbage and looks again; still over, or more than twice over, it ends the process. Memory the function has let go of does not count against it; memory it holds does, and a spike shorter than 2 ms can pass unnoticed. The activation ends with status `error`, error type `MemoryLimitExceeded` and the message `the function used more memory than its limit of N MB`, and the HTTP gateway answers `500 CS_RUNTIME_MEMORY_LIMIT`. The function cannot catch this: its process is gone. The lines it logged until then are kept. With `cs_invoker_pool.isolation.mode: none`, and under `cs fn test`, the function runs without a process of its own and has no memory limit.

**Processor time.** A function process may use twice the time left until the deadline, rounded up to whole seconds, plus 2 seconds, of processor time for one invocation; at that point it ends itself, and the activation ends with error type `CPULimitExceeded`. The timeout stops a cs-js function long before in every ordinary case: this is a backstop. Inside the invoker (`mode: none`) there is no such limit besides the timeout.

**Call depth.** A function may nest 10,000 calls. Beyond that it fails with status `error`, error type `StackOverflow` and the message `the function nested more than 10000 calls`. A `try`/`catch` in the function does not catch it. This holds in both isolation modes and under `cs fn test`.

**Concurrency** (`limits.maxConcurrency`, 1–100). The invoker keeps a semaphore keyed by `(tenant, namespace, function, version)` and runs at most `maxConcurrency` copies of a version at once. An invocation beyond the limit is not refused at once: it waits in line. A caller that waits (HTTP, a synchronous API call, a Cadence activity) waits until the deadline of its invocation and then gets `429 CS_CONCURRENCY_LIMIT` with `Retry-After: 1`, and the function did not run for it. Queued work does not wait in line: it goes back to its queue for a while, without using an attempt of its retry policy or a delivery of its message, whether it came from an asynchronous call, a schedule or a subscription. The cap is per invoker process; total concurrency across several invokers is `maxConcurrency` times their number. See [Capacity and Limits](Operators-Capacity-and-Limits) for the limits of the invoker itself and of a tenant, which do refuse at once.

**Result and log size caps** are enforced by the runner itself, not the manifest. `Runner` carries three byte budgets — `maxResultBytes` (default 256 KiB), `maxErrorBytes` (default 64 KiB), `maxLogBytes` (default 1 MiB) — that the invoker takes from `cs_invoker_pool.limits`. When the JSON-encoded `FunctionResponse` exceeds `maxResultBytes` the runner cuts the end of its body until the encoded response fits, and stamps `out.Truncated = true`; the status and headers are kept. The body is never cut inside a character, and a base64 body keeps whole groups of four characters, so it still decodes. The cut is the same in every runtime (`runtime.CapResult`). When an error message exceeds `maxErrorBytes` the same truncation happens on the error string. The log collector enforces `maxLogBytes` line-by-line (see `cs.log` above). All three caps are independent of the manifest; the rationale is that the platform owns the storage budget and the manifest cannot widen it.

The `request.DeadlineMS` field on the `InvocationRequest` is the authoritative deadline. The runner computes `timeout = time.Until(time.UnixMilli(request.DeadlineMS))`; if that is already in the past it falls back to the manifest's `limits.timeoutMs`. For a caller that waits, the deadline was set when the call was taken, so a function that had to wait in line for a `maxConcurrency` place has less than its full timeout left when it starts. Authors can read `ctx.deadline_ms` from inside the handler and budget their own work against it — a long-running sweep can stop short of the deadline and report progress rather than time out.

Concurrency is enforced *outside* the runner. `Runner.Execute` is fully re-entrant — it can be called from many goroutines concurrently — and the `maxConcurrency` semaphore lives in the invoker. The reason matters: a handler that invokes itself through `cs.http.fetch` makes a new request through the gateway, and the invoker counts both invocations against the same per-(tenant, namespace, function, version) semaphore. With `maxConcurrency: 1` the inner call waits in line behind the outer one, which is waiting for it, until the inner call's deadline passes and it is answered `429 CS_CONCURRENCY_LIMIT`. A function that calls itself needs a `maxConcurrency` above the depth of its recursion.

## What is blocked

The goja interpreter does not ship the host-platform surface that a Node author would expect. The omissions are not bugs — they are the point of running in an interpreter that reaches the host only through the hooks the runtime installs.

Filesystem access is absent. There is no `require("fs")`, no `import("node:fs")`, no `Bun.file`, no synchronous `readFileSync`. The bundle's bytes are visible to the runtime through the frozen import map, but they are not visible to user code as a filesystem.

Process control is absent. There is no `require("child_process")`, no `import("node:child_process")`, no `process.spawn`. The global `process` object is not bound; references to `process.env`, `process.exit`, `process.argv`, or `process.pid` are reference errors. Secrets reach user code through `cs.env.get(name)`, not `process.env[name]`.

Native modules are absent. goja does not implement Node's binary module ABI; there is no `dlopen`, no NAPI, no FFI. The only "native" surface user code can reach is the Go-backed `cs.*` host hooks.

The networking surface is exactly `cs.http.fetch`. The global `fetch` is not bound — referencing it raises a `ReferenceError`. There are no `XMLHttpRequest`, `WebSocket`, `dgram`, `net`, or `tls` surfaces.

`setTimeout` and `setInterval` are not bound. goja runs the script to completion in a single goroutine; there is no event loop that would deliver a delayed callback. A handler that needs to wait should drive the wait through a host call (typically by polling KV or by structuring the work as a Cadence activity); functions that depend on timer-driven control flow are a poor fit for the cs-js runtime.

`Promise` and `async`/`await` *are* supported — goja implements the ES2017 surface and the runner's `awaitValue` helper drives the microtask queue to completion before reading the resolved value. The constraint is that every Promise must resolve synchronously *with respect to the host*: a Promise that depends on a `setTimeout` callback to settle will hang because there is no event loop to deliver the callback, and the runner will report `"pending promise is not supported"`. Promises returned from host calls (`cs.http.fetch`, `cs.kv.*`, `cs.codeq.publish`) are driven by Go and settle correctly.

The `globalThis` surface is minimal: the ECMAScript built-ins (`Object`, `Array`, `Map`, `Set`, `Date`, `Math`, `JSON`, `Error`, `Promise`, `RegExp`, `Symbol`, `Proxy`, `Reflect`, `BigInt`, the typed-array constructors), the `cs` host object, `CsError`, and the [helpers of base64 and UTF-8](#base64-and-utf-8): `atob`, `btoa`, `TextEncoder`, `TextDecoder`, and `Uint8Array.fromBase64` and `toBase64`. There is no `console`: log through `cs.log`. Anything else is a reference error.

`Date` is supported but yields the host's wall clock — which is fine in an HTTP, schedule, or Cadence-activity trigger, and forbidden in a workflow handler. `Math.random` is supported but is *not* a CSPRNG; functions that need cryptographic randomness in an activity-side handler should call out to a `cs.http.fetch`-mediated downstream that owns the entropy source, or read a seeded value from `cs.env.get`. Workflows must not call `Math.random` at all — the linter rejects it at publish time.

`crypto.subtle` is *not* bound. The Go-side `crypto/*` packages are not exposed to goja, and goja does not implement the WebCrypto API. Authors who need HMAC or AEAD for an outbound API signature should pre-compute the signature in a previous step (e.g., a Cadence activity whose only job is to mint a signature) and pass the result through `cs.env.get`, or use a downstream API that accepts a bearer token instead of a signed envelope.

The other Web and Node helpers are not bound: `URL`, `URLSearchParams`, `Buffer`, `queueMicrotask`, `Blob`, `File`, `FormData`, and `Response`/`Request`/`Headers` (the Fetch API DOM types) are all undefined. Of the Web, cs-js has only the helpers of base64 and UTF-8 above. `cs.http.fetch` returns a plain object rather than a `Response`, with the methods of a `Response` that read the body (`text()`, `json()`, `bytes()`, `arrayBuffer()`) and nothing else of it, so handlers do not develop a dependency on a browser-shaped surface that the runtime would have to keep emulating across goja versions.

## ES module support

The cs-js runtime is not a native ES module loader — goja is a script interpreter, not a module graph evaluator. Authors write modern `import` syntax, and the control plane freezes the dependency graph at publish time so the runtime can resolve specifiers without ever reaching the network. The pipeline lives in `internal/runtime/imports.go`.

A `function.js` may use any of the following import shapes:

```js
import x from "spec";
import * as ns from "spec";
import { a, b as c } from "spec";
import x, { a } from "spec";
import "spec";
```

At publish time, the control plane walks the `imports` block in the manifest, fetches or copies each entry's bytes, computes (or verifies) the SubResource Integrity digest, writes the bytes under `deps/<safe-name>` in the canonical tar, and emits an `import-map.json` at the bundle root that maps each specifier to its frozen path and digest. The schema for the frozen map is `cs.importmap.v1`; the SHA-256 of the frozen bundle is what a publish signature (E5.02) covers, when the installation requires one, so tampering after the signature was made fails its check.

At invoke time, `rewriteImportStatements` (in `imports.go`) rewrites the source into `const ... = __cs_require("spec")` form before evaluation, and `bindImports` installs `__cs_require` as a goja-bound host helper. The helper looks the specifier up in the frozen import map, verifies the SRI digest against the bytes in the bundle (defense in depth, whether or not the bundle was signed), evaluates the dep module in the same goja runtime, and caches the resulting `exports` object. A specifier that is not declared in `manifest.imports` raises `CS_IMPORT_NOT_FOUND` (HTTP 422); a digest mismatch surfaces the same code with an integrity-failed message.

There are three hard rules. First, there is no build step — the publisher uploads UTF-8 source plus the manifest and the control plane is the only thing that touches the network on the publisher's behalf. Second, there is no network egress at invoke time; specifiers resolve against the frozen bundle or they fail. Third, the 16 MiB bundle cap covers the *frozen* bundle, including the `deps/` subtree and `import-map.json` (see [Capacity and Limits](Operators-Capacity-and-Limits)). For the full publish flow and the curated-mirror configuration, see [Managing Functions Packages](Managing-Functions-Packages).

Dep modules may use any of:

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

Re-exports (`export { x } from "spec"`) and namespace re-exports (`export * from "spec"`) are out of scope for v0.1 and surface as goja parse errors. Authors who want to expose a re-export shape should write a small adapter dep that imports and re-binds.

Circular imports are tolerated by the `__cs_require` cache. When dep A imports dep B which imports dep A, the cache seeds an empty `exports` object for A before evaluating A's body; B sees a partially-initialised A and is expected to capture references to A's bindings without immediately reading their values. This is the same convention Node uses for CommonJS cycles. Authors should avoid cycles when possible — they are a code smell — but the runtime does not crash on them.

The `imports` manifest block has its own validation rules (`Manifest.Validate` in `internal/domain/manifest.go`). Each entry must declare exactly one of `url:` or `path:` (declaring both, or neither, is rejected as a manifest error). When `integrity` is present it must use the `sha256-` or `sha384-` prefix; other algorithms are rejected. The upper bound is 128 imports per manifest, and each specifier string is capped at 256 characters. The control plane computes the integrity digest for any `url:` entry that omits it (fetching once at publish time and freezing the result), so an author who fully trusts the curated mirror can leave `integrity` unspecified and let the publish step pin it. The mirror allow-list is operator-controlled — see [Operators Security](Operators-Security).

## Cold-start

Starting a cs-js activation has three phases: getting the bundle, compiling, and evaluation. The invoker keeps the bundles it has read in a cache keyed by their SHA-256 digest, bounded by `cs_invoker_pool.cache.bundles_max` and `cs_invoker_pool.cache.bytes_max`. A bundle that is not in the cache is read from CefasDB and checked against its digest before it is used; the digest names the content, so a cached bundle never goes stale. The second phase is `bundle.ExtractTar`, the `transformESModule` / `rewriteImportStatements` text passes and goja's parser and compiler, which turn `function.js` and each module of the import map into a `goja.Program`. The third phase runs the program of `function.js` in a fresh goja runtime, which evaluates its top level and any dep modules pulled in by `__cs_require`.

The compilation is done once for each content. The runtime keeps the programs it compiled in a cache keyed by the SHA-256 digest of the file they came from (and, for a module of the import map, by the integrity it was checked against), shared by the runtimes of the process and bounded by `cs_invoker_pool.cache.code_bytes_max` (128 MiB by default). The next activation of the same code skips the text passes, the parser and the compiler: for a function of 220 KB the run drops from about 26 ms to under 1 ms. A goja program is immutable and bound to no runtime, so this shares no state: each activation still evaluates the program in a goja runtime of its own. The rationale is correctness — a long-lived goja runtime would accumulate global state across tenants and across versions, and the workflow determinism story requires that replays start from a clean slate. A module of the import map is checked against its integrity before it is compiled; its compiled program is found again only for the same bytes and the same integrity. Code that does not compile is not kept: every activation of it fails with the same `SyntaxError`.

Concretely, the construction `rt := goja.New()` allocates a fresh runtime per call (in `runJS`). Each capability binding (`bindLog`, `bindKV`, `bindCodeQ`, `bindHTTP`, `bindCadence`, `bindEnv`) installs a small closure on the freshly minted `cs` object. The closures themselves are cheap. On the first activation of a version the dominant cost is compiling the source, which grows with the size of the bundle; on later ones, evaluating its top level. For handlers where that matters, the recommended pattern is to keep the module body small (push initialisation into a memoized helper) and to keep deps lean. Operators who need to budget the start-up cost should measure against the actual bundle, not against a synthetic micro-benchmark.

The cache holds compiled code only. Each call constructs a brand-new `goja.Runtime`, evaluates the compiled top level from scratch, and discards the runtime when `Execute` returns.

This holds also when the invocation runs in a function process that ran the same version before. The invoker keeps such a process, for up to a minute, so that the next invocation does not wait for a process to start, and it skips sending the bundle again. The process is reused, with the code it compiled; the runtime is not. Nothing a function left in `globalThis` or in a module-level variable is there for the next invocation. An invocation that finds no kept process takes a spare one that the invoker started ahead of time, or starts one, which adds a few milliseconds.

The bundle is read once as well. What the runtime reads from the bytes of a bundle stays for the activations that come with the same bytes: the files `bundle.ExtractTar` unpacked, the parsed manifest and import map, and the SHA-256 digests of `function.js` and of each module it imports, by which their programs are found in the cache of compiled code (`runtime.OpenBundles`, in `internal/runtime/bundles.go`). The runtime knows a bundle again by the bytes themselves, where they lie in memory, and not by their content, since comparing or hashing them is the work it saves: the invoker gives every activation of a version the bytes its bundle cache keeps, a function process the bytes it was sent once, and nobody changes them afterwards. A process keeps up to 64 bundles open, and 64 MiB of them and of what was read from them; the one used longest ago goes first, and is read again when it runs again. Nothing of an activation is kept with a bundle, and nothing kept is changed. For a function of 220 KB this takes the hash of the source, about 90 µs, and the copy of its files out of every activation after the first.

The invoker counts the runs that had to read their bundle from storage in `cs_invoker_cold_starts_total`, labelled by `runtime`, and exposes the size of the cache as `cs_invoker_cache_items` and `cs_invoker_cache_bytes`. The cache of compiled code counts its lookups in `cs_cache_hits_total{cache="code"}` and `cs_cache_misses_total{cache="code"}`, one for `function.js` and one for each module it imports, whichever process ran the function. See [Observability](Operators-Observability) for the metric catalogue.

## Determinism for workflow handlers

A cs function whose manifest declares `cadence.kind == "workflow"` is a Cadence workflow handler. Workflows are replayed against their history on every Decision, which means *every* non-deterministic API call corrupts replay state and surfaces as a NonDeterministic-history failure hours after publish — long after the offending change has rolled out.

The control plane runs a publish-time static linter (`internal/cadence/determinism/scan.go`) against the JS source of any workflow bundle and rejects the publish with `CS_WORKFLOW_NON_DETERMINISTIC` on any violation. The banned-API table in v0.1 covers:

- `Date.now`, `new Date()` (the no-arg constructor), `performance.now`, `Math.random`, `crypto.getRandomValues` — clock and entropy reads. `crypto.randomUUID` is not in the table.
- `setTimeout`, `setInterval`, `setImmediate` — async timers (these are unbound in cs-js anyway, but the linter flags the reference so the author sees the error at publish time rather than at first replay). `queueMicrotask` is not in the table.
- bare `fetch(` — the global, which is unbound. The workflow executor binds no `cs.http` at all: workflows must schedule activities for I/O, not perform it directly.

The workflow executor (`internal/cadence/workflow`) offers the workflow API, `cs.workflow`, whose `now()`, `random()`, `sideEffect(fn)` and `sleep(ms)` are the deterministic replacements that the linter's messages name. See [Programming Model: Workflows](Programming-Model-Workflows#the-workflow-api).

A single line can opt out of a violation by suffixing it with `// cs-determinism-allow` — operator review at code-review time is the override gate. The scan implementation, the full table, and the override semantics are documented in [Determinism Linter](Development-Tools-Determinism-Linter).

The full v0.1 banned-API table is:

| Pattern                  | Why it is banned                                                  | What to do instead                                   |
| ------------------------ | ----------------------------------------------------------------- | ---------------------------------------------------- |
| `Date.now`               | Reads the host wall clock.                                        | `cs.workflow.now()`                                  |
| `new Date()`             | Same; no-arg constructor reads the wall clock.                    | `new Date(cs.workflow.now())`                        |
| `Math.random`            | Host entropy source.                                              | `cs.workflow.random()`                               |
| `crypto.getRandomValues` | Same.                                                             | `cs.workflow.random()` or `cs.workflow.sideEffect`   |
| `setTimeout`             | Schedules real-time callbacks.                                    | `await cs.workflow.sleep(ms)`                        |
| `setInterval`            | Same; recurrence must model through the workflow loop.            | a loop around `cs.workflow.sleep`                    |
| `setImmediate`           | Yields to host event loop.                                        | `await` a `cs.workflow` promise                      |
| `performance.now`        | Reads the monotonic clock.                                        | `cs.workflow.now()`                                  |
| `fetch(`                 | Unmediated network IO bypasses replay.                            | schedule an activity that performs the fetch         |

The linter is a regex pass over `function.js` and every `.js` file under `deps/` in the draft as uploaded; it runs before the manifest's `imports` are frozen into `deps/`, so frozen dependencies are not scanned. It does not parse the source, so a `Date.now` reference inside a comment *is* flagged (regexes don't see comments as comments), while `Math.random123` is *not* flagged (the `\b` anchor stops the match). The opt-out marker is a substring match on the same line as the violation, case-sensitive: `// cs-determinism-allow` opts out, `// cs-determinism-Allow` does not. The marker is intentionally noisy in code review so a reviewer sees every opt-out.

A workflow that ships without violations still has to survive replay correctness — the linter is a quick first guardrail, not a proof. A handler that imports a dep which dynamically constructs identifiers (`globalThis["Date" + ".now"]()`) will bypass the linter and fail at replay. Authors writing non-trivial workflow logic should pair the linter with replay tests; the workflow executor and its tests live in `internal/cadence/workflow`.

## Local parity with cs fn test

The `cs` CLI ships the same `internal/runtime` package as the invoker. For a `cs-js` manifest, `cs fn test` constructs a `runtime.Runner` (in `internal/cli/localrun`), packs `manifest.json`, `function.js` and the files its imports name by path — and nothing else from the directory — into the canonical tar shape, and calls `Runner.Execute` exactly as the cluster invoker would. Offline it has none of the services of the platform: a call to `cs.kv`, `cs.codeq` or `cs.http` throws an error that says so. With `--stack <file>`, the configuration file of a Sous server, the same runner is wired with the storage and the queue that file names, through the adapters the invoker gives its own runner (`internal/hostservices`). The capability checks fire the same way; a denial that fails in production fails identically in `cs fn test`, and a happy-path test that passes locally does not depend on any cluster-specific affordance.

Two practical implications follow. First, the local CLI is the lowest-cost way to surface a capability misdeclaration: a handler that calls `cs.codeq.publish("jobs.foo")` with `publishTopics: ["jobs.bar"]` in the manifest fails the *first* time the test runs, not at 3 a.m. after promotion. Authors who want to validate the capability surface without exercising every code path can write a smoke test that just calls each `cs.*` method behind a feature flag and asserts no `CS_RUNTIME_CAPABILITY_DENIED` is raised. Second, an offline run makes no request, so the tenant-level `EgressPolicy` is not exercised: `cs.http.fetch` to a host the manifest allows fails as unavailable. With `--stack` the run reads the policy the tenant stored and applies it as the invoker does, so a host the policy denies fails with `CS_EGRESS_DENIED` before anything is sent, and a host it allows gets a real request.

The command takes the directory with `function.js` and `manifest.json`, and `--event` names a file with the JSON payload that becomes `request.Event`. The deadline is the manifest's `limits.timeoutMs` (three seconds when it has none). Offline the function runs as tenant `local`, namespace `local`; with `--stack` it runs as the tenant of `--tenant`, in the namespace of `--namespace`, and `cs.kv` and `cs.codeq` are the keys and the topics of that tenant on the stack. Either way the principal is `cli` with the role `role:app`, and `cs.invoke` is not available: one function runs. See [CLI](Developers-CLI#running-a-function-here-cs-fn-test) for the flags.

A complete local round-trip looks like:

```bash
$ cat event.json
{"path":"/charge","body":"{\"accountId\":\"acc_1\",\"amount\":1000}"}

$ cs fn test reconcile --event ./event.json
{
  "Status": "success",
  "Result": {
    "statusCode": 200,
    "headers": { "content-type": "application/json" },
    "body": "{\"ok\":true,\"count\":1}"
  },
  "Error": null,
  "Logs": [
    "[info] {\"activation\":\"3f0c...\",\"path\":\"/charge\"}"
  ],
  "Truncated": false,
  "DurationMS": 7,
  "ResolvedCode": "",
  "Runtime": "cs-js"
}
```

The local round-trip uses the same `ExecutionOutput` that the invoker turns into the `InvocationResult` in production. The only difference is where it goes: the CLI prints it; the invoker records it and hands it to the caller that waits, or, for queued work, answers the codeQ task with it. The local run has the trigger type `api` and an empty `trigger.source`. Authors who want to reproduce a production failure can read the activation record (`GET /v1/tenants/{tenant}/activations/{id}`) and its logs, rebuild the event that caused it, and run it through `cs fn test --event ...` against the same `function.js` they have checked out locally.

## Observability for cs-js functions

Every activation that the sampling policy keeps leaves a record. The `ActivationRecord` persisted to CefasDB carries the `activation_id`, the `tenant`, `namespace`, `function`, the resolved `ref`, the trigger with its `source`, the start/end timestamps, the duration, the `Status` (`success`, `error`, `timeout`), and either the `Result` or the `Error`. The error carries a type (`Exception`, `Timeout`, `Canceled`, ...) and a message. The log buffer captured by `logCollector` is stored with the activation and retrieved through `GET /v1/tenants/{tenant}/activations/{id}/logs`. For a caller that waits, the record and the log are written in one durable write after the handler returned and before the caller is answered: nothing is recorded while the function runs, and the record can be read back as soon as the answer has arrived. An async API call is recorded as `queued` when the control plane accepts it. Queued work is recorded as `running` when it starts and completed when it ends.

The invoker measures every run, whatever its runtime. `cs_invocations_total` is a counter labelled by `tenant`, `trigger`, `runtime` and `status`, and by `namespace` and `function` too when the installation sets `server.metrics.function_labels: true`; then alerts keyed on `status != "success"` and grouped by `function` give a per-function error rate. `cs_invocation_duration_seconds` is a histogram of how long the runs took, labelled by `tenant` and `trigger`. `cs_invoker_cold_starts_total{runtime}` counts the runs whose bundle was not in the cache. All of them are served at `/metrics` of the process; see [Observability](Operators-Observability).

Authors who instrument their own handlers through `cs.log.*` get the lines back through the same `/logs` endpoint once the handler has returned; the log is stored when the run ends, so there is nothing to read while the function is still running. Authors should resist the temptation to over-instrument: each `cs.log.*` call consumes from the `maxLogBytes` budget, and a single `cs.log.info` on a hot path can burn the entire budget on a long-tail activation. The recommended pattern is to log at the boundaries (handler start, handler end, denied capability) and at the error sites; per-iteration logging inside a hot loop should be off by default and gated behind a `cs.env.get("DEBUG_LOGGING")` check or similar.

The `X-CS-Parent-Activation` header that the runner adds to a `cs.http.fetch` to the installation's gateway (`cs_invoker_pool.parent_activation_hosts`) is the glue that lets the control plane reconstruct the call graph across activations. When a cs-js handler invokes another cs function through the HTTP gateway, the downstream activation's `ParentActivationID` is automatically populated from the header; the `RootActivationID` propagates from parent to child so an entire call tree is reachable through the `/activations/{id}/tree` endpoint. The propagation is invisible to user code — the runner stamps the header automatically — but operators rely on it to debug fan-out workflows. See [Observability](Operators-Observability) for the tree-walk semantics and the sampling-policy hooks that govern when full activation records are retained versus reduced to skeleton rows.

## Worked example

A complete HTTP handler that reads a counter from KV, calls an outbound API to charge a customer, increments the counter, and returns a JSON response.

`function.js`:

```js
export default async function handle(event, ctx) {
  cs.log.info({ activation: ctx.activation_id, path: event.path });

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

The counter is approximate: two overlapping calls for the same account can both read the same value, and one increment is lost (see [cs.kv](#cskv)).

The function declares exactly the capabilities it uses. Two KV ops (`get`, `set`) under the `ctr:` prefix; one codeQ topic glob (`jobs.charges.*`); one outbound host (`api.example.com`) with a 1.5 s timeout. The version config (set at publish time, not in the manifest) carries the secret reference `STRIPE_KEY=vault/payments/stripe#json:api_key` — see [Vault Secrets](Enabled-Services-Vault-Secrets) for the reference grammar. Authoring this function locally and round-tripping it through `cs fn test` exercises the same `Runner.Execute` path that the cluster invoker uses; see [Local Dev Publish Promote](Tutorial-Local-Dev-to-Publish) for the publish flow.

## Error propagation

A cs-js activation can fail in the ways below, and each surfaces differently in the `InvocationResult`. Whatever the way, the invoker replaces the values of the version's secrets by `[redacted]` in the error message and stack, as it does in the log.

**Thrown user error.** A `throw` from user code (whether literal `throw new Error(...)` or an exception that propagates out of an `async` function) is classified as status `error`, type `Exception`, code `CS_RUNTIME_EXCEPTION`, whatever its message says. The message is read while the function's deadline still holds: a thrown value whose `toString` or getters throw in turn gives the message `the function threw a value that cannot be read`, and one whose `toString` does not return ends the function at its deadline, as a timeout. The error message is the JS `Error.message` (or `Error.stack` when available) extracted by `formatPromiseRejection` (`runner.go`). Stack traces are not currently exposed in the `InvocationError.Stack` field — that field exists in the type but the runtime does not populate it in v0.1. The error message is truncated at `maxErrorBytes` (default 64 KiB).

**Returned malformed result.** A handler that returns a value that is not JSON-serialisable, or an object with a numeric `statusCode` that breaks the [response rule](Reference-Host-Contract#response) — a `statusCode` outside `100..599` or not an integer, a `body` that is not a string, a header whose value is not a string or whose name is empty — surfaces as status `error`, type `ValidationError`, code `CS_RUNTIME_EXCEPTION`. The handler ran to completion; only the return value is rejected.

**Capability denial.** Any `cs.*` call that fails its capability check raises a typed `cserrors.CSError`, which the function gets as a `CsError` whose `code` is the code and whose message starts with it (see [Failing with a code](#failing-with-a-code)). `runtime.Classify` reads the code from the error itself, never from a message: a denial by the tenant's egress policy fails the function with type `EgressDenied`, code `CS_EGRESS_DENIED`, and an import outside the bundle with type `ImportError`, code `CS_IMPORT_NOT_FOUND`, also when an `async` handler let the error through or caught it and threw it again. Any other denial, such as a host not in `http.allowHosts`, is an `Exception` whose message starts with `CS_RUNTIME_CAPABILITY_DENIED`. To the JS author the denial is a thrown `CsError` with a recognisable `code`; a string or an `Error` the function throws itself, whatever it says, is an `Exception`. See [Error Codes](Reference-Error-Codes) for the full code list.

**Wall-clock timeout.** When the deadline fires `rt.Interrupt(runtime.ErrDeadlineExceeded)` causes goja to abandon the script at the next bytecode boundary. The runner finds that error in what goja returns, or finds that the invocation's own context ended, and reports status `timeout`, type `Timeout`, code `CS_RUNTIME_TIMEOUT`; the message starts with `runtime timeout`. Logs accumulated up to the timeout are preserved (the collector is independent of the runtime), so an activation that timed out mid-loop still surfaces every `cs.log.*` line written before the deadline. A function process that has not answered one second after the deadline is ended by the invoker, with the same outcome.

**Cancellation.** When the caller stops waiting, the runner interrupts the script as it does at the deadline, and reports status `error`, type `Canceled`, code `CS_RUNTIME_EXCEPTION` (see Resource limits above). Logs written before the interruption are preserved in the same way. Nothing a handler throws can pass for a cancellation: an `Error` with the same message is an ordinary `Exception`.

**Memory limit.** A function that holds more than its version's `memory_mb` is ended with its process: status `error`, type `MemoryLimitExceeded`, message `the function used more memory than its limit of N MB`. The HTTP gateway answers `500 CS_RUNTIME_MEMORY_LIMIT`. Only in a function process (see Resource limits above).

**Call depth.** A function that nests more than 10,000 calls fails with status `error`, type `StackOverflow`, message `the function nested more than 10000 calls`. A `catch` in the function does not see it.

**Processor time.** A function process that uses up its processor time ends itself: status `error`, type `CPULimitExceeded`, message `the function used more than N seconds of processor time`.

**The process ended.** When the function's process ends without an answer for any other reason, the activation has status `error`, type `RuntimeCrashed` and the message `the process that ran the function ended unexpectedly`. What the process printed goes to the operator's log, not to the caller.

A runtime crash — a Go panic that escapes the runner — is caught and turned into a failed invocation with status `error` and type `RuntimePanic`; the invoker and the other functions it runs go on. In a function process the process reports it and is then ended. In v0.1 this is the contract for "should never happen"; the runner's own code paths are panic-free by construction (every error a host hook throws, the `CsError` of `throw` in `bind_error.go`, is caught by goja's call boundary and converted into a JS exception, never an OS-level crash).

The HTTP gateway answers a failed function `504 CS_RUNTIME_TIMEOUT` for a timeout, `500 CS_RUNTIME_MEMORY_LIMIT` for a memory failure and `500 CS_RUNTIME_EXCEPTION` for every other failure; the error type is in the activation. See [Error Codes](Reference-Error-Codes#runtime-http-200-500-or-504-depending-on-path).

**A failure the function chose.** The error of an invocation also carries `code` and `retryable` when the function failed with a code of its own and said whether running the work again may succeed: it threw a `CsError` (see [Failing with a code](#failing-with-a-code)), which the runtime hands over as a `runtime.FunctionError` (see [the host contract](Reference-Host-Contract#failures-a-function-chooses)). The status is `error` and the type `Exception`, as for any throw.

Retries are a separate concern from error classification. Sous retries only queued work — an API call in async mode, a tick of a schedule, a message of a subscription — and only when the operator's retry policy allows more than one attempt and lists the failure, or the function called its failure retryable; a failure it called not retryable is never repeated. The policy names a failure by the code the function chose, by its error type (`Timeout`, `Exception`, `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed`, ...) or by the code of its status (`CS_RUNTIME_TIMEOUT`, `CS_RUNTIME_EXCEPTION`). The default list names timeouts, not exceptions. Each attempt is an activation of its own. Callers that wait — HTTP, a synchronous API call, a Cadence activity — are never retried by Sous; Cadence applies the activity's own retry policy. See [Retries and dead letters](Managing-Functions-Retries).

## Schedule-trigger worked example

A scheduled job that sweeps a backlog from KV and republishes work to codeQ. The function runs every minute under a `ScheduleRecord` configured with `kind: "interval"`, `everySeconds: 60`, and `payload: { batchSize: 50 }`.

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

Two details to note. First, `maxConcurrency: 1` is paired with the schedule's `overlap_policy: "skip"` (configured at schedule-create time, not in the manifest) so a slow sweep cannot stack invocations on top of itself. Second, the function declares `http.allowHosts: []` and `http.timeoutMs: 1000` even though it never calls `cs.http.fetch` — the manifest validator requires both fields to be present, and declaring an empty allow-list is the explicit way to say "this function does no outbound HTTP". A `cs.http.fetch` call from this function would fail the host check on the first call with `CS_RUNTIME_CAPABILITY_DENIED`.

The `event` payload (`{ batchSize: 50 }`) is the literal `payload` field configured on the `ScheduleRecord`; it is passed unchanged on every tick. `ctx.trigger.type === "schedule"`, and `ctx.trigger.source` carries `schedule_name` and `tick_id` — see [Schedule](Event-Sources-Schedule) for how ticks are produced.

## Cadence activity-trigger worked example

The same KV-and-publish pattern, this time fronted by a Cadence Activity tasklist. The function is registered against a `WorkerBinding` whose `ActivityMap` maps the Activity type `chargeAccount` to `(payments.reconcile, alias=prod)`.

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

`manifest.json` (the relevant capability shape):

```json
{
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"],            "ops": ["setIf", "del"] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 5000 }
  }
}
```

Four notes. First, the function checks `ctx.trigger.type` explicitly because a Cadence-bound handler should refuse non-Cadence invocations — running the same code through the HTTP gateway would skip the at-most-once semantics Cadence provides. Second, `cs.cadence.heartbeat` records the activity's progress in Cadence when the trigger is `cadence` and throws for any other trigger; it also throws when the workflow requested the cancellation of the activity, which here would leave the lock to expire with its TTL. Third, the function takes the lock with `cs.kv.setIf` and releases it with `cs.kv.del`, which means the manifest must include `"setIf"` and `"del"` in `kv.ops` — a common manifest-and-code drift bug to watch for in code review. Fourth, the lock holds against activations at once, since `setIf` is atomic, but it expires after 30 seconds: a charge that takes longer, or an activation that failed before `del`, lets another one in, so the downstream API must still refuse a duplicate charge. See [Cadence Activity Invoke](Event-Sources-Cadence-Activities) for the binding side and the at-most-once semantics; see [Cadence Workflows](Event-Sources-Cadence-Workflows) for the workflow-handler shape (which is *not* this contract — workflows run in an executor of their own, with the API `cs.workflow`).

## Troubleshooting common failures

A handful of failure modes recur in practice. The pattern is always the same: the runner classifies the failure, and the activation record (`GET /v1/tenants/{tenant}/activations/{id}`) carries the error's type and its message, which names the `CS_*` code where there is one. The list below is the short version; the [Error Codes](Reference-Error-Codes) page is the canonical reference.

**`CS_RUNTIME_CAPABILITY_DENIED: kv prefix not allowed`** — The handler called `cs.kv.get("foo")` but the manifest's `kv.prefixes` does not contain a prefix that matches `"foo"`. The check is a literal `strings.HasPrefix`, so `"ctr:"` in the manifest matches `"ctr:account:1"` but not `"counter:account:1"`. Fix: align the manifest prefix with the key shape, or re-key the data.

**`CS_RUNTIME_CAPABILITY_DENIED: kv op not allowed`** — The handler called `cs.kv.set` (or `del`, `incr`, `setIf`) but the manifest's `kv.ops` does not include `"set"` (or `"del"`, `"incr"`, `"setIf"`). Fix: add the op. Read-only functions should keep `ops: ["get"]`; write-only schedulers should keep `ops: ["set"]`. The principle of least privilege applies even though widening the op list is one edit away.

**`CS_RUNTIME_CAPABILITY_DENIED: codeq topic not allowed`** — The handler called `cs.codeq.publish("jobs.foo")` but no entry in `codeq.publishTopics` matches `"jobs.foo"`. The matcher accepts trailing `*` wildcards: `"jobs.*"` matches `"jobs.foo"` and `"jobs.bar.baz"`; `"jobs.foo"` only matches the literal. Fix: align the manifest pattern with the topic. Note that topic conventions are a tenant-level concern documented in [codeQ Protocol](Event-Sources-codeQ-Topics); operators may add a control-plane policy that further restricts what topics a tenant can publish to, independent of the manifest.

**`CS_RUNTIME_CAPABILITY_DENIED: http host not allowed`** — The handler called `cs.http.fetch("https://api.foo.com/...")` but `http.allowHosts` does not contain `"api.foo.com"`. The host check is exact-match (case-insensitive); subdomain globbing is not supported in v0.1. Fix: enumerate the hosts. Operators who need finer-grained controls (path-based allow-list, method-based allow-list) should layer them at the per-tenant `EgressPolicy` documented in [Operators Security](Operators-Security).

**`CS_EGRESS_DENIED: egress denied: <reason>`** — The handler called `cs.http.fetch(...)` and the host *is* in the manifest's `http.allowHosts`, but the per-tenant egress matcher (operator-controlled, separate from the manifest) refused the host. Fix is operator-side: update the `EgressPolicy` for the tenant, or escalate to the operator on call. Authors cannot widen the egress matcher from inside the function.

**`CS_RUNTIME_CAPABILITY_DENIED: private ip denied`** — The handler called `cs.http.fetch(...)` against a host that resolved to an RFC 1918 address, link-local address, or loopback. This is the SSRF guard and is non-negotiable in production. `cs fn test --stack` keeps it on as well; only Go tests that build a runner turn it off (`SetAllowPrivateIPCheck(false)`), to reach an `httptest.Server`. Fix: do not call internal services from a cs-js function — internal calls should go through the HTTP gateway with a service-account token, not through a leaked private-IP egress.

**`CS_IMPORT_NOT_FOUND: import "x" not declared in manifest.imports`** — A `function.js` did `import x from "x"` but the manifest's `imports` block has no `"x"` entry. Fix: add the import to the manifest (and re-upload the draft so the control plane freezes the dep into `deps/`). The author cannot bypass this with a runtime require — there is no runtime require to bypass.

**`CS_VALIDATION_FAILED: invalid error code`** — The handler made a `CsError` with a code it cannot take: one that starts with `CS_`, which are the platform's, or one that is not a letter followed by up to 63 letters, digits, `_`, `.` or `-`. A `retryable` that is not `true` or `false` fails the same way. Fix: choose a code of the function's own, such as `ORDER_MISSING`.

**`pending promise is not supported`** — The handler returned a Promise that had not yet settled when control returned to Go. The most common cause is a `setTimeout` or `setInterval` callback the handler depended on; neither is bound by the runtime. Less common: a chain of `.then`s that resolved on a microtask the runner did not drain. Fix: `await` every host call, and remove every `setTimeout`/`setInterval` reference.

**`runtime timeout`** — The deadline fired. The handler may have run a tight CPU loop, may have stalled on a downstream that exceeded `http.timeoutMs`, or may have legitimately needed more time than `limits.timeoutMs` allows. Logs collected before the timeout are preserved. Fix: raise the manifest timeout (up to 900 s), or split the work across multiple invocations (a scheduled sweep, a Cadence workflow), or shrink the downstream `timeoutMs` so the failure path is faster than the deadline.

**`default handler not found`** — `transformESModule` could not locate an `export default` in `function.js`. The most common cause is a CommonJS-style `module.exports = ...` instead of an ES module `export default ...`. Fix: rewrite to the ES module shape. CommonJS is not supported in v0.1.

**`SyntaxError: Unexpected token ...`** — goja could not parse the source. The most common cause is a TypeScript-only construct (`interface`, `as const`, type annotations on parameters) that survived because the publisher forgot to compile to JS. Fix: cs-js is a JavaScript runtime; TypeScript is not supported in v0.1. Authors who want types should write their `function.js` with JSDoc annotations, or compile TypeScript to plain JS before upload (the control plane will not run a compiler on the publisher's behalf).

**`ReferenceError: <name> is not defined`** — A global the handler relied on is not bound by the runtime. Common offenders: `process`, `Buffer`, `__dirname`, `__filename`, `require`, `globalThis.fetch`. Fix: use the `cs.*` host surface instead. `Buffer` in particular is a Node-only API: a handler that needs to manipulate bytes uses `Uint8Array.fromBase64`, `toBase64`, `TextEncoder` and `TextDecoder` (see [Base64 and UTF-8](#base64-and-utf-8)), and the `text()`, `json()` and `bytes()` of what `cs.http.fetch` answers.

**`the invocation was canceled: its caller stopped waiting`** — The caller went away before the handler returned, and the runner interrupted the handler. The activation has status `error` and type `Canceled`. Nothing is wrong with the function; a client that must get the answer of a run it started should send an `Idempotency-Key` and ask again with the same key.

**`the function used more memory than its limit of N MB`** — The function held more than its version's `memory_mb`, and its process was ended (error type `MemoryLimitExceeded`). Garbage does not count, so the function holds the memory: a large array, a cache in a variable, a whole downstream response in memory. Fix: hold less, or publish a version with a larger `limits.memoryMb` (up to 4096).

**`the function nested more than 10000 calls`** — Recursion without end, or deeper than 10,000 calls (error type `StackOverflow`). Fix: end the recursion, or turn it into a loop.

**`the process that ran the function ended unexpectedly`** — The function's process ended without an answer for a reason that is none of the limits (error type `RuntimeCrashed`). The operator's log has what the process printed. If it repeats for one function, report it to the operator with the activation id.

**`[redacted]` in a log line or an error** — The line held the value of one of the version's secrets, which the invoker replaced. The value was printed, for example in an error message of a downstream API; log something else instead.

**`CS_VALIDATION_MANIFEST_INVALID: ...`** — The invoker tried to parse the manifest and failed. This should be impossible for a manifest that already passed publish-time validation; if it happens, the stored bundle has been corrupted. Fix: re-publish the version. Operators should investigate the integrity of CefasDB's data if the failure recurs.

When in doubt the recovery procedure is the same: pull the activation record (`GET /v1/tenants/{tenant}/activations/{id}`) and its logs (`cs logs <id>`), read the error type and message, cross-reference it against the table in [Error Codes](Reference-Error-Codes), and fix the manifest or the source. The cluster invoker and the local CLI share the same code path, so a reproduction case is always a `cs fn test --event ...` away. Two things happen only in the cluster: the memory limit, which the function's process keeps, and the replacement of secret values by `[redacted]`, which the invoker does.

## Authoring patterns

A small set of patterns recurs across well-behaved cs-js functions.

**Manifest first, code second.** The cheapest cycle is: write the manifest with the capabilities the function will need, run `cs fn test` against an empty handler, watch the runner reject the handler for missing capability declarations, then fill in the handler. The opposite order — write the handler, then chase down each `CS_RUNTIME_CAPABILITY_DENIED` — is the same amount of work spent in the wrong direction.

**Read the deadline.** Handlers that do non-trivial work should compute their remaining budget from `ctx.deadline_ms` rather than from a hard-coded constant. A handler called from HTTP with a 3 s deadline and a handler called from a schedule with a 30 s deadline can share code; the deadline is the differentiator.

**Idempotency keys live in KV.** Any handler that performs a non-idempotent downstream effect (charging, sending email, publishing once-and-only-once) should write an idempotency key into KV *before* the effect and check for the key on entry. The `cs.kv.set(key, "1", { ttlSeconds: 86400 })` pattern is the canonical shape. It catches repetitions that follow one another, not two activations that overlap, because the check and the write are separate steps. Where a duplicate does harm, also pass the downstream API an idempotency key of its own. Authors should pair this with a `prefixes: ["idem:"]` declaration in the manifest so the keys are namespaced.

**One side effect per handler.** A handler that performs many side effects becomes hard to reason about under retry: which effects were applied before the timeout, and which were not? The recommended shape is "compute, then commit": gather all the inputs, perform a single `cs.codeq.publish` or `cs.kv.set` at the end, and let downstream consumers fan out the work. This is hard to maintain in a large handler but pays off in operational simplicity.

**Logs are not metrics.** A `cs.log.info` on a hot path is expensive (the line is persisted to CefasDB and counts against the activation's log byte budget). Authors who want to count something — invocations per second, error rate, latency — should rely on the platform metrics (`cs_invocations_total`, `cs_invocation_duration_seconds`) rather than log lines they parse later. Logs are for diagnostic context, not for telemetry.

**Validate the event shape.** The runner does not enforce a schema on `event`. A handler that crashes on a malformed event surfaces as `CS_RUNTIME_EXCEPTION`; a handler that returns `{ statusCode: 400, body: "..." }` surfaces as `success` with a 4xx. The second shape is easier to diagnose and is the recommended pattern: validate the event at the top of the handler, return a structured 4xx for bad input, and let the unexpected exceptions surface as 5xx-equivalent errors.

**Minimise the dependency graph.** Each dep is parsed once per cold-start; a handler that pulls in a 500 KiB dep pays the parse cost on every fresh goja runtime. Authors who only need `zod` to validate a payload shape should consider writing the validator by hand for the two fields that matter, rather than pulling in the full library. The 16 MiB bundle cap is a ceiling, not a target.

**Prefer JSON-friendly payloads.** `cs.kv.set`, `cs.codeq.publish`, and the handler's return value all flow through `json.Marshal`. Authors who pass values that don't round-trip cleanly (e.g., `BigInt`, `Map`, `Set`, `undefined` in an object position) get surprising behaviour. The simplest shape is "objects of strings, numbers, booleans, arrays, and nested objects"; anything else should be converted at the boundary.

**Test against the same shape production uses.** The local CLI's `cs fn test` and the cluster's invoker share `internal/runtime`, but the surrounding environment differs: offline runs have no KV, queue or network, no egress matcher, and no Tikti tokens. With `--stack` a run has the KV, the queue, the network and the egress policy of a stack, and still no secrets of a version, no `cs.invoke`, no memory limit and no check of who calls it. A function whose tests pass locally can still fail in production for reasons that are external to the runner (an unfamiliar `EgressPolicy`, a missing secret, a stricter `VersionAuthz`). The mitigation is to run a smoke test against a staging installation after publish, before promoting the alias to production.

**Resist over-instrumentation.** The invoker already counts every run by status and measures its duration. Authors should add their own logging only when they are diagnosing a specific failure mode; logging "started", "finished" on every activation pollutes the log buffer without adding signal. The pattern that scales is "log at the boundaries and at the error sites".

## See also

- [Creating Functions](Programming-Model-Functions) — the runtime-agnostic introduction to authoring cs functions.
- [Managing Functions Packages](Managing-Functions-Packages) — the publish pipeline, dependency freezing, and the curated mirror.
- [HTTP](Event-Sources-HTTP) — how an HTTP request becomes an `InvocationRequest` and the event shape the gateway produces.
- [Schedule](Event-Sources-Schedule) — how codeQ produces the ticks of a schedule, and the overlap-policy contract.
- [Retries and dead letters](Managing-Functions-Retries) — which failures of queued work are repeated, and where work that failed for good ends up.
- [Cadence Workflows](Event-Sources-Cadence-Workflows) — the workflow-handler runtime, `cs.workflow`, and the determinism story.
- [Cadence Activity Invoke](Event-Sources-Cadence-Activities) — the activity-handler binding model and the at-most-once semantics.
- [CefasDB](Enabled-Services-CefasDB) — the database behind `cs.kv`.
- [Vault Secrets](Enabled-Services-Vault-Secrets) — the secret-reference grammar and provider configuration.
- [Operators Security](Operators-Security) — the tenant-level egress allow-list, bundle signing, and the curated-mirror controls.
- [Determinism Linter](Development-Tools-Determinism-Linter) — the full banned-API table and override semantics.
- [Error Codes](Reference-Error-Codes) — the canonical `CS_*` code list.
- [Observability](Operators-Observability) — the metric catalogue, the activation tree-walk, and sampling policies.
- [Capacity and Limits](Operators-Capacity-and-Limits) — bundle, activation, and runtime budgets.
- [Concepts Capabilities and Isolation](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) — the high-level model the rest of this page implements.
