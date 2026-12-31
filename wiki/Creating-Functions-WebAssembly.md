# Creating Functions: WebAssembly (cs-wasm)

`cs-wasm` runs a function that you compile to a WebAssembly module. Use it when you want to write in Rust, or in another language that compiles to `wasm32` without WASI: C, C++, TinyGo, AssemblyScript or Zig.

The runtime is [wazero](https://github.com/tetratelabs/wazero), which is built into `cs-server` and into the `cs` CLI. You install nothing on the server.

If you write Rust, the crate `sous-function` hides the details of the module, and the first two sections below are all you need. Read [What a module exports](#what-a-module-exports) and [Host imports](#host-imports) when you use another language.

## Before you start

- Install Rust 1.85 or newer, with `rustup`.
- Add the WebAssembly target: `rustup target add wasm32-unknown-unknown`.
- Install the `cs` CLI. See [Prerequisites](Developers-Prerequisites).

## Write your first function

1. Create the function from the template:

   ```bash
   cs fn init counter --runtime wasm
   cd counter
   ```

   | File | Content |
   |---|---|
   | `Cargo.toml` | A crate that depends on [`sous-function`](https://crates.io/crates/sous-function) from crates.io and builds a library named `module` |
   | `src/lib.rs` | The function: it returns the input it receives |
   | `manifest.json` | The function's runtime, limits and capabilities |
   | `README.md` | Notes on building the module |

2. Build the module and copy it next to `manifest.json`:

   ```bash
   cargo build --release --target wasm32-unknown-unknown
   cp target/wasm32-unknown-unknown/release/module.wasm module.wasm
   ```

3. Run it on your machine:

   ```bash
   cs fn test . --data '{"hello":"world"}'
   ```

   ```text
   [info] counter runs activation cdee914a-3b1f-4d5b-bd6f-963651628629
   activation cdee914a-3b1f-4d5b-bd6f-963651628629: success in 36ms
   200
   content-type: application/json

   {"input":{"hello":"world"},"ok":true}
   ```

4. Publish it and call it. You need a session on a Sous installation; see [Getting Started](Developers-Getting-Started).

   ```bash
   cs fn deploy . --alias prod --invoke-http-roles cs:function:invoke:http
   cs invoke counter@prod --data '{"hello":"world"}'
   ```

The bundle that `cs` uploads holds only `manifest.json` and `module.wasm`. Your source stays on your machine.

`cs fn test` runs the module on the same runtime code as the server, under the manifest's time and memory limits. By default it is offline: the key-value store, codeQ, HTTP and Cadence calls fail with status `-3` (`CS_ERR_HOST_FAILURE`), and the error says that the call is not available. To reach the services of a stack, add `--stack <file> --tenant <tenant>`. See [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack).

`cs fn init` pins the crate to the version of your `cs` release: `cs` v1.0.0 writes `sous-function = "1.0.0"`. A `cs` built from a checkout writes `"*"`, any version.

## The crate sous-function

The crate [`sous-function`](https://github.com/osvaldoandrade/sous/tree/main/sdk/function/rust) gives you safe Rust calls to the platform. Its attribute `#[handler]` turns a function into the module's entry point, and the crate exports `cs_alloc` and `cs_free` for you.

```rust
use serde_json::{Value, json};
use sous_function::{Context, CsError, Response, handler, kv, log};

#[handler]
fn handle(event: Value, ctx: Context) -> Result<Response, CsError> {
    log::info(&format!("activation {}", ctx.activation_id));
    let visits = kv::incr("ctr:visits", 1, 0)?;
    if visits > 1_000 {
        return Err(CsError::new("TOO_MANY_VISITS", "come back tomorrow").with_retryable(false));
    }
    Response::json(&json!({ "visits": visits, "event": event }))
}
```

This function needs the op `incr` and the prefix `ctr:` in its manifest. See [Manifest](#manifest).

### Calls

Each call returns a `Result`. The error is a `CsError` with the platform's code, message and `retryable`. The calls of `log` return nothing.

| Module | Host calls |
|---|---|
| `log::{info, warn, error}` | `cs_log_write` |
| `kv::{get, get_json, set, set_json, del, incr, set_if, set_if_json}` | `cs_kv_get2`, `cs_kv_set`, `cs_kv_del`, `cs_kv_incr`, `cs_kv_set_if` |
| `codeq::{publish, publish_json}` | `cs_codeq_publish` |
| `http::fetch` | `cs_http_fetch2` |
| `env::{get, list}` | `cs_env_get`, `cs_env_list` |
| `invoke` | `cs_invoke` |
| `cadence::{heartbeat, heartbeat_json}` | `cs_cadence_heartbeat` |
| `cadence::{start_workflow, signal_workflow, signal_with_start_workflow, query_workflow, query_workflow_json, cancel_workflow, terminate_workflow, describe_workflow, workflow_result, workflow_result_json}`, with the types `WorkflowStart`, `WorkflowRef`, `WorkflowRun` and `WorkflowDescription` | `cs_cadence_start_workflow` to `cs_cadence_workflow_result` |
| `fail`, `last_error` | `cs_fail`, `cs_fail_last`, `cs_last_error` |

[Host imports](#host-imports) explains what each host call does and how it fails.

### The event and the response

The handler accepts the event as any type that serde decodes: `serde_json::Value` for any event, `HttpEvent` for a gateway request, `CadenceEvent` for an activity, or a type of your own. An event that does not decode fails the invocation with the code `INVALID_EVENT`, not retryable.

| The handler returns | The response |
|---|---|
| `HttpResponse` | That status, its headers, and a body of text or of bytes (sent as base64) |
| `Response::json(&value)` or a `serde_json::Value` | `200` with the value as JSON. An object with a numeric `statusCode` is read as an HTTP response |
| `()` | An empty `200` |

### Errors

What you return as an error decides how the invocation ends:

| Error | How the invocation ends |
|---|---|
| A `CsError` with your own code | It fails with that code and its `retryable`, through `cs_fail` |
| The error of the last host call that failed, passed on with `?` | It fails with that error, through `cs_fail_last`: the type the error sets, such as `EgressDenied`, and its text as the message. If `invoke` called a function that failed on purpose, the invocation has that function's code and `retryable` |
| An older host-call error, or a `CsError` you made with a `CS_` code | The crate logs `[error] CODE: message`, then the module traps: an `Exception` without a code |
| A panic | The crate logs the panic at `error`, then the module traps |

In a Cadence activity, send heartbeats with `cadence::heartbeat_json(&details)?`, or `cadence::heartbeat(b"")?` for no details. After the workflow asks to cancel the activity, the call fails with `CS_CADENCE_CANCELED`, and `?` ends the invocation as canceled. To clean up first, catch the error and return it when you finish.

### Unit tests

`cargo test` runs your own logic on your machine. No platform is there: every host call fails with `CS_INTERNAL`, the log goes to standard error, and `fail` panics. Use `cs fn test` to run the module itself.

## Manifest

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-wasm",
  "entry": "module.wasm",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"], "ops": ["get", "set", "incr"] },
    "codeq": { "publishTopics": ["jobs.*"] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 1500 }
  }
}
```

| Field | Value for cs-wasm |
|---|---|
| `runtime` | `cs-wasm` |
| `runtimeVersion` | Optional, for example `wasm32`. Sous checks its format only: it does not change how the module runs, and `wasi-preview1` does not enable WASI |
| `entry` | `module.wasm`. The runtime always loads the file `module.wasm`, whatever `entry` says, and a bundle without that file is refused |
| `handler` | `default`; any other value is refused. The runtime always calls the export `handle` |
| `limits.memoryMb` | 16 to 4096. It limits the module's memory; see [Memory and time](#memory-and-time) |
| `capabilities.kv`, `capabilities.codeq`, `capabilities.http` | Required, even when the module does not use them. An empty list grants nothing. `capabilities.http.timeoutMs` is 1 to 30000 |
| `capabilities.invoke.functions`, `capabilities.cadence.domains` | Optional. Without them, the function calls no other function and no workflow |
| `imports` | Ignored. A module contains its dependencies when you compile it |

### What each capability allows

| Capability | How Sous matches it |
|---|---|
| `kv.ops` | The op of the call must be listed: `get`, `set`, `del`, `incr` or `setIf` |
| `kv.prefixes` | The key must start with one of the prefixes. There is no wildcard: `ctr:` allows `ctr:hits` and `ctr:foo:bar`, and refuses `counter:hits` |
| `codeq.publishTopics` | The exact topic, or a prefix when the entry ends in `*`: `jobs.*` allows every topic that starts with `jobs.`. There is no other wildcard. The platform's own topics are always refused |
| `http.allowHosts` | The exact host name, ignoring case. `api.example.com` does not allow `example.com` or `other.example.com`, and there are no wildcards. The tenant's [egress policy](Operators-Security#egress-allowlists) must also allow the host |
| `invoke.functions` | The function must be listed. See [Calling another function](Reference-Host-Contract#calling-another-function) |
| `cadence.domains` | The domain must be listed, and must still be one of the tenant's (`cs_cadence_poller.tenant_domains`) |

Secrets and heartbeats need no capability.

Sous checks a capability when the module makes the call, not when the module loads. A module may import `cs_http_fetch2` and have an empty `allowHosts`: it runs, and the call returns `-2`. Your code decides what to do then.

Private addresses are refused even when `allowHosts` names them: loopback, private (`10/8`, `172.16/12`, `192.168/16`), link-local, carrier-grade NAT, multicast and reserved ranges, in IPv4 and IPv6. Sous checks every address the name resolves to, every redirect, and the address it connects to. No setting turns this off, and `cs fn test --stack` applies it too.

## What a module exports

The rest of this page describes the interface between a module and Sous (the ABI). You need it when you do not use the crate. [`spec/wasm/cs_host.h`](https://github.com/osvaldoandrade/sous/blob/main/spec/wasm/cs_host.h) declares all of it in C: include it from C or C++, or transcribe it to your language.

| Export | Required | Purpose |
|---|---|---|
| `memory` | yes | The module's linear memory. All data passes through it |
| `cs_alloc(size: i32) -> i32` | yes | Returns the address of `size` free bytes, or `0` when there is no room. Sous calls it before it writes the request or a result |
| `handle(req_ptr: i32, req_len: i32) -> i64` | yes | The function. It receives the address and length of the request, and returns the response packed as `(ptr << 32) \| len` |
| `cs_free(ptr: i32, size: i32)` | no | Sous calls it after it reads the response. Without it, the bytes stay until the invocation ends and its memory is discarded |
| `_initialize`, `_start` | no | Sous calls them in this order before `handle`, for toolchains that set up a language runtime. A trap in either fails the invocation |

A module that does not export `handle` still runs `_initialize` and `_start`, and the response is an empty `200`.

### The request

`handle` receives a JSON document:

```json
{
  "event": { "hello": "world" },
  "ctx": {
    "activation_id": "cdee914a-3b1f-4d5b-bd6f-963651628629",
    "deadline_ms": 1730000003000,
    "tenant": "t_abc123",
    "namespace": "payments",
    "function": "reconcile",
    "ref":     { "alias": "prod", "version": 17 },
    "trigger": { "type": "http", "source": { "path": "/v1/web/t_abc123/payments/reconcile/prod", "traceparent": "" } },
    "principal": { "sub": "user:123", "roles": ["role:app"] }
  }
}
```

`event` is any JSON value. `ctx.trigger.type` is `http`, `api`, `schedule`, `subscription`, `cadence` or `invoke`. `ctx.trigger.source` says where the invocation came from, and its keys depend on the trigger. For example, a schedule gives `schedule_name` and `tick_id`, and queued work that may be retried gives `attempt`, with `retry_of` from the second attempt. [The ctx object](Creating-Functions-JavaScript#the-ctx-object) lists the keys; they are the same in every runtime.

### The response

| `handle` returns | The response |
|---|---|
| `0`, no bytes, or JSON `null` | `200`, no headers, empty body |
| A JSON object whose `statusCode` is a number | That HTTP response, from the fields `statusCode`, `headers`, `body` and `isBase64Encoded`. Other fields are dropped |
| Any other JSON value | `200`, `content-type: application/json`, and the value as the body |
| Bytes that are not JSON | `200`, no headers, and the bytes as the body |

In an HTTP response, `statusCode` must be an integer from 100 to 599, `headers` an object of strings, `body` a string and `isBase64Encoded` a boolean. Otherwise the invocation fails with `ValidationError`. A JSON object with an `error` field is a normal response, not a failure; to fail, see [Failing on purpose](#failing-on-purpose). The [host contract](Reference-Host-Contract#response) defines this rule for every runtime.

## Host imports

A module may import only the functions below, from the module `env`. Any other imported function or memory makes the invocation fail before your code runs, with `CS_RUNTIME_CAPABILITY_DENIED` and error type `ForbiddenImport`. Imported tables and globals do not work either. Publishing does not check imports, so run `cs fn test` first.

| Import (in `env`) | Signature | Returns |
|---|---|---|
| `cs_log_write` | `(level: i32, msg_ptr: i32, msg_len: i32)` | `i32 status` |
| `cs_kv_get2` | `(key_ptr: i32, key_len: i32, out: i32)` | `i32 status`; the value at `out` |
| `cs_kv_set` | `(key_ptr, key_len, val_ptr, val_len, ttl_seconds: i32)` | `i32 status` |
| `cs_kv_del` | `(key_ptr: i32, key_len: i32)` | `i32 status` |
| `cs_kv_incr` | `(key_ptr, key_len: i32, by: i64, ttl_seconds: i32, sum: i32)` | `i32 status`; the sum, an `i64`, at `sum` |
| `cs_kv_set_if` | `(key_ptr, key_len, val_ptr, val_len, condition, expected_ptr, expected_len, ttl_seconds: i32)` | `i32 status` |
| `cs_codeq_publish` | `(topic_ptr, topic_len, payload_ptr, payload_len: i32)` | `i32 status` |
| `cs_http_fetch2` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the response at `out` |
| `cs_env_get` | `(name_ptr: i32, name_len: i32, out: i32)` | `i32 status`; the secret at `out` |
| `cs_env_list` | `(out: i32)` | `i32 status`; the names at `out` |
| `cs_last_error` | `(out: i32)` | `i32 status`; the last failure at `out` |
| `cs_fail` | `(failure_ptr: i32, failure_len: i32)` | does not return |
| `cs_fail_last` | `()` | does not return |
| `cs_invoke` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the called function's response at `out` |
| `cs_cadence_heartbeat` | `(details_ptr: i32, details_len: i32)` | `i32 status` |
| `cs_cadence_start_workflow` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the run at `out` |
| `cs_cadence_signal_workflow` | `(req_ptr: i32, req_len: i32)` | `i32 status` |
| `cs_cadence_signal_with_start_workflow` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the run at `out` |
| `cs_cadence_query_workflow` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the workflow's answer at `out` |
| `cs_cadence_cancel_workflow` | `(req_ptr: i32, req_len: i32)` | `i32 status` |
| `cs_cadence_terminate_workflow` | `(req_ptr: i32, req_len: i32)` | `i32 status` |
| `cs_cadence_describe_workflow` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the description at `out` |
| `cs_cadence_workflow_result` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the run's result at `out` |
| `cs_kv_get` | `(key_ptr: i32, key_len: i32)` | `i64` packed `(ptr, len)`; [older form](#older-imports) |
| `cs_http_fetch` | `(req_ptr: i32, req_len: i32)` | `i64` packed `(ptr, len)`; [older form](#older-imports) |

### Passing and receiving bytes

- **To pass bytes,** give their address and their length in bytes. Text is UTF-8.
- **To receive bytes,** pass `out`: the address of 8 bytes in your memory, which hold two little-endian `u32`. On status `0`, Sous has called your `cs_alloc`, copied the bytes there, and written their address and length at `out`. In C this is the struct `cs_buf`.
- **An empty result** is `{0, 0}`, without a call to `cs_alloc`. Every other status also leaves `{0, 0}`.
- **The bytes are yours.** Free them with your own allocator.
- **An invalid `out`** (`0`, or outside your memory) fails the call with `-1` before it does anything.
- **If `cs_alloc` has no room** (it returns `0`, or an address outside your memory), the call fails with `-1`. By then the call has already taken effect. If `cs_alloc` traps, the invocation ends.

### Statuses

| Value | Name | Meaning |
|---|---|---|
| 0 | `CS_OK` | The call succeeded |
| 1 | `CS_NONE` | The call succeeded and there is nothing to return: the key has no value, the version has no such secret, the condition of `cs_kv_set_if` did not hold, a workflow returned nothing, or no call has failed yet |
| -1 | `CS_ERR_INVALID_ARG` | An argument is not valid (`CS_VALIDATION_FAILED`): bytes outside the module's memory, no room for the result, or a value the call cannot accept |
| -2 | `CS_ERR_CAP_DENIED` | Refused by the manifest or the egress policy: `CS_RUNTIME_CAPABILITY_DENIED` or `CS_EGRESS_DENIED` |
| -3 | `CS_ERR_HOST_FAILURE` | Any other failure, for example of the storage, of codeQ or of an HTTP request |
| -4 | `CS_ERR_CANCELED` | The workflow asked to cancel this Cadence activity (`CS_CADENCE_CANCELED`). Only `cs_cadence_heartbeat` returns it |

A failed call does not end the invocation. Check the status and decide.

### Errors

After a negative status, `cs_last_error(out)` returns the reason as JSON:

```json
{ "code": "CS_STORAGE_UNAVAILABLE", "message": "CefasDB is not ready", "retryable": true }
```

`retryable` says whether the same call may succeed if you make it again. Read the error right after the call that failed: a later success leaves it in place, and a later failure replaces it. Before any call has failed, `cs_last_error` returns `1`. It never changes the last failure itself.

When the service behind a call fails without a platform code, the error has the code of that call:

| Call | Code |
|---|---|
| `cs_kv_get2` | `CS_STORAGE_READ_FAILED` |
| `cs_kv_set`, `cs_kv_del`, `cs_kv_incr`, `cs_kv_set_if` | `CS_STORAGE_WRITE_FAILED` |
| `cs_codeq_publish` | `CS_CODEQ_PUBLISH_FAILED` |
| `cs_http_fetch2` | `CS_HTTP_FETCH_FAILED` |
| `cs_invoke` | `CS_INVOKER_UNAVAILABLE` |
| `cs_cadence_heartbeat` | `CS_CADENCE_HEARTBEAT_FAILED` |
| The workflow calls | `CS_CADENCE_UNAVAILABLE` |

An error with no code at all is `CS_INTERNAL`. The [host contract](Reference-Host-Contract#host-calls) lists every code of every call.

### Failing on purpose

Two imports end the invocation as a failure. Neither returns, so declare them that way: `__attribute__((noreturn))` in C, `-> !` in Rust.

**`cs_fail(failure_ptr, failure_len)`** fails with an error of your own, given as JSON:

```json
{ "code": "CARD_DECLINED", "message": "the card was declined", "retryable": false }
```

- The invocation fails as an `Exception` with that `code`, `message` and `retryable`.
- For queued work, `retryable` decides whether Sous retries. If you leave it out, the retry policy decides. See [Retries](Managing-Functions-Retries#what-counts-as-a-failure).
- A code is a letter followed by up to 63 letters, digits, `_`, `.` or `-`. Codes that start with `CS_` belong to the platform.
- If the JSON or the code is not valid, the invocation still ends, as an `Exception` without a code. Its message starts with `CS_VALIDATION_FAILED` and shows why.

**`cs_fail_last()`** fails with the last error of a host call, the one that `cs_last_error` returns. Use it for a platform error that you do not handle.

- The message is `CODE: what happened`.
- The error type follows the code: `EgressDenied` for `CS_EGRESS_DENIED`, `ActivityCanceled` for `CS_CADENCE_CANCELED`, and otherwise an `Exception` with `CS_RUNTIME_EXCEPTION`.
- If `cs_invoke` called a function that failed with its own code, the invocation gets that code and its `retryable`.
- If no call has failed, the invocation ends with `CS_VALIDATION_FAILED`.

### Logging

`cs_log_write(level, msg_ptr, msg_len)` writes the line `[level] message` to the activation's log. `level` is `0` for info (`CS_LOG_INFO`), `1` for warn (`CS_LOG_WARN`) and `2` for error (`CS_LOG_ERROR`). Any other value is info.

- The message is recorded as it is. For structured logs, write JSON.
- The log holds up to `cs_invoker_pool.limits.max_log_bytes` (1 MiB by default). Sous cuts or drops what goes beyond it, and marks the log as truncated.
- When a function in its own process is stopped at a limit, the lines it already wrote are kept.

### Key-value store

The tenant's key-value store is in [CefasDB](Enabled-Services-CefasDB). Each call needs its op and the key's prefix in the manifest.

| Import | Op | What it does |
|---|---|---|
| `cs_kv_get2(key_ptr, key_len, out)` | `get` | Returns `0` with the value at `out`, or `1` when the key has no value |
| `cs_kv_set(key_ptr, key_len, val_ptr, val_len, ttl_seconds)` | `set` | Stores the value |
| `cs_kv_del(key_ptr, key_len)` | `del` | Removes the key, if it exists |
| `cs_kv_incr(key_ptr, key_len, by, ttl_seconds, sum)` | `incr` | Adds `by` to the integer under the key, atomically, and writes the new value at `sum` as a little-endian `i64` |
| `cs_kv_set_if(key_ptr, key_len, val_ptr, val_len, condition, expected_ptr, expected_len, ttl_seconds)` | `setIf` | Stores the value only if the condition holds, atomically. Returns `0` when it wrote and `1` when it did not |

**Values.** Sous stores exactly the bytes you write, up to 3.5 MiB. Write JSON, because functions in the other runtimes read values as JSON. An empty value reads as no value.

**TTL.** `ttl_seconds` is in seconds. `0` or a negative number means that the value does not expire.

**Atomicity.** There are no transactions: a get followed by a set is not atomic. Use `cs_kv_incr` or `cs_kv_set_if` instead.

For `cs_kv_incr`:

- A key without a value counts as `0`. Use `by` `1` to count, `0` to read and a negative number to subtract.
- `ttl_seconds` applies only when the call creates the key. A counter with a TTL therefore counts in a fixed window.
- A value that is not a JSON integer, or a number beyond 2^53-1 in either direction, fails with `-1`.
- If other writers keep changing the key, the call can fail with `-3` and `CS_STORAGE_CAS_FAILED`, which is retryable.

For `cs_kv_set_if`, `condition` is one of:

| Value | Name | Writes when |
|---|---|---|
| 0 | `CS_KV_IF_ABSENT` | The key has no value. With a TTL, this is a lock that expires. The expected bytes are not read |
| 1 | `CS_KV_IF_EQUALS` | The key's value equals the expected bytes, compared as JSON: key order, spaces and number notation do not matter |

Any other condition fails with `-1`.

### codeQ publish

`cs_codeq_publish(topic_ptr, topic_len, payload_ptr, payload_len)` publishes a message to a [codeQ](Enabled-Services-codeQ) topic that the manifest allows. A payload that is valid JSON is published as that value. Any other payload is published as a string.

### Secrets

`cs_env_get(name_ptr, name_len, out)` returns the value of a secret that the version's configuration names. The status is `0` with the value (`{0, 0}` when the value is empty), or `1` when the version has no secret with that name.

`cs_env_list(out)` returns the names, sorted, as a JSON array such as `["API_KEY","TOKEN"]`, without the values.

Sous replaces every secret value with `[redacted]` in the log and in the error message.

### HTTP fetch

`cs_http_fetch2(req_ptr, req_len, out)` makes an HTTP request, described as JSON:

```json
{
  "url": "https://api.example.com/foo",
  "method": "POST",
  "headers": { "x-trace": "abc" },
  "body": "...",
  "isBase64Encoded": false,
  "timeoutMs": 1500
}
```

Only `url` is required, and `method` defaults to `GET`. On status `0`, the response is at `out`:

```json
{
  "status": 200,
  "headers": { "content-type": "text/plain" },
  "body": "aGVsbG8=",
  "isBase64Encoded": true
}
```

- The response body is always base64, and the header names are in lower case.
- The request takes at most the smaller of its `timeoutMs` and the manifest's `capabilities.http.timeoutMs`. It never outlives the function's deadline.
- A request that is not JSON returns `-1`. A host that the manifest or the egress policy refuses, a private address, a scheme other than `http` and `https`, or a response body over 16 MiB returns `-2`.
- A request that cannot be completed returns `-3` with `CS_HTTP_FETCH_FAILED`, which is retryable. More than 5 redirects also fail this way.

### Calling another function

`cs_invoke(req_ptr, req_len, out)` calls another function of the tenant and waits for its response:

```json
{ "ref": "billing/charge@prod", "event": { "amount": 7 }, "timeoutMs": 2000 }
```

`ref` is `function` or `namespace/function`, optionally followed by `@alias` or `@version`. `event` is any JSON value. `timeoutMs` is optional and shortens the called function's timeout.

On status `0`, the response is at `out`:

```json
{ "activationId": "...", "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"total\":42}", "isBase64Encoded": false }
```

Any status code is a success of the call, `500` included. You can return this JSON from `handle` as your own response.

| Status | Cause |
|---|---|
| `-1` | The request is not JSON, or the ref is not valid |
| `-2` | The manifest does not list the function |
| `-3` | The ref names nothing (`CS_NOT_FOUND`), the function failed (`CS_INVOKE_FAILED`) or timed out (`CS_RUNTIME_TIMEOUT`), the chain of calls is too deep, or there is no room for the call now |

When the called function failed with its own code, `cs_last_error` adds that failure as `functionError`:

```json
{ "code": "CS_INVOKE_FAILED", "message": "cs.invoke: billing/charge@prod failed (activation ...): CARD_DECLINED: the card was declined", "retryable": false,
  "functionError": { "code": "CARD_DECLINED", "message": "the card was declined", "retryable": false } }
```

To fail with the same error, call `cs_fail_last`, or pass `functionError` to `cs_fail`. The [host contract](Reference-Host-Contract#calling-another-function) describes how the called function runs and the limits of the call. `cs fn test` cannot run `cs_invoke`, even with `--stack`.

### Heartbeats

`cs_cadence_heartbeat(details_ptr, details_len)` records progress for the Cadence activity that the invocation runs. It is also how your module learns that the workflow asked to cancel the activity. See [Heartbeats](Event-Sources-Cadence-Activities#heartbeats).

- The details are any JSON value. No bytes, or JSON `null`, record none.
- If the activity has a heartbeat timeout, call this more often than that timeout. Otherwise Cadence times the activity out.
- The invoker sends at most `cs_cadence_poller.heartbeat.max_per_second` heartbeats of one activity per second. An earlier call returns at once, with the result of the last one sent.
- In a local activity of a workflow, the call records nothing and returns `0`.

| Status | Name | Meaning | `cs_last_error` |
|---|---|---|---|
| 0 | `CS_OK` | Recorded. The workflow has not asked to cancel | unchanged |
| -4 | `CS_ERR_CANCELED` | The workflow asked to cancel. Every later heartbeat returns this too | `CS_CADENCE_CANCELED`, not retryable |
| -2 | `CS_ERR_CAP_DENIED` | The trigger is not `cadence`. Nothing was recorded | `CS_RUNTIME_CAPABILITY_DENIED`, not retryable |
| -1 | `CS_ERR_INVALID_ARG` | The details are not JSON or are outside the module's memory. Nothing was recorded | `CS_VALIDATION_FAILED`, not retryable |
| -3 | `CS_ERR_HOST_FAILURE` | Cadence refused the heartbeat or could not be reached, the invoker has no `cs_cadence_poller.cadence.addr`, or the invocation has no task token | `CS_CADENCE_HEARTBEAT_FAILED`, retryable |

After `-4`, clean up and call `cs_fail_last()`. The invocation ends with the error type `ActivityCanceled`, and Cadence records the activity as canceled. If you return from `handle` instead, the activity completes with your response. After any other failure the activity is still running, and you can continue.

```c
#include "cs_host.h"

static const uint8_t progress[] = "{\"step\":\"copying\"}";

/* One part of the work of the activity. */
static void copy_part(uint32_t part) { (void)part; }

uint64_t handle(const uint8_t *request, uint32_t request_len) {
	(void)request;
	(void)request_len;
	for (uint32_t part = 0; part < 1000; part++) {
		copy_part(part);
		if (cs_cadence_heartbeat(progress, sizeof progress - 1) == CS_ERR_CANCELED) {
			/* Remove what was copied, then end as canceled. */
			cs_fail_last(); /* does not return */
		}
	}
	return 0; /* an empty 200 completes the activity */
}
```

The C samples in this section leave out `cs_alloc`, which every module must export. [C and C++](#c-and-c) has a complete module.

### Starting and talking to workflows

Eight imports call the workflow API of Cadence. Each accepts its request as JSON. [Workflow Clients](Programming-Model-Workflow-Clients) describes the calls and all their fields.

| Import | Request | On status `0`, at `out` |
|---|---|---|
| `cs_cadence_start_workflow(req_ptr, req_len, out)` | `{domain, workflowId, workflowType, taskList, input, executionStartToCloseTimeoutSeconds, ...}` | `{"workflowId", "runId"}` |
| `cs_cadence_signal_workflow(req_ptr, req_len)` | `{domain, workflowId, runId, signalName, input}` | |
| `cs_cadence_signal_with_start_workflow(req_ptr, req_len, out)` | The fields of a start, plus `signalName` and `signalInput` | `{"workflowId", "runId"}` |
| `cs_cadence_query_workflow(req_ptr, req_len, out)` | `{domain, workflowId, runId, queryType, args}` | The bytes the workflow returned |
| `cs_cadence_cancel_workflow(req_ptr, req_len)` | `{domain, workflowId, runId, cause}` | |
| `cs_cadence_terminate_workflow(req_ptr, req_len)` | `{domain, workflowId, runId, reason, details}` | |
| `cs_cadence_describe_workflow(req_ptr, req_len, out)` | `{domain, workflowId, runId}` | The description, as JSON |
| `cs_cadence_workflow_result(req_ptr, req_len, out)` | `{domain, workflowId, runId, timeoutMs}` | The bytes the run completed with |

| Status | Cause |
|---|---|
| `1` | A query or a result with nothing in it |
| `-1` | The request is not JSON, or a field is missing or not valid |
| `-2` | The manifest does not list the domain, or the domain is no longer the tenant's |
| `-3` | Cadence refused or failed the call. `cs_last_error` shows which: `CS_ALREADY_EXISTS`, `CS_NOT_FOUND`, `CS_CADENCE_QUERY_FAILED`, `CS_CADENCE_WORKFLOW_FAILED`, `CS_CADENCE_UNAVAILABLE`, or `CS_RUNTIME_TIMEOUT` for a run still open when the wait for its result ended |

This module starts a run and returns its IDs:

```c
#include "cs_host.h"

static const uint8_t start[] = "{\"domain\":\"orders\",\"workflowId\":\"order-7\",\"workflowType\":\"OrderFlow\","
                               "\"taskList\":\"orders\",\"input\":{\"total\":7},\"executionStartToCloseTimeoutSeconds\":3600}";

uint64_t handle(const uint8_t *request, uint32_t request_len) {
	(void)request;
	(void)request_len;
	cs_buf run = {0, 0};
	if (cs_cadence_start_workflow(start, sizeof start - 1, &run) != CS_OK) {
		cs_fail_last(); /* does not return */
	}
	return cs_pack(cs_buf_ptr(run), run.len); /* {"workflowId":"order-7","runId":"..."} */
}
```

### Older imports

`cs_kv_get` and `cs_http_fetch` are the first forms of `cs_kv_get2` and `cs_http_fetch2`. They return the bytes packed as `(ptr << 32) | len`, and `0` for nothing, a refusal or a failure; only `cs_last_error` tells these apart. When the storage fails, `cs_kv_get` ends the invocation. Use the newer forms in new modules.

A module you have built keeps working. Sous adds imports to `cs-wasm@1` and never changes the ones it has.

## Memory and time

**Memory.** The module's linear memory can grow to the version's `memory_mb`. Publishing takes that number from `limits.memoryMb`, unless you set another one with `--memory-mb`. A `memory.grow` beyond the limit returns `-1`, and what follows depends on your code:

- If the module then traps, as most allocators do, the invocation fails with error type `MemoryLimitExceeded` and the message `the function used more memory than its limit of N MB`. The HTTP gateway returns `500 CS_RUNTIME_MEMORY_LIMIT`.
- If the module handles the refusal and returns a response, the invocation succeeds.
- If the module declares more initial memory than the limit, it fails the same way before `handle` runs.

By default each function runs in its own process. That process may use `memory_mb` plus 256 MB, which leaves room for wazero to compile and run the module. A process that passes this is stopped with the same error type.

**Time.** The module runs until the invocation's deadline, which comes from `limits.timeoutMs`. At the deadline Sous stops it, with status `timeout` and error type `Timeout`.

**Canceled calls.** When the client of a synchronous call disconnects, Sous stops the module at once, with status `error` and error type `Canceled`. A gateway request with an `Idempotency-Key` runs to its end even if its client disconnects.

**Output.** The response, the error message and the log are cut at the limits in `cs_invoker_pool.limits`: `max_result_bytes` (256 KiB by default), `max_error_bytes` (64 KiB) and `max_log_bytes` (1 MiB). A response that is too large loses the end of its body until the whole response, as JSON, fits.

## How an activation runs

Every activation gets a new instance of your module, with its own memory and globals. Nothing in memory survives from one activation to the next, even when the invoker reuses the process. Keep state in the key-value store.

What Sous does keep is the compiled code. The first activation of a module in a process compiles it, and later ones reuse the result.

```mermaid
sequenceDiagram
  participant S as Sous
  participant M as Your module

  S->>S: read the bundle, compile the module (first time only)
  S->>S: check the imports
  S->>M: new instance with its own memory
  S->>M: _initialize, _start (if exported)
  S->>M: cs_alloc(len), write the request
  S->>M: handle(req_ptr, req_len)
  M->>S: host call, such as cs_kv_get2
  S->>M: cs_alloc(len), write the result at out
  S-->>M: status
  M-->>S: response, packed (ptr, len)
  S->>M: cs_free (if exported)
  S->>S: close the instance
```

A step that fails ends the activation:

| Failure | Code |
|---|---|
| The bundle has no `module.wasm`, or its manifest is not valid | `CS_VALIDATION_MANIFEST_INVALID` |
| An import that is not allowed | `CS_RUNTIME_CAPABILITY_DENIED` |
| The memory limit | `CS_RUNTIME_MEMORY_LIMIT` |
| The deadline | `CS_RUNTIME_TIMEOUT` |
| Any other failure, such as a trap or a module that does not compile | `CS_RUNTIME_EXCEPTION` |

[Error Codes](Reference-Error-Codes) lists them all, with their HTTP statuses.

### Cold start

Compiling is most of the cost of a module's first activation, and it grows with the size of the module. As a measure, compiling a 215 KB module takes about 16 ms, and a later activation of it takes about 25 µs in the runtime's own benchmark.

To keep cold starts short, build a small module:

- **Rust:** build with `--release`. The template's `Cargo.toml` already optimizes for size, turns on link-time optimization and strips the module.
- **AssemblyScript:** use `--optimize --runtime stub`.
- **TinyGo:** use `-no-debug -opt=z`, and import few packages.

Two caches of the invoker matter to operators. `cs_invoker_pool.cache.code_bytes_max` (128 MiB by default) limits the compiled code in each process, shared with `cs-js`; a module counts four times its size. `cs_invoker_pool.cache.bundles_max` and `bytes_max` limit the bundles kept in memory, which saves reading them from CefasDB. When a cache drops a module, its next activation compiles it again.

## Other languages

Any compiler works if the module exports what [What a module exports](#what-a-module-exports) lists and imports only the `cs_*` functions. The three examples below read the counter `ctr:hits`. They use this manifest:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-wasm",
  "entry": "module.wasm",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 32, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"], "ops": ["get", "incr"] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1500 }
  }
}
```

Put `module.wasm` next to `manifest.json`, then test and deploy as in [Write your first function](#write-your-first-function). An offline `cs fn test` has no key-value store, so these examples fail there with their storage error. That shows that the module loads and runs. Add `--stack` to see the counter.

### C and C++

Clang compiles to `wasm32` directly. Apple's Clang does not have this target; install LLVM.

```bash
clang --target=wasm32 -O3 -nostdlib -Wl,--no-entry -I <sous-checkout>/spec/wasm -o module.wasm src/handler.c
```

`cs_host.h` marks the imports and the exports, so you need no export flags. There is no C library, so you supply the allocator. This one hands out a static array, which is enough because each activation starts with fresh memory:

```c
#include "cs_host.h"

static uint8_t heap[1 << 16];
static uint32_t next;

uint8_t *cs_alloc(uint32_t size) {
	if (size > sizeof heap - next) {
		return 0;
	}
	uint8_t *room = heap + next;
	next += (size + 7) & ~7u;
	return room;
}

void cs_free(uint8_t *ptr, uint32_t size) { (void)ptr; (void)size; }

static const uint8_t key[] = "ctr:hits";
static const uint8_t down[] = "{\"code\":\"STORE_DOWN\",\"message\":\"the counter cannot be read\",\"retryable\":true}";

uint64_t handle(const uint8_t *request, uint32_t request_len) {
	(void)request;
	(void)request_len;
	int64_t hits = 0;
	if (cs_kv_incr(key, sizeof key - 1, 1, 0, &hits) < 0) {
		cs_fail(down, sizeof down - 1); /* does not return */
	}
	cs_buf value = {0, 0};
	if (cs_kv_get2(key, sizeof key - 1, &value) == CS_OK) {
		cs_log_write(CS_LOG_INFO, cs_buf_ptr(value), value.len);
	}
	return cs_pack(cs_buf_ptr(value), value.len); /* the counter, as JSON */
}
```

The array must hold the request and every result of the activation: 64 KiB here. For more, use a freestanding allocator such as `walloc` or `dlmalloc`.

### TinyGo

Build with the target `wasm-unknown`:

```bash
tinygo build -target wasm-unknown -no-debug -opt=z -o module.wasm .
```

> **Note:** The targets `wasm` and `wasip1` do not work. Their modules import `fd_write` from `wasi_snapshot_preview1`, which Sous refuses.

Declare the host functions with `//go:wasmimport` and your exports with `//export`:

```go
package main

import "unsafe"

//go:wasmimport env cs_kv_get2
func csKVGet2(keyPtr *byte, keyLen uint32, out unsafe.Pointer) int32

//go:wasmimport env cs_fail_last
func csFailLast()

//export cs_alloc
func csAlloc(size uint32) *byte {
	return unsafe.SliceData(make([]byte, size))
}

//export handle
func handle(reqPtr *byte, reqLen uint32) uint64 {
	key := []byte("ctr:hits")
	var out [2]uint32 // the address of the value, then its length
	status := csKVGet2(unsafe.SliceData(key), uint32(len(key)), unsafe.Pointer(&out))
	if status < 0 {
		csFailLast() // does not return
	}
	if status == 1 { // the key has no value
		return 0 // an empty 200
	}
	return uint64(out[0])<<32 | uint64(out[1]) // the value is the response
}

func main() {}
```

This target never frees memory, so the bytes that `cs_alloc` returns stay valid until the activation ends.

### AssemblyScript

Install the compiler in the function's directory, and build:

```bash
npm install --save-dev assemblyscript
npx asc assembly/index.ts -o module.wasm --optimize --runtime stub --use abort=
```

- `--use abort=` is required. Without it, the module imports a function named `abort`, which Sous refuses.
- `--runtime stub` leaves out the garbage collector. The memory goes away with the activation, so most functions do not need one.

`assembly/index.ts`:

```ts
// Host imports, with the types of spec/wasm/cs_host.h.
@external("env", "cs_log_write")
declare function cs_log_write(level: i32, msg_ptr: usize, msg_len: u32): i32;

@external("env", "cs_kv_get2")
declare function cs_kv_get2(key_ptr: usize, key_len: u32, out: usize): i32;

@external("env", "cs_fail_last")
declare function cs_fail_last(): void;

// The host asks for memory here.
export function cs_alloc(size: u32): usize {
  return __new(size, idof<ArrayBuffer>());
}

// The buffer descriptor the host fills in: the address of the bytes, then their length.
const out = memory.data(8);

export function handle(_req_ptr: usize, _req_len: u32): u64 {
  const key = String.UTF8.encode("ctr:hits");
  const msg = String.UTF8.encode("reading counter");
  cs_log_write(0, changetype<usize>(msg), msg.byteLength);

  let value = "0";
  const status = cs_kv_get2(changetype<usize>(key), key.byteLength, out);
  if (status < 0) cs_fail_last(); // does not return
  if (status == 0) {
    value = String.UTF8.decodeUnsafe(load<u32>(out), load<u32>(out, 4));
  }

  const body = String.UTF8.encode(`{"statusCode":200,"body":"hits=${value}"}`);
  return ((<u64>changetype<usize>(body)) << 32) | (<u64>body.byteLength);
}
```

### Rust without the crate

You can also call the imports from Rust yourself. The crate type must be `cdylib`, and each export needs `#[no_mangle] pub extern "C"`.

`Cargo.toml`:

```toml
[package]
name        = "counter-reader"
version     = "0.1.0"
edition     = "2021"

[lib]
crate-type  = ["cdylib"]

[profile.release]
lto         = true
opt-level   = "z"
strip       = true
```

`src/lib.rs`:

```rust
use std::alloc::{alloc, dealloc, Layout};

/// The bytes the host answers (cs_buf): where they are and how many.
#[repr(C)]
struct CsBuf {
    ptr: u32,
    len: u32,
}

const CS_OK: i32 = 0;
const CS_NONE: i32 = 1;

#[link(wasm_import_module = "env")]
extern "C" {
    fn cs_log_write(level: i32, msg_ptr: *const u8, msg_len: u32) -> i32;
    fn cs_kv_get2(key_ptr: *const u8, key_len: u32, out: *mut CsBuf) -> i32;
    fn cs_fail(failure_ptr: *const u8, failure_len: u32) -> !;
}

#[no_mangle]
pub extern "C" fn cs_alloc(size: u32) -> *mut u8 {
    let layout = Layout::from_size_align(size as usize, 1).unwrap();
    unsafe { alloc(layout) }
}

#[no_mangle]
pub extern "C" fn cs_free(ptr: *mut u8, size: u32) {
    let layout = Layout::from_size_align(size as usize, 1).unwrap();
    unsafe { dealloc(ptr, layout) }
}

fn pack(ptr: *const u8, len: u32) -> u64 {
    ((ptr as u32 as u64) << 32) | len as u64
}

#[no_mangle]
pub extern "C" fn handle(_req_ptr: *const u8, _req_len: u32) -> u64 {
    let key = b"ctr:hits";
    let msg = b"reading counter";
    unsafe { cs_log_write(0, msg.as_ptr(), msg.len() as u32) };

    let mut out = CsBuf { ptr: 0, len: 0 };
    let value = match unsafe { cs_kv_get2(key.as_ptr(), key.len() as u32, &mut out) } {
        CS_OK => {
            let bytes = unsafe { std::slice::from_raw_parts(out.ptr as *const u8, out.len as usize) };
            String::from_utf8_lossy(bytes).into_owned()
        }
        CS_NONE => "0".to_string(),
        _ => {
            // A refusal or a failure of the storage: cs_last_error says which.
            let failure = br#"{"code":"COUNTER_UNREADABLE","message":"the counter cannot be read","retryable":true}"#;
            unsafe { cs_fail(failure.as_ptr(), failure.len() as u32) }
        }
    };

    let body = format!(r#"{{"statusCode":200,"body":"hits={}"}}"#, value);
    let bytes = body.into_bytes();
    let buf = cs_alloc(bytes.len() as u32);
    unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), buf, bytes.len()) };
    pack(buf, bytes.len() as u32)
}
```

```bash
cargo build --release --target wasm32-unknown-unknown
cp target/wasm32-unknown-unknown/release/counter_reader.wasm module.wasm
```

The log has `[info] reading counter`, and the response body is `hits=<value>`.

## Limitations

- **No WASI.** A module has no standard input or output, files, sockets or processes. Emscripten output does not run either, because its glue code imports functions of its own from `env`.
- **No threads or shared memory.** A module that uses them does not compile.
- **WebAssembly 2.0 only.** Bulk memory, multi-value, reference types, sign extension, non-trapping float-to-int conversion and 128-bit SIMD work. Newer proposals do not.
- **32-bit memory only.** Pointers and lengths are `i32`.
- **Host calls block.** The module waits for each call to finish. Several activations can run at the same time, each with its own instance.
- **No streaming.** The response is one block of bytes.
- **No random numbers.** No import provides random bytes.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `no module.wasm in .` from `cs`, or `bundle missing module.wasm` | The compiled module is not in the function's directory under that name | Copy the compiler's output to `module.wasm` |
| `forbidden import: import "fd_write" from module "wasi_snapshot_preview1" is not allowed` | The module was built for WASI | Rust: `--target wasm32-unknown-unknown`. TinyGo: `-target wasm-unknown` |
| `forbidden import: host function "abort" is not allowed` | AssemblyScript added its `abort` import | Add `--use abort=` |
| `forbidden import: importing memory is not allowed` | The compiler was told to import the memory | Remove `--import-memory` (`wasm-ld`) or `--importMemory` (`asc`) |
| `guest does not export cs_alloc` | The export is missing | Export it: `#[no_mangle] pub extern "C" fn cs_alloc` in Rust, `export function cs_alloc` in AssemblyScript, `//export cs_alloc` in TinyGo |
| `guest does not export memory` | The memory is not exported | Remove `--noExportMemory` (`asc`), or pass `-Wl,--export-memory` to Clang |
| `the function used more memory than its limit of N MB` | The module asked for more than `memory_mb` and then failed, or declares more initial memory than that | Publish with a larger `limits.memoryMb`, lower the initial memory when you link, or handle a failed `memory.grow` |
| `compile: ...` | The module is not valid, or uses a feature outside WebAssembly 2.0. The rest of the message is wazero's error | Rebuild without that feature |
| The first activation became much slower | The module grew, often because of a debug build | Check with `wc -c module.wasm`, and build with release options |
| A stored value is gone later | A small `ttl_seconds` expired, or the write failed and the module ignored the status | Check the TTL and the status of `cs_kv_set`. A refused prefix returns `-2`, and `cs_last_error` says `kv prefix not allowed` |
| HTTP fetch returns `-2` for a host in `allowHosts`, with `private ip denied` | The name resolves to a private address, which is always refused | Reach the service through a public address |
| Key-value, codeQ, HTTP and Cadence calls fail with `-3` in `cs fn test` | The run is offline | Add `--stack <file> --tenant <tenant>` |
| The response is `200` when you wanted another status | The bytes are not JSON, or the JSON has no numeric `statusCode` | Return `{"statusCode":418,"headers":{},"body":"teapot"}` |

## Next steps

- [HTTP](Event-Sources-HTTP): the event that a gateway request gives your function.
- [Host Contract](Reference-Host-Contract): every event, call and error code, for all runtimes.
- [Retries](Managing-Functions-Retries): what happens when queued work fails.
- [Local Test](Development-Tools-Local-Test): test against the services of a stack.
- [Parity Harness](Development-Tools-Parity-Harness): the tests that keep the three runtimes alike.
