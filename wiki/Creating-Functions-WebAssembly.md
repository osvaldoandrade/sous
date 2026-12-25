# Creating Functions: WebAssembly (cs-wasm)

`cs-wasm` is the WebAssembly runtime for Sous. It is implemented on top of [wazero](https://github.com/tetratelabs/wazero), a pure-Go WebAssembly runtime that requires no CGo, no external Wasmtime binary, and no system-installed `wasi-libc`. The runtime is part of `cs-server` and of the local CLI; nothing has to be installed on the host to publish or execute a `.wasm` module. The adapter source lives at `internal/runtime/wasm/runner.go`, the host ABI definitions at `internal/runtime/wasm/abi.go`, and the host-import bridge at `internal/runtime/wasm/host.go`.

The guest module runs in a Go process: by default a function process of its own, which the invoker starts from `cs-server` and which runs only this version of this function; with `cs_invoker_pool.isolation.mode: none`, inside the invoker. wazero compiles the publisher's `module.wasm` into a wazero-internal IR on first load; every activation instantiates it afresh, with linear memory bounded by the version's memory limit, and closes the instance at its end. Because wazero is embedded — not forked — `cs-wasm` starts no subprocess of its own and has no shared-state surface; in a function process, its `cs_kv_*` and `cs_codeq_publish` calls cross a pipe to the invoker. Wall time is enforced through wazero's `CloseOnContextDone` wiring against a `context.WithDeadline` set to the deadline of the invocation (`request.DeadlineMS`, or now plus `manifest.limits.timeoutMs` when the request carries none); a module that runs into it ends with status `timeout` and error type `Timeout`. The same wiring stops a module whose caller went away: when the client of a synchronous invocation disconnects, the context is cancelled and wazero closes the module without waiting for the deadline. The cs-wasm adapter records that as cs-js does: status `error`, error type `Canceled`. A request to the HTTP gateway that carries an `Idempotency-Key` runs to its end even when its client disconnects. Linear memory is limited to the version's `memory_mb` (from `limits.memoryMb`), in both isolation modes; see [Memory model](#memory-model).

`cs-wasm` is the only Sous runtime in which the publisher chooses the source language. Anything that targets `wasm32-unknown-unknown` and imports nothing but the `cs_*` host functions — Rust, AssemblyScript, TinyGo, C/C++ through Clang's `wasm32` target, Zig — produces a module the runtime can execute. Emscripten output does not, because its glue code imports functions of its own from `env`. Sous deliberately chose wazero over Wasmtime so the binary stays embeddable and trivially cross-compilable; the tradeoff is that **WASI is not registered**. Guests cannot resolve `wasi_snapshot_preview1` imports, which means they cannot read `stdin`, write `stdout`, open files, spawn processes, or call sockets even by name. The capability surface is the cs.* host module described under [Concepts Capabilities and Isolation](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities); a guest that imports anything else fails to instantiate with `CS_RUNTIME_CAPABILITY_DENIED` before its first instruction runs.

## Guest ABI

The runtime expects a small, declarative export surface. Every contract below is enforced by `internal/runtime/wasm/runner.go`; missing exports either fail the activation (when required) or take a documented default (when optional). `spec/wasm/cs_host.h` declares the whole ABI in C — the imports with their types, the exports a module provides, the statuses and the constants — and the tests of `internal/runtime/wasm` keep it in step with the runtime, so a guest in C includes it and a guest in another language transcribes it.

Required exports:

- `memory` — the guest's linear memory, exported by the WebAssembly module. The host reads and writes through it; there is no shared host-side buffer.
- `cs_alloc(size: i32) -> i32` — a guest-side allocator the host calls whenever it needs to hand bytes back to the guest. The host calls `cs_alloc` before staging the request payload and before producing any output buffer from a host import (`cs_kv_get2`, `cs_http_fetch2`, `cs_last_error` and the others that answer bytes).
- `handle(req_ptr: i32, req_len: i32) -> i64` — the entry point. The host writes the JSON-encoded request into linear memory, then calls `handle` with the offset and length. The function returns an `i64` that packs `(ptr << 32) | len` for a response buffer inside guest memory.

Optional exports:

- `cs_free(ptr: i32, size: i32)` — called by the host after it has consumed the response buffer the guest returned. Modules that do not export `cs_free` simply leak the response buffer for the duration of the activation; that is harmless because the wazero runtime is torn down when `Execute` returns.
- `_initialize` and `_start` — AssemblyScript and TinyGo emit these to wire up language-level runtime state. The host calls them in that order if present, before calling `handle`. Errors from either trap the activation.

The request document the host stages in linear memory has the shape:

```json
{
  "event": <publisher-supplied JSON>,
  "ctx": {
    "activation_id": "uuid",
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

`ctx.trigger.type` is one of `http`, `api`, `schedule`, `subscription` or `cadence`. `ctx.trigger.source` is an object that says where the invocation came from; every runtime passes the same one. For example, a scheduled invocation carries `schedule_name` and `tick_id`, a message of a subscription carries `binding`, `topic`, `envelope_id` and `delivery`, and queued work that may be retried carries `attempt` (and `retry_of` from the second attempt on). The keys per trigger are listed in [Creating Functions: JavaScript](Creating-Functions-JavaScript#the-ctx-object).

The `handle` return value follows the rule every runtime keeps (`runtime.ResponseOf`, the `response` of the [host contract](Reference-Host-Contract#response)):

- A return of `0`, of no bytes, or of the JSON `null` is equivalent to `{"statusCode":200,"headers":{},"body":""}`. Guests that already produced their entire output via host calls (e.g. by publishing to codeQ and returning nothing) take this path.
- A non-zero return packs `(ptr, len)`. The host reads the bytes and decodes them as JSON. An object whose `statusCode` is a number is a [FunctionResponse](Reference-Schemas) envelope (`{"statusCode","headers","body","isBase64Encoded"}`): `statusCode` must be an integer from 100 to 599, `headers` an object of strings and `body` a string, or the invocation fails with `ValidationError`; other fields are dropped.
- Any other JSON value — an object without a numeric `statusCode`, an array, a string, a number — answers `200` with the value as JSON in the body and `content-type: application/json`.
- Bytes that are not JSON are the body as they are, with `200 OK` and no headers. This lets guests in languages without a JSON encoder produce plain-text responses.

When `handle` is absent and only `_start` is exported, the runtime synthesises a `200 OK` with an empty body. This is the documented escape hatch for purely side-effectful modules.

## Memory model

`cs-wasm` operates on linear memory only. There is no shared memory, no `memory.atomic.*` family, and no thread-creation surface; the guest is single-threaded by construction. The host's interaction with guest memory is mediated through a single `api.Memory` handle, and every byte that crosses the boundary is copied: the host does not retain references to guest memory across boundary transitions, which is important because `memory.grow` can invalidate the underlying buffer.

Allocations are guest-side. The host owns no heap inside guest memory. When the host needs to hand bytes to the guest — the initial request, or a value returned from `cs_kv_get2`, or an envelope returned from `cs_http_fetch2` — it calls the guest's exported `cs_alloc(size)` and writes the bytes into the returned pointer. This keeps the ABI symmetric and the host stateless with respect to guest memory: the guest controls its own allocator (typically the language's default allocator: Rust's `alloc::alloc`, AssemblyScript's `__new`, TinyGo's runtime allocator).

The maximum payload size that can cross the boundary in either direction is `math.MaxUint32` (4 GiB) because the ABI uses i32 pointers and lengths. In practice, the runtime caps the result via `maxResultBytes` (default 256 KiB; the end of the body is cut until the response, encoded as JSON, fits), error bytes via `maxErrorBytes` (default 64 KiB), and log bytes via `maxLogBytes` (default 1 MiB).

Linear memory is limited exactly, in both isolation modes (`internal/runtime/wasm/memory.go`). The limit is the version's `memory_mb`, which publish takes from `manifest.limits.memoryMb` (16..4096) unless the publish request sets it. The host hands the module its memory and no more than the limit: a `memory.grow` beyond it answers -1, as the WebAssembly specification allows a host to do. What happens then is up to the module's code:

- A module that fails after the refusal — most allocators trap — fails with status `error`, error type `MemoryLimitExceeded` and the message `the function used more memory than its limit of N MB`, whatever the trap says. The HTTP gateway answers `500 CS_RUNTIME_MEMORY_LIMIT`.
- A module that handles the refusal and goes on to answer has not failed.
- A module that declares more initial memory than the limit cannot be instantiated and fails the same way, before `handle` runs.

In a function process, a guard also holds the whole process to `memory_mb` plus 256 MB, for what wazero needs to compile and run the module; a process past that is ended with the same error type.

The `ReadMemory` helper in `internal/runtime/wasm/abi.go` always defensively copies the bytes it returns. The rationale is that the wasm spec permits a `memory.grow` call between the host's `Memory.Read` and the host's first use of the returned slice; a growth reallocates the underlying buffer and invalidates the slice. Sous chose correctness over micro-optimisation here: every host-side use of guest data sees a stable Go-owned slice. The cost is one allocation and one `copy` per crossing, which is negligible relative to the JSON marshal/unmarshal pass that surrounds it.

The `WriteToGuest` helper performs the inverse: it calls `cs_alloc` for `len(data)`, writes the bytes via `Memory.Write`, and returns the packed `(ptr, len)` pair. The host-to-guest direction is single-shot — there is no incremental writer — so the guest's allocator must be able to satisfy the largest single request the function will ever receive. For most functions this is the request envelope itself, which the manifest's KV / event size budget already bounds.

The ABI deliberately uses i32 (not i64) for pointers and lengths. wazero supports 32-bit linear memory only (the wasm64 proposal has not stabilised), and an i32 pointer is the natural fit. The 4 GiB upper bound has never been hit in practice; the version's `memory_mb` limit, at most 4096 MB, comes first.

## Host imports

The guest may import functions only from the wasm module named `env`. Any other module name — `wasi_snapshot_preview1`, `wasi`, `cs`, the empty string — fails the instantiation check in `validateImports`. Within `env`, the allowlist is the `cs_*` host functions described below (`wasm.Imports`), which `spec/wasm/cs_host.h` declares. Imported memories, tables, or globals are also rejected.

| Import (in `env`)    | Signature                                                   | Returns                                          |
| -------------------- | ----------------------------------------------------------- | ------------------------------------------------ |
| `cs_log_write`       | `(level: i32, msg_ptr: i32, msg_len: i32)`                  | `i32 status`                                     |
| `cs_kv_get2`         | `(key_ptr: i32, key_len: i32, out: i32)`                    | `i32 status`; the value at `out`                 |
| `cs_kv_set`          | `(key_ptr, key_len, val_ptr, val_len, ttl_seconds: i32)`    | `i32 status`                                     |
| `cs_kv_del`          | `(key_ptr: i32, key_len: i32)`                              | `i32 status`                                     |
| `cs_kv_incr`         | `(key_ptr, key_len: i32, by: i64, ttl_seconds: i32, sum: i32)` | `i32 status`; the sum, an `i64`, at `sum`     |
| `cs_kv_set_if`       | `(key_ptr, key_len, val_ptr, val_len, condition, expected_ptr, expected_len, ttl_seconds: i32)` | `i32 status` |
| `cs_codeq_publish`   | `(topic_ptr, topic_len, payload_ptr, payload_len: i32)`     | `i32 status`                                     |
| `cs_http_fetch2`     | `(req_ptr: i32, req_len: i32, out: i32)`                    | `i32 status`; the response at `out`              |
| `cs_env_get`         | `(name_ptr: i32, name_len: i32, out: i32)`                  | `i32 status`; the secret at `out`                |
| `cs_env_list`        | `(out: i32)`                                                | `i32 status`; the names at `out`                 |
| `cs_last_error`      | `(out: i32)`                                                | `i32 status`; the last failure at `out`          |
| `cs_invoke`          | `(req_ptr: i32, req_len: i32, out: i32)`                    | `i32 status`; the answer of the function at `out` |
| `cs_cadence_heartbeat` | `(details_ptr: i32, details_len: i32)`                    | `i32 status`                                     |
| `cs_cadence_start_workflow` | `(req_ptr: i32, req_len: i32, out: i32)`             | `i32 status`; the run at `out`                   |
| `cs_cadence_signal_workflow` | `(req_ptr: i32, req_len: i32)`                      | `i32 status`                                     |
| `cs_cadence_signal_with_start_workflow` | `(req_ptr: i32, req_len: i32, out: i32)` | `i32 status`; the run at `out`                   |
| `cs_cadence_query_workflow` | `(req_ptr: i32, req_len: i32, out: i32)`             | `i32 status`; the answer of the workflow at `out` |
| `cs_cadence_cancel_workflow` | `(req_ptr: i32, req_len: i32)`                      | `i32 status`                                     |
| `cs_cadence_terminate_workflow` | `(req_ptr: i32, req_len: i32)`                   | `i32 status`                                     |
| `cs_cadence_describe_workflow` | `(req_ptr: i32, req_len: i32, out: i32)`          | `i32 status`; the description at `out`           |
| `cs_cadence_workflow_result` | `(req_ptr: i32, req_len: i32, out: i32)`            | `i32 status`; the result of the run at `out`     |
| `cs_fail`            | `(failure_ptr: i32, failure_len: i32)`                      | does not return                                  |
| `cs_fail_last`       | `()`                                                        | does not return                                  |
| `cs_kv_get`          | `(key_ptr: i32, key_len: i32)`                              | `i64 packed (ptr, len)`, of the first ABI        |
| `cs_http_fetch`      | `(req_ptr: i32, req_len: i32)`                              | `i64 packed (ptr, len)`, of the first ABI        |

Conventions:

- Pointers and lengths are `i32` values measured in bytes. Strings are UTF-8.
- Every call but `cs_fail` and `cs_fail_last`, which do not return, and the two of the first ABI returns an `i32` status: `0` when it succeeded, `1` when it succeeded with nothing to answer, a negative value when it failed. `cs_last_error` says why the last call that failed did.
- A call that answers bytes takes one more argument, `out`: the address of a buffer descriptor, 8 bytes that hold two little-endian `u32`, the address of the bytes and their length (`cs_buf`). The host checks `out` before the call does anything: `0`, or 8 bytes beyond the memory of the module, fail the call with `-1`, and nothing happens. On status `0` the host has called the guest's `cs_alloc(len)`, copied the bytes there and written their address and length at `out`; an answer of no bytes is `{0, 0}`, without a call to `cs_alloc`. On any other status the descriptor is `{0, 0}`. The bytes belong to the guest, which frees them with its own allocator.
- When `cs_alloc` answers `0`, or room beyond the memory of the module, the call fails with `-1`; when `cs_alloc` traps, the invocation ends, as on any trap of the module.
- `cs_kv_get` and `cs_http_fetch` are the calls of the first ABI: they answer bytes as an `i64` that packs `(ptr << 32) | len`, and `0` means "no payload" — there was nothing to return, the call was refused or it failed; `cs_last_error` says which. `cs_kv_get` and `cs_http_fetch` stay for the modules built against them (see [Versions of the ABI](#versions-of-the-abi)); new modules use `cs_kv_get2` and `cs_http_fetch2`.

The status codes are defined in `internal/runtime/wasm/abi.go` (`wasm.Statuses` lists them by the names below):

| Value | Constant               | Name                  | Meaning                                              |
| ----- | ---------------------- | --------------------- | ---------------------------------------------------- |
|  0    | `StatusOK`             | `CS_OK`               | The call succeeded.                                  |
|  1    | `StatusNone`           | `CS_NONE`             | The call succeeded with nothing to answer: the key has no value, the version has no such secret, the condition of `cs_kv_set_if` did not hold and nothing was written, a workflow answered a query, or completed, with nothing, or no call failed yet. |
| -1    | `StatusErrInvalidArg`  | `CS_ERR_INVALID_ARG`  | Bytes out of the memory of the module, a result the module has no room for, or `CS_VALIDATION_FAILED`. |
| -2    | `StatusErrCapDenied`   | `CS_ERR_CAP_DENIED`   | Refused: `CS_RUNTIME_CAPABILITY_DENIED` or `CS_EGRESS_DENIED`. |
| -3    | `StatusErrHostFailure` | `CS_ERR_HOST_FAILURE` | Anything else, such as a failure of the storage, of codeQ or of a request. |
| -4    | `StatusErrCanceled`    | `CS_ERR_CANCELED`     | The workflow asked to cancel the Cadence activity the invocation runs: `CS_CADENCE_CANCELED`, which `cs_cadence_heartbeat` alone answers. |

### Errors

`cs_last_error(out)` answers the last failure of a host call in this invocation, as JSON in the error model of the [host contract](Reference-Host-Contract#host-calls): the code of the platform, what happened, and whether making the call again may succeed.

```json
{ "code": "CS_STORAGE_UNAVAILABLE", "message": "CefasDB is not ready", "retryable": true }
```

A failure that carries the failure a function chose — a function `cs_invoke` called that failed on purpose — has it as `functionError`, with that function's own word on retrying (see [Calling another function](#calling-another-function)). It returns `1` and `{0, 0}` when no call failed yet. A call that succeeds leaves the last failure as it was, as `errno` does, so a guest reads it right after the call whose status was negative. The code is the one the host gives the failure in every runtime: a failure that the service behind a call reports without a code of the platform has the code of the failure of that call, as in cs-js — `CS_STORAGE_READ_FAILED` for `cs_kv_get2`, `CS_STORAGE_WRITE_FAILED` for `cs_kv_set`, `cs_kv_del`, `cs_kv_incr` and `cs_kv_set_if`, `CS_CODEQ_PUBLISH_FAILED` for `cs_codeq_publish`, `CS_HTTP_FETCH_FAILED` for `cs_http_fetch2`, `CS_INVOKER_UNAVAILABLE` for `cs_invoke`, `CS_CADENCE_HEARTBEAT_FAILED` for `cs_cadence_heartbeat`, `CS_CADENCE_UNAVAILABLE` for the imports that start and talk to workflows — and `CS_INTERNAL` is left for an error nothing gave a code to (see the [host contract](Reference-Host-Contract#host-calls)). An argument the host cannot take is `CS_VALIDATION_FAILED`. `cs_last_error` itself does not change the last failure, even when it fails.

### Failing on purpose

`cs_fail(failure_ptr, failure_len)` fails the invocation with a failure the module chose, given as JSON in the shape of the [host contract](Reference-Host-Contract#failures-a-function-chooses), and does not return: what the module would do after it never happens.

```json
{ "code": "CARD_DECLINED", "message": "the card was declined", "retryable": false }
```

The invocation fails as an `Exception` whose error carries `code`, `message` and `retryable`, as a failure a function chooses does in every runtime: queued work honours `retryable` (see [Retries](Managing-Functions-Retries#what-counts-as-a-failure)), and the message has the version's secrets replaced by `[redacted]`. `retryable` may be left out, which leaves the decision to the retry policy. A code is a letter followed by up to 63 letters, digits, `_`, `.` or `-`, and codes that start with `CS_` are the platform's. A failure `cs_fail` cannot take — a code of the platform, no code, bytes that are not JSON or that are out of the memory of the module — ends the invocation all the same, as an `Exception` with no code whose message starts with `CS_VALIDATION_FAILED` and says why. Everything else the module answers keeps the [response rule](#guest-abi): a JSON object with an `error` field is an answer like any other, not a failure. Declare `cs_fail` as a function that does not return (`__attribute__((noreturn))` in C, `-> !` in Rust).

`cs_fail_last()` fails the invocation with the last failure of a host call, the one `cs_last_error` answers, as an error the module did not handle: as a cs-js function fails that lets a `CsError` of the platform through, and a cs-python function that lets `cs.HostError` through. The invocation has the type and the code that error resolves to — `EgressDenied` and `CS_EGRESS_DENIED` for a refusal of the egress policy, `ActivityCanceled` and `CS_CADENCE_CANCELED` for the cancellation a [heartbeat](#heartbeats) reported, an `Exception` resolved to `CS_RUNTIME_EXCEPTION` otherwise — its text, `CODE: what happened`, as the message, and no code of the function, unless the error is that of a function `cs_invoke` called that failed on purpose: then it has that function's code and word on retrying. It does not return. Before any call failed, it ends the invocation with `CS_VALIDATION_FAILED`. It is the way a module lets an error of the platform through, which `cs_fail` does not take; a module built before it, which does not import it, sees nothing change.

### Versions of the ABI

A module keeps working with the imports it was built against: cs-wasm adds imports and does not change those it has, so the runtime stays `cs-wasm@1` of the host contract. A WebAssembly module names each import it needs with its type, and wazero refuses a module whose import has another type than the host's; changing the type of `cs_kv_get` would have made every module that imports it fail to instantiate. So `cs_kv_get` and `cs_http_fetch` keep their packed answer, `0` for nothing, a refusal and a failure alike, and `cs_kv_get` still ends the invocation when the storage fails. The calls with a status are new imports beside them, `cs_kv_get2` and `cs_http_fetch2`; a module built against the first ABI never imports them, and nothing it sees changes, except that `cs_last_error`, which it does not import either, could tell it why a call failed.

### Logging

`cs_log_write(level, msg_ptr, msg_len)` writes a single line to the activation's log buffer. The level encoding is numeric so the ABI stays language-neutral: `0` is info, `1` is warn, `2` is error (`CS_LOG_INFO`, `CS_LOG_WARN`, `CS_LOG_ERROR`), any other value is treated as info. The host prepends the level token (e.g. `[info]`) and persists the line into the activation record. The log buffer is bounded by `maxLogBytes`; once the cap is reached, further writes are silently truncated and `ExecutionOutput.Truncated` is set.

The host does not interpret the message bytes — they are treated as opaque UTF-8 and recorded verbatim as the message of the line `[level] message`, with one exception: every value of the version's secrets is replaced by `[redacted]` in the log lines and in the error, by the host of the invocation (`runtime.Host`) and again by the invoker before the activation is recorded. In a function process each line reaches the invoker as it is written, so the lines of a module that was ended at a limit are kept. Guests that want structured logging are expected to emit JSON themselves, the same way cs-js guests would call `cs.log.info(JSON.stringify({event:"hit",count:1}))`. The activation log line format is the one of every runtime (see the [host contract](Reference-Host-Contract#host-calls)): `cs.log.info("reading counter")` in cs-js and `cs_log_write(0, "reading counter")` here both write `[info] reading counter`, so downstream log consumers (the activation viewer, audit pipelines) need not branch on the runtime identifier.

### KV access

`cs_kv_get2(key_ptr, key_len, out)` reads the key from guest memory, consults the manifest's KV allowlist, and — on success — writes the stored bytes into a fresh guest allocation, described at `out`. It returns `0` with the value, `1` when the key has no value, `-2` when the manifest does not grant the read, and `-3` when the storage cannot be read; the invocation goes on, and `cs_last_error` says what failed (`CS_STORAGE_UNAVAILABLE`, `CS_STORAGE_READ_FAILED`, retryable). In cs-js, a denied or failed `cs.kv.get` throws instead.

`cs_kv_get(key_ptr, key_len)`, of the first ABI, returns the packed `(ptr, len)` of the value, or `0` when the key is absent or the call was denied; the guest tells these apart only through `cs_last_error`. When the database cannot be read, the invocation ends with an error, so that a guest of the first ABI never takes a failed read for a missing key.

`cs_kv_set(key_ptr, key_len, val_ptr, val_len, ttl_seconds)` stores `value` under `key` with an optional TTL. A TTL of `0` means "no expiry". The return is an `i32` status. The host validates the op against `manifest.capabilities.kv.ops` and the key against the prefix allowlist before it stores the value in [CefasDB](Enabled-Services-CefasDB). A value can have up to 3.5 MiB. There are no transactions: a get followed by a set is not atomic; the two calls below are.

`cs_kv_del(key_ptr, key_len)` removes `key` if it exists. The return is an `i32` status.

`cs_kv_incr(key_ptr, key_len, by, ttl_seconds, sum)` adds `by`, an `i64`, to the integer under the key, `0` when it has none, stores the sum as a JSON integer and writes it at `sum` as a little-endian `i64`, atomically: of increments at once, each counts. A module passes `by` itself, `1` to count; `0` reads a counter, and a negative `by` subtracts. `ttl_seconds`, when positive, is how long a key it creates lives; a key that has a value keeps its expiry, so a counter with a lifetime counts in a fixed window. A value that is not a JSON integer, or a number beyond 2^53-1 either way, fails with `-1` (`CS_VALIDATION_FAILED`); a key that kept changing until the storage gave up fails with `-3` (`CS_STORAGE_CAS_FAILED`, retryable). The op is `incr`.

`cs_kv_set_if(key_ptr, key_len, val_ptr, val_len, condition, expected_ptr, expected_len, ttl_seconds)` stores the value only where the condition holds, atomically, and returns `0` when it wrote and `1` when the condition did not hold. `condition` `0` (`CS_KV_IF_ABSENT`) writes where the key has no value, which with a `ttl_seconds` is a lock that expires, and does not read the expected bytes; `1` (`CS_KV_IF_EQUALS`) writes where the key holds a value equal to the expected bytes, compared as JSON (the order of the keys of an object, the spaces and the way a number is written do not matter), which is a compare-and-swap. Any other condition fails with `-1`. The op is `setIf`.

The value bytes the host stores are exactly what the guest wrote — there is no implicit JSON encoding, no UTF-8 validation, no length-prefix wrapping. A guest that wants to round-trip structured data is expected to serialise on write and deserialise on read. Most guests serialise as JSON because the cs-js runtime's `cs.kv` API does the same, and parity fixtures expect JSON bytes on the wire; non-JSON encodings are accepted but cannot be inspected by tooling that assumes JSON.

The TTL is in seconds, not milliseconds, to match the cs-js `ttlSeconds` field. A TTL of `0` or negative is treated as "no expiry" by the provider. The minimum effective TTL is one second; sub-second precision is not exposed.

### codeQ publish

`cs_codeq_publish(topic_ptr, topic_len, payload_ptr, payload_len)` publishes a message to a [codeQ](Enabled-Services-codeQ) topic. The host first checks the topic against `manifest.capabilities.codeq.publishTopics` (with `*` wildcard suffix supported), then tries to decode the payload bytes as JSON. If the bytes are valid JSON the decoded value is forwarded as-is; otherwise the bytes are forwarded as a string, which lets guests written without a native JSON encoder still publish a readable message. The return is an `i32` status.

### Secrets

`cs_env_get(name_ptr, name_len, out)` answers the value of a secret the version's configuration names (`config.secrets`), which the invoker fetched from the secret provider when the invocation started: status `0` with the value at `out` (`{0, 0}` for an empty value), or `1` for a name the version does not have, so that a module tells a missing secret from an empty one, as `cs.env.get` in cs-js does with `null`. `cs_env_list(out)` answers the names of the secrets, sorted, as a JSON array such as `["API_KEY","TOKEN"]`, without their values. Neither needs a capability of the manifest. A value a module logs, or puts in the message of a failure, is replaced by `[redacted]`, as in every runtime.

### HTTP fetch

`cs_http_fetch2(req_ptr, req_len, out)` reads a JSON document with the shape:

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

The host parses the URL, checks the hostname against `manifest.capabilities.http.allowHosts`, and refuses RFC1918 / loopback addresses unless the runner's `allowPrivateIPCheck` is turned off, which only Go code that builds a runner (tests) can do. The effective timeout is `min(req.timeoutMs, manifest.capabilities.http.timeoutMs)`, and the request ends at the function's deadline in any case; the HTTP client has no timeout of its own. The response envelope follows the cs-js shape verbatim:

```json
{
  "status": 200,
  "headers": { "content-type": "text/plain" },
  "body": "base64...",
  "isBase64Encoded": true
}
```

On status `0` the JSON-encoded envelope is in a fresh guest allocation, described at `out`. A request that is not JSON fails with `-1`, a host the manifest or the egress policy refuses with `-2`, and a request that cannot be completed with `-3` (`CS_HTTP_FETCH_FAILED`, retryable). `cs_http_fetch(req_ptr, req_len)`, of the first ABI, takes the same request and returns the packed `(ptr, len)` of the envelope, or `0` for any failure.

### Calling another function

`cs_invoke(req_ptr, req_len, out)` calls another function of the tenant and waits for its answer, as `cs.invoke` does in cs-js. The request is a JSON document:

```json
{ "ref": "billing/charge@prod", "event": { "amount": 7 }, "timeoutMs": 2000 }
```

`ref` is `function`, `namespace/function`, and `@alias` or `@version` after it; the function must be listed in the manifest's `capabilities.invoke.functions`. `event` is any JSON value and `timeoutMs`, optional, shortens the called function's timeout. The answer is what the function answered under the response rule, with the activation that ran it:

```json
{ "activationId": "...", "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"total\":42}", "isBase64Encoded": false }
```

On status `0` that JSON is in a fresh guest allocation, described at `out`. It is an HTTP response by the response rule, so a module may answer it from `handle` as its own response: the answer of a function with any status, `500` among them, is a result. A call that is refused or fails returns a negative status and leaves `out` `{0, 0}`: `-2` for a function the manifest does not list, `-1` for a request that is not JSON or a ref that cannot be read, `-3` for a ref that names nothing (`CS_NOT_FOUND`), a function that failed (`CS_INVOKE_FAILED`) or ran out of time (`CS_RUNTIME_TIMEOUT`), a chain of calls past the depth limit, or no room for the call now. `cs_last_error` says which. When the called function failed with a code it chose, the last failure carries that failure as `functionError`, with that function's own word on retrying; `retryable` stays what the contract says of `CS_INVOKE_FAILED`, as in cs-js:

```json
{ "code": "CS_INVOKE_FAILED", "message": "cs.invoke: billing/charge@prod failed (activation ...): CARD_DECLINED: the card was declined", "retryable": false,
  "functionError": { "code": "CARD_DECLINED", "message": "the card was declined", "retryable": false } }
```

A module that does not handle the failure fails with it through `cs_fail_last`, with the called function's code and word on retrying, as a cs-js function that does not catch the error does; `functionError` has the shape `cs_fail` takes, for a module that fails with the called function's failure as its own. How the called function runs, and the limits of the call, are in [Calling another function](Reference-Host-Contract#calling-another-function).

### Heartbeats

`cs_cadence_heartbeat(details_ptr, details_len)` records a heartbeat of the Cadence activity the invocation runs, as `cs.cadence.heartbeat` does in cs-js and cs-python (see [Heartbeats](Event-Sources-Cadence-Activities#heartbeats)). The details are the progress Cadence shows for the pending activity: any JSON value, which the host records as JSON, compact and with the keys of its objects in order, as it records those of the other runtimes. No bytes, and the JSON `null`, record none. A module that runs longer than the heartbeat timeout of its activity calls it more often than that, or Cadence times the activity out. The invoker records the heartbeat, and sends at most `cs_cadence_poller.heartbeat.max_per_second` heartbeats of one activity to Cadence a second; a call that comes sooner returns at once, with what the last one sent was answered. In a function process the call crosses the pipe to the invoker.

The import is for an invocation whose trigger is `cadence`, and needs no capability of the manifest. Its status says what happened:

| Status | Name | Meaning | `cs_last_error` |
| ------ | ---- | ------- | --------------- |
|  0 | `CS_OK` | The heartbeat is recorded, and the workflow has not asked to cancel the activity. | as it was |
| -4 | `CS_ERR_CANCELED` | The workflow asked to cancel the activity. Every heartbeat from then on says so. | `CS_CADENCE_CANCELED`, not retryable |
| -2 | `CS_ERR_CAP_DENIED` | The invocation is no Cadence activity: its trigger is `http`, `api`, `schedule`, `subscription` or `invoke`. Nothing was recorded. | `CS_RUNTIME_CAPABILITY_DENIED`, not retryable |
| -1 | `CS_ERR_INVALID_ARG` | The details are out of the memory of the module, or are not JSON. Nothing was recorded. | `CS_VALIDATION_FAILED`, not retryable |
| -3 | `CS_ERR_HOST_FAILURE` | Cadence could not be told: it refused the heartbeat or could not be reached, the invoker has no `cs_cadence_poller.cadence.addr`, or the invocation carries no task token. Calling again may succeed. | `CS_CADENCE_HEARTBEAT_FAILED`, retryable |

A heartbeat is how a module learns that the workflow asked to cancel its activity; a module that sends none runs to its end. Once the workflow asked, the heartbeat of a cs-js or a cs-python function throws `CS_CADENCE_CANCELED`, and a function that does not catch the error ends as canceled. A module gets the status `-4` instead: it cleans up and calls `cs_fail_last()`, the invocation ends with the error type `ActivityCanceled`, and the poller answers Cadence that the activity was canceled. A module that answers from `handle` instead completes the activity with that answer, as a cs-js function does that catches the error and returns. `-4` is a status of this import alone, so that a module knows of the cancellation without reading `cs_last_error`. The other failures of a heartbeat leave the activity running, and a module may go on after them.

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

### Starting and talking to workflows

Eight imports make the calls of the workflow API of Cadence that [Workflow Clients](Programming-Model-Workflow-Clients) describes, as `cs.cadence.startWorkflow` and the calls beside it do in cs-js. Each takes the request as JSON, with the members a cs-js function passes in its object; those that answer take `out`, where the answer is on status `0`.

| Import | Request | On status `0`, at `out` |
| ------ | ------- | ----------------------- |
| `cs_cadence_start_workflow(req_ptr, req_len, out)` | `{domain, workflowId, workflowType, taskList, input, executionStartToCloseTimeoutSeconds, ...}` | `{"workflowId", "runId"}` |
| `cs_cadence_signal_workflow(req_ptr, req_len)` | `{domain, workflowId, runId, signalName, input}` | |
| `cs_cadence_signal_with_start_workflow(req_ptr, req_len, out)` | the members of a start, `signalName`, `signalInput` | `{"workflowId", "runId"}` |
| `cs_cadence_query_workflow(req_ptr, req_len, out)` | `{domain, workflowId, runId, queryType, args}` | the bytes the workflow answered |
| `cs_cadence_cancel_workflow(req_ptr, req_len)` | `{domain, workflowId, runId, cause}` | |
| `cs_cadence_terminate_workflow(req_ptr, req_len)` | `{domain, workflowId, runId, reason, details}` | |
| `cs_cadence_describe_workflow(req_ptr, req_len, out)` | `{domain, workflowId, runId}` | the description, as JSON |
| `cs_cadence_workflow_result(req_ptr, req_len, out)` | `{domain, workflowId, runId, timeoutMs}` | the bytes the run completed with |

A query or a result with nothing in it returns `1` (`CS_NONE`). A domain that the manifest does not list, or that is no longer the tenant's, returns `-2`; a request that is not JSON, or that the host cannot take, `-1`; and whatever Cadence refused or failed `-3`, which `cs_last_error` tells apart: `CS_ALREADY_EXISTS`, `CS_NOT_FOUND`, `CS_CADENCE_QUERY_FAILED`, `CS_CADENCE_WORKFLOW_FAILED`, `CS_RUNTIME_TIMEOUT` for a run still open when the wait for its result ended, or `CS_CADENCE_UNAVAILABLE`. In a function process the calls cross the pipe to the invoker, which makes them.

A module that starts a run and answers it:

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

## Capability enforcement

The capability model is the same allowlist-first model the cs-js runtime uses, with one tightening at the wasm layer: the import-validation step rejects forbidden host functions before the module is instantiated, not when the function is called. This means a guest that imports `cs_http_fetch` but does not declare `manifest.capabilities.http` will still pass the import check; the denial happens at call time when `httpHostAllowed` returns false. Conversely, a guest that imports `fd_write` from `wasi_snapshot_preview1` fails the validate step with `CS_RUNTIME_CAPABILITY_DENIED`, surfaced as `errForbiddenImport` in `runner.go`.

The bridge enforces:

- KV: `manifest.capabilities.kv.ops` lists the allowed operations (`get`, `set`, `del`, `incr` and `setIf`, one for each import on keys); `manifest.capabilities.kv.prefixes` lists the allowed key prefixes. Both checks must pass.
- codeQ: `manifest.capabilities.codeq.publishTopics` lists the allowed topics. A trailing `*` makes the entry a prefix match.
- HTTP: `manifest.capabilities.http.allowHosts` lists the allowed hostnames (case-insensitive exact match). Private/loopback addresses are blocked by default.
- Cadence: `cs_cadence_heartbeat` is for an invocation whose trigger is `cadence`. The manifest has no capability for it. The imports that start and talk to workflows need the domain of each call in `manifest.capabilities.cadence.domains`, and the domain must still be one of the tenant's (`cs_cadence_poller.tenant_domains`).

Denials never panic into the guest. The bridge returns `StatusErrCapDenied` (`0` from `cs_kv_get` and `cs_http_fetch` of the first ABI) and keeps the denial for `cs_last_error`. The guest is expected to inspect the return value and decide whether to fail open or fail closed.

The two-stage check matters in practice. Imagine a guest module that imports `cs_http_fetch2` but is published with a manifest that does not declare any `http.allowHosts`. The module instantiates successfully — the import resolves because the host module exports `cs_http_fetch2` — but the first call to `cs_http_fetch2` returns `-2` because the empty allowlist matches nothing. This shape lets functions declare optional behaviour: the guest can probe whether HTTP is available at run time without crashing. The same pattern applies to `cs_kv_get2`; a guest that imports it but receives `-2` on every call learns that the manifest withheld the capability.

The contrast with imports outside `env` is intentional. Those failures are catastrophic — the module never runs — because they almost always indicate a build-time mistake (the publisher accidentally targeted `wasm32-wasi` instead of `wasm32-unknown-unknown`, or the toolchain injected a host import nobody asked for). Failing fast at validate time gives the publisher a precise error code (`CS_RUNTIME_CAPABILITY_DENIED`) with the name of the offending import, so the fix is obvious. A typical `validateImports` failure looks like:

```text
forbidden import: import "fd_write" from module "wasi_snapshot_preview1" is not allowed
```

The activation log will also contain the wazero-formatted underlying error string for diagnostic purposes. See [Error Codes](Reference-Error-Codes) for the full taxonomy and how downstream HTTP responses map.

### KV prefix matching

The KV prefix check is a literal `strings.HasPrefix` against every entry in `manifest.capabilities.kv.prefixes`. There is no wildcard syntax — a prefix is a prefix. A manifest that declares `["ctr:"]` allows `ctr:`, `ctr:hits`, `ctr:foo:bar`, but rejects `counter:hits`. A manifest that declares `["ctr:hits"]` allows only keys that start with that exact byte sequence, which is a stricter and rarer choice.

### codeQ topic matching

The codeQ topic check supports a single trailing `*` wildcard. A manifest that declares `["jobs.*"]` allows any topic that starts with `jobs.`. A manifest that declares `["exact.topic"]` allows only `exact.topic`. There is no glob, regex, or per-segment wildcard syntax; the topic vocabulary is meant to be flat enough that a prefix is sufficient.

### HTTP host matching

The HTTP host check is a case-insensitive exact match against the hostname component of the request URL. A manifest that declares `["api.example.com"]` allows `https://api.example.com/foo` and `https://API.EXAMPLE.COM/foo`, but rejects `https://other.example.com/foo` and `https://example.com/foo`. Subdomain wildcards are not supported in v0.1; that decision is intentional because the cs-js runtime takes the same line and parity is more valuable than expressivity.

The runner also refuses RFC1918 addresses (10/8, 172.16/12, 192.168/16, 127/8) and IPv6 loopback / unique-local prefixes by default. The check resolves the hostname via `net.LookupIP` and inspects every returned address. A guest that tries to fetch `http://10.0.0.5/secrets` is denied even if `10.0.0.5` literally appears in `allowHosts`; the prohibition is on the address class, not the string. Go tests that build a runner can disable this check via `disablePrivateIPCheck()` or `SetAllowPrivateIPCheck(false)`; neither the CLI nor the server configuration exposes it, and `cs fn test --stack` keeps the check on.

## Host-side lifecycle

The `Runner.Execute` method in `internal/runtime/wasm/runner.go` follows a strict, request-scoped lifecycle. Every activation goes through the same phases in the same order. What activations share is the wazero runtime of the runner, its `env` host module, which holds nothing of an activation, and the compiled code of the module, kept by the runner after the first activation compiled it (see [Cold-start](#cold-start)); no state of a module is shared between activations.

```mermaid
flowchart TD
  A[Execute called] --> B[Tar-extract bundle]
  B --> C{module.wasm present?}
  C -- no --> X1[Return ManifestError]
  C -- yes --> D[Parse manifest.json]
  D --> E[Compute deadline]
  E --> F[Construct hostBridge]
  F --> G[Runtime and env host module of the runner]
  G --> I[Compiled module from the cache, or CompileModule]
  I --> J[validateImports allowlist]
  J -- forbidden --> X2[Return ForbiddenImport]
  J -- ok --> K[InstantiateModule, without a name]
  K --> L[Resolve cs_alloc export]
  L --> M[Call _initialize / _start if present]
  M --> N[Stage request via cs_alloc]
  N --> O[Call handle ptr len]
  O --> P[Read response bytes via cs_free]
  P --> Q[Validate result shape]
  Q --> R[Truncate to maxResultBytes]
  R --> S[Close the instance, return ExecutionOutput]
```

Every transition between phases is fail-fast. A failure in phase B (bundle extract), a missing `module.wasm`, or a manifest that does not validate returns immediately with `CS_VALIDATION_MANIFEST_INVALID`; a failure in phase J (import validation) returns with `CS_RUNTIME_CAPABILITY_DENIED`; a module whose declared memory is above the limit fails in phase K with `CS_RUNTIME_MEMORY_LIMIT`; a failure in phase O (handler call) returns with `CS_RUNTIME_TIMEOUT` when the deadline elapsed, `CS_RUNTIME_MEMORY_LIMIT` when the module had been refused memory, and `CS_RUNTIME_EXCEPTION` otherwise. The full error taxonomy is documented under [Error Codes](Reference-Error-Codes).

The wazero runtime of phase G is the runner's: the first activation of the runner sets it up, with `WithCloseOnContextDone`, and registers the `env` host module in it once (`registerHostModule`). The host module holds nothing of an activation: each host function finds the bridge of its activation, the host that checks its calls against the manifest and keeps its log, its last failure and its allocator, on the context of the module's call, which only that activation holds. What an activation owns is the instance of phase K, which has no name, so that no other module can import from it: its linear memory, its globals and its tables. It closes the instance in a `defer` before `Execute` returns. The memory limit is the instance's, through the allocator handed to `InstantiateModule`, and the deadline is the call's: wazero closes the instance whose call outlives its context, not the runtime, so the activations that follow run as before.

This holds also when the invocation runs in a function process that the invoker kept from an earlier invocation of the same version: the process is reused, with its runtime and the module it compiled; the instance is not. Nothing in one activation's linear memory or globals is there for the next.

## Cold-start

Every activation pays the cost of:

1. Getting the bundle and extracting the tar (`extractBundle`). The invoker keeps the bundles it has read in a cache keyed by their SHA-256 digest (`cs_invoker_pool.cache.bundles_max`, `bytes_max`); a bundle that is not cached is read from CefasDB and checked against its digest. Later activations of the same version save the read.
2. Parsing `manifest.json` (`apipkg.ParseManifest`).
3. Finding the module compiled, or compiling the `.wasm` bytes (`runtime.CompileModule`). Only the first activation of a module compiles it.
4. Validating imports (`validateImports`).
5. Instantiating the module (`runtime.InstantiateModule`).
6. Running optional `_initialize` / `_start`.
7. Staging the request payload and calling `handle`.
8. Closing the instance on return.

The first activation of a runner also sets up its wazero runtime (`wazero.NewRuntimeWithConfig`) and registers the `env` host module (`registerHostModule`).

Step 3 — compilation — is the dominant cost of the first activation of a module. wazero compiles the module ahead of execution; the compiler is single-threaded and proportional to module size. A small Rust handler (~50 KiB of wasm) compiles much faster than a TinyGo build that drags in the full Go runtime (1–4 MiB). The instantiation step (5) is cheap by comparison: it walks imports and allocates linear memory.

The runner compiles a module once, in its runtime, and keeps it, named by the SHA-256 digest of the module, in the cache of compiled code of the process (`cs_invoker_pool.cache.code_bytes_max`, 128 MiB by default, shared with the programs of cs-js; a module counts four times its size, about what wazero takes for it compiled and the bytes of the module, which the runner keeps). A later activation finds its module by the length and a sample of its bytes, and takes it only when its bytes are the same, byte for byte, as those the module was compiled from; bytes it does not find so are hashed. The runner also keeps what it read from a bundle, the module and the parsed manifest, for the activations that come with the same bytes of the bundle (`runtime.OpenBundles`, see [Cold-start](Creating-Functions-JavaScript#cold-start)): such an activation unpacks nothing, and its module is the very bytes the compiled one came from, which are found equal without being read. When that cache lets go of a module, used longest ago, wazero drops its code once the activations that run it have ended, and the next activation of the module compiles it again. A digest names the content, so a compiled module never goes stale. For a module of 215 KB, a warm activation took about 16 ms when every activation compiled its module, 1.5 ms when only the module was kept compiled and every activation still decoded it and built a runtime and a host module of its own, about 70 µs when every activation still unpacked the bundle and compared the module, and takes about 25 µs now, as a module of a few hundred bytes does (`BenchmarkWasmRunner` in `internal/runtime/wasm`).

The compile-time vs run-time tradeoff matters for build pipelines:

- Rust with `--release` and `strip` produces small modules (typically 30–200 KiB) with the lowest cold-start cost.
- AssemblyScript produces small modules (10–100 KiB) but ships its own runtime.
- TinyGo produces larger modules because it embeds the Go scheduler and GC; the compilation cost grows with the package surface. Prefer `tinygo build -no-debug -opt=z` for production.

## The crate sous-function

A function in Rust need not write the ABI by hand. The crate [`sous-function`](https://github.com/osvaldoandrade/sous/tree/main/sdk/function/rust) declares every import of `cs_host.h` in the status form and exports `cs_alloc` and `cs_free`. Its attribute `#[handler]` (from `sous-function-macros`) makes a function the export `handle`. The calls are safe: each answers a `Result` whose error is a `CsError` built from `cs_last_error`.

| Module | Host calls |
|---|---|
| `log::{info, warn, error}` | `cs_log_write` |
| `kv::{get, get_json, set, set_json, del, incr, set_if, set_if_json}` | `cs_kv_get2`, `cs_kv_set`, `cs_kv_del`, `cs_kv_incr`, `cs_kv_set_if` |
| `codeq::{publish, publish_json}` | `cs_codeq_publish` |
| `http::fetch` | `cs_http_fetch2` |
| `env::{get, list}` | `cs_env_get`, `cs_env_list` |
| `invoke` | `cs_invoke` |
| `cadence::{heartbeat, heartbeat_json}` | `cs_cadence_heartbeat` |
| `cadence::{start_workflow, signal_workflow, signal_with_start_workflow, query_workflow, query_workflow_json, cancel_workflow, terminate_workflow, describe_workflow, workflow_result, workflow_result_json}`, over `WorkflowStart`, `WorkflowRef`, `WorkflowRun` and `WorkflowDescription` | `cs_cadence_start_workflow` to `cs_cadence_workflow_result` |
| `fail`, `last_error` | `cs_fail`, `cs_fail_last`, `cs_last_error` |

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

The handler takes the event as any type serde decodes. Use `serde_json::Value` for any event, `HttpEvent` for a request of the gateway, `CadenceEvent` for an activity, or a type of your own. An event that does not decode fails the invocation with the code `INVALID_EVENT`, not retryable. The answer converts into a `Response` under the [response rule](#guest-abi):

- an `HttpResponse` is the HTTP response, with its status, headers and a body of text, or of bytes sent as base64;
- `Response::json(&value)`, or a `serde_json::Value`, answers 200 with the value as JSON;
- `()` answers an empty 200.

What a handler returns as an error decides how the invocation ends:

- A `CsError` with a code of the function's own fails the invocation through `cs_fail`, with that code and its word on retrying.
- An error of a host call that the handler lets through, as `?` does, ends the invocation through `cs_fail_last`, as an error the function does not catch does in cs-js and cs-python: the type it sets, such as `EgressDenied`, the code it resolves to, its text as the message, nothing in the log, and, for a function `invoke` called that failed on purpose, that function's code and word on retrying. The crate does so for the error of the last host call that failed, which is the one `?` lets through right after the call. An older error of a host call, when a later call failed too, and an error made with a code of the platform, which `cs_fail` does not take, go to the log as `[error] CODE: message` before the module traps: an `Exception` without a code.
- A panic goes to the log the same way before the trap.

An activity sends its heartbeats with `cadence::heartbeat_json(&details)?`, or `cadence::heartbeat(b"")?` for none. Once the workflow asked to cancel the activity, the call answers the error `CS_CADENCE_CANCELED`; the `?` lets it through, and the invocation ends as canceled. A handler that cleans up first returns the error when it is done.

The crate builds and tests on a workstation. On a target other than `wasm32`, stand-ins of the same signatures replace the imports: every host call fails with `CS_INTERNAL`, the log goes to standard error, and `fail` panics. `cargo test` of a function therefore runs its own logic, and `cs fn test` runs the module itself. All the unsafe code of the crate is in its module `abi`. `TestTheRustCrateDeclaresTheHeader` (`internal/runtime/wasm`) holds the crate to `cs_host.h`: the names and types of the imports and of their stand-ins, the exports `cs_alloc`, `cs_free` and `handle`, and the constants.

`cs fn init --runtime wasm` writes such a function: `Cargo.toml`, with `[lib] name = "module"` and `crate-type = ["cdylib"]`, depending on the `sous-function` of the release of the CLI, and `src/lib.rs`, which is the example `http_handler` of the crate. `cargo test` of the crate builds that example, so the template keeps building against the crate.

```sh
cs fn init counter --runtime wasm
cd counter
cargo build --release --target wasm32-unknown-unknown
cp target/wasm32-unknown-unknown/release/module.wasm module.wasm
cs fn test .
```

## Build pipeline

The runtime accepts any binary that conforms to the export surface in [Guest ABI](#guest-abi). The control plane does not care which compiler produced the bytes. See [Managing Functions Packages](Managing-Functions-Packages) for the bundle layout the published `.wasm` must sit inside.

### Rust

Add the wasm32 target once per workstation:

```sh
rustup target add wasm32-unknown-unknown
```

Then build with the release profile:

```sh
cargo build --target wasm32-unknown-unknown --release
```

The output is `target/wasm32-unknown-unknown/release/<crate>.wasm`. Rename or symlink it to `module.wasm` before tarring the bundle. For minimum size, set `lto = true` and `opt-level = "z"` in `Cargo.toml` and run `wasm-strip` (from WABT) over the output.

With [the crate sous-function](#the-crate-sous-function) the exports are written for you. Without it, the crate type must be `cdylib` (or `staticlib` plus a custom `wasm-ld` invocation). The default `bin` crate type does not produce a wasm module suitable for cs-wasm — it embeds a `_start` that calls `main`, which in turn expects WASI's `args_get` / `args_sizes_get`, which are not registered. Use `cdylib`, declare `#[no_mangle] pub extern "C"` on every export, and Rust will produce a wasm module whose only required imports are the cs.* surface the manifest declares.

### AssemblyScript

Install the toolchain in the function's package:

```sh
npm install --save-dev assemblyscript
```

Build with the AssemblyScript compiler:

```sh
npx asc src/index.ts -o build/handler.wasm --optimize --runtime stub
```

The `--runtime stub` flag skips AssemblyScript's incremental GC; functions that allocate within a single invocation and discard at end-of-activation do not need the full GC, and the resulting binary is dramatically smaller. Use `--runtime incremental` if the guest needs reference-counted host objects.

### TinyGo

Install TinyGo, then:

```sh
tinygo build -target wasm -no-debug -opt=z -o module.wasm ./...
```

TinyGo's `wasm` target produces a `wasm32-unknown-unknown` binary that imports nothing from WASI — exactly what `cs-wasm` accepts. The `wasi` target imports `fd_write` and a handful of other WASI symbols and **will fail** to instantiate against the cs-wasm runtime. Use `tinygo build -target wasm`, not `tinygo build -target wasi`.

TinyGo guests declare host imports via `//export` directives and `//go:wasmimport` (Go 1.21+), with the types of `spec/wasm/cs_host.h`; a buffer descriptor is a `[2]uint32` the guest passes the address of:

```go
//go:wasmimport env cs_log_write
func csLogWrite(level int32, msgPtr *byte, msgLen uint32) int32

//go:wasmimport env cs_kv_get2
func csKVGet2(keyPtr *byte, keyLen uint32, out unsafe.Pointer) int32

//export handle
func handle(reqPtr *byte, reqLen int32) int64 {
    // ...
}
```

The cs_alloc / cs_free exports map to TinyGo's `runtime.malloc` and `runtime.free`. TinyGo emits a `_start` that initialises the runtime; the cs-wasm host calls it automatically.

### C / C++

Use Clang directly with the `wasm32` triple:

```sh
clang --target=wasm32 -O3 -nostdlib -Wl,--no-entry -Wl,--export-all -o module.wasm src/handler.c
```

C guests include `spec/wasm/cs_host.h`, which declares every import with the attributes that make Clang import it from `env`, and the exports with the attributes that export them by name, and implement `cs_alloc` and `cs_free` against `malloc`/`free` from a freestanding allocator (e.g. `walloc` or `dlmalloc` ported to wasm32), or a bump allocator over a static array:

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

`TestACGuestCompilesAgainstTheHeader` in `internal/runtime/wasm` compiles the C of this page, as C and as C++, against the header.

## Manifest

The manifest declares the runtime and the path to the compiled module. The schema is shared with cs-js; the only required difference is `"runtime": "cs-wasm"` and `"entry": "module.wasm"`.

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-wasm",
  "runtimeVersion": "wasm32",
  "entry": "module.wasm",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"], "ops": ["get","set"] },
    "codeq": { "publishTopics": ["jobs.*"] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 1500 }
  }
}
```

Field notes:

- `runtime` must be `cs-wasm`. The control plane dispatches on this field at publish time.
- `runtimeVersion` is informational; `wasm32` for `wasm32-unknown-unknown` builds and `wasi-preview1` for the (currently unsupported) WASI target.
- `entry` should be `module.wasm`. The control plane only checks that the field is present and well formed; the runtime hard-codes the canonical name `module.wasm` and loads that file whatever `entry` says, so a bundle without it fails with `bundle missing module.wasm`. `cs fn create <name> --runtime cs-wasm` writes `module.wasm` as the entry.
- `handler` must be `default`, as in every runtime; the control plane refuses any other value (`handler must be default`). The runtime always calls the export named `handle`.
- `capabilities.kv`, `capabilities.codeq` and `capabilities.http` are all required, even when the module imports none of the matching host functions; give an empty list to grant nothing. `capabilities.http.timeoutMs` must be between 1 and 30000.
- `imports` from the cs-js manifest is ignored for cs-wasm. WebAssembly modules ship their dependencies inline at compile time.

## Worked example: Rust handler with KV access

A complete Rust function that reads a KV value, logs it, and returns a JSON response; when the value cannot be read, it fails with a code of its own. The function declares the `ctr:` prefix and the `get` op in its manifest. It calls the ABI by hand, with the types of the imports of `spec/wasm/cs_host.h`, to show what [the crate sous-function](#the-crate-sous-function) does for a function.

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

`manifest.json`:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-wasm",
  "entry": "module.wasm",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 32, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": ["ctr:"], "ops": ["get"] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1500 }
  }
}
```

Build the module next to the manifest:

```sh
cargo build --target wasm32-unknown-unknown --release
cp target/wasm32-unknown-unknown/release/counter_reader.wasm module.wasm
```

The `cs` CLI handles cs-wasm functions as it does the other runtimes, and builds the bundle itself from `manifest.json` and `module.wasm`; nothing else in the directory goes into it:

```sh
cs fn test .
cs fn create counter-reader --runtime wasm
cs publish counter-reader . --alias prod --invoke-http-roles cs:function:invoke:http
cs invoke counter-reader@prod
```

`cs fn test` runs the module through the same `wasm.Runner` the invoker uses, under the deadline of the manifest's `limits.timeoutMs` (3 seconds without one), as tenant `local` and namespace `local`. Offline it has none of the services of the platform: its `cs_kv_*`, `cs_codeq_publish` and `cs_http_fetch2` calls fail with `-3`, and `cs_last_error` says that the call is not available, so this function fails here with its code `COUNTER_UNREADABLE`. With `--stack <file> --tenant <tenant>` the same calls reach the storage and the queue of a stack as that tenant, and the function reads its counter; see [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack). After the publish, the activation log of an invocation will contain `[info] reading counter` and the response body will be `hits=<value>`.

### AssemblyScript variant

The same handler in AssemblyScript. The boilerplate is shorter because AssemblyScript ships with a native allocator (`__new`) that the runtime can re-export as `cs_alloc`.

`assembly/index.ts`:

```ts
// Host imports, with the types of spec/wasm/cs_host.h
@external("env", "cs_log_write")
declare function cs_log_write(level: i32, msg_ptr: usize, msg_len: u32): i32;

@external("env", "cs_kv_get2")
declare function cs_kv_get2(key_ptr: usize, key_len: u32, out: usize): i32;

// Re-export the AssemblyScript allocator as cs_alloc / cs_free.
export function cs_alloc(size: u32): usize {
  return __new(size, idof<ArrayBuffer>());
}

export function cs_free(ptr: usize, _size: u32): void {
  __unpin(changetype<ArrayBuffer>(ptr));
}

function writeString(s: string): u64 {
  const buf = String.UTF8.encode(s);
  const ptr = changetype<usize>(buf);
  const len = buf.byteLength;
  return ((<u64>ptr) << 32) | (<u64>len);
}

// The buffer descriptor the host fills in: the address of the bytes, then their length.
const out = memory.data(8);

export function handle(_req_ptr: usize, _req_len: u32): u64 {
  const key = String.UTF8.encode("ctr:hits");
  const msg = String.UTF8.encode("reading counter");
  cs_log_write(0, changetype<usize>(msg), msg.byteLength);
  let value = "0";
  if (cs_kv_get2(changetype<usize>(key), key.byteLength, out) == 0) {
    value = String.UTF8.decodeUnsafe(load<u32>(out), load<u32>(out, 4));
  }
  return writeString(`{"statusCode":200,"body":"hits=${value}"}`);
}
```

Build with `npx asc assembly/index.ts -o module.wasm --optimize --runtime stub`. The same `manifest.json` from the Rust example applies unchanged.

## Activation flow

```mermaid
sequenceDiagram
  participant I as invoker
  participant W as wazero runtime
  participant G as guest module
  participant H as host bridge

  I->>W: NewRuntimeWithConfig
  I->>W: registerHostModule(env)
  I->>W: CompileModule(module.wasm)
  I->>W: validateImports(env.cs_*)
  I->>W: InstantiateModule
  W->>G: _initialize / _start (if present)
  I->>G: cs_alloc(req_len)
  I->>G: write request JSON
  I->>G: handle(req_ptr, req_len)
  G->>H: cs_kv_get2 / cs_http_fetch2 / cs_log_write
  H->>G: cs_alloc(len), the bytes and their cs_buf at out
  H-->>G: status
  G-->>I: i64 (resp_ptr, resp_len)
  I->>G: cs_free(resp_ptr, resp_len)
  I->>W: runtime.Close
```

## Limitations

- **No WASI.** The runtime does not register `wasi_snapshot_preview1` or `wasi_unstable`. Guests built with `--target wasi` will not instantiate. Stdout, stderr, the filesystem, sockets, and process control are all unavailable; the only side-effect channel is the cs.* host module.
- **No threads or shared memory.** The `threads` and `shared-memory` proposals are not enabled. `memory.atomic.*` instructions trap. Each activation runs on a single OS thread.
- **WebAssembly 2.0 features only.** The runner uses wazero's default feature set (`api.CoreFeaturesV2`): bulk memory, multi-value, reference types, sign extension, non-trapping float-to-int conversion and 128-bit SIMD are available. Proposals outside it, such as threads, are not, and a module that uses them fails to compile.
- **No async at the guest level.** The guest is synchronous from its own perspective: it calls `cs_http_fetch2`, the host blocks until the underlying `http.Client.Do` returns, and then the host returns to the guest. Concurrency at the host level (multiple parallel activations, each in a function process of its own or inside the invoker) is opaque to any single guest.
- **No streaming responses.** The response is a single contiguous byte slice. There is no per-byte channel between the guest and the gateway.
- **No imports outside `env`.** Tables, memories, globals, and functions imported from any other module — including `wasi_snapshot_preview1` — fail the validate step.
- **`runtimeVersion: wasi-preview1` is reserved.** The string is accepted in the manifest for forward compatibility but the runtime currently rejects WASI imports. WASI Preview 2 (component model, `wasi-sockets`) will land as `cs-wasm@2` without breaking the v1 manifest contract.

## Troubleshooting

A short field guide for the most common failure modes.

**"bundle missing module.wasm"** — The tar bundle does not contain a file named `module.wasm` at the top level. The runtime hard-codes the entry name; renaming the compiled artifact to `module.wasm` before tarring resolves this.

**"forbidden import: import \"fd_write\" from module \"wasi_snapshot_preview1\" is not allowed"** — The module was built against the WASI target instead of `wasm32-unknown-unknown`. For TinyGo, switch from `-target wasi` to `-target wasm`. For Rust, switch from `--target wasm32-wasi` to `--target wasm32-unknown-unknown`.

**"guest does not export cs_alloc"** — The guest is missing the host-required `cs_alloc` export. Add `#[no_mangle] pub extern "C" fn cs_alloc(...)` in Rust, `export function cs_alloc(...)` in AssemblyScript, or `//export cs_alloc` in TinyGo.

**"guest does not export memory"** — WebAssembly modules export linear memory by default; this error usually means the linker stripped the `memory` export. Pass `-Wl,--export=memory` to `wasm-ld` (Clang) or `--exportRuntime` to `asc` (AssemblyScript).

**"the function used more memory than its limit of N MB"** — The module asked to grow its linear memory beyond the version's `memory_mb`, was refused, and failed afterwards; or it declares more initial memory than the limit (error type `MemoryLimitExceeded`). Fix: publish a version with a larger `limits.memoryMb`, lower the initial memory of the module at link time, or make the allocator handle a failed `memory.grow`.

**"compile: ..."** — wazero rejected the bytes during `CompileModule`. The full wazero error follows the prefix and typically points to an invalid section or a feature outside WebAssembly 2.0 (threads, for example). Recompile with the feature disabled.

**Cold-start budget regression** — A module takes much longer to compile than it used to. The usual cause is a switch from `--release` to `--debug` or `-opt=z` to `-opt=0`. Re-enable release-mode optimisations and verify with `wc -c module.wasm`; a sudden 10x size increase confirms the suspicion.

**KV writes silently disappear** — The guest receives `StatusOK` but the value is gone on the next invocation. Two common causes: `ttl_seconds` was set to a small positive value (the entry expired between calls), or the guest is writing to a key whose prefix is not declared in the manifest. Inspect the activation log for `kv prefix not allowed`; a denied `set` returns `StatusErrCapDenied`, not `StatusOK`.

**HTTP fetch fails for an allowlisted host** — `cs_http_fetch2` returns `-2` (`cs_http_fetch` returns `0`) and `cs_last_error` says `private ip denied`: the hostname resolves to an RFC1918 address. This is the private-IP guard of the cluster, which nothing disables, `cs fn test --stack` included; under an offline `cs fn test` every fetch fails, since it has no network. Route the request through a proxy on a public address.

**Response decoded as a 200 with raw body** — The guest returned bytes that are not JSON. This is the documented fallback: such bytes are the `body` of a `200 OK`. JSON without a numeric `statusCode` is a `200` too, with the JSON as its body. To return a specific status, emit a full envelope: `{"statusCode":418,"headers":{},"body":"teapot"}`.

## Cross-language testing

The runtime parity harness defined under `internal/runtime/parity/` exercises the same fixture against every registered runtime — cs-js, cs-python, cs-wasm. Fixtures live at `test/parity/fixtures/`; each fixture declares per-runtime guest code under its `files` map. The harness loads each fixture, builds the canonical tar bundle for every runtime that supplies code, runs the bundle through the runtime's Runner, and asserts the recorded golden shape (status, resolved error code, response, log substrings, response headers). The comparison rules normalise runtime-specific noise — timing jitter, header casing, log slice prefixes — so a fixture that asserts `statusCode + body` does not have to enumerate the entire headers map. See [Development Tools Parity Harness](Development-Tools-Parity-Harness) for the full matrix.

A fixture that does not declare a `cs-wasm` entry under `files` is silently skipped for the wasm runtime, which lets the cs-js corpus continue to land before a wasm equivalent exists. When both entries are present, the harness compares the two outputs against the same `expected` shape — that is the parity invariant of the [Parity Harness](Development-Tools-Parity-Harness): for the same input, every adapter must produce the same response shape, the same typed error code, and the same observable side effects.

The fixtures currently shipped under `test/parity/fixtures/` cover capability denial, KV round-trip, log emission, simple echo, and timeout. As wasm guest code lands under each fixture's `cs-wasm` map, the harness will start asserting that a Rust or AssemblyScript build of the same scenario produces byte-identical output to the cs-js handler. The expected response shapes are kept in the fixture itself, not in per-runtime golden files, so adding a new runtime to the matrix does not require duplicating expectations.
