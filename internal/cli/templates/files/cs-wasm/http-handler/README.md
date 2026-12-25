HTTP handler in Rust for WebAssembly. Build `module.wasm` next to this file, then try it with `cs fn test .`.

## Building module.wasm

`src/lib.rs` is the function, on the crate
[`sous-function`](https://crates.io/crates/sous-function): `#[handler]`
makes `handle` the export the runtime calls, and the crate exports
`cs_alloc` and `cs_free` and calls the host safely (`log`, `kv`, `codeq`,
`http`, `env`, `invoke`, `cadence`). Build it for `wasm32-unknown-unknown`;
WASI is not available:

```sh
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
cp target/wasm32-unknown-unknown/release/module.wasm module.wasm
cs fn test . --event event.json
```

`cargo test` runs on the workstation, where every host call fails with
`CS_INTERNAL`; `cs fn test` runs the module itself.

## Request and response

`handle(event, ctx)` gets the event and the context of each invocation. With
`cs invoke` or `cs fn test` the event is the JSON passed; through the
gateway it is the request, whose body comes in base64 (`HttpEvent`). It
answers a `Response`: an `HttpResponse`, a JSON value, which answers 200
with it as JSON, or nothing, an empty 200. `Err(CsError::new(code,
message).with_retryable(false))` fails with a code of the function's own.

## Without Rust

Any language that targets `wasm32-unknown-unknown` and imports nothing but
the `cs_*` host functions builds a module the runtime runs: TinyGo,
AssemblyScript, C or Zig. The module exports `memory`, `cs_alloc(size)`,
`handle(req_ptr, req_len) -> (ptr << 32) | len` and, optionally,
`cs_free(ptr, size)`. `spec/wasm/cs_host.h` in the Sous repository declares
the whole ABI in C: the host functions (`cs_log_write`, `cs_kv_get2`,
`cs_kv_set`, `cs_kv_del`, `cs_kv_incr`, `cs_kv_set_if`, `cs_codeq_publish`,
`cs_http_fetch2`, `cs_env_get`, `cs_env_list`, `cs_invoke`,
`cs_cadence_heartbeat`, the calls that start and talk to workflows from
`cs_cadence_start_workflow` to `cs_cadence_workflow_result`, `cs_last_error`,
`cs_fail`, `cs_fail_last`), their statuses and the exports. See
https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-WebAssembly.
