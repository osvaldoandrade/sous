HTTP handler in WebAssembly. Build `module.wasm` next to this file, then try it with `cs fn test .`.

## Building module.wasm

Any language that targets `wasm32-unknown-unknown` and imports nothing but
the `cs_*` host functions builds a module the runtime runs: Rust, TinyGo,
AssemblyScript, C or Zig. WASI is not available. The module exports:

- `memory`, its linear memory;
- `cs_alloc(size: i32) -> i32`, which the host calls to hand it bytes;
- `handle(req_ptr: i32, req_len: i32) -> i64`, which receives
  `{"event": ..., "ctx": ...}` as JSON and returns `(ptr << 32) | len` of a
  response `{"statusCode", "headers", "body", "isBase64Encoded"}`, or 0 for an
  empty 200;
- optionally `cs_free(ptr: i32, size: i32)`.

`spec/wasm/cs_host.h` in the Sous repository declares the whole ABI in C:
the host functions (`cs_log_write`, `cs_kv_get2`, `cs_kv_set`, `cs_kv_del`,
`cs_kv_incr`, `cs_kv_set_if`, `cs_codeq_publish`, `cs_http_fetch2`,
`cs_env_get`, `cs_env_list`, `cs_last_error`, `cs_fail`), their statuses and
the exports. See
https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-WebAssembly.
