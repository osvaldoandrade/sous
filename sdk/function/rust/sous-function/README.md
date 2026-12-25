# sous-function

Functions in Rust for cs-wasm, the WebAssembly runtime of [Sous](https://github.com/osvaldoandrade/sous).

A cs-wasm function is a module for `wasm32-unknown-unknown`. It imports the host calls of [`spec/wasm/cs_host.h`](https://github.com/osvaldoandrade/sous/blob/main/spec/wasm/cs_host.h) and exports `memory`, `cs_alloc`, `cs_free` and `handle`. This crate writes those exports for you:

- `#[handler]` makes a function the export `handle`;
- the crate exports `cs_alloc` and `cs_free`;
- `log`, `kv`, `codeq`, `http`, `env`, `invoke` and `cadence` call the host safely, and a call that fails answers a `CsError` with the code of the platform.

```toml
[lib]
crate-type = ["cdylib"]

[dependencies]
serde_json = "1"
sous-function = "0"
```

```rust
use serde_json::{Value, json};
use sous_function::{Context, CsError, Response, handler, kv, log};

#[handler]
fn handle(event: Value, ctx: Context) -> Result<Response, CsError> {
    log::info(&format!("activation {}", ctx.activation_id));
    let visits = kv::incr("visits:total", 1, 0)?;
    if visits > 1_000 {
        return Err(CsError::new("TOO_MANY_VISITS", "come back tomorrow").with_retryable(false));
    }
    Response::json(&json!({ "visits": visits, "event": event }))
}
```

```sh
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
```

`cs fn init --runtime wasm` writes such a crate, which builds `module.wasm`.

The event is any type serde decodes: `serde_json::Value` for any event, `HttpEvent` for a request to the gateway, or a type of your own. The answer follows the response rule of the host contract:

- an `HttpResponse` is the HTTP response;
- a JSON value answers 200 with it as JSON;
- `()` answers an empty 200.

A `CsError` with a code of the function's own fails the invocation with that code and its word on retrying. The error of a host call that the handler returns, as `?` does, ends the invocation as an error it did not handle. The error goes to the log, and so does a panic.

On other targets than `wasm32`, stand-ins replace the imports. A function then builds and its `cargo test` runs on a workstation, where every host call fails with `CS_INTERNAL`. `cs fn test` runs the module itself.

All the unsafe code is in the module `abi`. A test of the repository holds its declarations to the C header.
