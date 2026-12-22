# sous-function-macros

The `#[handler]` attribute of [`sous-function`](https://crates.io/crates/sous-function), which re-exports it as `sous_function::handler`. Depend on `sous-function`, not on this crate.

`#[handler]` takes a function `fn(event: E, ctx: Context) -> Result<R, CsError>`. `E` is any type serde decodes, and `R` converts into a `Response`. The function stays as it is written. The attribute adds the export `handle` that cs-wasm calls: it decodes the request, calls the function, and answers its response or ends the invocation with its failure.
