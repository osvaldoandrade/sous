//! Functions in Rust for cs-wasm, the WebAssembly runtime of
//! [Sous](https://github.com/osvaldoandrade/sous).
//!
//! A cs-wasm function is a module for `wasm32-unknown-unknown` that imports
//! the host calls of `spec/wasm/cs_host.h` and exports `memory`, `cs_alloc`,
//! `cs_free` and `handle`. This crate writes all of that: [`handler`] makes
//! a function the export `handle`, the crate exports [`cs_alloc`] and
//! [`cs_free`], and its modules call the host safely, with a [`CsError`]
//! for a call that fails:
//!
//! ```
//! use serde_json::{Value, json};
//! use sous_function::{Context, CsError, Response, handler, kv, log};
//!
//! #[handler]
//! fn handle(event: Value, ctx: Context) -> Result<Response, CsError> {
//!     log::info(&format!("activation {}", ctx.activation_id));
//!     let visits = kv::incr("visits:total", 1, 0)?;
//!     if visits > 1_000 {
//!         return Err(CsError::new("TOO_MANY_VISITS", "come back tomorrow").with_retryable(false));
//!     }
//!     Response::json(&json!({ "visits": visits, "event": event }))
//! }
//! ```
//!
//! The crate type of the function is `cdylib`; build it with
//! `cargo build --release --target wasm32-unknown-unknown` and publish
//! `target/wasm32-unknown-unknown/release/<lib>.wasm` as `module.wasm`.
//!
//! | Module | Host calls |
//! |---|---|
//! | [`log`] | `cs_log_write` |
//! | [`kv`] | `cs_kv_get2`, `cs_kv_set`, `cs_kv_del`, `cs_kv_incr`, `cs_kv_set_if` |
//! | [`codeq`] | `cs_codeq_publish` |
//! | [`http`] | `cs_http_fetch2` |
//! | [`env`](mod@env) | `cs_env_get`, `cs_env_list` |
//! | [`invoke`] | `cs_invoke` |
//! | [`cadence`] | `cs_cadence_heartbeat`, `cs_cadence_start_workflow`, `cs_cadence_signal_workflow`, `cs_cadence_signal_with_start_workflow`, `cs_cadence_query_workflow`, `cs_cadence_cancel_workflow`, `cs_cadence_terminate_workflow`, `cs_cadence_describe_workflow`, `cs_cadence_workflow_result` |
//! | [`fail`], [`last_error`] | `cs_fail`, `cs_last_error` |
//!
//! # Failures
//!
//! A handler that returns a [`CsError`] with a code of its own fails the
//! invocation with that code and its word on retrying, as `cs_fail` does.
//! A handler that returns the error of a host call, as `?` does, ends the
//! invocation as an error it did not handle, as `cs_fail_last` does: an
//! Exception, or the type the error sets, such as ActivityCanceled for the
//! cancellation a heartbeat of [`cadence`] reports. [`CsError`] says which
//! errors of the platform go to the log as `[error] CODE: message` instead,
//! before the module traps. A panic goes to the log too, and ends the
//! invocation as an Exception.
//!
//! # On a workstation
//!
//! Every target but `wasm32` gets stand-ins for the imports, so that a
//! function builds and its tests run with `cargo test`: there every host call
//! fails with `CS_INTERNAL`, the log goes to standard error, and [`fail`]
//! panics. Run the function itself with `cs fn test`.
#![deny(unsafe_code)]
#![warn(missing_docs)]
#![warn(clippy::undocumented_unsafe_blocks)]

mod abi;
mod context;
mod error;
mod host;
pub mod http;
pub mod kv;
mod private;
mod response;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod testing;

pub use abi::{cs_alloc, cs_free};
pub use context::{
    CadenceEvent, CadenceInput, Context, HttpEvent, Principal, Ref, RequestContext, RequestLine,
    Trigger,
};
pub use error::{CsError, INVALID_EVENT, code, fail, last_error};
pub use host::{Invoked, cadence, codeq, env, invoke, log};
pub use response::{HttpResponse, Response};
pub use sous_function_macros::handler;

/// What the code that [`handler`] writes calls. Not part of the API: it
/// changes without notice.
#[doc(hidden)]
pub mod __private {
    pub use crate::private::{Outcome, dispatch, end, handle};
}
