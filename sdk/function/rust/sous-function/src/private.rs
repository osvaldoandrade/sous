//! What the code `#[handler]` writes calls. Not part of the API.

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::abi;
use crate::context::Context;
use crate::error::{CsError, INVALID_EVENT, code};
use crate::host::log;
use crate::response::Response;

pub use crate::abi::handle;

/// What a handler came to.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    /// The bytes `handle` answers: none for an empty 200.
    Answer(Vec<u8>),
    /// The failure the invocation ends with.
    Fail(CsError),
}

/// The request `handle` gets.
#[derive(Deserialize)]
struct Request {
    #[serde(default)]
    event: Value,
    ctx: Context,
}

/// Decodes request, `{"event", "ctx"}` as JSON, calls handler with them,
/// and answers what it came to. An event that is not what the handler takes
/// fails with [`INVALID_EVENT`], which running again does not change.
pub fn dispatch<E, R, F>(request: &[u8], handler: F) -> Outcome
where
    E: DeserializeOwned,
    R: Into<Response>,
    F: FnOnce(E, Context) -> Result<R, CsError>,
{
    let request: Request = match serde_json::from_slice(request) {
        Ok(request) => request,
        Err(e) => {
            return Outcome::Fail(CsError::new(
                code::CS_INTERNAL,
                format!("the request is not {{event, ctx}}: {e}"),
            ));
        }
    };
    let event: E = match serde_json::from_value(request.event) {
        Ok(event) => event,
        Err(e) => {
            let error = CsError::new(
                INVALID_EVENT,
                format!("the event is not what the handler takes: {e}"),
            );
            return Outcome::Fail(error.with_retryable(false));
        }
    };
    match handler(event, request.ctx) {
        Ok(response) => Outcome::Answer(response.into().encode()),
        Err(error) => Outcome::Fail(error),
    }
}

/// Ends the invocation with error. A code of the function fails it with
/// that code (cs_fail). A code of the platform, an error of a host call the
/// function did not handle, cannot be handed to cs_fail, which takes the
/// function's own codes: it goes to the log, and the module traps, which
/// fails the invocation as an Exception without a code, as an error a
/// function does not catch does in the other runtimes.
pub fn end(error: &CsError) -> ! {
    if error.is_platform() {
        log::error(&error.to_string());
        abi::trap()
    }
    abi::fail(&error.to_failure())
}

/// Writes a panic to the log at error, before the module traps.
pub(crate) fn log_panics() {
    std::panic::set_hook(Box::new(|info| log::error(&info.to_string())));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request(event: Value) -> Vec<u8> {
        serde_json::to_vec(
            &json!({"event": event, "ctx": {"activation_id": "act-1", "tenant": "acme"}}),
        )
        .expect("JSON")
    }

    #[test]
    fn the_handler_gets_the_event_and_the_context() {
        let out = dispatch(&request(json!({"n": 1})), |event: Value, ctx: Context| {
            Ok::<_, CsError>(json!({"event": event, "activation": ctx.activation_id}))
        });
        assert_eq!(
            out,
            Outcome::Answer(br#"{"activation":"act-1","event":{"n":1}}"#.to_vec())
        );
    }

    #[test]
    fn a_typed_event_is_decoded() {
        #[derive(Deserialize)]
        struct Order {
            id: String,
        }
        let out = dispatch(&request(json!({"id": "o-1"})), |order: Order, _| {
            Ok::<_, CsError>(Response::text(order.id))
        });
        assert_eq!(
            out,
            Outcome::Answer(br#"{"statusCode":200,"body":"o-1"}"#.to_vec())
        );

        let Outcome::Fail(error) = dispatch(&request(json!({"nope": 1})), |order: Order, _| {
            Ok::<_, CsError>(Response::text(order.id))
        }) else {
            panic!("an event without id was taken");
        };
        assert_eq!(
            (error.code(), error.retryable()),
            (INVALID_EVENT, Some(false))
        );
    }

    #[test]
    fn an_empty_answer_and_a_failure() {
        assert_eq!(
            dispatch(&request(Value::Null), |_: Value, _| Ok::<_, CsError>(())),
            Outcome::Answer(Vec::new())
        );
        let failed = CsError::new("ORDER_MISSING", "no such order").with_retryable(false);
        let out = dispatch(&request(Value::Null), |_: Value, _| {
            Err::<Response, _>(failed.clone())
        });
        assert_eq!(out, Outcome::Fail(failed));
        let Outcome::Fail(error) = dispatch(b"not json", |_: Value, _| Ok::<_, CsError>(())) else {
            panic!("a request that is not JSON was taken");
        };
        assert_eq!(error.code(), code::CS_INTERNAL);
    }

    #[test]
    fn a_failure_of_the_function_goes_to_cs_fail() {
        let failed = CsError::new("ORDER_MISSING", "no such order").with_retryable(false);
        let panic = std::panic::catch_unwind(|| end(&failed)).expect_err("cs_fail does not return");
        let message = panic.downcast_ref::<String>().expect("a message");
        assert_eq!(
            message,
            r#"cs_fail: {"code":"ORDER_MISSING","message":"no such order","retryable":false}"#
        );
    }

    #[test]
    fn an_error_of_the_platform_traps_after_the_log() {
        let logs = crate::testing::install();
        let refused = CsError::new(code::CS_RUNTIME_CAPABILITY_DENIED, "kv prefix not allowed")
            .with_retryable(false);
        let panic = std::panic::catch_unwind(|| end(&refused)).expect_err("a trap does not return");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"the function ended the invocation")
        );
        assert_eq!(
            logs.lines(),
            ["[error] CS_RUNTIME_CAPABILITY_DENIED: kv prefix not allowed"]
        );
    }
}
