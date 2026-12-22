//! A function of cs-wasm, the WebAssembly runtime of Sous, on the crate
//! sous-function: #[handler] makes handle the export the runtime calls, and
//! the crate exports cs_alloc and cs_free.

use serde_json::{Value, json};
use sous_function::{Context, CsError, HttpEvent, HttpResponse, Response, handler, log};

/// The name of the function, as `cs fn init` wrote it.
const NAME: &str = "{{.Name}}";

#[handler]
fn handle(event: Value, ctx: Context) -> Result<Response, CsError> {
    log::info(&format!("{NAME} runs activation {}", ctx.activation_id));

    if ctx.trigger.kind != "http" && ctx.trigger.kind != "api" {
        // A failure with a code of the function's own. Not retryable: queued
        // work, such as a tick of a schedule, does not run it again.
        let why = format!("this function answers requests, not {}", ctx.trigger.kind);
        return Err(CsError::new("WRONG_TRIGGER", why).with_retryable(false));
    }

    // Through the HTTP gateway the event is the request, and its body comes
    // in base64. With cs invoke or cs fn test the event is the JSON passed.
    let input = match serde_json::from_value::<HttpEvent>(event.clone()) {
        Ok(request) if request.is_base64_encoded => {
            let body = request.body_bytes()?;
            if body.is_empty() {
                Value::Null
            } else if let Ok(input) = serde_json::from_slice(&body) {
                input
            } else {
                log::warn("the body is not JSON");
                let error = json!({ "error": "the body is not JSON" });
                return Ok(HttpResponse::new(400).json(&error)?.into());
            }
        }
        _ => event,
    };

    Ok(HttpResponse::new(200)
        .json(&json!({ "ok": true, "input": input }))?
        .into())
}
