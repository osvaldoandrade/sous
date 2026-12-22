//! The log, codeQ, the secrets and the calls of other functions.

use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::abi;
use crate::error::{CsError, check, code};
use crate::kv::to_json;
use crate::response::{HttpResponse, Response};

/// Lines of the activation's log, read with `cs fn logs`: `[level]
/// message`, with the secrets of the version replaced by `[redacted]`.
pub mod log {
    use crate::abi;

    fn write(level: i32, message: &str) {
        // The log has no failure a function can act on.
        let _ = abi::log_write(level, message.as_bytes());
    }

    /// Writes `[info] message`.
    pub fn info(message: &str) {
        write(abi::CS_LOG_INFO, message);
    }

    /// Writes `[warn] message`.
    pub fn warn(message: &str) {
        write(abi::CS_LOG_WARN, message);
    }

    /// Writes `[error] message`.
    pub fn error(message: &str) {
        write(abi::CS_LOG_ERROR, message);
    }
}

/// Messages on the codeQ topics of the tenant.
pub mod codeq {
    use serde::Serialize;

    use crate::abi;
    use crate::error::{CsError, check};
    use crate::kv::to_json;

    /// Publishes payload, JSON or text, on topic, which must match one of
    /// `capabilities.codeq.publishTopics`; topics under `cs.` are the
    /// platform's.
    pub fn publish(topic: &str, payload: &[u8]) -> Result<(), CsError> {
        check(abi::codeq_publish(topic.as_bytes(), payload)).map(drop)
    }

    /// Publishes payload as JSON.
    pub fn publish_json<T: Serialize + ?Sized>(topic: &str, payload: &T) -> Result<(), CsError> {
        publish(topic, &to_json(payload)?)
    }
}

/// The secrets the version's configuration names (`config.secrets`),
/// fetched when the invocation starts.
pub mod env {
    use crate::abi;
    use crate::error::{CsError, check, code};

    /// The value of the secret name, or `None` when the version has no
    /// such secret.
    pub fn get(name: &str) -> Result<Option<String>, CsError> {
        check(abi::env_get(name.as_bytes()))?
            .map(|bytes| {
                String::from_utf8(bytes).map_err(|_| {
                    CsError::new(
                        code::CS_VALIDATION_FAILED,
                        format!("the secret {name} is not UTF-8"),
                    )
                })
            })
            .transpose()
    }

    /// The names of the secrets, sorted.
    pub fn list() -> Result<Vec<String>, CsError> {
        let bytes = check(abi::env_list())?.unwrap_or_default();
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        serde_json::from_slice(&bytes).map_err(|e| {
            CsError::new(
                code::CS_INTERNAL,
                format!("the host answered names that are not a JSON array: {e}"),
            )
        })
    }
}

/// The request of [`invoke`].
#[derive(Serialize)]
struct InvokeRequest<'a> {
    #[serde(rename = "ref")]
    reference: &'a str,
    event: serde_json::Value,
    #[serde(rename = "timeoutMs", skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u32>,
}

/// What a function [`invoke`] called answered, under the response rule: its
/// status, headers and body, and the activation that ran it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Invoked {
    /// The activation that ran the function.
    #[serde(default)]
    pub activation_id: String,
    /// The status.
    pub status_code: u16,
    /// The headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// The body; base64 when `is_base64_encoded`.
    #[serde(default)]
    pub body: String,
    /// Whether the body is base64.
    #[serde(default)]
    pub is_base64_encoded: bool,
}

impl Invoked {
    /// The bytes of the body.
    pub fn bytes(&self) -> Result<Vec<u8>, CsError> {
        if !self.is_base64_encoded {
            return Ok(self.body.clone().into_bytes());
        }
        STANDARD.decode(&self.body).map_err(|e| {
            CsError::new(
                code::CS_VALIDATION_FAILED,
                format!("the body is not base64: {e}"),
            )
        })
    }

    /// The body as text.
    pub fn text(&self) -> Result<String, CsError> {
        String::from_utf8(self.bytes()?)
            .map_err(|_| CsError::new(code::CS_VALIDATION_FAILED, "the body is not UTF-8"))
    }

    /// The body decoded from JSON; `None` when there is none.
    pub fn json<T: DeserializeOwned>(&self) -> Result<Option<T>, CsError> {
        let bytes = self.bytes()?;
        if bytes.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(&bytes).map(Some).map_err(|e| {
            CsError::new(
                code::CS_VALIDATION_FAILED,
                format!("the body is not the JSON expected: {e}"),
            )
        })
    }
}

impl From<Invoked> for Response {
    /// What the function answered, as this function's own answer.
    fn from(invoked: Invoked) -> Self {
        let mut http = HttpResponse::new(invoked.status_code);
        for (name, value) in invoked.headers {
            http = http.header(name, value);
        }
        let http = match (invoked.is_base64_encoded, invoked.body.is_empty()) {
            (_, true) => http,
            (false, false) => http.body(invoked.body),
            (true, false) => match STANDARD.decode(&invoked.body) {
                Ok(bytes) => http.bytes(&bytes),
                Err(_) => http.body(invoked.body),
            },
        };
        http.into()
    }
}

/// Calls a function of the tenant and waits for its answer.
///
/// reference is `function`, `namespace/function`, and `@alias` or
/// `@version` after it (the latest version without); the function must be
/// one of the manifest's `capabilities.invoke.functions`, or the call fails
/// with `CS_RUNTIME_CAPABILITY_DENIED`. It runs as an activation of its own,
/// a child of this one, until the earlier of this function's deadline, its
/// own timeout and `timeout_ms`. It fails with `CS_INVOKE_FAILED` when the
/// function failed, with [`CsError::function_error`] when it chose a code,
/// `CS_RUNTIME_TIMEOUT` when it ran out of time, `CS_NOT_FOUND`,
/// `CS_INVOKE_DEPTH_EXCEEDED`, and `CS_CONCURRENCY_LIMIT` or
/// `CS_TENANT_INFLIGHT_LIMIT` when there is no room for it now.
pub fn invoke<T: Serialize + ?Sized>(
    reference: &str,
    event: &T,
    timeout_ms: Option<u32>,
) -> Result<Invoked, CsError> {
    let event = serde_json::to_value(event).map_err(|e| {
        CsError::new(
            code::CS_VALIDATION_FAILED,
            format!("the event is not JSON: {e}"),
        )
    })?;
    let request = to_json(&InvokeRequest {
        reference,
        event,
        timeout_ms,
    })?;
    let bytes = check(abi::invoke(&request))?.unwrap_or_default();
    serde_json::from_slice(&bytes).map_err(|e| {
        CsError::new(
            code::CS_INTERNAL,
            format!("the host answered a call that is not a response: {e}"),
        )
    })
}
