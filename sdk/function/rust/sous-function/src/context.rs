//! The context of an invocation, and the events the contract shapes.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::{CsError, INVALID_EVENT};

/// The second argument of the handler, the same document in every runtime
/// (ctx of the host contract). Fields may be added; none goes away.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Context {
    /// The activation of this run, where its result and its log are kept.
    #[serde(default)]
    pub activation_id: String,
    /// When the invocation must end, in Unix milliseconds.
    #[serde(default)]
    pub deadline_ms: i64,
    /// The tenant.
    #[serde(default)]
    pub tenant: String,
    /// The namespace of the function.
    #[serde(default)]
    pub namespace: String,
    /// The name of the function.
    #[serde(default)]
    pub function: String,
    /// The alias or version the invocation named, and the version it runs.
    #[serde(default, rename = "ref")]
    pub reference: Ref,
    /// What started the invocation.
    #[serde(default)]
    pub trigger: Trigger,
    /// Who the function is invoked as.
    #[serde(default)]
    pub principal: Principal,
}

/// The alias or version an invocation named.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Ref {
    /// The alias, or "" when the invocation named a version.
    #[serde(default)]
    pub alias: String,
    /// The version that runs.
    #[serde(default)]
    pub version: u64,
}

/// What started an invocation.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Trigger {
    /// "api", "http", "schedule", "subscription", "cadence", or "invoke"
    /// for a function that another called.
    #[serde(default, rename = "type")]
    pub kind: String,
    /// The details of the trigger: the keys of each type are those of the
    /// host contract, such as `schedule_name` and `tick_id` of a tick.
    #[serde(default)]
    pub source: Map<String, Value>,
}

/// Who a function is invoked as. A function that another called is invoked
/// as that function: sub `function:<namespace>/<name>`, no roles.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Principal {
    /// The subject.
    #[serde(default)]
    pub sub: String,
    /// Its roles.
    #[serde(default)]
    pub roles: Vec<String>,
}

/// The event of a request to the HTTP gateway: the request in the shape of
/// an HTTP API payload, version 2.0. A handler only HTTP starts takes it as
/// its event.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct HttpEvent {
    /// "2.0".
    #[serde(default)]
    pub version: String,
    /// "$default".
    #[serde(default)]
    pub route_key: String,
    /// The path of the request.
    #[serde(default)]
    pub raw_path: String,
    /// The query, without the `?`.
    #[serde(default)]
    pub raw_query_string: String,
    /// The headers, without Authorization.
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// The method and the path.
    #[serde(default)]
    pub request_context: RequestContext,
    /// The body, base64: [`HttpEvent::body_bytes`] decodes it.
    #[serde(default)]
    pub body: String,
    /// Always true.
    #[serde(default)]
    pub is_base64_encoded: bool,
}

/// The method and the path of a request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RequestContext {
    /// The method and the path.
    #[serde(default)]
    pub http: RequestLine,
}

/// The method and the path of a request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RequestLine {
    /// The method, such as "POST".
    #[serde(default)]
    pub method: String,
    /// The path.
    #[serde(default)]
    pub path: String,
}

impl HttpEvent {
    /// The bytes of the body.
    pub fn body_bytes(&self) -> Result<Vec<u8>, CsError> {
        if !self.is_base64_encoded {
            return Ok(self.body.clone().into_bytes());
        }
        STANDARD.decode(&self.body).map_err(|e| {
            CsError::new(
                INVALID_EVENT,
                format!("the body of the request is not base64: {e}"),
            )
            .with_retryable(false)
        })
    }

    /// The body decoded from JSON.
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T, CsError> {
        serde_json::from_slice(&self.body_bytes()?).map_err(|e| {
            CsError::new(
                INVALID_EVENT,
                format!("the body of the request is not the JSON expected: {e}"),
            )
            .with_retryable(false)
        })
    }
}

/// The event of a task of a Cadence activity.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CadenceEvent {
    /// "cadence.activity".
    #[serde(default, rename = "type")]
    pub kind: String,
    /// The activity: domain, tasklist, workflowId, runId, activityId,
    /// activityType, workflowType and attempt.
    #[serde(default)]
    pub cadence: Map<String, Value>,
    /// The input, not decoded.
    #[serde(default)]
    pub input: CadenceInput,
}

/// The input of a Cadence activity, as Cadence delivered it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CadenceInput {
    /// The bytes, base64.
    #[serde(default)]
    pub raw_base64: String,
    /// The codec of the binding, such as "json".
    #[serde(default)]
    pub codec: String,
    /// The content type of the codec.
    #[serde(default)]
    pub content_type: String,
}

impl CadenceInput {
    /// The bytes Cadence delivered.
    pub fn bytes(&self) -> Result<Vec<u8>, CsError> {
        STANDARD.decode(&self.raw_base64).map_err(|e| {
            CsError::new(
                INVALID_EVENT,
                format!("the input of the activity is not base64: {e}"),
            )
            .with_retryable(false)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_context_reads_the_document_of_every_runtime() {
        let ctx: Context = serde_json::from_value(json!({
            "activation_id": "act-1", "deadline_ms": 1_700_000_000_000_i64, "tenant": "acme",
            "namespace": "default", "function": "probe", "ref": {"alias": "prod", "version": 3},
            "trigger": {"type": "schedule", "source": {"schedule_name": "nightly", "tick_id": "t1"}},
            "principal": {"sub": "user:1", "roles": ["role:app"]}, "later": "a field added later"
        }))
        .expect("a context");
        assert_eq!(ctx.activation_id, "act-1");
        assert_eq!(
            ctx.reference,
            Ref {
                alias: "prod".into(),
                version: 3
            }
        );
        assert_eq!(ctx.trigger.kind, "schedule");
        assert_eq!(ctx.trigger.source["tick_id"], "t1");
        assert_eq!(ctx.principal.roles, ["role:app"]);
    }

    #[test]
    fn an_http_event_gives_its_body() {
        let event: HttpEvent = serde_json::from_value(json!({
            "version": "2.0", "routeKey": "$default", "rawPath": "/v1/web/acme/default/f/prod",
            "rawQueryString": "a=1", "headers": {"content-type": "application/json"},
            "requestContext": {"http": {"method": "POST", "path": "/v1/web/acme/default/f/prod"}},
            "body": "eyJpZCI6ICLDqTQyIn0=", "isBase64Encoded": true
        }))
        .expect("an event");
        assert_eq!(event.request_context.http.method, "POST");
        assert_eq!(event.json::<Value>().expect("JSON"), json!({"id": "é42"}));
        let bad = HttpEvent {
            body: "%%".into(),
            is_base64_encoded: true,
            ..HttpEvent::default()
        };
        assert_eq!(
            bad.body_bytes().expect_err("not base64").code(),
            INVALID_EVENT
        );
    }

    #[test]
    fn a_cadence_event_gives_its_input() {
        let event: CadenceEvent = serde_json::from_value(json!({
            "type": "cadence.activity", "cadence": {"activityType": "Charge", "attempt": 1},
            "input": {"raw_base64": "eyJvcmRlcklkIjoiby00MiJ9", "codec": "json", "content_type": "application/json"}
        }))
        .expect("an event");
        assert_eq!(event.kind, "cadence.activity");
        assert_eq!(
            event.input.bytes().expect("bytes"),
            br#"{"orderId":"o-42"}"#
        );
    }
}
