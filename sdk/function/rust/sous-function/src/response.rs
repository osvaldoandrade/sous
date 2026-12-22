//! What a handler answers, under the response rule of the host contract.

use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::Serialize;
use serde_json::Value;

use crate::error::{CsError, code};

/// What a handler answers. Under the response rule of the host contract:
///
/// - [`Response::empty`], or `()`, answers 200 with no body;
/// - an [`HttpResponse`] is the HTTP response itself;
/// - [`Response::json`], or a `serde_json::Value`, answers 200 with the
///   value as JSON and the header `content-type: application/json`, as a
///   cs-js function that returns `{ ok: true }` does. A JSON object with a
///   numeric `statusCode` is read as an HTTP response, in every runtime.
#[derive(Debug, Clone, PartialEq)]
pub struct Response {
    kind: Kind,
}

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    Empty,
    Json(Value),
    Http(HttpResponse),
}

impl Response {
    /// 200 with no body.
    pub fn empty() -> Self {
        Response { kind: Kind::Empty }
    }

    /// 200 with value as JSON. Fails with `CS_VALIDATION_FAILED` when serde
    /// cannot write value as JSON.
    pub fn json<T: Serialize + ?Sized>(value: &T) -> Result<Self, CsError> {
        serde_json::to_value(value)
            .map(Response::from)
            .map_err(|e| {
                CsError::new(
                    code::CS_VALIDATION_FAILED,
                    format!("the response is not JSON: {e}"),
                )
            })
    }

    /// 200 with text as the body, and no headers.
    pub fn text(text: impl Into<String>) -> Self {
        HttpResponse::new(200).body(text).into()
    }

    /// The bytes handle answers: none for an empty 200, JSON otherwise.
    pub(crate) fn encode(&self) -> Vec<u8> {
        match &self.kind {
            Kind::Empty => Vec::new(),
            Kind::Json(Value::Null) => Vec::new(),
            Kind::Json(value) => serde_json::to_vec(value).unwrap_or_default(),
            Kind::Http(http) => serde_json::to_vec(http).unwrap_or_default(),
        }
    }
}

impl From<()> for Response {
    fn from((): ()) -> Self {
        Response::empty()
    }
}

impl From<Value> for Response {
    fn from(value: Value) -> Self {
        Response {
            kind: Kind::Json(value),
        }
    }
}

impl From<HttpResponse> for Response {
    fn from(http: HttpResponse) -> Self {
        Response {
            kind: Kind::Http(http),
        }
    }
}

/// An HTTP response: a status from 100 to 599, headers whose values are
/// text, and a body of text, or of bytes sent as base64. The runtime fails
/// the invocation with a ValidationError for a status out of range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HttpResponse {
    #[serde(rename = "statusCode")]
    status: u16,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    headers: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<String>,
    #[serde(rename = "isBase64Encoded", skip_serializing_if = "std::ops::Not::not")]
    base64: bool,
}

impl HttpResponse {
    /// A response with status, no headers and no body.
    pub fn new(status: u16) -> Self {
        HttpResponse {
            status,
            headers: BTreeMap::new(),
            body: None,
            base64: false,
        }
    }

    /// The response with the header name, in place of one of that name.
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// The response with text as its body.
    #[must_use]
    pub fn body(mut self, text: impl Into<String>) -> Self {
        self.body = Some(text.into());
        self.base64 = false;
        self
    }

    /// The response with bytes as its body, sent as base64.
    #[must_use]
    pub fn bytes(mut self, bytes: &[u8]) -> Self {
        self.body = Some(STANDARD.encode(bytes));
        self.base64 = true;
        self
    }

    /// The response with value as a JSON body, and the header
    /// `content-type: application/json`.
    pub fn json<T: Serialize + ?Sized>(self, value: &T) -> Result<Self, CsError> {
        let body = serde_json::to_string(value).map_err(|e| {
            CsError::new(
                code::CS_VALIDATION_FAILED,
                format!("the body is not JSON: {e}"),
            )
        })?;
        Ok(self.header("content-type", "application/json").body(body))
    }

    /// The status.
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The headers.
    pub fn headers(&self) -> &BTreeMap<String, String> {
        &self.headers
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn encoded(response: impl Into<Response>) -> String {
        String::from_utf8(response.into().encode()).expect("UTF-8")
    }

    #[test]
    fn each_response_encodes_as_the_rule_reads_it() {
        assert_eq!(encoded(()), "");
        assert_eq!(encoded(Response::empty()), "");
        assert_eq!(encoded(Value::Null), "");
        assert_eq!(encoded(json!({"ok": true})), r#"{"ok":true}"#);
        assert_eq!(encoded(Response::json(&[1, 2]).expect("JSON")), "[1,2]");
        assert_eq!(
            encoded(Response::text("hi")),
            r#"{"statusCode":200,"body":"hi"}"#
        );
        assert_eq!(
            encoded(
                HttpResponse::new(201)
                    .header("x-parity", "1")
                    .body("created")
            ),
            r#"{"statusCode":201,"headers":{"x-parity":"1"},"body":"created"}"#
        );
        assert_eq!(
            encoded(HttpResponse::new(200).bytes(&[0, 255])),
            r#"{"statusCode":200,"body":"AP8=","isBase64Encoded":true}"#
        );
        assert_eq!(
            encoded(HttpResponse::new(200).json(&json!({"a": 1})).expect("JSON")),
            r#"{"statusCode":200,"headers":{"content-type":"application/json"},"body":"{\"a\":1}"}"#
        );
        assert_eq!(encoded(HttpResponse::new(204)), r#"{"statusCode":204}"#);
    }

    #[test]
    fn a_value_that_is_not_json_is_refused() {
        let mut map = std::collections::HashMap::new();
        map.insert((1, 2), 3);
        assert_eq!(
            Response::json(&map).expect_err("not JSON").code(),
            code::CS_VALIDATION_FAILED
        );
    }
}
