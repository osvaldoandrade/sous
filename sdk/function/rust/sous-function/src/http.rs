//! Requests to the hosts of `capabilities.http.allowHosts` that the tenant's
//! egress policy lets through. Private addresses are refused, also after a
//! redirect: [`CS_EGRESS_DENIED`](crate::code::CS_EGRESS_DENIED).

use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::abi;
use crate::error::{CsError, check, code};
use crate::kv::to_json;

/// A request, which [`fetch`] sends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Request {
    url: String,
    method: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    headers: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<String>,
    #[serde(rename = "isBase64Encoded", skip_serializing_if = "std::ops::Not::not")]
    base64: bool,
    #[serde(rename = "timeoutMs", skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u32>,
}

impl Request {
    /// A request of method to url, with no headers and no body.
    pub fn new(method: impl Into<String>, url: impl Into<String>) -> Self {
        Request {
            url: url.into(),
            method: method.into(),
            headers: BTreeMap::new(),
            body: None,
            base64: false,
            timeout_ms: None,
        }
    }

    /// A GET of url.
    pub fn get(url: impl Into<String>) -> Self {
        Request::new("GET", url)
    }

    /// A POST to url.
    pub fn post(url: impl Into<String>) -> Self {
        Request::new("POST", url)
    }

    /// The request with the header name, in place of one of that name.
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// The request with text as its body.
    #[must_use]
    pub fn text(mut self, text: impl Into<String>) -> Self {
        self.body = Some(text.into());
        self.base64 = false;
        self
    }

    /// The request with bytes as its body.
    #[must_use]
    pub fn bytes(mut self, bytes: &[u8]) -> Self {
        self.body = Some(STANDARD.encode(bytes));
        self.base64 = true;
        self
    }

    /// The request with value as a JSON body, and the header
    /// `content-type: application/json`.
    pub fn json<T: Serialize + ?Sized>(self, value: &T) -> Result<Self, CsError> {
        let body = String::from_utf8(to_json(value)?).unwrap_or_default();
        Ok(self.header("content-type", "application/json").text(body))
    }

    /// The request, ending after timeout_ms, within the manifest's
    /// `capabilities.http.timeoutMs`.
    #[must_use]
    pub fn timeout_ms(mut self, timeout_ms: u32) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }
}

/// The answer of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FetchResponse {
    /// The status.
    pub status: u16,
    /// The headers, by their names in lower case.
    pub headers: BTreeMap<String, String>,
    /// The body.
    pub body: Vec<u8>,
}

impl FetchResponse {
    /// Whether the status is from 200 to 299.
    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }

    /// The body as text.
    pub fn text(&self) -> Result<String, CsError> {
        String::from_utf8(self.body.clone()).map_err(|_| {
            CsError::new(
                code::CS_VALIDATION_FAILED,
                "the body of the answer is not UTF-8",
            )
        })
    }

    /// The body decoded from JSON.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T, CsError> {
        serde_json::from_slice(&self.body).map_err(|e| {
            CsError::new(
                code::CS_VALIDATION_FAILED,
                format!("the body of the answer is not the JSON expected: {e}"),
            )
        })
    }
}

/// The answer as the host writes it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    status: u16,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    body: String,
    #[serde(default)]
    is_base64_encoded: bool,
}

/// Sends request and waits for its answer. Fails with
/// `CS_RUNTIME_CAPABILITY_DENIED` for a host the manifest does not allow,
/// `CS_EGRESS_DENIED` for one the egress policy refuses, and
/// `CS_HTTP_FETCH_FAILED` when the request got no answer.
pub fn fetch(request: &Request) -> Result<FetchResponse, CsError> {
    let bytes = check(abi::http_fetch(&to_json(request)?))?.unwrap_or_default();
    let answer: Answer = serde_json::from_slice(&bytes).map_err(|e| {
        CsError::new(
            code::CS_INTERNAL,
            format!("the host answered a request with what is not an answer: {e}"),
        )
    })?;
    let body = if answer.is_base64_encoded {
        STANDARD.decode(&answer.body).map_err(|e| {
            CsError::new(
                code::CS_INTERNAL,
                format!("the host answered a body that is not base64: {e}"),
            )
        })?
    } else {
        answer.body.into_bytes()
    };
    Ok(FetchResponse {
        status: answer.status,
        headers: answer.headers,
        body,
    })
}
