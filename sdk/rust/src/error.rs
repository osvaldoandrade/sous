//! The error of every call.

use std::time::{Duration, SystemTime};

use reqwest::header::HeaderMap;
use serde::Deserialize;

use crate::types::{DeterminismViolation, ErrorCode, ErrorDetail};

/// The result of a call of this crate.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// How much of an answer that is not an error envelope becomes the message of
/// its [`Error::Api`].
const MESSAGE_PREFIX_BYTES: usize = 512;

/// What went wrong with a call.
///
/// An answer of the server outside 2xx is always [`Error::Api`], whether its
/// body is the error envelope of the API or not, unless it is longer than the
/// client reads: [`Error::AnswerTooLarge`]. A call that got no complete
/// answer, none at all or one whose body broke off while it was read, is
/// [`Error::Http`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The server answered with a status outside 2xx.
    ///
    /// The fields come from the error envelope
    /// `{"error":{code,message,request_id,details}}`. An answer that is not an
    /// envelope, such as the HTML of a proxy, has the code
    /// [`ErrorCode::Internal`] and the start of the body as its message.
    #[error("{}", api_display(*status, code, message, request_id.as_deref()))]
    #[non_exhaustive]
    Api {
        /// The HTTP status of the answer.
        status: u16,
        /// The `CS_*` code of the error.
        code: ErrorCode,
        /// What went wrong, for people.
        message: String,
        /// The request id the server logged the call under: the envelope's
        /// `request_id`, or else the `X-Request-Id` header of the answer.
        request_id: Option<String>,
        /// How long the server asked to wait before the call is repeated
        /// (`Retry-After`), when it said: a day at most. A header that is
        /// neither a whole number of seconds in digits alone nor an HTTP
        /// date in the IMF-fixdate form, or that asks for no wait, gives
        /// `None`.
        retry_after: Option<Duration>,
        /// The fields of the request at fault, for an invalid request.
        details: Vec<ErrorDetail>,
        /// The call sites that break the replay of a workflow, for
        /// [`ErrorCode::WorkflowNonDeterministic`]. Empty for every other code.
        violations: Vec<DeterminismViolation>,
    },

    /// The call got no complete answer: the connection failed, timed out or
    /// was cut, or the body of the answer, whatever its status, broke off
    /// while it was read. The last attempt's failure, when the call was
    /// repeated.
    #[error("the call to Sous failed: {0}")]
    Http(#[from] reqwest::Error),

    /// The answer is longer than the client reads, 32 MiB, as in the Go SDK.
    /// The call is not repeated: the same request would get it again.
    #[error("the answer to {operation} is larger than the {limit} bytes the client reads")]
    AnswerTooLarge {
        /// The operationId of the call.
        operation: &'static str,
        /// The most bytes the client reads of an answer.
        limit: usize,
    },

    /// The server answered with a body this crate cannot read as the type the
    /// operation answers.
    #[error("could not read the answer to {operation}: {source}")]
    Decode {
        /// The operationId of the call.
        operation: &'static str,
        /// The JSON error.
        #[source]
        source: serde_json::Error,
    },

    /// The server answered in a way the API does not describe, such as a page
    /// of a log without its trailer.
    #[error("the answer to {operation} is not as the API describes it: {reason}")]
    Protocol {
        /// The operationId of the call.
        operation: &'static str,
        /// What is wrong with the answer.
        reason: String,
    },

    /// A request body could not be written as JSON.
    #[error("could not write the request of {operation} as JSON: {source}")]
    Encode {
        /// The operationId of the call.
        operation: &'static str,
        /// The JSON error.
        #[source]
        source: serde_json::Error,
    },

    /// The call names the tenant, and the client has none: give it one with
    /// [`Client::with_tenant`](crate::Client::with_tenant). Nothing was sent.
    #[error("the client has no tenant: give it one with with_tenant")]
    NoTenant,

    /// The token source could not give a token.
    #[error("could not get an access token: {0}")]
    Token(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// An argument cannot be sent as asked, such as a path parameter that is
    /// empty, `.` or `..`, or a client built without a base URL.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// A file of a function directory could not be read.
    #[error("could not read {path}: {source}")]
    Io {
        /// The file.
        path: std::path::PathBuf,
        /// The error of the file system.
        #[source]
        source: std::io::Error,
    },

    /// The `manifest.json` of a function directory is not usable.
    #[error("the manifest {path} is not usable: {reason}")]
    Manifest {
        /// The manifest file.
        path: std::path::PathBuf,
        /// Why.
        reason: String,
    },

    /// The system gave no random bytes for the `Idempotency-Key`s a deploy
    /// makes. Nothing was sent.
    #[error("could not make an Idempotency-Key: {0}")]
    Random(#[source] std::io::Error),
}

fn api_display(status: u16, code: &ErrorCode, message: &str, request_id: Option<&str>) -> String {
    let mut text = format!("{code} (HTTP {status})");
    if !message.is_empty() {
        text.push_str(": ");
        text.push_str(message);
    }
    if let Some(id) = request_id {
        text.push_str(" [request ");
        text.push_str(id);
        text.push(']');
    }
    text
}

impl Error {
    /// Wraps the failure of a [`TokenSource`](crate::TokenSource) of the
    /// caller's own.
    pub fn token(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Error::Token(source.into())
    }

    /// The HTTP status, for [`Error::Api`].
    pub fn status(&self) -> Option<u16> {
        match self {
            Error::Api { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// The `CS_*` code, for [`Error::Api`].
    pub fn code(&self) -> Option<&ErrorCode> {
        match self {
            Error::Api { code, .. } => Some(code),
            _ => None,
        }
    }

    /// The request id the server logged the call under, for [`Error::Api`].
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Error::Api { request_id, .. } => request_id.as_deref(),
            _ => None,
        }
    }

    /// How long the server asked to wait, for [`Error::Api`].
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Error::Api { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    /// Whether the server answered 404, whatever the code. A record that does
    /// not exist is told by the code [`ErrorCode::NotFound`], as the deploy
    /// tells a missing function: a 404 of another code may come from a
    /// server that does not have the route.
    pub fn is_not_found(&self) -> bool {
        self.status() == Some(404)
    }

    /// The error of an answer outside 2xx.
    pub(crate) fn from_answer(status: u16, headers: &HeaderMap, body: &[u8]) -> Error {
        let retry_after = retry_after(headers);
        let header_request_id = headers
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty())
            .map(str::to_owned);

        #[derive(Deserialize)]
        struct Envelope {
            error: Body,
        }
        #[derive(Deserialize)]
        struct Body {
            #[serde(default)]
            code: String,
            #[serde(default)]
            message: String,
            #[serde(default)]
            request_id: Option<String>,
            #[serde(default)]
            details: Option<Vec<ErrorDetail>>,
            #[serde(default)]
            violations: Option<Vec<DeterminismViolation>>,
        }

        if let Ok(Envelope { error }) = serde_json::from_slice::<Envelope>(body) {
            if !error.code.is_empty() {
                return Error::Api {
                    status,
                    code: ErrorCode::from(error.code),
                    message: error.message,
                    request_id: error
                        .request_id
                        .filter(|id| !id.is_empty())
                        .or(header_request_id),
                    retry_after,
                    details: error.details.unwrap_or_default(),
                    violations: error.violations.unwrap_or_default(),
                };
            }
        }
        Error::Api {
            status,
            code: ErrorCode::Internal,
            message: message_of(status, body),
            request_id: header_request_id,
            retry_after,
            details: Vec::new(),
            violations: Vec::new(),
        }
    }
}

/// The message of an answer that is not an envelope: the start of its body,
/// or the status line when the body is empty.
fn message_of(status: u16, body: &[u8]) -> String {
    let mut end = body.len().min(MESSAGE_PREFIX_BYTES);
    // Do not cut a UTF-8 sequence: a byte 10xxxxxx continues the one before.
    while end > 0 && end < body.len() && body[end] & 0xC0 == 0x80 {
        end -= 1;
    }
    let text = String::from_utf8_lossy(&body[..end]);
    let text = text.trim();
    if text.is_empty() {
        let reason = reqwest::StatusCode::from_u16(status)
            .ok()
            .and_then(|s| s.canonical_reason())
            .unwrap_or("");
        return format!("{status} {reason}").trim_end().to_owned();
    }
    text.to_owned()
}

/// Whether an answer of the gateway is the gateway's own error and not the
/// function's answer. The gateway marks the answers of functions with
/// `X-CS-Answer-From: function`. An answer without the mark, as every answer
/// of a gateway older than it, is the gateway's only with a status of 400 or
/// more, a JSON content type and the error envelope with a code that starts
/// with `CS_`: a function may answer anything else, and its answer is never
/// an error, a reason to renew a token or a reason to send the request again.
pub(crate) fn is_gateway_error(status: u16, headers: &HeaderMap, body: &[u8]) -> bool {
    may_be_gateway_error(status, headers) && is_envelope(body)
}

/// What the status and the headers of an answer of the gateway say of
/// [`is_gateway_error`], whatever its body.
fn may_be_gateway_error(status: u16, headers: &HeaderMap) -> bool {
    status >= 400 && !is_marked_as_function(headers) && is_json(headers)
}

/// Whether the gateway marked an answer as the function's.
fn is_marked_as_function(headers: &HeaderMap) -> bool {
    headers
        .get("x-cs-answer-from")
        .is_some_and(|v| v.as_bytes() == b"function")
}

/// Whether the `Content-Type` of an answer names JSON: `application/json`, or
/// a type that ends in `+json`, whatever its case and its parameters.
fn is_json(headers: &HeaderMap) -> bool {
    let Some(value) = headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let media_type = value
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    media_type == "application/json" || media_type.ends_with("+json")
}

/// Whether a body is an error envelope of the API: an object `error` with a
/// `code` that starts with `CS_`.
fn is_envelope(body: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Envelope {
        error: Code,
    }
    #[derive(Deserialize)]
    struct Code {
        code: String,
    }
    serde_json::from_slice::<Envelope>(body).is_ok_and(|e| e.error.code.starts_with("CS_"))
}

/// The longest wait a `Retry-After` gives, as in the Go SDK: a day, longer
/// than any wait a policy honours.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(86_400);

/// The wait the `Retry-After` of an answer asks for: a whole number of
/// seconds in digits alone, as the API sends it, or an HTTP date in the
/// IMF-fixdate form, as a proxy in front of it may, a day at most. `None`
/// without the header, for one that is neither, such as `+3`, `1.5` or a
/// date of another form, and for a wait of 0 or a date that has passed,
/// which ask for no wait of their own: a call then waits the backoff of its
/// policy.
pub(crate) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    retry_after_at(headers, SystemTime::now())
}

/// [`retry_after`] at the time `now`.
fn retry_after_at(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let value = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    // `str::parse` takes a sign, which the three SDKs do not. Digits alone
    // fail to parse only when there are more than a u64 holds: far more than
    // a day.
    let wait = if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        Duration::from_secs(value.parse().unwrap_or(u64::MAX))
    } else {
        // A date is an IMF-fixdate, as Go and TypeScript read it. httpdate
        // also reads the RFC 850 and asctime forms, which do not read back
        // as they were written: that is how Go tells them too.
        let at = httpdate::parse_http_date(value).ok()?;
        if httpdate::fmt_http_date(at) != value {
            return None;
        }
        at.duration_since(now).ok()?
    };
    (!wait.is_zero()).then(|| wait.min(MAX_RETRY_AFTER))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.insert(*k, v.parse().expect("header value"));
        }
        map
    }

    #[test]
    fn an_envelope_gives_its_fields() {
        let body = br#"{"error":{"code":"CS_VALIDATION_FAILED","message":"bad","request_id":"req_1","details":[{"field":"name","message":"too short"}]}}"#;
        let err = Error::from_answer(400, &headers(&[("retry-after", "3")]), body);
        match err {
            Error::Api {
                status,
                code,
                message,
                request_id,
                retry_after,
                details,
                violations,
            } => {
                assert_eq!(status, 400);
                assert_eq!(code, ErrorCode::ValidationFailed);
                assert_eq!(message, "bad");
                assert_eq!(request_id.as_deref(), Some("req_1"));
                assert_eq!(retry_after, Some(Duration::from_secs(3)));
                assert_eq!(details.len(), 1);
                assert_eq!(details[0].field, "name");
                assert!(violations.is_empty());
            }
            other => panic!("not an API error: {other:?}"),
        }
    }

    #[test]
    fn an_answer_that_is_not_an_envelope_is_internal() {
        let err = Error::from_answer(
            502,
            &headers(&[("x-request-id", "req_h")]),
            b"<html>bad gateway</html>",
        );
        assert_eq!(err.code(), Some(&ErrorCode::Internal));
        assert_eq!(err.status(), Some(502));
        assert_eq!(err.request_id(), Some("req_h"));
        assert!(err.to_string().contains("<html>bad gateway</html>"));
    }

    #[test]
    fn an_empty_answer_is_named_by_its_status() {
        let err = Error::from_answer(503, &HeaderMap::new(), b"");
        match err {
            Error::Api { message, .. } => assert_eq!(message, "503 Service Unavailable"),
            other => panic!("not an API error: {other:?}"),
        }
    }

    #[test]
    fn a_long_body_is_cut() {
        let body = "é".repeat(600);
        match Error::from_answer(500, &HeaderMap::new(), body.as_bytes()) {
            Error::Api { message, .. } => assert!(message.len() <= MESSAGE_PREFIX_BYTES),
            other => panic!("not an API error: {other:?}"),
        }
    }

    #[test]
    fn retry_after_is_seconds_or_a_date_and_zero_is_none() {
        // Mon, 21 Dec 2026 10:00:00 GMT.
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_797_847_200);
        for (header, want) in [
            ("3", Some(Duration::from_secs(3))),
            (" 30 ", Some(Duration::from_secs(30))),
            (
                "Mon, 21 Dec 2026 10:00:02 GMT",
                Some(Duration::from_secs(2)),
            ),
            // The forms of a date that HTTP once had are no IMF-fixdate.
            ("Monday, 21-Dec-26 10:01:00 GMT", None),
            ("Mon Dec 21 10:00:05 2026", None),
            ("0", None),
            ("Mon, 21 Dec 2026 10:00:00 GMT", None),
            ("Mon, 21 Dec 2026 09:59:00 GMT", None),
            ("soon", None),
            ("-1", None),
            ("1.5", None),
        ] {
            let got = retry_after_at(&headers(&[("retry-after", header)]), now);
            assert_eq!(got, want, "Retry-After: {header}");
        }
        assert_eq!(retry_after_at(&HeaderMap::new(), now), None);
    }

    /// A number of seconds is written in digits alone, as the three SDKs
    /// read it: what is not, nor a date, is as if the header were absent. A
    /// wait of more than a day is a day.
    #[test]
    fn retry_after_is_digits_alone_or_a_date_and_a_day_at_most() {
        // Mon, 21 Dec 2026 10:00:00 GMT.
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_797_847_200);
        let day = Some(Duration::from_secs(86_400));
        let want = [
            ("+3", None),
            ("3 0", None),
            ("3s", None),
            ("0x10", None),
            ("1e3", None),
            ("3.0", None),
            ("007", Some(Duration::from_secs(7))),
            ("86400", day),
            ("86401", day),
            ("100000", day),
            ("99999999999999999999999", day),
            ("Wed, 23 Dec 2026 10:00:00 GMT", day),
            (
                "Tue, 22 Dec 2026 09:59:59 GMT",
                Some(Duration::from_secs(86_399)),
            ),
        ];
        let got = want.map(|(header, _)| {
            let wait = retry_after_at(&headers(&[("retry-after", header)]), now);
            (header, wait)
        });
        assert_eq!(got, want);
    }

    /// A date is an IMF-fixdate, as the three SDKs read it, and is kept only
    /// when it reads back as it was written: the RFC 850 and asctime forms
    /// that `httpdate` also reads give no wait, nor does a date in lower
    /// case.
    #[test]
    fn a_retry_after_date_is_an_imf_fixdate() {
        // Sun, 06 Nov 1994 08:49:00 GMT: 37 s before the dates below.
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(784_111_740);
        let want = [
            (
                "Sun, 06 Nov 1994 08:49:37 GMT",
                Some(Duration::from_secs(37)),
            ),
            ("Sunday, 06-Nov-94 08:49:37 GMT", None),
            ("Sun Nov  6 08:49:37 1994", None),
            ("sun, 06 nov 1994 08:49:37 gmt", None),
            ("Mon, 06 Nov 1994 08:49:37 GMT", None),
        ];
        let got = want.map(|(header, _)| {
            let wait = retry_after_at(&headers(&[("retry-after", header)]), now);
            (header, wait)
        });
        assert_eq!(got, want);
    }

    #[test]
    fn an_unknown_code_is_kept() {
        let body = br#"{"error":{"code":"CS_SOMETHING_NEW","message":"m"}}"#;
        let err = Error::from_answer(418, &HeaderMap::new(), body);
        assert_eq!(err.code().map(ErrorCode::as_str), Some("CS_SOMETHING_NEW"));
    }
}
