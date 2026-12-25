//! Failures: the function's own, and those of the host calls.

use std::cell::Cell;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::abi;

/// A failure with a code.
///
/// A handler returns one to fail with a code of its own:
/// `Err(CsError::new("ORDER_MISSING", "no such order").with_retryable(false))`
/// fails the invocation as an Exception whose error carries the code and
/// the word on retrying. A code is a letter and up to 63 letters, digits,
/// `_`, `.` or `-`; codes that start with `CS_` are the platform's.
///
/// A host call that fails answers one too, with the code of the platform,
/// such as [`code::CS_RUNTIME_CAPABILITY_DENIED`], and `retryable` as the
/// host contract says of the code. A handler that returns it, as `?` does,
/// ends the invocation as an error it did not handle, through
/// `cs_fail_last`, as a cs-js function does that lets the error through: the
/// type it sets, such as EgressDenied or ActivityCanceled, and, for a function
/// [`invoke`](crate::invoke) called that failed on purpose, that function's
/// code and word on retrying. Only the error of the last host call that
/// failed can end it so; an older one, or one made with a code of the
/// platform, goes to the log, and the module traps: an Exception without a
/// code.
#[derive(Debug, Clone)]
pub struct CsError {
    code: String,
    message: String,
    retryable: Option<bool>,
    function_error: Option<Box<CsError>>,
    /// Which failure of a host call this is, counted in the invocation,
    /// when it is the error of one (`last_error`).
    host_failure: Option<u64>,
}

impl CsError {
    /// A failure with code and message, and no word on retrying.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        CsError {
            code: code.into(),
            message: message.into(),
            retryable: None,
            function_error: None,
            host_failure: None,
        }
    }

    /// The failure, saying whether running the work again may succeed.
    /// Queued work never runs again after false, and runs again after true
    /// while its retry policy has attempts left; without it, the policy
    /// decides.
    #[must_use]
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = Some(retryable);
        self
    }

    /// The code.
    pub fn code(&self) -> &str {
        &self.code
    }

    /// What happened.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Whether running the work again may succeed; `None` when not said.
    pub fn retryable(&self) -> Option<bool> {
        self.retryable
    }

    /// The failure that a function [`invoke`](crate::invoke) called chose,
    /// when it failed on purpose: the call fails with
    /// [`code::CS_INVOKE_FAILED`], and this is that function's own code.
    pub fn function_error(&self) -> Option<&CsError> {
        self.function_error.as_deref()
    }

    /// Whether the code is the platform's: it starts with `CS_`.
    pub fn is_platform(&self) -> bool {
        self.code.starts_with("CS_")
    }

    /// Whether this is the error of the last host call that failed, the
    /// failure `cs_fail_last` fails the invocation with.
    pub(crate) fn is_last_host_failure(&self) -> bool {
        self.host_failure.is_some() && self.host_failure == HOST_FAILURES.with(Cell::get)
    }

    /// The failure as `cs_fail` takes it.
    pub(crate) fn to_failure(&self) -> Vec<u8> {
        serde_json::to_vec(&Failure {
            code: &self.code,
            message: &self.message,
            retryable: self.retryable,
        })
        .unwrap_or_default()
    }
}

/// Two errors are equal when they say the same: which failure of a host
/// call one is does not count.
impl PartialEq for CsError {
    fn eq(&self, other: &Self) -> bool {
        self.code == other.code
            && self.message == other.message
            && self.retryable == other.retryable
            && self.function_error == other.function_error
    }
}

impl Eq for CsError {}

impl fmt::Display for CsError {
    /// `CODE: message`, as the other runtimes write it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for CsError {}

#[derive(Serialize)]
struct Failure<'a> {
    code: &'a str,
    message: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    retryable: Option<bool>,
}

/// A failure as `cs_last_error` answers it.
#[derive(Deserialize)]
struct HostFailure {
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    retryable: Option<bool>,
    #[serde(default, rename = "functionError")]
    function_error: Option<FunctionFailure>,
}

#[derive(Deserialize)]
struct FunctionFailure {
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    retryable: Option<bool>,
}

impl From<HostFailure> for CsError {
    fn from(f: HostFailure) -> Self {
        CsError {
            code: f.code,
            message: f.message,
            retryable: f.retryable,
            function_error: f.function_error.map(|e| {
                Box::new(CsError {
                    code: e.code,
                    message: e.message,
                    retryable: e.retryable,
                    function_error: None,
                    host_failure: None,
                })
            }),
            host_failure: None,
        }
    }
}

thread_local! {
    /// How many host calls of the crate failed: the number of the last
    /// failure. A module runs on one thread; tests, on several.
    static HOST_FAILURES: Cell<Option<u64>> = const { Cell::new(None) };
}

/// The last failure of a host call in this invocation, or `None` when none
/// failed. The calls of the crate answer it themselves; this is for code
/// that calls the ABI some other way.
pub fn last_error() -> Option<CsError> {
    let mut error = read_last_error()?;
    error.host_failure = HOST_FAILURES.with(Cell::get);
    Some(error)
}

/// What `cs_last_error` answers, as an error.
fn read_last_error() -> Option<CsError> {
    let bytes = abi::last_error().ok()??;
    serde_json::from_slice::<HostFailure>(&bytes)
        .ok()
        .map(CsError::from)
}

/// The failure of a host call that answered status: what `cs_last_error`
/// says, or what the status says when it says nothing. It is now the last
/// failure: an error of a call that failed before is not.
pub(crate) fn from_status(status: i32) -> CsError {
    if let Some(mut error) = read_last_error() {
        let number = HOST_FAILURES.with(|n| {
            let next = n.get().map_or(1, |last| last + 1);
            n.set(Some(next));
            next
        });
        error.host_failure = Some(number);
        return error;
    }
    let (code, message) = match status {
        abi::CS_ERR_INVALID_ARG => (
            code::CS_VALIDATION_FAILED,
            "the host could not take an argument",
        ),
        abi::CS_ERR_CAP_DENIED => (code::CS_RUNTIME_CAPABILITY_DENIED, "the call was refused"),
        abi::CS_ERR_HOST_FAILURE => (code::CS_INTERNAL, "the call failed"),
        abi::CS_ERR_CANCELED => (
            code::CS_CADENCE_CANCELED,
            "the workflow asked to cancel the activity",
        ),
        _ => (
            code::CS_INTERNAL,
            "the call failed with a status of no meaning",
        ),
    };
    CsError::new(code, format!("{message} (status {status})"))
}

/// The result of a host call that answered status.
pub(crate) fn check<T>(answer: Result<T, i32>) -> Result<T, CsError> {
    answer.map_err(from_status)
}

/// The code a handler fails with when the event is not what it takes.
pub const INVALID_EVENT: &str = "INVALID_EVENT";

/// Fails the invocation with error, and does not return: the same as a
/// handler that returns it. The error of the last host call that failed
/// ends the invocation as an error the function did not handle.
pub fn fail(error: &CsError) -> ! {
    crate::private::end(error)
}

/// The codes of the platform a host call fails with, as the host contract
/// lists them (`spec/cs.host.v1.json`, errors.hostCalls.codes).
pub mod code {
    #![allow(missing_docs)]
    pub const CS_ALREADY_EXISTS: &str = "CS_ALREADY_EXISTS";
    pub const CS_CADENCE_CANCELED: &str = "CS_CADENCE_CANCELED";
    pub const CS_CADENCE_HEARTBEAT_FAILED: &str = "CS_CADENCE_HEARTBEAT_FAILED";
    pub const CS_CADENCE_QUERY_FAILED: &str = "CS_CADENCE_QUERY_FAILED";
    pub const CS_CADENCE_UNAVAILABLE: &str = "CS_CADENCE_UNAVAILABLE";
    pub const CS_CADENCE_WORKFLOW_FAILED: &str = "CS_CADENCE_WORKFLOW_FAILED";
    pub const CS_CODEQ_NOT_CONNECTED: &str = "CS_CODEQ_NOT_CONNECTED";
    pub const CS_CODEQ_PUBLISH_FAILED: &str = "CS_CODEQ_PUBLISH_FAILED";
    pub const CS_CODEQ_UNAVAILABLE: &str = "CS_CODEQ_UNAVAILABLE";
    pub const CS_CONCURRENCY_LIMIT: &str = "CS_CONCURRENCY_LIMIT";
    pub const CS_EGRESS_DENIED: &str = "CS_EGRESS_DENIED";
    pub const CS_HTTP_FETCH_FAILED: &str = "CS_HTTP_FETCH_FAILED";
    pub const CS_INTERNAL: &str = "CS_INTERNAL";
    pub const CS_INVOKER_UNAVAILABLE: &str = "CS_INVOKER_UNAVAILABLE";
    pub const CS_INVOKE_DEPTH_EXCEEDED: &str = "CS_INVOKE_DEPTH_EXCEEDED";
    pub const CS_INVOKE_FAILED: &str = "CS_INVOKE_FAILED";
    pub const CS_NOT_FOUND: &str = "CS_NOT_FOUND";
    pub const CS_RUNTIME_CAPABILITY_DENIED: &str = "CS_RUNTIME_CAPABILITY_DENIED";
    pub const CS_RUNTIME_TIMEOUT: &str = "CS_RUNTIME_TIMEOUT";
    pub const CS_SECRET_NOT_FOUND: &str = "CS_SECRET_NOT_FOUND";
    pub const CS_SECRET_UNAVAILABLE: &str = "CS_SECRET_UNAVAILABLE";
    pub const CS_SIGNATURE_INVALID: &str = "CS_SIGNATURE_INVALID";
    pub const CS_STORAGE_CAS_FAILED: &str = "CS_STORAGE_CAS_FAILED";
    pub const CS_STORAGE_READ_FAILED: &str = "CS_STORAGE_READ_FAILED";
    pub const CS_STORAGE_UNAVAILABLE: &str = "CS_STORAGE_UNAVAILABLE";
    pub const CS_STORAGE_WRITE_FAILED: &str = "CS_STORAGE_WRITE_FAILED";
    pub const CS_TENANT_INFLIGHT_LIMIT: &str = "CS_TENANT_INFLIGHT_LIMIT";
    pub const CS_VALIDATION_FAILED: &str = "CS_VALIDATION_FAILED";

    /// Every code above, in order.
    pub const ALL: &[&str] = &[
        CS_ALREADY_EXISTS,
        CS_CADENCE_CANCELED,
        CS_CADENCE_HEARTBEAT_FAILED,
        CS_CADENCE_QUERY_FAILED,
        CS_CADENCE_UNAVAILABLE,
        CS_CADENCE_WORKFLOW_FAILED,
        CS_CODEQ_NOT_CONNECTED,
        CS_CODEQ_PUBLISH_FAILED,
        CS_CODEQ_UNAVAILABLE,
        CS_CONCURRENCY_LIMIT,
        CS_EGRESS_DENIED,
        CS_HTTP_FETCH_FAILED,
        CS_INTERNAL,
        CS_INVOKER_UNAVAILABLE,
        CS_INVOKE_DEPTH_EXCEEDED,
        CS_INVOKE_FAILED,
        CS_NOT_FOUND,
        CS_RUNTIME_CAPABILITY_DENIED,
        CS_RUNTIME_TIMEOUT,
        CS_SECRET_NOT_FOUND,
        CS_SECRET_UNAVAILABLE,
        CS_SIGNATURE_INVALID,
        CS_STORAGE_CAS_FAILED,
        CS_STORAGE_READ_FAILED,
        CS_STORAGE_UNAVAILABLE,
        CS_STORAGE_WRITE_FAILED,
        CS_TENANT_INFLIGHT_LIMIT,
        CS_VALIDATION_FAILED,
    ];
}
