use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::ActivationStatus;

/// Schema `InvokeAPIRequest`: the body of `invokeFunction`.
///
/// [`Invocations::sync`](crate::services::Invocations::sync) and
/// [`Invocations::async_`](crate::services::Invocations::async_) write it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct InvokeAPIRequest {
    /// The version to run.
    pub r#ref: InvokeRef,
    /// `sync`, the default, or `async`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// The event the function receives, any JSON value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<serde_json::Value>,
}

/// The `ref` of [`InvokeAPIRequest`]: the version to run, by number when
/// `version` is greater than 0, or else by alias.
///
/// A string converts to an alias and an integer to a version:
/// `InvokeRef::from("prod")`, `InvokeRef::from(3)`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct InvokeRef {
    /// The alias that names the version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    /// The version number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
}

impl InvokeRef {
    /// The version `alias` names.
    pub fn alias(alias: impl Into<String>) -> Self {
        InvokeRef {
            alias: Some(alias.into()),
            version: None,
        }
    }

    /// Version `version`.
    pub fn version(version: i64) -> Self {
        InvokeRef {
            alias: None,
            version: Some(version),
        }
    }

    /// The `{ref}` segment of a gateway path: the version when it is greater
    /// than 0, or else the alias.
    pub(crate) fn path_segment(&self) -> String {
        match (self.version, &self.alias) {
            (Some(v), _) if v > 0 => v.to_string(),
            (_, Some(alias)) => alias.clone(),
            (Some(v), None) => v.to_string(),
            (None, None) => String::new(),
        }
    }
}

impl From<&str> for InvokeRef {
    fn from(alias: &str) -> Self {
        InvokeRef::alias(alias)
    }
}

impl From<String> for InvokeRef {
    fn from(alias: String) -> Self {
        InvokeRef::alias(alias)
    }
}

impl From<&String> for InvokeRef {
    fn from(alias: &String) -> Self {
        InvokeRef::alias(alias.as_str())
    }
}

impl From<i64> for InvokeRef {
    fn from(version: i64) -> Self {
        InvokeRef::version(version)
    }
}

impl From<i32> for InvokeRef {
    fn from(version: i32) -> Self {
        InvokeRef::version(i64::from(version))
    }
}

impl From<u32> for InvokeRef {
    fn from(version: u32) -> Self {
        InvokeRef::version(i64::from(version))
    }
}

/// Schema `InvokeResult`: the outcome of a sync invocation.
///
/// A function that ran and failed is a result too: its `status` is `error` or
/// `timeout`, and `error` says why.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct InvokeResult {
    /// The activation of the run.
    pub activation_id: String,
    /// The outcome, such as `success`, `error` or `timeout`.
    pub status: ActivationStatus,
    /// What the function returned, or `None`.
    #[cfg_attr(test, schemars(required))]
    pub result: Option<FunctionResponse>,
    /// How long it ran.
    pub duration_ms: i64,
    /// Why it failed, or `None`.
    #[cfg_attr(test, schemars(required))]
    pub error: Option<InvocationError>,
}

/// Schema `InvokeQueued`: the answer of an async invocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct InvokeQueued {
    /// The activation to wait for.
    pub activation_id: String,
    /// `queued`.
    pub status: ActivationStatus,
}

/// Schema `FunctionResponse`: the response a function returns.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct FunctionResponse {
    /// The HTTP status code.
    #[serde(rename = "statusCode")]
    pub status_code: i64,
    /// The headers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<BTreeMap<String, String>>,
    /// The body; base64 when `is_base64_encoded`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// Whether `body` is base64.
    #[serde(
        rename = "isBase64Encoded",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub is_base64_encoded: Option<bool>,
}

/// Schema `InvocationError`: why a function failed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct InvocationError {
    /// The type of the error, such as `Timeout`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#type: Option<String>,
    /// The message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// The stack.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    /// The code the function chose for its failure, such as
    /// `CARD_DECLINED`, when it chose one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Whether the function said its work may succeed when it runs again;
    /// `None` when it said nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}
