use serde::{Deserialize, Serialize};

use super::enums::string_enum;
use super::{FunctionRef, FunctionResponse, InvocationError, wire};

string_enum! {
    /// The status of an activation: `queued` and `running` change, the others
    /// are final.
    pub enum ActivationStatus {
        /// Waits on the queue: an async invocation was accepted.
        Queued = "queued",
        /// Runs.
        Running = "running",
        /// Ended and returned.
        Success = "success",
        /// Ended with an error.
        Error = "error",
        /// Did not end by its deadline.
        Timeout = "timeout",
    }
}

impl ActivationStatus {
    /// Whether the status is final: anything but `queued` and `running`.
    ///
    /// A status this crate does not know counts as final, so that waiting for
    /// an activation ends and hands it over rather than asking again.
    pub fn is_terminal(&self) -> bool {
        !matches!(self, ActivationStatus::Queued | ActivationStatus::Running)
    }
}

/// Schema `Activation`: a function run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Activation {
    /// Its ID.
    pub activation_id: String,
    /// The tenant of the function.
    pub tenant: String,
    /// The namespace of the function.
    pub namespace: String,
    /// The function.
    pub function: String,
    /// The version that was asked for.
    pub r#ref: FunctionRef,
    /// What started it.
    pub trigger: Trigger,
    /// `queued`, `running`, or a final state: `success`, `error` or `timeout`.
    pub status: ActivationStatus,
    /// When it started running, or for a queued one when it was queued, in
    /// Unix milliseconds.
    pub start_ms: i64,
    /// When it ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_ms: Option<i64>,
    /// How long it ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    /// Whether the stored result was cut to its size limit.
    pub result_truncated: bool,
    /// Why it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<InvocationError>,
    /// What the function returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<FunctionResponse>,
    /// The request id of the call that started it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// The version that ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_version: Option<i64>,
    /// The activation whose code triggered this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_activation_id: Option<String>,
    /// The root of its call tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_activation_id: Option<String>,
    /// Why it was kept or reduced, when a sampling policy applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling_decision: Option<String>,
}

/// Schema `Trigger`: what started an activation.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Trigger {
    /// Such as `http`, `api`, `schedule`, `subscription` or `cadence`.
    pub r#type: String,
    /// Details of the trigger, which differ by type.
    #[serde(deserialize_with = "wire::null_as_default")]
    pub source: serde_json::Map<String, serde_json::Value>,
    /// The sampling policy that applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling: Option<SamplingPolicy>,
}

/// Schema `SamplingPolicy`: which activations of a version, or of a trigger,
/// are kept in full.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct SamplingPolicy {
    /// `always` (also when empty) keeps every activation; `head` keeps the
    /// first `head_per_minute` of a function a minute; `tail` keeps the
    /// result and the log of those that failed or were slow; `probabilistic`
    /// keeps the share `probability` of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Activations kept per minute, for `head`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_per_minute: Option<i64>,
    /// Keep failed activations, for `tail`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_on_error: Option<bool>,
    /// Keep activations slower than this, for `tail`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_on_slow_ms: Option<i64>,
    /// The share kept, for `probabilistic`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probability: Option<f64>,
}

/// Schema `ActivationLogs`: a page of a log, as JSON.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct ActivationLogs {
    /// The lines of the page.
    #[serde(deserialize_with = "wire::null_as_default")]
    pub chunks: Vec<String>,
    /// The offset after the page. Kept for older clients; use `next_cursor`.
    pub cursor: String,
    /// The offset after the page, or empty when the page holds fewer lines
    /// than the limit.
    pub next_cursor: String,
    /// Whether the log reached its size limit and was cut.
    pub truncated: bool,
}

/// Schema `LogEntry`: a line of a log, as NDJSON streams it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct LogEntry {
    /// The number of the line in the log, from 0.
    pub offset: i64,
    /// What the function logged, such as `[info] started`. It may hold line
    /// breaks.
    pub line: String,
}

/// Schema `LogTrailer`: the end of a page of a log streamed as NDJSON.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct LogTrailer {
    /// Whether there is no more to read: the log is complete and the page
    /// reaches its end.
    pub eof: bool,
    /// The cursor of the line after the page.
    pub next_cursor: String,
    /// Whether the log reached its size limit and was cut.
    pub truncated: bool,
}

/// Schema `ActivationTree`: the activations an activation started.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct ActivationTree {
    /// The activation at the root.
    pub activation_id: String,
    /// The tree.
    pub tree: ActivationTreeNode,
    /// Whether the tree was cut at `max_depth` or `max_nodes`.
    pub truncated: bool,
    /// The depth the walk stops at.
    pub max_depth: i64,
    /// The number of nodes the walk stops at.
    pub max_nodes: i64,
}

/// Schema `ActivationTreeNode`: an activation in a call tree.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct ActivationTreeNode {
    /// Its ID.
    pub activation_id: String,
    /// The activation that started it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_activation_id: Option<String>,
    /// The root of the tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_activation_id: Option<String>,
    /// The function.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    /// The version that ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    /// The type of its trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_type: Option<String>,
    /// Its status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ActivationStatus>,
    /// When it started, in Unix milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_ms: Option<i64>,
    /// How long it ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    /// The activations it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<Vec<ActivationTreeNode>>,
}

/// Which activations `listActivations` reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActivationListOptions {
    /// Only those of functions of this namespace.
    pub namespace: Option<String>,
    /// Only those of functions of this name.
    pub function: Option<String>,
    /// Only those with this status.
    pub status: Option<ActivationStatus>,
    /// Only those that started at or after this time, in Unix milliseconds.
    pub since: Option<i64>,
    /// Only those that started before this time, in Unix milliseconds.
    pub until: Option<i64>,
    /// The most items of a page, from 1 to 500.
    pub limit: Option<u32>,
    /// Where the page starts.
    pub cursor: Option<String>,
}

/// Which lines of a log to read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogOptions {
    /// The cursor to start at, from a previous page; the start of the log
    /// when `None`.
    pub cursor: Option<String>,
    /// The number of lines of a page, 1 to 500. When `None`, a page sends no
    /// `limit`, and the server pages by its own.
    pub limit: Option<u32>,
    /// For [`Logs::follow`](crate::services::Logs::follow): how long the
    /// server holds each read of the log while there is no line, at most 60
    /// seconds, which is the default.
    pub wait: Option<std::time::Duration>,
}
