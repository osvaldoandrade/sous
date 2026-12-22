use serde::{Deserialize, Serialize};

use super::wire;

/// A page of a list: schemas `AliasList`, `FunctionList`, `NamespaceList`,
/// `VersionList`, `ActivationList`, `ScheduleList`, `WorkerBindingList`,
/// `SubscriptionList` and `AuditEventList`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct List<T> {
    /// The items of the page, possibly none.
    #[serde(deserialize_with = "wire::null_as_default")]
    #[serde(bound(deserialize = "T: Deserialize<'de>"))]
    pub items: Vec<T>,
    /// The cursor of the next page, or empty after the last.
    pub next_cursor: String,
}

impl<T> List<T> {
    /// Whether a page follows this one.
    pub fn has_next(&self) -> bool {
        !self.next_cursor.is_empty()
    }
}

impl<T> Default for List<T> {
    fn default() -> Self {
        List {
            items: Vec::new(),
            next_cursor: String::new(),
        }
    }
}

impl<T> IntoIterator for List<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.items.into_iter()
    }
}

/// Which page of a list to read: schemas of the parameters `limit` and
/// `cursor`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListOptions {
    /// The most items of a page, from 1 to 500; the server's default, 100,
    /// when `None`.
    pub limit: Option<u32>,
    /// Where the page starts: the `next_cursor` of the page before. The first
    /// page when `None`.
    pub cursor: Option<String>,
}

impl ListOptions {
    /// Pages of at most `limit` items.
    pub fn with_limit(limit: u32) -> Self {
        ListOptions {
            limit: Some(limit),
            cursor: None,
        }
    }
}

/// The status a health check answers: schemas `HealthStatus` (`ok`),
/// `ReadyStatus` (`ready`) and `DeletedStatus` (`deleted`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Status {
    /// `ok`, `ready` or `deleted`.
    pub status: String,
}

/// Schema `HealthStatus`: the answer of `GET /healthz`.
pub type HealthStatus = Status;
/// Schema `ReadyStatus`: the answer of `GET /readyz`.
pub type ReadyStatus = Status;
/// Schema `DeletedStatus`.
pub type DeletedStatus = Status;

/// A function and the version of it to run: schema `FunctionRef`, and the
/// same shape as `ScheduleRef` and `WorkerBindingRef`.
///
/// The version wins when it is greater than 0; otherwise the alias names the
/// version.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct FunctionRef {
    /// The name of the function.
    pub function: String,
    /// The alias that names the version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    /// The version number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
}

impl FunctionRef {
    /// The version `alias` names, of `function`.
    pub fn alias(function: impl Into<String>, alias: impl Into<String>) -> Self {
        FunctionRef {
            function: function.into(),
            alias: Some(alias.into()),
            version: None,
        }
    }

    /// Version `version` of `function`.
    pub fn version(function: impl Into<String>, version: i64) -> Self {
        FunctionRef {
            function: function.into(),
            alias: None,
            version: Some(version),
        }
    }
}

/// Schema `ScheduleRef`: the function a schedule or a subscription runs.
pub type ScheduleRef = FunctionRef;
/// Schema `WorkerBindingRef`: the function a Cadence activity type runs.
pub type WorkerBindingRef = FunctionRef;
