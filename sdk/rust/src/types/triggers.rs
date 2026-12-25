use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::enums::string_enum;
use super::{FunctionRef, wire};

string_enum! {
    /// What a schedule does when a tick comes while its last run goes on.
    pub enum OverlapPolicy {
        /// Skip the tick.
        Skip = "skip",
        /// Run it after the last run.
        Queue = "queue",
        /// Run it at once.
        Parallel = "parallel",
    }
}

string_enum! {
    /// The kind of a schedule.
    pub enum ScheduleKind {
        /// Every `every_seconds`.
        Interval = "interval",
        /// On a cron rule.
        Cron = "cron",
    }
}

string_enum! {
    /// The kind of a Cadence worker binding.
    pub enum WorkerKind {
        /// The poller takes activity tasks.
        Activity = "activity",
        /// The poller takes decision tasks and runs workflow functions.
        Workflow = "workflow",
    }
}

string_enum! {
    /// How a subscription handles its messages.
    pub enum SubscriptionMode {
        /// One message at a time.
        Ordered = "ordered",
        /// Up to `max_concurrency` at once.
        Unordered = "unordered",
    }
}

/// Schema `CreateScheduleRequest`: the body of `createSchedule`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct CreateScheduleRequest {
    /// The name: `^[a-z][a-z0-9_-]{2,63}$`.
    pub name: String,
    /// For an interval schedule, 1 to 86400. Not with `cron`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub every_seconds: Option<i64>,
    /// `skip` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap_policy: Option<OverlapPolicy>,
    /// The function to run.
    pub r#ref: FunctionRef,
    /// The event the function receives, any JSON value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
    /// `cron` when `cron` is set and `interval` otherwise, unless given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<ScheduleKind>,
    /// A 5-field cron rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// The IANA time zone of the cron rule; UTC when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    /// Up to 3600000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter_ms: Option<i64>,
}

/// Schema `UpdateScheduleRequest`: the body of `updateSchedule`. A field left
/// `None` takes its default, as on create.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct UpdateScheduleRequest {
    /// For an interval schedule, 1 to 86400. Not with `cron`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub every_seconds: Option<i64>,
    /// `skip` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap_policy: Option<OverlapPolicy>,
    /// The function to run.
    pub r#ref: FunctionRef,
    /// The event the function receives, any JSON value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
    /// `cron` when `cron` is set and `interval` otherwise, unless given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<ScheduleKind>,
    /// A 5-field cron rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// The IANA time zone of the cron rule; UTC when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    /// Up to 3600000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter_ms: Option<i64>,
}

/// Schema `Schedule`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Schedule {
    /// Its tenant.
    pub tenant: String,
    /// Its namespace.
    pub namespace: String,
    /// Its name.
    pub name: String,
    /// Its interval, for an interval schedule.
    pub every_seconds: i64,
    /// What a tick does while the last run goes on.
    pub overlap_policy: OverlapPolicy,
    /// The function it runs.
    pub r#ref: FunctionRef,
    /// The event the function receives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
    /// Whether it runs.
    pub enabled: bool,
    /// When it was created, in Unix milliseconds.
    pub created_at_ms: i64,
    /// Its kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<ScheduleKind>,
    /// Its cron rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// The time zone of the cron rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    /// Its jitter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter_ms: Option<i64>,
}

/// Schema `CreateWorkerBindingRequest`: the body of `createWorkerBinding` and
/// `updateWorkerBinding`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct CreateWorkerBindingRequest {
    /// The name: `^[a-z][a-z0-9_-]{2,63}$`. Ignored by an update.
    pub name: String,
    /// The Cadence domain.
    pub domain: String,
    /// The Cadence task list.
    pub tasklist: String,
    /// The worker ID.
    pub worker_id: String,
    /// The function each activity type runs.
    pub activity_map: BTreeMap<String, FunctionRef>,
    /// The pollers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pollers: Option<WorkerPollers>,
    /// The limits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<WorkerLimits>,
    /// `json` (the default), `msgpack` or `raw`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_codec: Option<String>,
    /// `json` (the default), `msgpack` or `raw`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_codec: Option<String>,
    /// `activity`, the default, or `workflow`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<WorkerKind>,
    /// Whether the poller serves the binding; `true` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

/// Schema `WorkerBinding`: a Cadence worker binding.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct WorkerBinding {
    /// Its tenant.
    pub tenant: String,
    /// Its namespace.
    pub namespace: String,
    /// Its name.
    pub name: String,
    /// The Cadence domain.
    pub domain: String,
    /// The Cadence task list.
    pub tasklist: String,
    /// The worker ID.
    pub worker_id: String,
    /// The function each activity type runs.
    #[serde(deserialize_with = "wire::null_as_default")]
    pub activity_map: BTreeMap<String, FunctionRef>,
    /// The pollers.
    pub pollers: WorkerPollers,
    /// The limits.
    pub limits: WorkerLimits,
    /// Whether the poller serves it.
    pub enabled: bool,
    /// `json`, `msgpack` or `raw`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_codec: Option<String>,
    /// `json`, `msgpack` or `raw`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_codec: Option<String>,
    /// `activity` or `workflow`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<WorkerKind>,
}

/// The `pollers` of a worker binding.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct WorkerPollers {
    /// Activity pollers, 0 to 256; 0 means 1.
    pub activity: i64,
}

/// The `limits` of a worker binding.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct WorkerLimits {
    /// 0 to 100000; 0 means the poller's default.
    pub max_inflight_tasks: i64,
}

/// Schema `CreateSubscriptionRequest`: the body of `createSubscription`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct CreateSubscriptionRequest {
    /// The name: `^[a-z][a-z0-9_-]{2,63}$`.
    pub name: String,
    /// A topic of the tenant's own codeQ queues.
    pub topic: String,
    /// An expression a message must match. Every message when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// The function to run.
    pub r#ref: FunctionRef,
    /// `ordered` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<SubscriptionMode>,
    /// For unordered mode; 0 takes the default, more than 64 is cut to 64.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<i64>,
}

/// Schema `UpdateSubscriptionRequest`: the body of `updateSubscription`. A
/// field left `None` takes its default, as on create.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct UpdateSubscriptionRequest {
    /// A topic of the tenant's own codeQ queues.
    pub topic: String,
    /// An expression a message must match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// The function to run.
    pub r#ref: FunctionRef,
    /// `ordered` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<SubscriptionMode>,
    /// For unordered mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<i64>,
}

/// Schema `Subscription`: a codeQ subscription.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Subscription {
    /// Its tenant.
    pub tenant: String,
    /// Its namespace.
    pub namespace: String,
    /// Its name.
    pub name: String,
    /// Its topic.
    pub topic: String,
    /// Its filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// The function it runs.
    pub r#ref: FunctionRef,
    /// How it handles its messages.
    pub mode: SubscriptionMode,
    /// Its concurrency, for unordered mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<i64>,
    /// When it was created, in Unix milliseconds.
    pub created_at_ms: i64,
    /// When it was deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted_at_ms: Option<i64>,
    /// `false` while it is disabled.
    pub enabled: bool,
}
