use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::enums::string_enum;
use super::wire;

/// Schema `PublishVersionRequest`: the body of `publishVersion`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct PublishVersionRequest {
    /// The draft to publish.
    pub draft_id: String,
    /// How the version runs. Limits left at `None` or 0 take the manifest's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<VersionConfig>,
    /// An alias to point at the new version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
}

/// Schema `VersionConfig`: how a version runs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct VersionConfig {
    /// 0, or 1 to 900000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<i64>,
    /// 0, or 16 to 4096.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<i64>,
    /// 0, or 1 to 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<i64>,
    /// The environment of the function.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<BTreeMap<String, String>>,
    /// The capabilities of the manifest, which the runtime enforces: kv,
    /// codeq and http in the shape of the manifest's, invoke, the functions
    /// the function may call, when it lists any, and cadence, the Cadence
    /// domains whose workflows it may start and talk to, when it lists any.
    /// A publish may leave them out; the server refuses others than the
    /// manifest's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<serde_json::Map<String, serde_json::Value>>,
    /// The roles that may run the version, by trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authz: Option<VersionAuthz>,
    /// Secret references: `NAME`, `NAME=provider/path` or
    /// `NAME=provider/path#json-field:key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secrets: Option<Vec<String>>,
    /// When the activation of a call whose caller waits is written: `sync`
    /// (the default, also when `None`) before the call is answered, or
    /// `async` after, so that a read right after the answer may not find it
    /// yet. A publish that leaves it out takes the manifest's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<Durability>,
    /// Which activations of the version are kept in full, when their trigger
    /// carries no policy of its own: `None` keeps every one. A publish that
    /// leaves it out takes the manifest's; a signature covers it when it is
    /// set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling: Option<super::SamplingPolicy>,
    /// When the lines a function logs are written: `end` (the default, also
    /// when `None`) with the final state of the activation, or `live`, also
    /// while the function runs, for a reader that follows the log. A publish
    /// that leaves it out takes the manifest's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs: Option<Logs>,
}

string_enum! {
    /// When the activation of a call whose caller waits is written.
    pub enum Durability {
        /// Before the call is answered: a read right after the answer finds
        /// it. The default.
        Sync = "sync",
        /// After the call is answered, with the activations of other calls
        /// in one write: a read right after the answer may not find it yet.
        /// Calls with an Idempotency-Key, Cadence activities and queued work
        /// are written before the answer whatever the version says.
        Async = "async",
    }
}

string_enum! {
    /// When the lines a function logs are written.
    pub enum Logs {
        /// With the final state of the activation: until the function
        /// returns, the log reads as empty. The default.
        End = "end",
        /// Also while the function runs, a few lines at a time, so that a
        /// reader that follows the log sees them as they come. The log is
        /// written whole at the end all the same.
        Live = "live",
    }
}

/// Schema `VersionAuthz`: the roles that may run a version, by trigger.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct VersionAuthz {
    /// Roles that may run the version through the gateway or the invoke API.
    /// None lets nobody.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invoke_http_roles: Option<Vec<String>>,
    /// Roles that may run it from a schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invoke_schedule_roles: Option<Vec<String>>,
    /// Roles that may run it from Cadence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invoke_cadence_roles: Option<Vec<String>>,
}

/// Schema `Version`: a published version of a function.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Version {
    /// The version number.
    pub version: i64,
    /// The SHA-256 of its bundle, in hex.
    pub sha256: String,
    /// How it runs.
    pub config: VersionConfig,
    /// When it was published, in Unix milliseconds.
    pub published_at_ms: i64,
    /// The signature it was published with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<BundleSignature>,
}

/// Schema `BundleSignature`: the signature a version was published with.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct BundleSignature {
    /// The id of the signing key.
    pub kid: String,
    /// The algorithm, such as `ed25519`.
    pub algorithm: String,
    /// The signature, decoded from base64.
    #[serde(with = "wire::base64_bytes")]
    #[cfg_attr(test, schemars(with = "String"))]
    pub sig: Vec<u8>,
    /// When it was signed, in Unix milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_at_ms: Option<i64>,
}

/// Schema `VersionPublished`: the answer of `publishVersion`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct VersionPublished {
    /// The version number.
    pub version: i64,
    /// The SHA-256 of the published bundle, imports included, in hex.
    pub sha256: String,
    /// When it was published, in Unix milliseconds.
    pub published_at_ms: i64,
}
