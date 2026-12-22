use serde::{Deserialize, Serialize};

use super::wire;

/// Schema `Info`: what the server is and can do.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Info {
    /// The release of the server, such as `v1.2.3`, or `devel`.
    pub version: String,
    /// The version of the API the server speaks: `v1`.
    pub api_version: String,
    /// The limits of the installation.
    pub limits: InfoLimits,
    /// What the installation can do.
    pub features: InfoFeatures,
}

/// Schema `InfoLimits`: the limits of the installation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct InfoLimits {
    /// The largest bundle a draft or a version may have.
    pub max_bundle_bytes: i64,
    /// The largest JSON body the control plane reads.
    pub max_request_body_bytes: i64,
    /// The largest body the gateway passes to a function.
    pub max_web_body_bytes: i64,
    /// The longest timeout a version may have.
    pub max_timeout_ms: i64,
    /// The most memory a version may have.
    pub max_memory_mb: i64,
    /// The most runs of a version at once.
    pub max_concurrency: i64,
    /// How long a draft can be published after its upload.
    pub draft_ttl_seconds: i64,
}

/// Schema `InfoFeatures`: what the installation can do.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct InfoFeatures {
    /// The runtimes functions run on, such as `cs-js`.
    #[serde(deserialize_with = "wire::null_as_default")]
    pub runtimes: Vec<String>,
    /// Whether the installation is connected to Cadence.
    pub cadence: bool,
    /// Whether a publish must carry a signature.
    pub signing_required: bool,
}
