use serde::{Deserialize, Serialize};

use super::enums::string_enum;
use super::wire;

/// Schema `EgressPolicy`: the outbound network policy of a tenant.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct EgressPolicy {
    /// Host names, or `*.domain` wildcards, that may be reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_hosts: Option<Vec<String>>,
    /// IP addresses or CIDR ranges that may be reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_cidrs: Option<Vec<String>>,
    /// Host names that may not be reached, checked first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub denied_hosts: Option<Vec<String>>,
    /// `true` refuses what nothing allows; `false` refuses only `denied_hosts`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_deny: Option<bool>,
    /// Set by the server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at_ms: Option<i64>,
}

/// Schema `AppliedEgressPolicy`: the egress policy that applies to the
/// functions of a tenant, as `getEgressPolicy` answers it and
/// `putEgressPolicy` takes it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct AppliedEgressPolicy {
    /// Host names, or `*.domain` wildcards, that may be reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_hosts: Option<Vec<String>>,
    /// IP addresses or CIDR ranges that may be reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_cidrs: Option<Vec<String>>,
    /// Host names that may not be reached, checked first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub denied_hosts: Option<Vec<String>>,
    /// `true` refuses what nothing allows; `false` refuses only `denied_hosts`.
    pub default_deny: bool,
    /// When the tenant's policy was last written. Ignored in a request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at_ms: Option<i64>,
    /// Whether the tenant has a policy of its own. Ignored in a request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configured: Option<bool>,
}

impl From<EgressPolicy> for AppliedEgressPolicy {
    fn from(policy: EgressPolicy) -> Self {
        AppliedEgressPolicy {
            allowed_hosts: policy.allowed_hosts,
            allowed_cidrs: policy.allowed_cidrs,
            denied_hosts: policy.denied_hosts,
            default_deny: policy.default_deny.unwrap_or(false),
            updated_at_ms: policy.updated_at_ms,
            configured: None,
        }
    }
}

string_enum! {
    /// The outcome of an audited change.
    pub enum AuditOutcome {
        /// The change was made.
        Success = "success",
        /// The caller was refused.
        Denied = "denied",
        /// The change failed.
        Error = "error",
    }
}

/// Schema `AuditEvent`: a change made through the control plane.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct AuditEvent {
    /// The version of the event's schema, such as `1`.
    pub schema_version: String,
    /// Its ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    /// When it happened, in RFC 3339.
    pub ts: String,
    /// The tenant.
    pub tenant: String,
    /// The sub of the principal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    /// Such as `function.publish`.
    pub action: String,
    /// Such as `fn://tenant/namespace/name@v3`.
    pub resource: String,
    /// How it ended.
    pub outcome: AuditOutcome,
    /// The request id of the change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// More about the change. It holds no secrets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<serde_json::Map<String, serde_json::Value>>,
}

/// Which events `getAuditHistory` reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuditListOptions {
    /// Only events at or after this time, in Unix milliseconds.
    pub since: Option<i64>,
    /// Only events of this principal (sub).
    pub actor: Option<String>,
    /// Only events of this action, such as `function.publish`.
    pub action: Option<String>,
    /// The most items of a page, from 1 to 500.
    pub limit: Option<u32>,
    /// Where the page starts.
    pub cursor: Option<String>,
}

/// Schema `SigningKey`: the public half of a tenant's signing key.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct SigningKey {
    /// Its id.
    pub kid: String,
    /// The algorithm, such as `ed25519`.
    pub algorithm: String,
    /// The public key, decoded from base64.
    #[serde(with = "wire::base64_bytes")]
    #[cfg_attr(test, schemars(with = "String"))]
    pub public_key: Vec<u8>,
    /// When it was made, in Unix milliseconds.
    pub created_at_ms: i64,
    /// When the tenant revoked it. `None` for a key in use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at_ms: Option<i64>,
}

/// Schema `RotatedSigningKey`: a new signing key, with the private half that
/// is returned once.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct RotatedSigningKey {
    /// Its id.
    pub kid: String,
    /// The algorithm, such as `ed25519`.
    pub algorithm: String,
    /// The public key, decoded from base64.
    #[serde(with = "wire::base64_bytes")]
    #[cfg_attr(test, schemars(with = "String"))]
    pub public_key: Vec<u8>,
    /// The private key, decoded from base64. Keep it: it cannot be read
    /// again.
    #[serde(with = "wire::base64_bytes")]
    #[cfg_attr(test, schemars(with = "String"))]
    pub private_key: Vec<u8>,
    /// When it was made, in Unix milliseconds.
    pub created_at_ms: i64,
}

impl std::fmt::Debug for RotatedSigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RotatedSigningKey")
            .field("kid", &self.kid)
            .field("algorithm", &self.algorithm)
            .field("public_key", &self.public_key)
            .field("private_key", &"<redacted>")
            .field("created_at_ms", &self.created_at_ms)
            .finish()
    }
}
