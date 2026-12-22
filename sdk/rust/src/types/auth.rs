use serde::{Deserialize, Serialize};

use super::wire;

/// Schema `LoginInfo`: where a client gets a token the installation accepts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct LoginInfo {
    /// The identity provider, such as `tikti`.
    pub provider: String,
    /// The provider's URL, as written in the tokens it issues.
    pub issuer: String,
    /// Where an API key is exchanged for access tokens.
    pub token_url: String,
    /// The client in the provider that the tokens must be for.
    pub audience: String,
}

/// Schema `Whoami`: how the installation reads the caller's token.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Whoami {
    /// The subject of the token.
    pub sub: String,
    /// The tenant of the token.
    pub tenant: String,
    /// The actions and roles the token grants.
    #[serde(deserialize_with = "wire::null_as_default")]
    pub roles: Vec<String>,
    /// When the token expires, in Unix seconds.
    pub expires_at: i64,
}
