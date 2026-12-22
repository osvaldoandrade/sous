use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};

use super::{Version, wire};

/// Schema `CreateFunctionRequest`: the body of `createFunction`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct CreateFunctionRequest {
    /// The name of the function: `^[a-z][a-z0-9_-]{2,63}$`.
    pub name: String,
    /// The runtime; `cs-js` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<String>,
    /// The entry file; `function.js` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<String>,
    /// The handler; `default` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handler: Option<String>,
}

impl CreateFunctionRequest {
    /// A function of the default runtime, entry and handler.
    pub fn new(name: impl Into<String>) -> Self {
        CreateFunctionRequest {
            name: name.into(),
            ..Default::default()
        }
    }
}

/// Schema `Function`: a function of a namespace.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Function {
    /// Its tenant.
    pub tenant: String,
    /// Its namespace.
    pub namespace: String,
    /// Its name.
    pub name: String,
    /// Its runtime.
    pub runtime: String,
    /// Its entry file.
    pub entry: String,
    /// Its handler.
    pub handler: String,
    /// When it was created, in Unix milliseconds.
    pub created_at_ms: i64,
    /// When it was deleted, in Unix milliseconds, or `None`.
    #[cfg_attr(test, schemars(required))]
    pub deleted_at_ms: Option<i64>,
}

/// Schema `FunctionDetail`: a function, its aliases and its latest version.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct FunctionDetail {
    /// The function.
    pub function: Function,
    /// Its aliases.
    #[serde(deserialize_with = "wire::null_as_default")]
    pub aliases: Vec<Alias>,
    /// The newest version, or `None` when none was published.
    #[cfg_attr(test, schemars(required))]
    pub latest_version: Option<Version>,
}

/// Schema `UploadDraftRequest`: the files of a draft, each in standard
/// base64, by path.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct UploadDraftRequest {
    /// The files of the bundle, by path, each in standard base64. The bundle
    /// needs a `manifest.json` to be published.
    pub files: BTreeMap<String, String>,
}

impl UploadDraftRequest {
    /// The request of files given as raw bytes, by path; each is encoded in
    /// base64.
    pub fn from_files<I, P, B>(files: I) -> Self
    where
        I: IntoIterator<Item = (P, B)>,
        P: Into<String>,
        B: AsRef<[u8]>,
    {
        UploadDraftRequest {
            files: files
                .into_iter()
                .map(|(path, bytes)| (path.into(), STANDARD.encode(bytes.as_ref())))
                .collect(),
        }
    }
}

/// Schema `DraftUploaded`: a stored draft.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct DraftUploaded {
    /// The ID to publish the draft with.
    pub draft_id: String,
    /// The SHA-256 of the canonical bundle of the files, in hex.
    pub sha256: String,
    /// The size of that bundle.
    pub size_bytes: i64,
    /// When the draft expires, in Unix milliseconds.
    pub expires_at_ms: i64,
}

/// Schema `SetAliasRequest`: the body of `setAlias`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct SetAliasRequest {
    /// The version the alias points at.
    pub version: i64,
}

/// Schema `Alias`: an alias of a function.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Alias {
    /// The alias.
    pub alias: String,
    /// The version it points at.
    pub version: i64,
    /// When it was set, in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Schema `Namespace`: a namespace that holds functions.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[non_exhaustive]
pub struct Namespace {
    /// Its name.
    pub name: String,
}
