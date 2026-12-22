use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use futures::Stream;
use futures::future::BoxFuture;
use reqwest::Method;
use serde::Deserialize;

use super::paginate;
use crate::client::{Call, Client};
use crate::error::{Error, Result};
use crate::types::{
    Alias, CreateFunctionRequest, DraftUploaded, Function, FunctionDetail, List, ListOptions,
    PublishVersionRequest, UploadDraftRequest, VersionConfig, VersionPublished,
};

/// The functions of the namespace.
#[derive(Clone, Debug)]
pub struct Functions {
    client: Client,
}

/// The body of a draft upload: the files as JSON, or the bundle as an
/// archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DraftUpload {
    /// The files, by path, each in base64: `application/json`.
    Files(UploadDraftRequest),
    /// A `.tar.gz` of the files: `application/gzip`.
    Gzip(Bytes),
    /// A `.tar` of the files: `application/x-tar`.
    Tar(Bytes),
}

impl From<UploadDraftRequest> for DraftUpload {
    fn from(files: UploadDraftRequest) -> Self {
        DraftUpload::Files(files)
    }
}

impl Call<FunctionDetail> {
    /// Also reads a function whose delete has not finished
    /// (`include_deleted=true`).
    pub fn include_deleted(self) -> Self {
        self.query("include_deleted", "true")
    }
}

impl Functions {
    pub(crate) fn new(client: Client) -> Self {
        Functions { client }
    }

    /// `createFunction`. A function that exists with the same runtime, entry
    /// and handler is answered as it is.
    pub fn create(&self, request: &CreateFunctionRequest) -> Call<Function> {
        self.client
            .call(
                "createFunction",
                Method::POST,
                self.client.namespace_path().lit("functions"),
            )
            .json(request)
    }

    /// `listFunctions`: one page.
    pub fn list_page(&self, options: &ListOptions) -> Call<List<Function>> {
        self.client
            .call(
                "listFunctions",
                Method::GET,
                self.client.namespace_path().lit("functions"),
            )
            .page(options)
    }

    /// `listFunctions`: every function of the namespace, page after page.
    pub fn list(
        &self,
        options: ListOptions,
    ) -> impl Stream<Item = Result<Function>> + Send + 'static + use<> {
        let this = self.clone();
        let limit = options.limit;
        paginate(options.cursor, move |cursor| {
            this.list_page(&ListOptions { limit, cursor }).into_future()
        })
    }

    /// `getFunction`: the function, its aliases and its latest version.
    pub fn get(&self, name: &str) -> Call<FunctionDetail> {
        self.client.call(
            "getFunction",
            Method::GET,
            self.client
                .namespace_path()
                .lit("functions")
                .param("name", name),
        )
    }

    /// `deleteFunction`.
    pub fn delete(&self, name: &str) -> Call<()> {
        self.client.call_empty(
            "deleteFunction",
            Method::DELETE,
            self.client
                .namespace_path()
                .lit("functions")
                .param("name", name),
        )
    }

    /// `uploadDraft`: a new draft of the function, from the files as JSON or
    /// from an archive of them.
    ///
    /// ```no_run
    /// # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
    /// use sous_client::types::UploadDraftRequest;
    ///
    /// let files = UploadDraftRequest::from_files([
    ///     ("manifest.json", std::fs::read("hello/manifest.json").unwrap_or_default()),
    ///     ("function.js", std::fs::read("hello/function.js").unwrap_or_default()),
    /// ]);
    /// let draft = client.functions().upload_draft("hello", files).await?;
    /// println!("draft {}", draft.draft_id);
    /// # Ok(())
    /// # }
    /// ```
    pub fn upload_draft(&self, name: &str, upload: impl Into<DraftUpload>) -> Call<DraftUploaded> {
        let call = self.client.call(
            "uploadDraft",
            Method::PUT,
            self.client
                .namespace_path()
                .lit("functions")
                .param("name", name)
                .lit("draft"),
        );
        match upload.into() {
            DraftUpload::Files(files) => call.json(&files),
            DraftUpload::Gzip(bytes) => call.body(bytes, "application/gzip"),
            DraftUpload::Tar(bytes) => call.body(bytes, "application/x-tar"),
        }
    }

    /// Deploys the function in directory `dir`, as `cs` does:
    ///
    /// 1. It reads `manifest.json`, and refuses a runtime other than `cs-js`
    ///    (also when none is named), `cs-python` and `cs-wasm`.
    /// 2. It creates the function when it does not exist.
    /// 3. It uploads a draft of `manifest.json`, the entry file of the runtime
    ///    (`function.js`, `function.py` or `module.wasm`) and the files that
    ///    the manifest's imports name by `path`, none of which may be outside
    ///    the directory.
    /// 4. It publishes the draft, signed by the options'
    ///    [signer](DeployOptions::with_signer) when they have one, and points
    ///    the alias of the options at the new version.
    ///
    /// The configuration of the version is the one of the options, with the
    /// limits of the manifest (`timeoutMs`, `memoryMb`, `maxConcurrency`) that
    /// are set filling those the options leave at `None` or 0. The alias is
    /// set with `setAlias` after the publish, rather than by the publish
    /// itself, so that it moves also when the publish answers with a version
    /// made before.
    ///
    /// The files are read with `std::fs`, which blocks the task while it reads
    /// a manifest and an entry file; these are small, and the calls that
    /// follow take far longer.
    ///
    /// ```no_run
    /// # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
    /// use sous_client::services::DeployOptions;
    ///
    /// let deployed = client
    ///     .functions()
    ///     .deploy("functions/hello", DeployOptions::with_alias("prod"))
    ///     .await?;
    /// println!("{} is at version {}", deployed.function.name, deployed.version.version);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn deploy(
        &self,
        dir: impl AsRef<Path>,
        options: DeployOptions,
    ) -> Result<Deployment> {
        let bundle = Bundle::read(dir.as_ref(), options.name.as_deref())?;
        let name = bundle.name.as_str();

        let (function, created) = match self.get(name).await {
            Ok(detail) => (detail.function, false),
            Err(err) if err.is_not_found() => {
                let request = CreateFunctionRequest {
                    name: name.to_owned(),
                    runtime: Some(bundle.runtime.clone()),
                    entry: Some(bundle.entry.clone()),
                    handler: Some("default".to_owned()),
                };
                (self.create(&request).await?, true)
            }
            Err(err) => return Err(err),
        };

        let draft = self
            .upload_draft(name, UploadDraftRequest::from_files(bundle.files))
            .await?;

        let config = merge_limits(options.config, bundle.limits);
        let mut publish = self.client.versions().publish(
            name,
            &PublishVersionRequest {
                draft_id: draft.draft_id.clone(),
                config: Some(config.clone()),
                alias: None,
            },
        );
        if let Some(sign) = &options.sign {
            publish = publish.signature(sign.0(draft.clone(), config).await?);
        }
        let version = publish.await?;

        let alias = match options.alias.as_deref().filter(|a| !a.is_empty()) {
            Some(alias) => Some(
                self.client
                    .aliases()
                    .set(name, alias, version.version)
                    .await?,
            ),
            None => None,
        };

        Ok(Deployment {
            function,
            created,
            draft,
            version,
            alias,
        })
    }
}

/// The configuration of a publish: that of the options, with the limits of
/// the manifest that are set for those the options leave at `None` or 0.
fn merge_limits(mut config: VersionConfig, limits: ManifestLimits) -> VersionConfig {
    let pick = |given: Option<i64>, manifest: Option<i64>| {
        given
            .filter(|v| *v > 0)
            .or(manifest.filter(|v| *v > 0))
            .or(given)
    };
    config.timeout_ms = pick(config.timeout_ms, limits.timeout_ms);
    config.memory_mb = pick(config.memory_mb, limits.memory_mb);
    config.max_concurrency = pick(config.max_concurrency, limits.max_concurrency);
    config
}

/// The signing callback of a deploy: see [`DeployOptions::with_signer`].
type SignFn =
    dyn Fn(DraftUploaded, VersionConfig) -> BoxFuture<'static, Result<String>> + Send + Sync;

/// A signing callback, shared by the copies of the options.
#[derive(Clone)]
pub struct Signer(Arc<SignFn>);

impl fmt::Debug for Signer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Signer(..)")
    }
}

/// How [`Functions::deploy`] deploys a function.
#[derive(Clone, Debug, Default)]
pub struct DeployOptions {
    /// The name of the function. By default, the `name` of the manifest, or
    /// else the name of the directory.
    pub name: Option<String>,
    /// The alias to point at the new version. None when `None`.
    pub alias: Option<String>,
    /// The configuration of the version. Limits left `None` or 0 take the
    /// manifest's that are set; the server fills in the rest.
    pub config: VersionConfig,
    /// The signing callback, set with [`with_signer`](DeployOptions::with_signer).
    pub sign: Option<Signer>,
}

impl DeployOptions {
    /// A deploy that points `alias` at the new version.
    pub fn with_alias(alias: impl Into<String>) -> Self {
        DeployOptions {
            alias: Some(alias.into()),
            ..Default::default()
        }
    }

    /// Signs the publish: `sign` is called after the upload with the draft
    /// and the configuration of the publish, and returns the `X-CS-Signature`
    /// header, `<kid>:<signature>`, which the publish sends. An error of the
    /// callback stops the deploy before the publish.
    ///
    /// ```no_run
    /// # fn sign_bundle(sha256: &str, timeout_ms: Option<i64>) -> String { String::new() }
    /// use sous_client::services::DeployOptions;
    ///
    /// let options = DeployOptions::with_alias("prod").with_signer(|draft, config| async move {
    ///     Ok(sign_bundle(&draft.sha256, config.timeout_ms))
    /// });
    /// ```
    pub fn with_signer<F, Fut>(mut self, sign: F) -> Self
    where
        F: Fn(DraftUploaded, VersionConfig) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String>> + Send + 'static,
    {
        self.sign = Some(Signer(Arc::new(move |draft, config| {
            Box::pin(sign(draft, config))
        })));
        self
    }
}

/// What [`Functions::deploy`] did.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Deployment {
    /// The function.
    pub function: Function,
    /// Whether the deploy created it.
    pub created: bool,
    /// The draft of the files.
    pub draft: DraftUploaded,
    /// The version the draft became.
    pub version: VersionPublished,
    /// The alias, when the options named one.
    pub alias: Option<Alias>,
}

/// The fields of `manifest.json` a deploy reads.
#[derive(Default, Deserialize)]
struct Manifest {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    runtime: Option<String>,
    #[serde(default)]
    limits: Option<ManifestLimits>,
    #[serde(default)]
    imports: Option<BTreeMap<String, ManifestImport>>,
}

#[derive(Clone, Copy, Default, Deserialize)]
struct ManifestLimits {
    #[serde(default, rename = "timeoutMs")]
    timeout_ms: Option<i64>,
    #[serde(default, rename = "memoryMb")]
    memory_mb: Option<i64>,
    #[serde(default, rename = "maxConcurrency")]
    max_concurrency: Option<i64>,
}

#[derive(Default, Deserialize)]
struct ManifestImport {
    #[serde(default)]
    path: Option<String>,
}

/// The files of a function directory, as a deploy uploads them.
struct Bundle {
    name: String,
    runtime: String,
    entry: String,
    limits: ManifestLimits,
    files: BTreeMap<String, Vec<u8>>,
}

/// The runtimes a manifest may name.
const RUNTIMES: &[&str] = &["cs-js", "cs-python", "cs-wasm"];

/// The file a bundle of the runtime runs, as the server's bundles name it.
fn entry_file(runtime: &str) -> &'static str {
    match runtime {
        "cs-python" => "function.py",
        "cs-wasm" => "module.wasm",
        _ => "function.js",
    }
}

impl Bundle {
    fn read(dir: &Path, name: Option<&str>) -> Result<Bundle> {
        let manifest_path = dir.join("manifest.json");
        let raw = read_file(&manifest_path)?;
        let manifest: Manifest = serde_json::from_slice(&raw).map_err(|e| Error::Manifest {
            path: manifest_path.clone(),
            reason: format!("not valid JSON: {e}"),
        })?;

        let name = name
            .map(str::to_owned)
            .or_else(|| manifest.name.clone().filter(|n| !n.trim().is_empty()))
            .or_else(|| directory_name(dir))
            .ok_or_else(|| Error::Manifest {
                path: manifest_path.clone(),
                reason: "no name: give one in the options or in the manifest".into(),
            })?;
        let runtime = manifest
            .runtime
            .clone()
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| "cs-js".to_owned());
        if !RUNTIMES.contains(&runtime.as_str()) {
            return Err(Error::Manifest {
                path: manifest_path,
                reason: format!("the runtime {runtime:?} is none of {}", RUNTIMES.join(", ")),
            });
        }
        let entry = entry_file(&runtime).to_owned();

        let mut files = BTreeMap::new();
        files.insert("manifest.json".to_owned(), raw);
        files.insert(entry.clone(), read_file(&dir.join(&entry))?);
        // Imports by path are files of the bundle, which the server freezes
        // into it at publish time.
        for (specifier, import) in manifest.imports.iter().flatten() {
            let Some(path) = import.path.as_deref().filter(|p| !p.is_empty()) else {
                continue;
            };
            let relative = bundle_path(path).ok_or_else(|| Error::Manifest {
                path: manifest_path.clone(),
                reason: format!("the import {specifier:?} names {path:?}, which is not a path inside the function"),
            })?;
            let key = relative
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            if let std::collections::btree_map::Entry::Vacant(slot) = files.entry(key) {
                slot.insert(read_file(&dir.join(&relative))?);
            }
        }

        Ok(Bundle {
            name,
            runtime,
            entry,
            limits: manifest.limits.unwrap_or_default(),
            files,
        })
    }
}

fn read_file(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|source| Error::Io {
        path: path.to_owned(),
        source,
    })
}

fn directory_name(dir: &Path) -> Option<String> {
    let absolute = if dir.is_absolute() {
        dir.to_owned()
    } else {
        std::env::current_dir().ok()?.join(dir)
    };
    let mut parts: Vec<String> = Vec::new();
    for component in absolute.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_string_lossy().into_owned()),
            Component::ParentDir => {
                parts.pop();
            }
            _ => {}
        }
    }
    parts.pop().filter(|n| !n.is_empty())
}

/// A relative path that stays inside the function directory, or `None`.
fn bundle_path(path: &str) -> Option<PathBuf> {
    let path = Path::new(path.strip_prefix("./").unwrap_or(path));
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            _ => return None,
        }
    }
    (!out.as_os_str().is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_import_path_stays_inside() {
        assert_eq!(bundle_path("lib/zod.js"), Some(PathBuf::from("lib/zod.js")));
        assert_eq!(
            bundle_path("./lib/zod.js"),
            Some(PathBuf::from("lib/zod.js"))
        );
        assert_eq!(bundle_path("../secret"), None);
        assert_eq!(bundle_path("/etc/passwd"), None);
        assert_eq!(bundle_path("lib/../../x"), None);
    }

    #[test]
    fn the_limits_of_the_manifest_fill_those_left_out() {
        let limits = ManifestLimits {
            timeout_ms: Some(3000),
            memory_mb: Some(64),
            max_concurrency: Some(0),
        };
        let config = VersionConfig {
            timeout_ms: Some(9000),
            memory_mb: Some(0),
            ..Default::default()
        };
        let merged = merge_limits(config, limits);
        assert_eq!(merged.timeout_ms, Some(9000));
        assert_eq!(merged.memory_mb, Some(64));
        assert_eq!(merged.max_concurrency, None);
    }

    #[test]
    fn the_entry_file_follows_the_runtime() {
        assert_eq!(entry_file("cs-js"), "function.js");
        assert_eq!(entry_file("cs-python"), "function.py");
        assert_eq!(entry_file("cs-wasm"), "module.wasm");
        assert_eq!(entry_file("cs-something-else"), "function.js");
    }

    #[test]
    fn the_directory_names_the_function() {
        assert_eq!(
            directory_name(Path::new("/tmp/functions/hello")),
            Some("hello".into())
        );
        assert_eq!(
            directory_name(Path::new("/tmp/functions/hello/")),
            Some("hello".into())
        );
        assert_eq!(
            directory_name(Path::new("/tmp/functions/hello/..")),
            Some("functions".into())
        );
    }
}
