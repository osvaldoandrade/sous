use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::path::{Component, Path, PathBuf};

use bytes::Bytes;
use futures::Stream;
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

    /// Deploys the function in directory `dir`, as `cs` does: it reads
    /// `manifest.json` and the entry file of the manifest's runtime, creates
    /// the function when it does not exist, uploads the files as a draft,
    /// publishes the draft, and points the alias of the options at the new
    /// version.
    ///
    /// The configuration of the version is the one of the options, with the
    /// limits of the manifest (`timeoutMs`, `memoryMb`, `maxConcurrency`) that
    /// are set filling those the options leave out. The alias is set with
    /// `setAlias` after the publish, rather than by the publish itself, so
    /// that it moves also when the publish answers with a version made before.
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

        let mut config = options.config;
        let limits = bundle.limits;
        config.timeout_ms = config.timeout_ms.or(limits.timeout_ms.filter(|v| *v > 0));
        config.memory_mb = config.memory_mb.or(limits.memory_mb.filter(|v| *v > 0));
        config.max_concurrency = config
            .max_concurrency
            .or(limits.max_concurrency.filter(|v| *v > 0));
        let version = self
            .client
            .versions()
            .publish(
                name,
                &PublishVersionRequest {
                    draft_id: draft.draft_id.clone(),
                    config: Some(config),
                    alias: None,
                },
            )
            .await?;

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

/// How [`Functions::deploy`] deploys a function.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DeployOptions {
    /// The name of the function. By default, the `name` of the manifest, or
    /// else the name of the directory.
    pub name: Option<String>,
    /// The alias to point at the new version. None when `None`.
    pub alias: Option<String>,
    /// The configuration of the version. Limits left `None` take the
    /// manifest's that are set; the server fills in the rest.
    pub config: VersionConfig,
}

impl DeployOptions {
    /// A deploy that points `alias` at the new version.
    pub fn with_alias(alias: impl Into<String>) -> Self {
        DeployOptions {
            alias: Some(alias.into()),
            ..Default::default()
        }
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
