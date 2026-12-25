use std::collections::{BTreeMap, VecDeque};
use std::ffi::OsString;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use futures::Stream;
use futures::future::BoxFuture;
use reqwest::Method;
use serde::Deserialize;
use serde_json::{Map, Value};

use super::paginate;
use crate::client::{Call, Client};
use crate::error::{Error, Result};
use crate::retry::new_idempotency_key;
use crate::signing::SignRequest;
use crate::types::{
    Alias, CreateFunctionRequest, DraftUploaded, Durability, ErrorCode, Function, FunctionDetail,
    List, ListOptions, Logs, PublishVersionRequest, SamplingPolicy, UploadDraftRequest,
    VersionAuthz, VersionConfig, VersionPublished,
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
    ///    (also when none is named), `cs-python` and `cs-wasm`. It reads each
    ///    capability it sends by its type, as the Go and TypeScript deploys
    ///    do: `kv.prefixes`, `kv.ops`, `codeq.publishTopics`,
    ///    `http.allowHosts`, `invoke.functions` and `cadence.domains` are
    ///    lists of strings, and `http.timeoutMs` a whole number. One of another type, a list with
    ///    a null item, or a group or `capabilities` that is not an object
    ///    ends the deploy with [`Error::Manifest`], naming it, before it
    ///    sends anything. Null counts as left out, and the capabilities it
    ///    does not read are not read.
    /// 2. It creates the function when the server answers that it does not
    ///    exist, with the code [`ErrorCode::NotFound`]; any other error, a
    ///    404 of another code included, ends the deploy. It refuses a
    ///    function that exists on another runtime than the manifest's, with
    ///    [`Error::Manifest`], before it uploads anything.
    /// 3. It uploads a draft of `manifest.json`, the entry file of the runtime
    ///    (`function.js`, `function.py` or `module.wasm`) and the files that
    ///    the manifest's imports name by `path`, none of which may be outside
    ///    the directory, nor be read through a symbolic link that leads out
    ///    of it or whose target is an absolute path, wherever it leads, as
    ///    the Go SDK refuses it: such a file ends the deploy with
    ///    [`Error::Io`]. A link with a relative target that stays inside is
    ///    followed. A `path` is a clean relative one, such as `lib/zod.js`,
    ///    which is how the server takes the files of a bundle: another ends
    ///    the deploy with [`Error::Manifest`] before it sends anything.
    /// 4. It publishes the draft, signed by the options'
    ///    [signer](DeployOptions::with_signer) when they have one, naming the
    ///    alias of the options: the server writes the version and points the
    ///    alias at it in one operation, so the deploy does both or neither,
    ///    as in the Go SDK. Nothing follows the publish.
    ///
    /// The function is the one the options name, or else the one the
    /// manifest names in its `name`, or else the one named as the directory,
    /// by the base name of its absolute path.
    ///
    /// The configuration of the version is the one of the options, with the
    /// limits of the manifest (`timeoutMs`, `memoryMb`, `maxConcurrency`) that
    /// are set filling those the options leave at `None` or 0.
    ///
    /// The create and the publish each carry a random `Idempotency-Key`, so
    /// that the [`RetryPolicy`](crate::RetryPolicy) repeats them as it does
    /// the other steps. The keys last for one deploy: another makes new ones.
    /// A system that gives no random bytes for them ends the deploy with
    /// [`Error::Random`] before it sends anything.
    ///
    /// Each request sends the [`request_id`](DeployOptions::request_id) of the
    /// options, when they have one, so that the server logs the steps of a
    /// deploy under one id.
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
        // Each request sends the request id of the options; one that a header
        // cannot hold stops the deploy here, before anything is read or sent.
        let request_id = options.request_id.clone().unwrap_or_default();
        crate::client::request_id_header(&request_id)?;
        let bundle = Bundle::read(dir.as_ref(), options.name.as_deref())?;
        let name = bundle.name.as_str();
        if options.sign.is_some() && bundle.has_imports {
            return Err(Error::Manifest {
                path: bundle.manifest_path.clone(),
                reason: "it declares imports, which the publish adds to the bundle: the sha256 \
                         of the published bundle is not the draft's, and cannot be signed before \
                         the publish"
                    .into(),
            });
        }
        let config = full_config(options.config, &bundle);
        // A POST is repeated only with a key. Both are made before the first
        // request, so that a system that cannot make them stops the deploy
        // before it sends anything.
        let create_key = new_idempotency_key()?;
        let publish_key = new_idempotency_key()?;

        let (function, created) = match self.get(name).request_id(&request_id).await {
            // The record of a function keeps the runtime it was created
            // with, and the server does not hold a version to it: a manifest
            // of another runtime would publish versions that the record does
            // not describe.
            Ok(detail)
                if !detail.function.runtime.is_empty()
                    && detail.function.runtime != bundle.runtime =>
            {
                return Err(Error::Manifest {
                    path: bundle.manifest_path.clone(),
                    reason: format!(
                        "it names the runtime {}, and the function {name} runs on {}",
                        bundle.runtime, detail.function.runtime
                    ),
                });
            }
            Ok(detail) => (detail.function, false),
            // A function is missing when the server says so by the code, as
            // in the Go SDK: a 404 of another code, such as that of a server
            // without the route, is the error of the deploy.
            Err(err) if err.code() == Some(&ErrorCode::NotFound) => {
                let request = CreateFunctionRequest {
                    name: name.to_owned(),
                    runtime: Some(bundle.runtime.clone()),
                    entry: Some(bundle.entry.clone()),
                    handler: Some("default".to_owned()),
                };
                let function = self
                    .create(&request)
                    .idempotency_key(create_key)
                    .request_id(&request_id)
                    .await?;
                (function, true)
            }
            Err(err) => return Err(err),
        };

        let draft = self
            .upload_draft(name, UploadDraftRequest::from_files(bundle.files))
            .request_id(&request_id)
            .await?;

        // The publish names the alias, as in the Go SDK: the server writes the
        // version and points the alias at it in one operation, so the deploy
        // does both or neither.
        let alias = options.alias.filter(|alias| !alias.is_empty());
        let mut publish = self
            .client
            .versions()
            .publish(
                name,
                &PublishVersionRequest {
                    draft_id: draft.draft_id.clone(),
                    config: Some(config.clone()),
                    alias: alias.clone(),
                },
            )
            .idempotency_key(publish_key)
            .request_id(&request_id);
        if let Some(sign) = &options.sign {
            let request = SignRequest::new(
                &draft.sha256,
                self.client.tenant(),
                self.client.namespace(),
                name,
                config.clone(),
            )
            .map_err(|_| Error::Protocol {
                operation: "uploadDraft",
                reason: format!(
                    "the sha256 of the draft, {:?}, is not 64 hex digits",
                    draft.sha256
                ),
            })?;
            publish = publish.signature(sign.0(draft.clone(), request).await?);
        }
        let version = publish.await?;
        let alias = alias.map(|alias| Alias {
            alias,
            version: version.version,
            updated_at_ms: version.published_at_ms,
        });

        Ok(Deployment {
            function,
            created,
            draft,
            config,
            version,
            alias,
        })
    }
}

/// The whole configuration a version is stored with, every field explicit:
/// that of the options, with what the server fills in from the manifest.
/// A `timeout_ms`, `memory_mb` or `max_concurrency` left at `None` or 0
/// takes the limit of the manifest, capabilities left out take the
/// manifest's, in the shape the server stores them, and a durability, logs
/// or a sampling policy left out the manifest's, if it names them.
fn full_config(mut config: VersionConfig, bundle: &Bundle) -> VersionConfig {
    let limits = bundle.limits;
    let pick = |given: Option<i64>, manifest: Option<i64>| {
        Some(given.filter(|v| *v != 0).or(manifest).unwrap_or(0))
    };
    config.timeout_ms = pick(config.timeout_ms, limits.timeout_ms);
    config.memory_mb = pick(config.memory_mb, limits.memory_mb);
    config.max_concurrency = pick(config.max_concurrency, limits.max_concurrency);
    if config.capabilities.is_none() {
        config.capabilities = Some(manifest_capabilities(&bundle.capabilities));
    }
    if config.durability.is_none() {
        config.durability = bundle.durability.clone();
    }
    if config.sampling.is_none() {
        config.sampling = bundle.sampling.as_ref().map(ManifestSampling::policy);
    }
    if config.logs.is_none() {
        config.logs = bundle.logs.clone();
    }
    config.env.get_or_insert_with(BTreeMap::new);
    config.secrets.get_or_insert_with(Vec::new);
    let authz = config.authz.get_or_insert_with(VersionAuthz::default);
    authz.invoke_http_roles.get_or_insert_with(Vec::new);
    authz.invoke_schedule_roles.get_or_insert_with(Vec::new);
    authz.invoke_cadence_roles.get_or_insert_with(Vec::new);
    config
}

/// The capabilities of a manifest as the server stores them: `{"kv":
/// {"prefixes", "ops"}, "codeq": {"publish_topics"}, "http": {"allow_hosts",
/// "timeout_ms"}}`. A list the manifest leaves out is `null` and a timeout
/// 0, as the server reads them. `"invoke": {"functions"}` is there only when
/// the manifest lists functions under it, and `"cadence": {"domains"}` only
/// when it lists domains under it, so that a manifest without them keeps the
/// configuration, and the signature, it had.
fn manifest_capabilities(capabilities: &ManifestCapabilities) -> Map<String, Value> {
    let list = |list: &Option<Vec<String>>| list.clone().map_or(Value::Null, Value::from);
    let mut map = Map::new();
    map.insert(
        "kv".into(),
        serde_json::json!({
            "prefixes": list(&capabilities.kv_prefixes),
            "ops": list(&capabilities.kv_ops),
        }),
    );
    map.insert(
        "codeq".into(),
        serde_json::json!({"publish_topics": list(&capabilities.codeq_publish_topics)}),
    );
    map.insert(
        "http".into(),
        serde_json::json!({
            "allow_hosts": list(&capabilities.http_allow_hosts),
            "timeout_ms": capabilities.http_timeout_ms.unwrap_or(0),
        }),
    );
    if let Some(functions) = capabilities
        .invoke_functions
        .as_ref()
        .filter(|functions| !functions.is_empty())
    {
        map.insert(
            "invoke".into(),
            serde_json::json!({ "functions": functions }),
        );
    }
    if let Some(domains) = capabilities
        .cadence_domains
        .as_ref()
        .filter(|domains| !domains.is_empty())
    {
        map.insert("cadence".into(), serde_json::json!({ "domains": domains }));
    }
    map
}

/// The signing callback of a deploy: see [`DeployOptions::with_signer`].
type SignFn =
    dyn Fn(DraftUploaded, SignRequest) -> BoxFuture<'static, Result<String>> + Send + Sync;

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
    /// The name of the function. When `None` or empty, the `name` of the
    /// manifest, or else the base name of the directory.
    pub name: Option<String>,
    /// The alias the publish points at the new version. None when `None` or
    /// empty.
    pub alias: Option<String>,
    /// The configuration of the version. A limit left at `None` or 0 takes the
    /// manifest's, and capabilities left out take the manifest's; the deploy
    /// sends the whole of it. The server refuses capabilities other than the
    /// manifest's, which are the ones the runtimes apply: leave them out.
    pub config: VersionConfig,
    /// The signing callback, set with [`with_signer`](DeployOptions::with_signer).
    pub sign: Option<Signer>,
    /// The request id that each request of the deploy sends as
    /// `X-Request-Id`: the read of the function, its creation, the upload
    /// and the publish. None when `None` or blank; one that a header cannot
    /// hold stops the deploy with [`Error::InvalidArgument`] before it sends
    /// anything.
    pub request_id: Option<String>,
}

impl DeployOptions {
    /// A deploy that points `alias` at the new version.
    pub fn with_alias(alias: impl Into<String>) -> Self {
        DeployOptions {
            alias: Some(alias.into()),
            ..Default::default()
        }
    }

    /// Sends the request id `id` with each request of the deploy: see
    /// [`request_id`](DeployOptions::request_id).
    pub fn with_request_id(mut self, id: impl Into<String>) -> Self {
        self.request_id = Some(id.into());
        self
    }

    /// Signs the publish: `sign` is called after the upload with the draft
    /// and a [`SignRequest`] of the tenant, the namespace, the function, the
    /// sha256 of the draft and exactly the configuration the publish sends.
    /// It returns the `X-CS-Signature` header, `<kid>:<signature>`, of the
    /// payload [`signing_payload`](crate::signing::signing_payload) writes.
    /// An error of the callback stops the deploy before the publish.
    ///
    /// A function whose manifest declares imports cannot be signed: the
    /// publish adds them to the bundle, so its sha256 is not the draft's. The
    /// deploy of one with a signer fails with [`Error::Manifest`] before it
    /// sends anything.
    ///
    /// ```no_run
    /// # fn sign(payload: &[u8]) -> Vec<u8> { Vec::new() }
    /// use sous_client::services::DeployOptions;
    /// use sous_client::signing::{signature_header, signing_payload};
    ///
    /// let options = DeployOptions::with_alias("prod").with_signer(|_draft, request| async move {
    ///     let payload = signing_payload("kid_0123456789ab", &request);
    ///     Ok(signature_header("kid_0123456789ab", &sign(&payload)))
    /// });
    /// ```
    pub fn with_signer<F, Fut>(mut self, sign: F) -> Self
    where
        F: Fn(DraftUploaded, SignRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String>> + Send + 'static,
    {
        self.sign = Some(Signer(Arc::new(move |draft, request| {
            Box::pin(sign(draft, request))
        })));
        self
    }

    /// Signs the publish with an Ed25519 key of the tenant, such as the one
    /// [`SigningKeys::rotate`](crate::services::SigningKeys::rotate) made.
    ///
    /// ```no_run
    /// # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
    /// use sous_client::services::DeployOptions;
    /// use sous_client::signing::Ed25519Signer;
    ///
    /// let key = client.signing_keys().rotate().await?;
    /// let options = DeployOptions::with_alias("prod").with_ed25519(Ed25519Signer::from_rotated(&key)?);
    /// client.functions().deploy("functions/hello", options).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "ed25519")]
    #[cfg_attr(docsrs, doc(cfg(feature = "ed25519")))]
    pub fn with_ed25519(self, signer: crate::signing::Ed25519Signer) -> Self {
        self.with_signer(move |_draft, request| {
            let header = signer.sign(&request);
            async move { Ok(header) }
        })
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
    /// The configuration the publish sent, whole.
    pub config: VersionConfig,
    /// The version the draft became.
    pub version: VersionPublished,
    /// The alias the publish pointed at the version, when the options named
    /// one: its name, that version, and as `updated_at_ms` the time of the
    /// publish, which wrote the alias with the version.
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
    /// Read by type with [`ManifestCapabilities::read`], which names a member
    /// it refuses.
    #[serde(default)]
    capabilities: Option<Value>,
    #[serde(default)]
    imports: Option<BTreeMap<String, ManifestImport>>,
    #[serde(default)]
    durability: Option<Durability>,
    #[serde(default)]
    logs: Option<Logs>,
    sampling: Option<ManifestSampling>,
}

/// The sampling policy of a manifest, in its camelCase.
#[derive(Clone, Default, Deserialize)]
struct ManifestSampling {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default, rename = "headPerMinute")]
    head_per_minute: Option<i64>,
    #[serde(default, rename = "tailOnError")]
    tail_on_error: Option<bool>,
    #[serde(default, rename = "tailOnSlowMs")]
    tail_on_slow_ms: Option<i64>,
    #[serde(default)]
    probability: Option<f64>,
}

impl ManifestSampling {
    /// The policy as the configuration of a version has it.
    fn policy(&self) -> SamplingPolicy {
        SamplingPolicy {
            mode: self.mode.clone(),
            head_per_minute: self.head_per_minute,
            tail_on_error: self.tail_on_error,
            tail_on_slow_ms: self.tail_on_slow_ms,
            probability: self.probability,
        }
    }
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

/// The capabilities of a manifest that a deploy reads, each by its type, as
/// the Go and TypeScript deploys read them. A member left out, or null, is
/// `None`, and the publish sends it as it did: a list as `null`, the timeout
/// as 0.
#[derive(Clone, Debug, Default, PartialEq)]
struct ManifestCapabilities {
    kv_prefixes: Option<Vec<String>>,
    kv_ops: Option<Vec<String>>,
    codeq_publish_topics: Option<Vec<String>>,
    http_allow_hosts: Option<Vec<String>>,
    http_timeout_ms: Option<i64>,
    invoke_functions: Option<Vec<String>>,
    cadence_domains: Option<Vec<String>>,
}

/// A group of the capabilities of a manifest, by its name.
type Group<'a> = (&'static str, Option<&'a Map<String, Value>>);

impl ManifestCapabilities {
    /// Reads the `capabilities` of a manifest, or gives the reason it refuses
    /// one of them, which names it, such as `capabilities.kv.prefixes`: a
    /// member, a group or the capabilities of another type than its own, or
    /// a list with an item that is not a string. Null, as a member or a
    /// group, is as if it were left out, and members it does not read are
    /// not read, whatever their type.
    fn read(capabilities: Option<&Value>) -> std::result::Result<Self, String> {
        let capabilities = match capabilities {
            None | Some(Value::Null) => return Ok(ManifestCapabilities::default()),
            Some(Value::Object(capabilities)) => capabilities,
            Some(other) => {
                return Err(format!(
                    "capabilities is not an object, but {}",
                    kind(other)
                ));
            }
        };
        let group = |name: &'static str| match capabilities.get(name) {
            None | Some(Value::Null) => Ok((name, None)),
            Some(Value::Object(group)) => Ok((name, Some(group))),
            Some(other) => Err(format!(
                "capabilities.{name} is not an object, but {}",
                kind(other)
            )),
        };
        let (kv, codeq, http, invoke, cadence) = (
            group("kv")?,
            group("codeq")?,
            group("http")?,
            group("invoke")?,
            group("cadence")?,
        );
        Ok(ManifestCapabilities {
            kv_prefixes: strings(kv, "prefixes")?,
            kv_ops: strings(kv, "ops")?,
            codeq_publish_topics: strings(codeq, "publishTopics")?,
            http_allow_hosts: strings(http, "allowHosts")?,
            http_timeout_ms: whole_number(http, "timeoutMs")?,
            invoke_functions: strings(invoke, "functions")?,
            cadence_domains: strings(cadence, "domains")?,
        })
    }
}

/// The member `name` of a group of capabilities, a list of strings: `None`
/// when it is left out or null.
fn strings(group: Group<'_>, name: &str) -> std::result::Result<Option<Vec<String>>, String> {
    let (group_name, group) = group;
    match group.and_then(|group| group.get(name)) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(items)) => items
            .iter()
            .enumerate()
            .map(|(at, item)| match item {
                Value::String(item) => Ok(item.clone()),
                other => Err(format!(
                    "capabilities.{group_name}.{name} is not a list of strings: its item {at} \
                     is {}",
                    kind(other)
                )),
            })
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(Some),
        Some(other) => Err(format!(
            "capabilities.{group_name}.{name} is not a list of strings, but {}",
            kind(other)
        )),
    }
}

/// The member `name` of a group of capabilities, a whole number: `None` when
/// it is left out or null.
fn whole_number(group: Group<'_>, name: &str) -> std::result::Result<Option<i64>, String> {
    let (group_name, group) = group;
    match group.and_then(|group| group.get(name)) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number.as_i64().map(Some).ok_or_else(|| {
            format!("capabilities.{group_name}.{name} is not a whole number, but {number}")
        }),
        Some(other) => Err(format!(
            "capabilities.{group_name}.{name} is not a whole number, but {}",
            kind(other)
        )),
    }
}

/// What a JSON value is, in an error of the manifest.
fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "a list",
        Value::Object(_) => "an object",
    }
}

/// The files of a function directory, as a deploy uploads them.
struct Bundle {
    name: String,
    runtime: String,
    entry: String,
    manifest_path: PathBuf,
    limits: ManifestLimits,
    capabilities: ManifestCapabilities,
    durability: Option<Durability>,
    sampling: Option<ManifestSampling>,
    logs: Option<Logs>,
    has_imports: bool,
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
        let raw = read_inside(dir, Path::new("manifest.json"))?;
        let manifest: Manifest = serde_json::from_slice(&raw).map_err(|e| Error::Manifest {
            path: manifest_path.clone(),
            reason: format!("not valid JSON: {e}"),
        })?;

        // The options', or else the manifest's, or else the directory's. An
        // empty name of the options and a blank one of the manifest are none.
        let name = name
            .filter(|n| !n.is_empty())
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
        let capabilities =
            ManifestCapabilities::read(manifest.capabilities.as_ref()).map_err(|reason| {
                Error::Manifest {
                    path: manifest_path.clone(),
                    reason,
                }
            })?;
        let entry = entry_file(&runtime).to_owned();

        let mut files = BTreeMap::new();
        files.insert("manifest.json".to_owned(), raw);
        files.insert(entry.clone(), read_inside(dir, Path::new(&entry))?);
        // Imports by path are files of the bundle, which the server freezes
        // into it at publish time. It reads each by its path as the manifest
        // writes it, so the path must be a name it takes a file under. A
        // blank path names none, as on the server.
        for (specifier, import) in manifest.imports.iter().flatten() {
            let Some(path) = import.path.as_deref().filter(|p| !p.trim().is_empty()) else {
                continue;
            };
            if !is_clean_relative(path) {
                return Err(Error::Manifest {
                    path: manifest_path,
                    reason: format!(
                        "the import {specifier:?} names {path:?}, which is not a clean relative \
                         path inside the function directory: the server refuses such a file name"
                    ),
                });
            }
            if let std::collections::btree_map::Entry::Vacant(slot) = files.entry(path.to_owned()) {
                slot.insert(read_inside(dir, Path::new(path))?);
            }
        }

        Ok(Bundle {
            name,
            runtime,
            entry,
            manifest_path,
            limits: manifest.limits.unwrap_or_default(),
            capabilities,
            durability: manifest.durability.filter(|d| !d.as_str().is_empty()),
            sampling: manifest.sampling,
            logs: manifest.logs.filter(|l| !l.as_str().is_empty()),
            has_imports: manifest.imports.as_ref().is_some_and(|i| !i.is_empty()),
            files,
        })
    }
}

/// Reads the file `file` of the function directory `dir`, resolved one name
/// at a time. A symbolic link, of the file or of a directory on the way to
/// it, is followed only when its target is a relative path that stays inside
/// the directory. One whose target is an absolute path is refused wherever
/// it leads, as the Go SDK refuses it, and so is one that leads out: the
/// function of a repository from somewhere else sends no file of this
/// machine as its code.
fn read_inside(dir: &Path, file: &Path) -> Result<Vec<u8>> {
    let path = dir.join(file);
    let read = || {
        let root = std::fs::canonicalize(dir)?;
        let resolved = std::fs::canonicalize(resolve_inside(&root, file)?)?;
        // Where the system resolves the file now, which a link that changed
        // since must not have moved out.
        if !resolved.starts_with(&root) {
            return Err(refused(format!(
                "it is {}, outside the function directory: a symbolic link leads out of it",
                resolved.display()
            )));
        }
        std::fs::read(resolved)
    };
    read().map_err(|source| Error::Io { path, source })
}

/// The most symbolic links a file of a function directory is read through:
/// links that lead to each other end there.
const MAX_LINKS: usize = 40;

/// A step of a relative path.
enum Step {
    /// `..`.
    Up,
    /// A name.
    Name(OsString),
}

/// The steps of `path`, or `None` for a path that is absolute.
fn steps(path: &Path) -> Option<Vec<Step>> {
    path.components()
        .filter_map(|component| match component {
            Component::CurDir => None,
            Component::ParentDir => Some(Some(Step::Up)),
            Component::Normal(name) => Some(Some(Step::Name(name.to_owned()))),
            Component::RootDir | Component::Prefix(_) => Some(None),
        })
        .collect()
}

/// The path of `file` inside `root`, a directory whose own path holds no
/// symbolic link, with each symbolic link on the way replaced by its target,
/// as the system would resolve it, while that target is a relative path
/// that stays inside `root`.
fn resolve_inside(root: &Path, file: &Path) -> std::io::Result<PathBuf> {
    let mut pending: VecDeque<Step> = steps(file)
        .ok_or_else(|| refused(format!("{} is an absolute path", file.display())))?
        .into();
    let mut names: Vec<OsString> = Vec::new();
    let mut links = 0;
    while let Some(step) = pending.pop_front() {
        let name = match step {
            Step::Up => {
                if names.pop().is_none() {
                    return Err(refused(
                        "a symbolic link leads out of the function directory".into(),
                    ));
                }
                continue;
            }
            Step::Name(name) => name,
        };
        let at = root.join(names.iter().collect::<PathBuf>()).join(&name);
        let link = std::fs::symlink_metadata(&at).is_ok_and(|m| m.file_type().is_symlink());
        if !link {
            // A name that is missing is reported by the read.
            names.push(name);
            continue;
        }
        links += 1;
        if links > MAX_LINKS {
            return Err(refused(format!(
                "{} is read through more than {MAX_LINKS} symbolic links",
                file.display()
            )));
        }
        let target = std::fs::read_link(&at)?;
        let Some(target_steps) = steps(&target) else {
            return Err(refused(format!(
                "{} is a symbolic link to the absolute path {}, which a deploy does not follow",
                at.display(),
                target.display()
            )));
        };
        // The target stands for the link, from the directory the link is in.
        for step in target_steps.into_iter().rev() {
            pending.push_front(step);
        }
    }
    Ok(root.join(names.iter().collect::<PathBuf>()))
}

/// The error of a file that a deploy does not read.
fn refused(reason: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, reason)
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

/// Whether the server takes a file of a bundle under the name: not empty, not
/// absolute, without a backslash, and without a segment that is empty, `.` or
/// `..`.
fn is_clean_relative(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('/')
        && !name.contains('\\')
        && name
            .split('/')
            .all(|segment| !matches!(segment, "" | "." | ".."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_import_path_is_a_name_the_server_takes() {
        for name in [
            "lib/zod.js",
            "zod.js",
            "a/b/c.d",
            "lib/..zod.js",
            ".hidden",
            "...",
            "a b/c",
        ] {
            assert!(is_clean_relative(name), "{name}");
        }
        for name in [
            "",
            ".",
            "..",
            "./lib/zod.js",
            "../secret",
            "lib/../x",
            "lib/./x",
            "lib//x",
            "/etc/passwd",
            "lib/",
            "lib\\x",
            "lib/..",
        ] {
            assert!(!is_clean_relative(name), "{name}");
        }
    }

    fn bundle(limits: ManifestLimits, capabilities: Option<Value>) -> Bundle {
        Bundle {
            name: "f".into(),
            runtime: "cs-js".into(),
            entry: "function.js".into(),
            manifest_path: PathBuf::from("manifest.json"),
            limits,
            capabilities: ManifestCapabilities::read(capabilities.as_ref())
                .expect("capabilities of their types"),
            durability: None,
            sampling: None,
            logs: None,
            has_imports: false,
            files: BTreeMap::new(),
        }
    }

    #[test]
    fn the_manifest_fills_what_the_options_leave_out() {
        let limits = ManifestLimits {
            timeout_ms: Some(3000),
            memory_mb: Some(64),
            max_concurrency: None,
        };
        let capabilities = serde_json::json!({
            "kv": {"prefixes": ["ctr:"], "ops": ["get"]},
            "codeq": {"publishTopics": ["jobs.*"]},
            "http": {"allowHosts": [], "timeoutMs": 1500}
        });
        let config = VersionConfig {
            timeout_ms: Some(9000),
            memory_mb: Some(0),
            ..Default::default()
        };
        let full = full_config(config, &bundle(limits, Some(capabilities)));
        assert_eq!(
            serde_json::to_value(&full).expect("json"),
            serde_json::json!({
                "timeout_ms": 9000, "memory_mb": 64, "max_concurrency": 0,
                "env": {}, "secrets": [],
                "authz": {"invoke_http_roles": [], "invoke_schedule_roles": [], "invoke_cadence_roles": []},
                "capabilities": {
                    "kv": {"prefixes": ["ctr:"], "ops": ["get"]},
                    "codeq": {"publish_topics": ["jobs.*"]},
                    "http": {"allow_hosts": [], "timeout_ms": 1500}
                }
            })
        );
        // Capabilities the options give are kept as they are, empty or not.
        let given = VersionConfig {
            capabilities: Some(Map::new()),
            ..Default::default()
        };
        let full = full_config(given, &bundle(ManifestLimits::default(), None));
        assert_eq!(full.capabilities, Some(Map::new()));
        // A manifest without capabilities gives what the server reads of it.
        let full = full_config(
            VersionConfig::default(),
            &bundle(ManifestLimits::default(), None),
        );
        assert_eq!(
            Value::Object(full.capabilities.expect("capabilities")),
            serde_json::json!({
                "kv": {"prefixes": null, "ops": null},
                "codeq": {"publish_topics": null},
                "http": {"allow_hosts": null, "timeout_ms": 0}
            })
        );
    }

    #[test]
    fn the_functions_a_manifest_may_call_are_there_only_when_listed() {
        let with = |invoke: Value| {
            let capabilities =
                serde_json::json!({"kv": {"prefixes": [], "ops": []}, "invoke": invoke});
            let full = full_config(
                VersionConfig::default(),
                &bundle(ManifestLimits::default(), Some(capabilities)),
            );
            full.capabilities
                .expect("capabilities")
                .get("invoke")
                .cloned()
        };
        assert_eq!(
            with(serde_json::json!({"functions": ["notify", "billing/charge"]})),
            Some(serde_json::json!({"functions": ["notify", "billing/charge"]}))
        );
        assert_eq!(with(serde_json::json!({"functions": []})), None);
        assert_eq!(with(serde_json::json!({})), None);
        assert_eq!(with(Value::Null), None);
    }

    #[test]
    fn the_cadence_domains_of_a_manifest_are_there_only_when_listed() {
        let with = |cadence: Value| {
            let capabilities =
                serde_json::json!({"kv": {"prefixes": [], "ops": []}, "cadence": cadence});
            let full = full_config(
                VersionConfig::default(),
                &bundle(ManifestLimits::default(), Some(capabilities)),
            );
            full.capabilities
                .expect("capabilities")
                .get("cadence")
                .cloned()
        };
        assert_eq!(
            with(serde_json::json!({"domains": ["orders", "billing"]})),
            Some(serde_json::json!({"domains": ["orders", "billing"]}))
        );
        assert_eq!(with(serde_json::json!({"domains": []})), None);
        assert_eq!(with(serde_json::json!({"domains": null})), None);
        assert_eq!(with(serde_json::json!({})), None);
        assert_eq!(with(Value::Null), None);
    }

    /// The reason a capability is refused names it, and says what it is.
    #[test]
    fn a_capability_of_another_type_is_refused_by_its_name() {
        let refused = |capabilities: Value| {
            ManifestCapabilities::read(Some(&capabilities)).expect_err("refused")
        };
        assert_eq!(
            refused(serde_json::json!({"kv": {"prefixes": ["a/", null]}})),
            "capabilities.kv.prefixes is not a list of strings: its item 1 is null"
        );
        assert_eq!(
            refused(serde_json::json!({"kv": {"ops": 5}})),
            "capabilities.kv.ops is not a list of strings, but a number"
        );
        assert_eq!(
            refused(serde_json::json!({"http": {"timeoutMs": 1.5}})),
            "capabilities.http.timeoutMs is not a whole number, but 1.5"
        );
        assert_eq!(
            refused(serde_json::json!({"invoke": true})),
            "capabilities.invoke is not an object, but a boolean"
        );
        assert_eq!(
            refused(serde_json::json!({"cadence": ["orders"]})),
            "capabilities.cadence is not an object, but a list"
        );
        assert_eq!(
            refused(serde_json::json!({"cadence": {"domains": "orders"}})),
            "capabilities.cadence.domains is not a list of strings, but a string"
        );
        assert_eq!(
            refused(serde_json::json!({"cadence": {"domains": ["orders", null]}})),
            "capabilities.cadence.domains is not a list of strings: its item 1 is null"
        );
        assert_eq!(
            refused(serde_json::json!("all")),
            "capabilities is not an object, but a string"
        );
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

    /// A relative link is followed while it stays inside the directory: not
    /// when it climbs out of it, even to come back, as the `os.Root` of the
    /// Go SDK refuses it, and not through a loop of links.
    #[cfg(unix)]
    #[test]
    fn a_relative_link_is_followed_while_it_stays_inside() {
        use std::os::unix::fs::symlink;
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(0);
        let parent = std::env::temp_dir().join(format!(
            "sous-client-links-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let root = parent.join("hello");
        std::fs::create_dir_all(root.join("lib")).expect("mkdir");
        std::fs::write(root.join("greet.js"), b"inside").expect("write");
        std::fs::write(parent.join("secret.js"), b"outside").expect("write");
        let root = std::fs::canonicalize(&root).expect("root");
        for (link, target) in [
            ("lib/inside.js", "../greet.js"),
            ("lib/out.js", "../../secret.js"),
            ("lib/back.js", "../../hello/greet.js"),
            ("lib/loop.js", "loop.js"),
        ] {
            symlink(target, root.join(link)).expect("link");
        }
        let resolved = |file: &str| resolve_inside(&root, Path::new(file));

        assert_eq!(
            resolved("lib/inside.js").expect("inside"),
            root.join("greet.js")
        );
        for file in ["lib/out.js", "lib/back.js", "lib/loop.js"] {
            let err = resolved(file).expect_err(file);
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::InvalidInput,
                "{file}: {err}"
            );
        }
        let _ = std::fs::remove_dir_all(&parent);
    }
}
