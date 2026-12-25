//! The methods of the suite, each a call of the Rust SDK.
//!
//! A method of `sdk/conformance` (`functions.listPage`) is a method of a
//! service of the client (`client.functions().list_page`). Its arguments come
//! from the step, already evaluated; its result goes back as the JSON of the
//! wire, which the types of the SDK write with their serde names.

use std::collections::BTreeMap;
use std::path::Path;

use futures::TryStreamExt;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use sous_client::reqwest::Method;
use sous_client::services::{DeployOptions, WebResponse};
use sous_client::types::{
    ActivationListOptions, AuditListOptions, CreateFunctionRequest, CreateScheduleRequest,
    CreateSubscriptionRequest, CreateWorkerBindingRequest, EgressPolicy, InvokeRef, ListOptions,
    LogOptions, PublishVersionRequest, SetAliasRequest, UpdateScheduleRequest,
    UpdateSubscriptionRequest, UploadDraftRequest, VersionConfig,
};
use sous_client::{Call, Client};

use crate::matching::Outcome;

/// Every method this runner calls, by its name in the suite.
pub const METHODS: &[&str] = &[
    "health.live",
    "health.ready",
    "info.get",
    "auth.provider",
    "auth.whoami",
    "namespaces.list",
    "namespaces.listPage",
    "functions.create",
    "functions.list",
    "functions.listPage",
    "functions.get",
    "functions.delete",
    "functions.uploadDraft",
    "functions.deploy",
    "versions.publish",
    "versions.list",
    "versions.listPage",
    "versions.get",
    "versions.sbom",
    "aliases.set",
    "aliases.get",
    "aliases.list",
    "aliases.listPage",
    "aliases.delete",
    "invocations.sync",
    "invocations.async",
    "invocations.wait",
    "invocations.http",
    "activations.list",
    "activations.listPage",
    "activations.get",
    "activations.tree",
    "logs.list",
    "logs.listPage",
    "logs.follow",
    "schedules.create",
    "schedules.list",
    "schedules.listPage",
    "schedules.get",
    "schedules.update",
    "schedules.delete",
    "workers.create",
    "workers.list",
    "workers.listPage",
    "workers.get",
    "workers.update",
    "workers.delete",
    "subscriptions.create",
    "subscriptions.list",
    "subscriptions.listPage",
    "subscriptions.get",
    "subscriptions.update",
    "subscriptions.delete",
    "subscriptions.enable",
    "subscriptions.disable",
    "egress.get",
    "egress.put",
    "audit.list",
    "audit.listPage",
    "signingKeys.rotate",
    "signingKeys.active",
    "signingKeys.revoke",
];

/// The arguments of a step, evaluated.
pub struct Args<'a> {
    method: &'a str,
    args: &'a Map<String, Value>,
}

impl<'a> Args<'a> {
    pub fn new(method: &'a str, args: &'a Map<String, Value>) -> Self {
        Args { method, args }
    }

    fn missing(&self, name: &str) -> String {
        format!("{}: the argument {name} is missing", self.method)
    }

    fn string(&self, name: &str) -> Result<&'a str, String> {
        match self.args.get(name) {
            Some(Value::String(s)) => Ok(s),
            Some(other) => Err(format!(
                "{}: {name} must be a string, not {other}",
                self.method
            )),
            None => Err(self.missing(name)),
        }
    }

    fn optional_string(&self, name: &str) -> Result<Option<&'a str>, String> {
        match self.args.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(_) => self.string(name).map(Some),
        }
    }

    fn integer(&self, name: &str) -> Result<i64, String> {
        let value = self.args.get(name).ok_or_else(|| self.missing(name))?;
        integer(value)
            .ok_or_else(|| format!("{}: {name} must be an integer, not {value}", self.method))
    }

    fn object(&self, name: &str) -> Result<Option<&'a Map<String, Value>>, String> {
        match self.args.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Object(map)) => Ok(Some(map)),
            Some(other) => Err(format!(
                "{}: {name} must be an object, not {other}",
                self.method
            )),
        }
    }

    /// An object argument read as a type of the SDK.
    fn decode<T: DeserializeOwned>(&self, name: &str) -> Result<T, String> {
        let value = self.args.get(name).ok_or_else(|| self.missing(name))?;
        serde_json::from_value(value.clone())
            .map_err(|e| format!("{}: {name} is not what the method takes: {e}", self.method))
    }

    fn key(&self) -> Result<Option<&'a str>, String> {
        self.optional_string("idempotency_key")
    }

    /// The parameters of `query`, as text.
    fn query(&self) -> Result<Query, String> {
        let mut out = BTreeMap::new();
        if let Some(query) = self.object("query")? {
            for (k, v) in query {
                let text = match v {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => match integer(v) {
                        Some(i) => i.to_string(),
                        None => n.to_string(),
                    },
                    other => {
                        return Err(format!(
                            "{}: the query parameter {k} must be a string or a number, not {other}",
                            self.method
                        ));
                    }
                };
                out.insert(k.clone(), text);
            }
        }
        Ok(Query {
            method: self.method.to_owned(),
            params: out,
        })
    }
}

fn integer(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| {
        value
            .as_f64()
            .filter(|f| f.fract() == 0.0)
            .map(|f| f as i64)
    })
}

/// The query of a step, by the names of its parameters on the wire.
struct Query {
    method: String,
    params: BTreeMap<String, String>,
}

impl Query {
    fn text(&self, name: &str) -> Option<String> {
        self.params.get(name).cloned()
    }

    fn number<T: std::str::FromStr>(&self, name: &str) -> Result<Option<T>, String> {
        match self.params.get(name) {
            None => Ok(None),
            Some(text) => text.parse().map(Some).map_err(|_| {
                format!(
                    "{}: the query parameter {name} must be a number, not {text}",
                    self.method
                )
            }),
        }
    }

    fn list(&self) -> Result<ListOptions, String> {
        Ok(ListOptions {
            limit: self.number("limit")?,
            cursor: self.text("cursor"),
        })
    }

    fn activations(&self) -> Result<ActivationListOptions, String> {
        Ok(ActivationListOptions {
            namespace: self.text("namespace"),
            function: self.text("function"),
            status: self.text("status").map(|s| s.as_str().into()),
            since: self.number("since")?,
            until: self.number("until")?,
            limit: self.number("limit")?,
            cursor: self.text("cursor"),
        })
    }

    fn audit(&self) -> Result<AuditListOptions, String> {
        Ok(AuditListOptions {
            since: self.number("since")?,
            actor: self.text("actor"),
            action: self.text("action"),
            limit: self.number("limit")?,
            cursor: self.text("cursor"),
        })
    }

    fn logs(&self) -> Result<LogOptions, String> {
        Ok(LogOptions {
            cursor: self.text("cursor"),
            limit: self.number("limit")?,
            wait: None,
        })
    }
}

/// A call with the step's `idempotency_key`, when it has one.
fn keyed<T>(call: Call<T>, key: Option<&str>) -> Call<T> {
    match key {
        Some(key) => call.idempotency_key(key),
        None => call,
    }
}

/// A result the method gives nothing for: `null`.
fn none(result: sous_client::Result<()>) -> Outcome {
    match result {
        Ok(()) => Outcome::Result(Value::Null),
        Err(err) => Outcome::from_error(err),
    }
}

/// `{status, headers, body}` of an answer of the gateway: the headers by their
/// names in lower case, the values of one that comes more than once joined by
/// `, `, and the body as UTF-8 text.
pub fn web_result(answer: &WebResponse) -> Value {
    let mut headers = Map::new();
    for name in answer.headers.keys() {
        let values: Vec<String> = answer
            .headers
            .get_all(name)
            .iter()
            .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
            .collect();
        headers.insert(
            name.as_str().to_ascii_lowercase(),
            Value::String(values.join(", ")),
        );
    }
    serde_json::json!({
        "status": answer.status,
        "headers": headers,
        "body": answer.text(),
    })
}

/// Calls method `method` of the SDK with a client and the arguments of a
/// step. `fixtures` is the directory of the fixtures of the suite.
pub async fn call(
    client: &Client,
    method: &str,
    args: &Map<String, Value>,
    fixtures: &Path,
) -> Outcome {
    match call_inner(client, method, &Args::new(method, args), fixtures).await {
        Ok(outcome) => outcome,
        Err(why) => Outcome::Failure(why),
    }
}

async fn call_inner(
    client: &Client,
    method: &str,
    a: &Args<'_>,
    fixtures: &Path,
) -> Result<Outcome, String> {
    Ok(match method {
        "health.live" => Outcome::of(client.health().live().await),
        "health.ready" => Outcome::of(client.health().ready().await),
        "info.get" => Outcome::of(client.info().get().await),
        "auth.provider" => Outcome::of(client.auth().provider().await),
        "auth.whoami" => Outcome::of(client.auth().whoami().await),

        "namespaces.list" => Outcome::of(
            client
                .namespaces()
                .list(a.query()?.list()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "namespaces.listPage" => {
            Outcome::of(client.namespaces().list_page(&a.query()?.list()?).await)
        }

        "functions.create" => {
            let body: CreateFunctionRequest = a.decode("body")?;
            Outcome::of(keyed(client.functions().create(&body), a.key()?).await)
        }
        "functions.list" => Outcome::of(
            client
                .functions()
                .list(a.query()?.list()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "functions.listPage" => {
            Outcome::of(client.functions().list_page(&a.query()?.list()?).await)
        }
        "functions.get" => Outcome::of(client.functions().get(a.string("function")?).await),
        "functions.delete" => none(client.functions().delete(a.string("function")?).await),
        "functions.uploadDraft" => {
            let body: UploadDraftRequest = a.decode("body")?;
            Outcome::of(
                keyed(
                    client.functions().upload_draft(a.string("function")?, body),
                    a.key()?,
                )
                .await,
            )
        }
        "functions.deploy" => {
            let fixture = a.string("fixture")?;
            if fixture.is_empty() || fixture.contains(['/', '\\']) || fixture.starts_with('.') {
                return Err(format!(
                    "functions.deploy: {fixture:?} is not the name of a fixture"
                ));
            }
            let config: VersionConfig = match a.object("config")? {
                Some(_) => a.decode("config")?,
                None => VersionConfig::default(),
            };
            let options = DeployOptions {
                // Without one, the SDK names the function.
                name: a.optional_string("function")?.map(str::to_owned),
                alias: a.optional_string("alias")?.map(str::to_owned),
                config,
                ..Default::default()
            };
            match client
                .functions()
                .deploy(fixtures.join(fixture), options)
                .await
            {
                Ok(deployed) => Outcome::of(Ok(deployed.version)),
                Err(err) => Outcome::from_error(err),
            }
        }

        "versions.publish" => {
            let body: PublishVersionRequest = a.decode("body")?;
            Outcome::of(
                keyed(
                    client.versions().publish(a.string("function")?, &body),
                    a.key()?,
                )
                .await,
            )
        }
        "versions.list" => Outcome::of(
            client
                .versions()
                .list(a.string("function")?, a.query()?.list()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "versions.listPage" => Outcome::of(
            client
                .versions()
                .list_page(a.string("function")?, &a.query()?.list()?)
                .await,
        ),
        "versions.get" => Outcome::of(
            client
                .versions()
                .get(a.string("function")?, a.integer("version")?)
                .await,
        ),
        "versions.sbom" => match client
            .versions()
            .sbom(a.string("function")?, a.integer("version")?)
            .await
        {
            Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
                Ok(document) => Outcome::Result(document),
                Err(e) => Outcome::Failure(format!("the SBOM is not JSON: {e}")),
            },
            Err(err) => Outcome::from_error(err),
        },

        "aliases.set" => {
            let body: SetAliasRequest = a.decode("body")?;
            Outcome::of(
                keyed(
                    client
                        .aliases()
                        .set(a.string("function")?, a.string("alias")?, body.version),
                    a.key()?,
                )
                .await,
            )
        }
        "aliases.get" => Outcome::of(
            client
                .aliases()
                .get(a.string("function")?, a.string("alias")?)
                .await,
        ),
        "aliases.list" => Outcome::of(
            client
                .aliases()
                .list(a.string("function")?, a.query()?.list()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "aliases.listPage" => Outcome::of(
            client
                .aliases()
                .list_page(a.string("function")?, &a.query()?.list()?)
                .await,
        ),
        "aliases.delete" => none(
            client
                .aliases()
                .delete(a.string("function")?, a.string("alias")?)
                .await,
        ),

        "invocations.sync" | "invocations.async" => {
            let body = a.object("body")?.ok_or_else(|| a.missing("body"))?;
            if body.contains_key("mode") {
                return Err(format!("{method}: the mode is the method's to set"));
            }
            let reference: InvokeRef = match body.get("ref") {
                Some(r) => serde_json::from_value(r.clone())
                    .map_err(|e| format!("{method}: body.ref: {e}"))?,
                None => return Err(format!("{method}: body.ref is missing")),
            };
            let event = body.get("event").cloned().unwrap_or(Value::Null);
            let function = a.string("function")?;
            let invocations = client.invocations();
            if method == "invocations.sync" {
                Outcome::of(keyed(invocations.sync(function, reference, &event), a.key()?).await)
            } else {
                Outcome::of(keyed(invocations.async_(function, reference, &event), a.key()?).await)
            }
        }
        "invocations.wait" => {
            Outcome::of(client.invocations().wait(a.string("activation_id")?).await)
        }
        "invocations.http" => {
            let verb = a.string("method")?;
            let verb = Method::from_bytes(verb.as_bytes())
                .map_err(|_| format!("invocations.http: {verb:?} is not an HTTP method"))?;
            let mut request =
                client
                    .invocations()
                    .http(verb, a.string("function")?, a.string("ref")?);
            if let Some(subpath) = a.optional_string("subpath")? {
                request = request.path(subpath);
            }
            for (name, value) in a.query()?.params {
                request = request.query(name, value);
            }
            if let Some(headers) = a.object("headers")? {
                for (name, value) in headers {
                    let value = value.as_str().ok_or_else(|| {
                        format!("invocations.http: the header {name} must be a string")
                    })?;
                    request = request.header(name, value);
                }
            }
            if let Some(body) = a.optional_string("body")? {
                request = request.body(body.to_owned());
            }
            if let Some(key) = a.key()? {
                request = request.idempotency_key(key);
            }
            match request.await {
                Ok(answer) => Outcome::Result(web_result(&answer)),
                Err(err) => Outcome::from_error(err),
            }
        }

        "activations.list" => Outcome::of(
            client
                .activations()
                .list(a.query()?.activations()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "activations.listPage" => Outcome::of(
            client
                .activations()
                .list_page(&a.query()?.activations()?)
                .await,
        ),
        "activations.get" => {
            Outcome::of(client.activations().get(a.string("activation_id")?).await)
        }
        "activations.tree" => {
            Outcome::of(client.activations().tree(a.string("activation_id")?).await)
        }

        "logs.list" => {
            let entries = client
                .logs()
                .list(a.string("activation_id")?, a.query()?.logs()?)
                .map_ok(|entry| entry.line)
                .try_collect::<Vec<_>>()
                .await;
            Outcome::of(entries)
        }
        "logs.listPage" => Outcome::of(
            client
                .logs()
                .list_page(a.string("activation_id")?, &a.query()?.logs()?)
                .await,
        ),
        "logs.follow" => Outcome::of(
            client
                .logs()
                .follow(a.string("activation_id")?, LogOptions::default())
                .try_collect::<Vec<_>>()
                .await,
        ),

        "schedules.create" => {
            let body: CreateScheduleRequest = a.decode("body")?;
            Outcome::of(keyed(client.schedules().create(&body), a.key()?).await)
        }
        "schedules.list" => Outcome::of(
            client
                .schedules()
                .list(a.query()?.list()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "schedules.listPage" => {
            Outcome::of(client.schedules().list_page(&a.query()?.list()?).await)
        }
        "schedules.get" => Outcome::of(client.schedules().get(a.string("name")?).await),
        "schedules.update" => {
            let body: UpdateScheduleRequest = a.decode("body")?;
            Outcome::of(
                keyed(
                    client.schedules().update(a.string("name")?, &body),
                    a.key()?,
                )
                .await,
            )
        }
        "schedules.delete" => none(client.schedules().delete(a.string("name")?).await),

        "workers.create" => {
            let body: CreateWorkerBindingRequest = a.decode("body")?;
            Outcome::of(keyed(client.workers().create(&body), a.key()?).await)
        }
        "workers.list" => Outcome::of(
            client
                .workers()
                .list(a.query()?.list()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "workers.listPage" => Outcome::of(client.workers().list_page(&a.query()?.list()?).await),
        "workers.get" => Outcome::of(client.workers().get(a.string("name")?).await),
        "workers.update" => {
            let body: CreateWorkerBindingRequest = a.decode("body")?;
            Outcome::of(keyed(client.workers().update(a.string("name")?, &body), a.key()?).await)
        }
        "workers.delete" => none(client.workers().delete(a.string("name")?).await),

        "subscriptions.create" => {
            let body: CreateSubscriptionRequest = a.decode("body")?;
            Outcome::of(keyed(client.subscriptions().create(&body), a.key()?).await)
        }
        "subscriptions.list" => Outcome::of(
            client
                .subscriptions()
                .list(a.query()?.list()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "subscriptions.listPage" => {
            Outcome::of(client.subscriptions().list_page(&a.query()?.list()?).await)
        }
        "subscriptions.get" => Outcome::of(client.subscriptions().get(a.string("name")?).await),
        "subscriptions.update" => {
            let body: UpdateSubscriptionRequest = a.decode("body")?;
            Outcome::of(
                keyed(
                    client.subscriptions().update(a.string("name")?, &body),
                    a.key()?,
                )
                .await,
            )
        }
        "subscriptions.delete" => none(client.subscriptions().delete(a.string("name")?).await),
        "subscriptions.enable" => {
            Outcome::of(keyed(client.subscriptions().enable(a.string("name")?), a.key()?).await)
        }
        "subscriptions.disable" => {
            Outcome::of(keyed(client.subscriptions().disable(a.string("name")?), a.key()?).await)
        }

        "egress.get" => Outcome::of(client.egress().get().await),
        "egress.put" => {
            let body: EgressPolicy = a.decode("body")?;
            Outcome::of(keyed(client.egress().put(&body.into()), a.key()?).await)
        }

        "audit.list" => Outcome::of(
            client
                .audit()
                .list(a.query()?.audit()?)
                .try_collect::<Vec<_>>()
                .await,
        ),
        "audit.listPage" => Outcome::of(client.audit().list_page(&a.query()?.audit()?).await),

        "signingKeys.rotate" => Outcome::of(client.signing_keys().rotate().await),
        "signingKeys.active" => Outcome::of(client.signing_keys().active().await),
        "signingKeys.revoke" => {
            Outcome::of(keyed(client.signing_keys().revoke(a.string("kid")?), a.key()?).await)
        }

        other => return Err(format!("{other} is not a method this runner knows")),
    })
}
