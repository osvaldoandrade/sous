use std::fmt;
use std::future::IntoFuture;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use reqwest::Method;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::client::{Body, Call, Client, Request, sleep};
use crate::error::{Error, Result};
use crate::path::PathBuilder;
use crate::types::{Activation, InvokeAPIRequest, InvokeQueued, InvokeRef, InvokeResult};

/// The longest a single `?wait=` holds, as the server cuts it.
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(60);

/// Running functions.
#[derive(Clone, Debug)]
pub struct Invocations {
    client: Client,
}

impl Invocations {
    pub(crate) fn new(client: Client) -> Self {
        Invocations { client }
    }

    fn invoke<T>(
        &self,
        mode: &str,
        name: &str,
        reference: InvokeRef,
        event: &impl Serialize,
    ) -> Call<T>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let call = self.client.call(
            "invokeFunction",
            Method::POST,
            self.client
                .namespace_path()
                .lit("functions")
                .param_with("name", name, ":invoke"),
        );
        match serde_json::to_value(event) {
            Ok(event) => call.json(&InvokeAPIRequest {
                r#ref: reference,
                mode: Some(mode.to_owned()),
                event: Some(event),
            }),
            Err(source) => call.fail(Error::Encode {
                operation: "invokeFunction",
                source,
            }),
        }
    }

    /// `invokeFunction` in sync mode: runs the function now and answers with
    /// its outcome.
    ///
    /// A function that ran and failed is a result, not an error: its `status`
    /// is `error` or `timeout`, and the caller decides. A function that did
    /// not end by its deadline is the error 504 `CS_RUNTIME_TIMEOUT`.
    ///
    /// ```no_run
    /// # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
    /// let outcome = client
    ///     .invocations()
    ///     .sync("hello", "prod", &serde_json::json!({"name": "Ada"}))
    ///     .await?;
    /// if outcome.status.is_terminal() && outcome.error.is_none() {
    ///     println!("{:?}", outcome.result);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn sync(
        &self,
        name: &str,
        reference: impl Into<InvokeRef>,
        event: &impl Serialize,
    ) -> Call<InvokeResult> {
        self.invoke("sync", name, reference.into(), event)
    }

    /// `invokeFunction` in async mode: queues the invocation and answers at
    /// once with the activation to [`wait`](Invocations::wait) for.
    ///
    /// The name is `async_` because `async` is a keyword of Rust.
    pub fn async_(
        &self,
        name: &str,
        reference: impl Into<InvokeRef>,
        event: &impl Serialize,
    ) -> Call<InvokeQueued> {
        self.invoke("async", name, reference.into(), event)
    }

    /// `getActivation` with `?wait=`, asked again until the activation is
    /// final. Drop the future, or wrap it in a timeout, to stop waiting.
    ///
    /// ```no_run
    /// # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
    /// let queued = client.invocations().async_("hello", "prod", &()).await?;
    /// let done = client.invocations().wait(&queued.activation_id).await?;
    /// println!("{} ended {}", done.activation_id, done.status);
    /// # Ok(())
    /// # }
    /// ```
    pub fn wait(&self, activation_id: &str) -> Wait {
        Wait {
            client: self.client.clone(),
            activation_id: activation_id.to_owned(),
            each: MAX_WAIT,
        }
    }

    /// A request to the HTTP gateway: `invokeWeb*`, with any method, at
    /// `/v1/web/{tenant}/{namespace}/{function}/{ref}`, and below it with
    /// [`path`](WebRequest::path).
    ///
    /// The answer of the function is a [`WebResponse`], whatever its status;
    /// [`WebResponse::error_for_status`] turns a status outside 2xx into an
    /// error. The gateway's own errors (a token refused, a rate limit, a
    /// function that does not exist) are [`Error::Api`](crate::Error::Api).
    /// The gateway marks the answers of functions with `X-CS-Answer-From`, so
    /// a function may answer in the error envelope of the API; without the
    /// mark, as from an older gateway, an answer is the gateway's error only
    /// with a status of 400 or more, a JSON content type and an envelope whose
    /// code starts with `CS_`. An answer of the function never renews the
    /// token.
    ///
    /// Without an `Idempotency-Key`, only a GET or HEAD is repeated, and only
    /// after the gateway's own 429 or 503: the function behind the other
    /// methods may not be idempotent.
    ///
    /// ```no_run
    /// # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
    /// use sous_client::reqwest::Method;
    ///
    /// let answer = client
    ///     .invocations()
    ///     .http(Method::POST, "hello", "prod")
    ///     .path("greet/ada")
    ///     .json(&serde_json::json!({"loud": true}))
    ///     .await?
    ///     .error_for_status()?;
    /// println!("{}", answer.text());
    /// # Ok(())
    /// # }
    /// ```
    pub fn http(
        &self,
        method: Method,
        function: &str,
        reference: impl Into<InvokeRef>,
    ) -> WebRequest {
        WebRequest {
            client: self.client.clone(),
            method,
            function: function.to_owned(),
            reference: reference.into().path_segment(),
            path: String::new(),
            query: Vec::new(),
            headers: HeaderMap::new(),
            body: None,
            idempotency_key: None,
            error: None,
        }
    }
}

impl Call<Activation> {
    /// Holds the answer while the activation is queued or running, for up to
    /// `wait` (cut to 60 s by the server): `?wait=`. The answer is the record
    /// either way; its status says whether it finished.
    pub fn wait(self, wait: Duration) -> Self {
        self.query("wait", wait_param(wait))
    }
}

/// The value of `?wait=`: a number of seconds, or milliseconds for a wait
/// that is not whole seconds.
pub(crate) fn wait_param(wait: Duration) -> String {
    let wait = wait.min(MAX_WAIT);
    if wait.subsec_nanos() == 0 {
        wait.as_secs().to_string()
    } else {
        format!("{}ms", wait.as_millis().max(1))
    }
}

/// Waits for an activation to be final: see [`Invocations::wait`].
#[must_use = "a wait does nothing until it is awaited"]
#[derive(Clone)]
pub struct Wait {
    client: Client,
    activation_id: String,
    each: Duration,
}

impl fmt::Debug for Wait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wait")
            .field("activation_id", &self.activation_id)
            .field("each", &self.each)
            .finish()
    }
}

impl Wait {
    /// How long each request holds, at most 60 s, which is the default.
    pub fn each(mut self, each: Duration) -> Self {
        self.each = each.clamp(Duration::from_millis(1), MAX_WAIT);
        self
    }
}

impl IntoFuture for Wait {
    type Output = Result<Activation>;
    type IntoFuture = BoxFuture<'static, Result<Activation>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let activations = self.client.activations();
            // A server that answers a wait at once must not be asked in a
            // tight loop: requests are spaced by the wait or a second, which
            // is shorter.
            let spacing = self.each.min(Duration::from_secs(1));
            loop {
                let started = Instant::now();
                let activation = activations.get(&self.activation_id).wait(self.each).await?;
                if activation.status.is_terminal() {
                    return Ok(activation);
                }
                sleep(spacing.saturating_sub(started.elapsed())).await;
            }
        })
    }
}

/// A request to the HTTP gateway: see [`Invocations::http`].
#[must_use = "a request does nothing until it is awaited"]
pub struct WebRequest {
    client: Client,
    method: Method,
    function: String,
    reference: String,
    path: String,
    query: Vec<(String, String)>,
    headers: HeaderMap,
    body: Option<Body>,
    idempotency_key: Option<String>,
    error: Option<Error>,
}

impl fmt::Debug for WebRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebRequest")
            .field("method", &self.method)
            .field("function", &self.function)
            .field("reference", &self.reference)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl WebRequest {
    /// The path below the function, passed to it in `rawPath`. Each segment is
    /// escaped and the slashes between them stay; a segment `.` or `..` is
    /// refused.
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// Adds a query parameter.
    pub fn query(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((key.into(), value.into()));
        self
    }

    /// Adds a header, which reaches the function in lowercase.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        match (HeaderName::try_from(name), HeaderValue::try_from(value)) {
            (Ok(name), Ok(value)) => {
                self.headers.append(name, value);
            }
            _ => {
                self.error.get_or_insert(Error::InvalidArgument(format!(
                    "the header {name:?} cannot be sent as given"
                )));
            }
        }
        self
    }

    /// The body, as bytes.
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        let content_type = self.body.take().and_then(|b| b.content_type);
        self.body = Some(Body {
            bytes: body.into(),
            content_type,
        });
        self
    }

    /// The body, as the JSON of `value`, with `Content-Type: application/json`.
    pub fn json(mut self, value: &impl Serialize) -> Self {
        match serde_json::to_vec(value) {
            Ok(bytes) => {
                self.body = Some(Body {
                    bytes: Bytes::from(bytes),
                    content_type: Some(HeaderValue::from_static("application/json")),
                });
            }
            Err(source) => {
                self.error.get_or_insert(Error::Encode {
                    operation: "invokeWeb",
                    source,
                });
            }
        }
        self
    }

    /// Sends an `Idempotency-Key`: the gateway runs the function once for the
    /// same request with the key and answers repeats with the stored answer
    /// (see [`WebResponse::is_replay`]). A request with a key is repeated by
    /// the retry policy whatever its method; without one, only a GET or HEAD
    /// is.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    fn request(self) -> Result<(Client, Request)> {
        if let Some(err) = self.error {
            return Err(err);
        }
        if self.client.tenant().is_empty() {
            return Err(Error::NoTenant);
        }
        let path = PathBuilder::new()
            .lit("v1/web")
            .param("tenant", self.client.tenant())
            .param("namespace", self.client.namespace())
            .param("function", &self.function)
            .param("ref", &self.reference)
            .subpath(&self.path);
        let url = self.client.gateway(path)?;
        let mut request = Request::new(
            operation_of(&self.method, !self.path.is_empty()),
            self.method,
            url,
        );
        request.accept = None;
        request.gateway = true;
        for (key, value) in &self.query {
            request.query(key, value);
        }
        request.body = self.body;
        request.headers = self.headers;
        request.idempotency_key = self.idempotency_key;
        Ok((self.client, request))
    }
}

/// The operationId of a gateway request.
fn operation_of(method: &Method, below: bool) -> &'static str {
    match (method.as_str(), below) {
        ("GET", false) => "invokeWebGet",
        ("POST", false) => "invokeWebPost",
        ("PUT", false) => "invokeWebPut",
        ("PATCH", false) => "invokeWebPatch",
        ("DELETE", false) => "invokeWebDelete",
        ("GET", true) => "invokeWebPathGet",
        ("POST", true) => "invokeWebPathPost",
        ("PUT", true) => "invokeWebPathPut",
        ("PATCH", true) => "invokeWebPathPatch",
        ("DELETE", true) => "invokeWebPathDelete",
        _ => "invokeWeb",
    }
}

impl IntoFuture for WebRequest {
    type Output = Result<WebResponse>;
    type IntoFuture = BoxFuture<'static, Result<WebResponse>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let (client, request) = self.request()?;
            let answer = client.send_raw(&request).await?;
            let status = answer.status().as_u16();
            let headers = answer.headers().clone();
            let body = answer.bytes().await?;
            if crate::error::is_gateway_error(status, &headers, &body) {
                return Err(Error::from_answer(status, &headers, &body));
            }
            Ok(WebResponse {
                status,
                headers,
                body,
            })
        })
    }
}

/// The answer of the gateway: the function's response, or the gateway's own
/// error.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct WebResponse {
    /// The HTTP status.
    pub status: u16,
    /// The headers.
    pub headers: HeaderMap,
    /// The body.
    pub body: Bytes,
}

impl WebResponse {
    /// Whether the status is in 2xx.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    /// Whether the answer is the stored answer of an earlier request with the
    /// same `Idempotency-Key` (`X-CS-Idempotency-Replay: 1`).
    pub fn is_replay(&self) -> bool {
        self.headers
            .get("x-cs-idempotency-replay")
            .is_some_and(|v| v.as_bytes() == b"1")
    }

    /// The body as text, with invalid UTF-8 replaced.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The body read as JSON.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_slice(&self.body).map_err(|source| Error::Decode {
            operation: "invokeWeb",
            source,
        })
    }

    /// The answer when its status is in 2xx, or else the
    /// [`Error::Api`](crate::Error::Api) it is: `CS_INTERNAL` with the start of
    /// the body, unless the function answered in the error envelope.
    pub fn error_for_status(self) -> Result<Self> {
        if self.is_success() {
            Ok(self)
        } else {
            Err(Error::from_answer(self.status, &self.headers, &self.body))
        }
    }
}
