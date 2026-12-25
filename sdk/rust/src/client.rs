//! The client and the execution of its calls.

use std::fmt;
use std::future::IntoFuture;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use reqwest::header::{
    ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, USER_AGENT,
};
use reqwest::{Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use url::Url;

use crate::error::{Error, Result};
use crate::path::PathBuilder;
use crate::retry::RetryPolicy;
use crate::token::{ApiKey, StaticToken, TokenSource, http_url};

/// The user agent of this crate, after the caller's own.
pub(crate) const SDK_USER_AGENT: &str = concat!("sous-rust/", env!("CARGO_PKG_VERSION"));

/// The `User-Agent` of the calls of a client and of the requests of an
/// API-key source: the caller's own, unless it is blank, then
/// `sous-rust/<version>`, as the Go SDK writes it.
pub(crate) fn user_agent(own: Option<&str>) -> Result<HeaderValue> {
    let value = match own.map(str::trim).filter(|own| !own.is_empty()) {
        Some(own) => format!("{own} {SDK_USER_AGENT}"),
        None => SDK_USER_AGENT.to_owned(),
    };
    HeaderValue::try_from(value).map_err(|_| {
        Error::InvalidArgument("the user agent holds characters a header cannot".into())
    })
}

/// The header that names a call in the logs of the server.
const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// The `X-Request-Id` of the request id `id`: none for an id that is empty
/// or only white space, as in the Go and TypeScript SDKs, and
/// [`Error::InvalidArgument`] for one with a character other than visible
/// ASCII, a space or a tab, which a header cannot hold.
pub(crate) fn request_id_header(id: &str) -> Result<Option<HeaderValue>> {
    if id.trim().is_empty() {
        return Ok(None);
    }
    HeaderValue::from_str(id).map(Some).map_err(|_| {
        Error::InvalidArgument(format!(
            "the request id {id:?} holds characters a header cannot"
        ))
    })
}

/// The namespace of namespaced calls when none is given.
pub const DEFAULT_NAMESPACE: &str = "default";

/// The HTTP client of the crate's own, when none is injected: rustls, and no
/// redirects, since calls carry a bearer token.
pub(crate) fn default_http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(Error::Http)
}

/// What every copy of a client shares.
struct Shared {
    base_url: Url,
    gateway_url: Url,
    http: reqwest::Client,
    tokens: Option<Arc<dyn TokenSource>>,
    retry: RetryPolicy,
    user_agent: HeaderValue,
}

/// A client of the Sous API v1.
///
/// It is cheap to clone: copies share the HTTP client, the token source and
/// the options, through an `Arc`. [`with_namespace`](Client::with_namespace)
/// and [`with_tenant`](Client::with_tenant) return a copy that differs in one
/// field. The client is `Send + Sync`; its calls need a Tokio runtime, as
/// `reqwest` does.
///
/// ```no_run
/// # async fn run() -> sous_client::Result<()> {
/// use sous_client::Client;
///
/// let client = Client::builder()
///     .base_url("http://localhost:8080")
///     .tenant("acme")
///     .api_key(std::env::var("SOUS_API_KEY").unwrap_or_default())
///     .build()?;
/// let info = client.info().get().await?;
/// println!("Sous {} speaks {}", info.version, info.api_version);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
    tenant: Arc<str>,
    namespace: Arc<str>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("base_url", &self.shared.base_url.as_str())
            .field("gateway_url", &self.shared.gateway_url.as_str())
            .field("tenant", &self.tenant)
            .field("namespace", &self.namespace)
            .field(
                "token_source",
                &self.shared.tokens.as_ref().map(|_| "<set>"),
            )
            .field("retry", &self.shared.retry)
            .finish()
    }
}

impl Client {
    /// A builder of a client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// A copy of this client for namespace `namespace`.
    pub fn with_namespace(&self, namespace: impl AsRef<str>) -> Client {
        Client {
            namespace: Arc::from(namespace.as_ref()),
            ..self.clone()
        }
    }

    /// A copy of this client for tenant `tenant`.
    pub fn with_tenant(&self, tenant: impl AsRef<str>) -> Client {
        Client {
            tenant: Arc::from(tenant.as_ref()),
            ..self.clone()
        }
    }

    /// The tenant of every call that names one; empty for a client without a
    /// tenant, whose calls that name one fail with [`Error::NoTenant`].
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// The namespace of namespaced calls.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// The control plane.
    pub fn base_url(&self) -> &Url {
        &self.shared.base_url
    }

    /// The HTTP gateway.
    pub fn gateway_url(&self) -> &Url {
        &self.shared.gateway_url
    }

    /// A path below the control plane.
    pub(crate) fn path(&self) -> PathBuilder {
        PathBuilder::new()
    }

    /// `/v1/tenants/{tenant}`, or [`Error::NoTenant`] for a client without a
    /// tenant.
    pub(crate) fn tenant_path(&self) -> PathBuilder {
        if self.tenant.is_empty() {
            return PathBuilder::failed(Error::NoTenant);
        }
        PathBuilder::new()
            .lit("v1/tenants")
            .param("tenant", &self.tenant)
    }

    /// `/v1/tenants/{tenant}/namespaces/{namespace}`.
    pub(crate) fn namespace_path(&self) -> PathBuilder {
        self.tenant_path()
            .lit("namespaces")
            .param("namespace", &self.namespace)
    }

    /// A call of the control plane.
    pub(crate) fn call<T>(
        &self,
        operation: &'static str,
        method: Method,
        path: PathBuilder,
    ) -> Call<T>
    where
        T: DeserializeOwned + Send + 'static,
    {
        Call::new(
            self,
            operation,
            method,
            path.build(&self.shared.base_url),
            decode_json::<T>,
        )
    }

    /// A call of the control plane answered without a body.
    pub(crate) fn call_empty(
        &self,
        operation: &'static str,
        method: Method,
        path: PathBuilder,
    ) -> Call<()> {
        Call::new(
            self,
            operation,
            method,
            path.build(&self.shared.base_url),
            decode_nothing,
        )
    }

    /// A call of the control plane whose answer is the bytes of the body.
    pub(crate) fn call_bytes(
        &self,
        operation: &'static str,
        method: Method,
        path: PathBuilder,
    ) -> Call<Bytes> {
        Call::new(
            self,
            operation,
            method,
            path.build(&self.shared.base_url),
            decode_bytes,
        )
    }

    /// A URL of the gateway.
    pub(crate) fn gateway(&self, path: PathBuilder) -> Result<Url> {
        path.build(&self.shared.gateway_url)
    }

    /// Sends a request, with its token and retries, and returns the answer
    /// whatever its status, its body read whole.
    pub(crate) async fn send_raw(&self, request: &Request) -> Result<Answer> {
        let shared = &*self.shared;
        let policy = &shared.retry;
        let tokens = if request.authenticated {
            shared.tokens.as_ref()
        } else {
            None
        };
        let repeatable = request.repeatable();

        let mut attempt: u32 = 1;
        let mut renewed = false;
        // The token a renewal after a 401 gave, which the next attempt sends
        // as it is. Every other attempt asks the source, so that one made
        // after a long wait does not carry a token that expired meanwhile.
        let mut fresh: Option<String> = None;
        loop {
            let token = match (fresh.take(), tokens) {
                (Some(token), _) => Some(token),
                (None, Some(source)) => Some(source.token().await?),
                (None, None) => None,
            };
            let built = self.build(request, token.as_deref())?;
            // The body is read within its attempt. An answer whose body broke
            // off while it was read is no complete answer, any more than no
            // answer at all, and a call that may be repeated is repeated
            // after either. One longer than the client reads ends the call:
            // the same request would get it again.
            let complete = match shared.http.execute(built).await {
                Ok(response) => Answer::read(response).await,
                Err(err) if no_answer(&err) => Err(Unread::Incomplete(err)),
                Err(err) => return Err(Error::Http(err)),
            };
            let answer = match complete {
                Ok(answer) => answer,
                Err(Unread::TooLarge) => {
                    return Err(Error::AnswerTooLarge {
                        operation: request.operation,
                        limit: MAX_ANSWER_BYTES,
                    });
                }
                Err(Unread::Incomplete(err)) => {
                    if repeatable && attempt < policy.max_attempts() {
                        sleep(policy.backoff(attempt)).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(Error::Http(err));
                }
            };
            let status = answer.status;
            let unauthorized = status == StatusCode::UNAUTHORIZED;
            let unavailable = matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
            );
            if !unauthorized && !unavailable {
                return Ok(answer);
            }
            // Through the gateway only its own error asks for a new token or
            // for another attempt: any other answer is the function's, and is
            // returned as it is. The answer to a HEAD has no body to tell the
            // two apart, so it is the function's.
            if request.gateway
                && !crate::error::is_gateway_error(status.as_u16(), &answer.headers, &answer.body)
            {
                return Ok(answer);
            }
            if unauthorized {
                if !renewed {
                    if let (Some(source), Some(rejected)) = (tokens, token.as_deref()) {
                        renewed = true;
                        if let Some(renewal) = source.renew(rejected).await? {
                            fresh = Some(renewal);
                            continue;
                        }
                    }
                }
                return Ok(answer);
            }
            if repeatable && attempt < policy.max_attempts() {
                if let Some(wait) =
                    policy.wait_after(crate::error::retry_after(&answer.headers), attempt)
                {
                    sleep(wait).await;
                    attempt += 1;
                    continue;
                }
            }
            return Ok(answer);
        }
    }

    /// Sends a request and returns an answer in 2xx, or the error of any
    /// other.
    pub(crate) async fn send(&self, request: &Request) -> Result<Answer> {
        let answer = self.send_raw(request).await?;
        if answer.status.is_success() {
            Ok(answer)
        } else {
            Err(Error::from_answer(
                answer.status.as_u16(),
                &answer.headers,
                &answer.body,
            ))
        }
    }

    fn build(&self, request: &Request, token: Option<&str>) -> Result<reqwest::Request> {
        let shared = &*self.shared;
        let mut builder = shared
            .http
            .request(request.method.clone(), request.url.clone())
            .header(USER_AGENT, shared.user_agent.clone());
        if let Some(accept) = request.accept {
            builder = builder.header(ACCEPT, accept);
        }
        // A source with no token to give says so with an empty one.
        if let Some(token) = token.filter(|token| !token.is_empty()) {
            let mut value = HeaderValue::try_from(format!("Bearer {token}")).map_err(|_| {
                Error::InvalidArgument("the token holds characters a header cannot".into())
            })?;
            value.set_sensitive(true);
            builder = builder.header(AUTHORIZATION, value);
        }
        if let Some(key) = request.key() {
            let value = HeaderValue::from_str(key).map_err(|_| {
                Error::InvalidArgument(format!("the Idempotency-Key {key:?} cannot be a header"))
            })?;
            builder = builder.header("idempotency-key", value);
        }
        for (name, value) in &request.headers {
            builder = builder.header(name, value);
        }
        if let Some(body) = &request.body {
            if let Some(content_type) = &body.content_type {
                builder = builder.header(CONTENT_TYPE, content_type.clone());
            }
            builder = builder.body(body.bytes.clone());
        }
        builder.build().map_err(Error::Http)
    }
}

/// The most bytes the client reads of an answer, as the Go SDK does.
const MAX_ANSWER_BYTES: usize = 32 << 20;

/// An answer of the server, its body read whole within its attempt.
pub(crate) struct Answer {
    pub(crate) status: StatusCode,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Bytes,
}

/// Why an attempt has no answer to keep.
enum Unread {
    /// No answer came, or its body broke off while it was read, or the HTTP
    /// client gave up on it: another attempt may get one.
    Incomplete(reqwest::Error),
    /// The answer is longer than [`MAX_ANSWER_BYTES`]: another attempt would
    /// get it again.
    TooLarge,
}

impl Answer {
    /// Reads the body of `response` whole, up to [`MAX_ANSWER_BYTES`]: what
    /// is past them is not read.
    async fn read(mut response: reqwest::Response) -> std::result::Result<Answer, Unread> {
        let length = response.content_length();
        if length.is_some_and(|length| length > MAX_ANSWER_BYTES as u64) {
            return Err(Unread::TooLarge);
        }
        let status = response.status();
        let headers = std::mem::take(response.headers_mut());
        let mut body = Vec::with_capacity(length.map_or(0, |length| length as usize));
        while let Some(chunk) = response.chunk().await.map_err(Unread::Incomplete)? {
            if body.len() + chunk.len() > MAX_ANSWER_BYTES {
                return Err(Unread::TooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Answer {
            status,
            headers,
            body: Bytes::from(body),
        })
    }
}

/// Whether a failure of `reqwest` to send a request got no answer from the
/// server, so that the request may be repeated.
fn no_answer(err: &reqwest::Error) -> bool {
    !err.is_builder()
        && !err.is_redirect()
        && !err.is_status()
        && !err.is_decode()
        && !err.is_body()
}

/// The body of a request.
#[derive(Clone, Debug)]
pub(crate) struct Body {
    pub(crate) bytes: Bytes,
    pub(crate) content_type: Option<HeaderValue>,
}

/// A request of the API, built once and sent as often as it is tried.
#[derive(Clone, Debug)]
pub(crate) struct Request {
    pub(crate) operation: &'static str,
    pub(crate) method: Method,
    pub(crate) url: Url,
    pub(crate) accept: Option<&'static str>,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Option<Body>,
    pub(crate) idempotency_key: Option<String>,
    /// Whether the call carries a token. The health checks, `/v1/info` and
    /// `/v1/auth/provider` need none.
    pub(crate) authenticated: bool,
    /// Whether the server honours an `Idempotency-Key` on this call: not on
    /// the rotation of a signing key, whose answer it never stores. A call
    /// whose server does not sends none.
    pub(crate) honours_key: bool,
    /// Whether the request goes through the gateway to a function.
    pub(crate) gateway: bool,
}

impl Request {
    pub(crate) fn new(operation: &'static str, method: Method, url: Url) -> Self {
        Request {
            operation,
            method,
            url,
            accept: Some("application/json"),
            headers: HeaderMap::new(),
            body: None,
            idempotency_key: None,
            authenticated: true,
            honours_key: true,
            gateway: false,
        }
    }

    /// The `Idempotency-Key` the request sends: none on a call whose server
    /// does not honour one, whatever the caller set, and none for a key that
    /// is empty or only spaces, as it is for the server.
    fn key(&self) -> Option<&str> {
        if !self.honours_key {
            return None;
        }
        self.idempotency_key
            .as_deref()
            .filter(|key| !key.trim().is_empty())
    }

    /// Whether repeating the request cannot do its work twice: a request that
    /// sends an `Idempotency-Key`, a GET, PUT or DELETE of the control plane,
    /// or a GET or HEAD through the gateway, since the function behind the
    /// other methods may not be idempotent. The rotation of a signing key, a
    /// POST that sends no key, is never repeated.
    fn repeatable(&self) -> bool {
        if self.key().is_some() {
            return true;
        }
        if self.gateway {
            matches!(self.method, Method::GET | Method::HEAD)
        } else {
            matches!(self.method, Method::GET | Method::PUT | Method::DELETE)
        }
    }

    pub(crate) fn json_body<B: Serialize + ?Sized>(&mut self, body: &B) -> Result<()> {
        let bytes = serde_json::to_vec(body).map_err(|source| Error::Encode {
            operation: self.operation,
            source,
        })?;
        self.body = Some(Body {
            bytes: Bytes::from(bytes),
            content_type: Some(HeaderValue::from_static("application/json")),
        });
        Ok(())
    }

    pub(crate) fn query(&mut self, key: &str, value: &str) {
        self.url.query_pairs_mut().append_pair(key, value);
    }
}

/// One call of the API, sent when it is awaited.
///
/// Before it is awaited, options can be added to it, such as an
/// [`Idempotency-Key`](Call::idempotency_key):
///
/// ```no_run
/// # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
/// use sous_client::types::CreateFunctionRequest;
///
/// let function = client
///     .functions()
///     .create(&CreateFunctionRequest::new("hello"))
///     .idempotency_key("create-hello-0001")
///     .await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a call does nothing until it is awaited"]
pub struct Call<T> {
    client: Client,
    request: Result<Request>,
    decode: fn(&'static str, Bytes) -> Result<T>,
    answer: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for Call<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.request {
            Ok(request) => f
                .debug_struct("Call")
                .field("operation", &request.operation)
                .field("method", &request.method)
                .field("url", &request.url.as_str())
                .finish_non_exhaustive(),
            Err(err) => f
                .debug_struct("Call")
                .field("error", err)
                .finish_non_exhaustive(),
        }
    }
}

impl<T> Call<T> {
    fn new(
        client: &Client,
        operation: &'static str,
        method: Method,
        url: Result<Url>,
        decode: fn(&'static str, Bytes) -> Result<T>,
    ) -> Self {
        Call {
            client: client.clone(),
            request: url.map(|url| Request::new(operation, method, url)),
            decode,
            answer: PhantomData,
        }
    }

    /// Sends an `Idempotency-Key`: the same request with the same key takes
    /// effect once, and the server answers a repeat with the stored answer. A
    /// call of any method with a key is repeated by the
    /// [`RetryPolicy`](crate::RetryPolicy). The rotation of a signing key,
    /// whose server does not honour a key, is the exception: it sends none,
    /// and is never repeated.
    ///
    /// The key must match `^[A-Za-z0-9_-]{8,128}$`. One that is empty or only
    /// spaces counts as none, as it does for the server.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        if let Ok(request) = &mut self.request {
            request.idempotency_key = Some(key.into());
        }
        self
    }

    /// Sends `X-Request-Id`, which the server logs the call under and echoes in
    /// its errors. An id that is empty or only white space sends none. One
    /// with a character other than visible ASCII, a space or a tab, which a
    /// header cannot hold, fails the call with [`Error::InvalidArgument`]
    /// before anything is sent.
    pub fn request_id(mut self, id: impl AsRef<str>) -> Self {
        match request_id_header(id.as_ref()) {
            Ok(Some(value)) => {
                if let Ok(request) = &mut self.request {
                    request.headers.insert(X_REQUEST_ID, value);
                }
            }
            Ok(None) => {}
            Err(err) => self.request = Err(err),
        }
        self
    }

    /// Makes the call fail with `err` when it is awaited.
    pub(crate) fn fail(mut self, err: Error) -> Self {
        self.request = Err(err);
        self
    }

    /// Adds a JSON body.
    pub(crate) fn json<B: Serialize + ?Sized>(mut self, body: &B) -> Self {
        if let Ok(request) = &mut self.request {
            if let Err(err) = request.json_body(body) {
                self.request = Err(err);
            }
        }
        self
    }

    /// Adds a body of raw bytes.
    pub(crate) fn body(mut self, bytes: Bytes, content_type: &'static str) -> Self {
        if let Ok(request) = &mut self.request {
            request.body = Some(Body {
                bytes,
                content_type: Some(HeaderValue::from_static(content_type)),
            });
        }
        self
    }

    /// Adds a query parameter.
    pub(crate) fn query(mut self, key: &str, value: impl AsRef<str>) -> Self {
        if let Ok(request) = &mut self.request {
            request.query(key, value.as_ref());
        }
        self
    }

    /// Adds a query parameter when it is set.
    pub(crate) fn query_opt<V: ToString>(self, key: &str, value: Option<V>) -> Self {
        match value {
            Some(value) => self.query(key, value.to_string()),
            None => self,
        }
    }

    /// Adds a header.
    pub(crate) fn header(mut self, name: &'static str, value: &str) -> Self {
        if let Ok(request) = &mut self.request {
            match HeaderValue::from_str(value) {
                Ok(value) => {
                    request.headers.insert(HeaderName::from_static(name), value);
                }
                Err(_) => {
                    self.request = Err(Error::InvalidArgument(format!(
                        "{name} holds characters a header cannot"
                    )));
                }
            }
        }
        self
    }

    /// Sends the call without a token.
    pub(crate) fn anonymous(mut self) -> Self {
        if let Ok(request) = &mut self.request {
            request.authenticated = false;
        }
        self
    }

    /// Marks the call as one whose server does not honour an
    /// `Idempotency-Key`: it sends none, whatever the caller set.
    pub(crate) fn ignores_idempotency_key(mut self) -> Self {
        if let Ok(request) = &mut self.request {
            request.honours_key = false;
        }
        self
    }

    /// Sets the Accept header.
    pub(crate) fn accept(mut self, accept: Option<&'static str>) -> Self {
        if let Ok(request) = &mut self.request {
            request.accept = accept;
        }
        self
    }

    /// Sends the call and returns its answer in 2xx, or the error of any
    /// other: used by the streams of a log, which read the lines of its body.
    pub(crate) async fn response(self) -> Result<Answer> {
        let request = self.request?;
        self.client.send(&request).await
    }
}

impl<T: Send + 'static> IntoFuture for Call<T> {
    type Output = Result<T>;
    type IntoFuture = BoxFuture<'static, Result<T>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let request = self.request?;
            let answer = self.client.send(&request).await?;
            (self.decode)(request.operation, answer.body)
        })
    }
}

fn decode_json<T: DeserializeOwned>(operation: &'static str, body: Bytes) -> Result<T> {
    serde_json::from_slice(&body).map_err(|source| Error::Decode { operation, source })
}

fn decode_nothing(_: &'static str, _: Bytes) -> Result<()> {
    Ok(())
}

fn decode_bytes(_: &'static str, body: Bytes) -> Result<Bytes> {
    Ok(body)
}

/// Builds a [`Client`].
///
/// A base URL is required; everything else has a default:
///
/// | Option | Default |
/// |---|---|
/// | [`base_url`](ClientBuilder::base_url) | none, required |
/// | [`gateway_url`](ClientBuilder::gateway_url) | the base URL |
/// | [`tenant`](ClientBuilder::tenant) | none: empty until [`Client::with_tenant`] |
/// | [`namespace`](ClientBuilder::namespace) | `default` |
/// | [`token_source`](ClientBuilder::token_source) | none: calls go without a token |
/// | [`http_client`](ClientBuilder::http_client) | a client of the crate's own |
/// | [`retry`](ClientBuilder::retry) | [`RetryPolicy::default`], 3 attempts |
/// | [`user_agent`](ClientBuilder::user_agent) | `sous-rust/<version>` alone |
#[derive(Default)]
#[must_use]
pub struct ClientBuilder {
    base_url: Option<String>,
    gateway_url: Option<String>,
    tenant: Option<String>,
    namespace: Option<String>,
    tokens: Option<Arc<dyn TokenSource>>,
    api_key: Option<String>,
    http: Option<reqwest::Client>,
    retry: Option<RetryPolicy>,
    user_agent: Option<String>,
}

impl fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("base_url", &self.base_url)
            .field("gateway_url", &self.gateway_url)
            .field("tenant", &self.tenant)
            .field("namespace", &self.namespace)
            .field(
                "token_source",
                &(self.tokens.is_some() || self.api_key.is_some()),
            )
            .field("retry", &self.retry)
            .field("user_agent", &self.user_agent)
            .finish_non_exhaustive()
    }
}

impl ClientBuilder {
    /// The control plane, `cs_control.http.addr`, such as
    /// `http://localhost:8080`. Required.
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    /// The HTTP gateway, for [`Invocations::http`](crate::services::Invocations::http),
    /// such as `http://localhost:8081`. The base URL by default.
    pub fn gateway_url(mut self, url: impl Into<String>) -> Self {
        self.gateway_url = Some(url.into());
        self
    }

    /// The tenant of every call that names one. A client may start without
    /// one, to learn it from [`Auth::whoami`](crate::services::Auth::whoami)
    /// and take it with [`Client::with_tenant`]; until then the calls that
    /// name the tenant fail with [`Error::NoTenant`] before they are sent.
    /// The health checks, [`info`](Client::info) and [`auth`](Client::auth)
    /// need none.
    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    /// The namespace of namespaced calls; `default` by default.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    /// Where the bearer token of each call comes from. The client asks it
    /// before each attempt of a call.
    pub fn token_source(mut self, source: impl TokenSource + 'static) -> Self {
        self.tokens = Some(Arc::new(source));
        self.api_key = None;
        self
    }

    /// A fixed bearer token: [`StaticToken`].
    pub fn token(self, token: impl Into<String>) -> Self {
        self.token_source(StaticToken::new(token))
    }

    /// A Tikti API key of the tenant, exchanged where the control plane's
    /// `GET /v1/auth/provider` says: [`ApiKey::from_provider`] with the base
    /// URL of this builder. Build an [`ApiKey`] and pass it to
    /// [`token_source`](ClientBuilder::token_source) to name the token URL
    /// yourself, or to give the exchange an HTTP client of your making.
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self.tokens = None;
        self
    }

    /// The HTTP client to send the calls with, instead of one of the crate's
    /// own. Its own timeouts, proxies and TLS settings apply. The crate's own
    /// client does not follow redirects, since calls carry a bearer token.
    ///
    /// The source of [`api_key`](ClientBuilder::api_key) does not use this
    /// client: it exchanges the key with a client it holds to no redirects,
    /// so the proxies, the certificates and the timeouts given here do not
    /// apply to the exchange. [`ApiKey::with_http_client_builder`] gives
    /// them to it.
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }

    /// The retry policy; [`RetryPolicy::default`] by default.
    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = Some(policy);
        self
    }

    /// A user agent put before the crate's own `sous-rust/<version>`, in the
    /// calls of the client and in the requests of the source of
    /// [`api_key`](ClientBuilder::api_key).
    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = Some(user_agent.into());
        self
    }

    /// The client.
    ///
    /// It fails with [`Error::InvalidArgument`] without a base URL, or with a
    /// URL that is not http or https or that has a query or a fragment.
    pub fn build(self) -> Result<Client> {
        let base = self.base_url.ok_or_else(|| {
            Error::InvalidArgument("the base URL of the control plane is required".into())
        })?;
        let base_url = http_url("base_url", &base)?;
        let gateway_url = match &self.gateway_url {
            Some(url) => http_url("gateway_url", url)?,
            None => base_url.clone(),
        };
        let tenant = self.tenant.unwrap_or_default();
        let namespace = self
            .namespace
            .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());
        // The source of an API key shares the client of the crate's own,
        // which follows no redirects. It makes one of its own instead of
        // using a client the caller gave, which may follow them with the key.
        let (http, own) = match self.http {
            Some(http) => (http, false),
            None => (default_http_client()?, true),
        };
        let user_agent = user_agent(self.user_agent.as_deref())?;
        // The source of an API key names the client as its calls do.
        let tokens = match (self.tokens, self.api_key) {
            (Some(tokens), _) => Some(tokens),
            (None, Some(key)) => {
                let mut source = ApiKey::from_provider(base_url.as_str(), key)?
                    .naming_the_client(user_agent.clone());
                if own {
                    source = source.sharing_own_client(&http);
                }
                Some(Arc::new(source) as Arc<dyn TokenSource>)
            }
            (None, None) => None,
        };
        Ok(Client {
            shared: Arc::new(Shared {
                base_url,
                gateway_url,
                http,
                tokens,
                retry: self.retry.unwrap_or_default(),
                user_agent,
            }),
            tenant: Arc::from(tenant),
            namespace: Arc::from(namespace),
        })
    }
}

/// Sleeps for `duration`, ending early when it is zero.
pub(crate) async fn sleep(duration: Duration) {
    if !duration.is_zero() {
        tokio::time::sleep(duration).await;
    }
}

/// The boxed future of a call, for those that name it.
pub type CallFuture<T> = BoxFuture<'static, Result<T>>;
