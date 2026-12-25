//! Where the bearer token of a call comes from.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use futures::future::BoxFuture;
use futures::lock::Mutex;
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderValue, USER_AGENT};
use serde::Deserialize;
use url::Url;

use crate::client::SDK_USER_AGENT;
use crate::error::{Error, Result};
use crate::path::PathBuilder;
use crate::types::LoginInfo;

/// Gives the bearer token of each attempt of a call.
///
/// The crate ships two: [`StaticToken`], a fixed token, and [`ApiKey`], which
/// exchanges a Tikti API key for tokens and renews them. The client asks
/// [`token`](TokenSource::token) before each attempt of a call, so that an
/// attempt made after a long wait does not carry a token that expired
/// meanwhile, and from many tasks at once: a source should answer at once
/// while it has a token. A call answered 401 asks
/// [`renew`](TokenSource::renew) for a new token once, and repeats the call
/// once with it.
///
/// A source of one's own implements the trait with boxed futures, since the
/// client holds it as `Arc<dyn TokenSource>`:
///
/// ```
/// use futures::future::BoxFuture;
/// use sous_client::{Result, TokenSource};
///
/// struct FromEnv;
///
/// impl TokenSource for FromEnv {
///     fn token(&self) -> BoxFuture<'_, Result<String>> {
///         Box::pin(async {
///             std::env::var("SOUS_TOKEN").map_err(sous_client::Error::token)
///         })
///     }
/// }
/// ```
pub trait TokenSource: Send + Sync {
    /// The token for an attempt of a call, or an empty one to send none: the
    /// attempt then carries no `Authorization` header.
    fn token(&self) -> BoxFuture<'_, Result<String>>;

    /// A new token, after a call made with `rejected` was answered 401; `None`
    /// when the source has no other token to give, and the 401 stands.
    ///
    /// The default has none.
    fn renew<'a>(&'a self, rejected: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        let _ = rejected;
        Box::pin(async { Ok(None) })
    }
}

impl<T: TokenSource + ?Sized> TokenSource for Arc<T> {
    fn token(&self) -> BoxFuture<'_, Result<String>> {
        (**self).token()
    }

    fn renew<'a>(&'a self, rejected: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        (**self).renew(rejected)
    }
}

/// A fixed token.
///
/// It cannot be renewed: a call answered 401 returns the error.
#[derive(Clone)]
pub struct StaticToken {
    token: String,
}

impl StaticToken {
    /// The source of `token`.
    pub fn new(token: impl Into<String>) -> Self {
        StaticToken {
            token: token.into(),
        }
    }
}

impl fmt::Debug for StaticToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StaticToken(<redacted>)")
    }
}

impl TokenSource for StaticToken {
    fn token(&self) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move { Ok(self.token.clone()) })
    }
}

/// Why an [`ApiKey`] gave no token. It reaches the caller inside
/// [`Error::Token`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ApiKeyError {
    /// Tikti does not accept the key: it may be mistyped, expired or revoked,
    /// or belong to another Tikti.
    #[error("Tikti refused the API key (HTTP {status}): {reason}")]
    Refused {
        /// The status of Tikti's answer, 400 or 401.
        status: u16,
        /// The `error` of the answer.
        reason: String,
    },
    /// Tikti answered with another status.
    #[error("Tikti answered {status} to a token request")]
    Unavailable {
        /// The status of the answer.
        status: u16,
    },
    /// Tikti answered without a token or its lifetime.
    #[error("Tikti answered a token request without a token")]
    NoToken,
    /// Tikti answered with more than the source reads of such an answer.
    #[error("Tikti answered a token request with more than {limit} bytes")]
    TooLarge {
        /// The most bytes the source reads.
        limit: usize,
    },
    /// Tikti could not be reached.
    #[error("could not reach Tikti: {0}")]
    Http(#[source] reqwest::Error),
    /// The control plane did not say where to exchange the key.
    #[error("could not learn where to exchange the API key: {0}")]
    Provider(#[source] Box<Error>),
}

fn token_error(err: ApiKeyError) -> Error {
    Error::Token(Box::new(err))
}

/// Where an [`ApiKey`] exchanges its key.
#[derive(Clone, Debug)]
enum Endpoint {
    /// This token URL.
    TokenUrl(Url),
    /// The `token_url` that `GET /v1/auth/provider` of this control plane
    /// names.
    Provider(Url),
}

#[derive(Default)]
struct State {
    token_url: Option<Url>,
    token: Option<Cached>,
}

struct Cached {
    value: String,
    /// When the token is renewed, and when it expires, by [`Clock::now`].
    refresh_at: SystemTime,
    expires_at: SystemTime,
    /// When it expires as an [`AccessToken`] gives it: on the clock given,
    /// or else on the wall clock of the system.
    reported_expires_at: SystemTime,
}

impl Cached {
    fn access_token(&self) -> AccessToken {
        AccessToken {
            token: self.value.clone(),
            expires_at: self.reported_expires_at,
        }
    }
}

/// The clock of an [`ApiKey`].
struct Clock {
    /// The clock of the caller's, when it gave one.
    given: Option<Box<dyn Fn() -> SystemTime + Send + Sync>>,
    /// When the source was made, on the monotonic clock of the system and on
    /// its wall clock: without a clock given, the source reads the monotonic
    /// clock as a time from there, which no change of the wall clock moves.
    origin: (Instant, SystemTime),
}

impl Clock {
    fn system() -> Clock {
        Clock {
            given: None,
            origin: (Instant::now(), SystemTime::now()),
        }
    }

    /// The time the source decides by when a token is renewed and whether
    /// one it keeps is still valid.
    fn now(&self) -> SystemTime {
        match &self.given {
            Some(now) => now(),
            None => self.origin.1 + self.origin.0.elapsed(),
        }
    }

    /// The start of an exchange, which the lifetime of its token counts
    /// from: by [`now`](Clock::now), and on the clock its expiry is reported
    /// on, the wall clock of the system when none was given.
    fn start(&self) -> (SystemTime, SystemTime) {
        match &self.given {
            Some(now) => {
                let at = now();
                (at, at)
            }
            None => (self.now(), SystemTime::now()),
        }
    }
}

/// `at` and `then` after it. A clock of the caller's may read a time that a
/// lifetime later cannot be held: that time is then `at` itself.
fn later(at: SystemTime, then: Duration) -> SystemTime {
    at.checked_add(then).unwrap_or(at)
}

/// The longest lifetime of a token, as in the Go SDK. With it, the times a
/// token is renewed and expires at are times a clock can hold, whatever its
/// `expires_in` says.
const MAX_LIFETIME: Duration = Duration::from_secs(366 * 86_400);

/// The longest time before its expiry that a token is renewed when the caller
/// did not say, as in the Go SDK: a fifth of its lifetime, and a minute at
/// most.
const MAX_RENEW_BEFORE: Duration = Duration::from_secs(60);

/// Spaces the attempts to renew a token that is still valid, as the Go and
/// TypeScript SDKs do.
const RENEWAL_PAUSE: Duration = Duration::from_secs(10);

/// Bounds each request of an exchange, which every call that waits for a
/// token shares, as the TypeScript SDK does.
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(15);

/// The most bytes the source reads of an answer of the token URL or of
/// `GET /v1/auth/provider`, as in the Go SDK: such an answer is small.
const MAX_ANSWER_BYTES: usize = 64 << 10;

/// The body of an answer, or `None` when it holds more than
/// [`MAX_ANSWER_BYTES`].
async fn read_bounded(mut answer: reqwest::Response) -> reqwest::Result<Option<Vec<u8>>> {
    let mut body = Vec::new();
    while let Some(chunk) = answer.chunk().await? {
        if body.len() + chunk.len() > MAX_ANSWER_BYTES {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(body))
}

/// An access token, and when it expires: what [`ApiKey::access_token`] gives.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AccessToken {
    /// The bearer token.
    pub token: String,
    /// When the token expires: the `expires_in` of its exchange, counted from
    /// the start of the exchange on the clock of the system, or on the one
    /// [`ApiKey::with_clock`] gave.
    pub expires_at: SystemTime,
}

impl fmt::Debug for AccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccessToken")
            .field("token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// A Tikti API key of the tenant, exchanged for access tokens through
/// OAuth 2.0 `client_credentials`.
///
/// The token is cached and renewed shortly before it expires: a fifth of its
/// lifetime before, a minute at most, as in the Go SDK, the lifetime counted
/// from the start of the exchange that gave it. Calls that ask at the same
/// time share one exchange. A token refused with 401 is replaced at once. A
/// renewal that fails leaves the token in use until it expires, and is tried
/// again after ten seconds, or half of what the token has left. Each request
/// of an exchange may take 15 seconds, and 64 KiB of its answer are read at
/// most.
/// [`access_token`](ApiKey::access_token) gives the token with when it
/// expires.
///
/// The token URL is given, or read from `GET /v1/auth/provider` of the control
/// plane on first use. The source makes its requests with an HTTP client it
/// holds to no redirects, since they carry the key: one of the crate's own, or
/// the one of [`with_http_client_builder`](ApiKey::with_http_client_builder).
/// It never uses a client that the caller built, which it cannot hold to
/// that. Its requests name the crate in their `User-Agent`,
/// `sous-rust/<version>`, after the agent of
/// [`with_user_agent`](ApiKey::with_user_agent) when it has one.
pub struct ApiKey {
    key: String,
    endpoint: Endpoint,
    /// The client of the requests, which follows no redirects: none until the
    /// source is given one or makes one of the crate's own.
    http: Option<reqwest::Client>,
    /// The `User-Agent` of the requests.
    user_agent: HeaderValue,
    /// How long before its expiry a token is renewed, when the caller said;
    /// a fifth of its lifetime, a minute at most, when `None`.
    renew_before: Option<Duration>,
    clock: Clock,
    /// [`EXCHANGE_TIMEOUT`], which tests shorten.
    exchange_timeout: Duration,
    state: Mutex<State>,
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiKey")
            .field("key", &"<redacted>")
            .field("endpoint", &self.endpoint)
            .field("renew_before", &self.renew_before)
            .finish_non_exhaustive()
    }
}

impl ApiKey {
    /// The key `api_key`, exchanged at `token_url`, such as
    /// `https://tikti.example.com/v1/oauth2/token`. A key that is empty, or
    /// only white space, is refused with [`Error::InvalidArgument`].
    pub fn new(token_url: &str, api_key: impl Into<String>) -> Result<Self> {
        ApiKey::with_endpoint(
            Endpoint::TokenUrl(http_url("token_url", token_url)?),
            api_key,
        )
    }

    /// The key `api_key`, exchanged where the control plane at
    /// `control_plane_url` says (`token_url` of `GET /v1/auth/provider`). A
    /// key that is empty, or only white space, is refused with
    /// [`Error::InvalidArgument`].
    pub fn from_provider(control_plane_url: &str, api_key: impl Into<String>) -> Result<Self> {
        ApiKey::with_endpoint(
            Endpoint::Provider(http_url("control_plane_url", control_plane_url)?),
            api_key,
        )
    }

    fn with_endpoint(endpoint: Endpoint, api_key: impl Into<String>) -> Result<Self> {
        let key = api_key.into().trim().to_owned();
        if key.is_empty() {
            return Err(Error::InvalidArgument("the API key is empty".into()));
        }
        Ok(ApiKey {
            key,
            endpoint,
            http: None,
            user_agent: HeaderValue::from_static(SDK_USER_AGENT),
            renew_before: None,
            clock: Clock::system(),
            exchange_timeout: EXCHANGE_TIMEOUT,
            state: Mutex::new(State::default()),
        })
    }

    /// Makes the requests of the source with the client of `builder` instead
    /// of one of the crate's own, so that its proxies, its certificates and
    /// its timeouts apply to them. The source turns redirects off in it,
    /// whatever the builder says: a request that carries the key follows
    /// none. It also sets the `User-Agent` of its requests itself, over the
    /// one of the builder: give yours with
    /// [`with_user_agent`](ApiKey::with_user_agent).
    ///
    /// It takes a builder and not a client, since a client that is built
    /// cannot be held to that.
    ///
    /// ```no_run
    /// # fn run(ca: sous_client::reqwest::Certificate) -> sous_client::Result<()> {
    /// use sous_client::ApiKey;
    /// use sous_client::reqwest::Client;
    ///
    /// let key = ApiKey::new("https://tikti.internal/v1/oauth2/token", "sk_live")?
    ///     .with_http_client_builder(Client::builder().add_root_certificate(ca))?;
    /// # let _ = key;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_http_client_builder(mut self, builder: reqwest::ClientBuilder) -> Result<Self> {
        let http = builder
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(Error::Http)?;
        self.http = Some(http);
        Ok(self)
    }

    /// Puts `user_agent` before `sous-rust/<version>` in the `User-Agent` of
    /// the requests of the source, as [`ClientBuilder::user_agent`] does in
    /// the calls of a client; the source that
    /// [`ClientBuilder::api_key`] makes takes the one of its builder. It fails
    /// with [`Error::InvalidArgument`] for an agent that a header cannot hold.
    ///
    /// [`ClientBuilder::user_agent`]: crate::ClientBuilder::user_agent
    /// [`ClientBuilder::api_key`]: crate::ClientBuilder::api_key
    pub fn with_user_agent(mut self, user_agent: impl Into<String>) -> Result<Self> {
        self.user_agent = crate::client::user_agent(Some(&user_agent.into()))?;
        Ok(self)
    }

    /// Names the client in the requests of the source with `user_agent`, the
    /// one of the calls of the [`Client`](crate::Client) that made it.
    pub(crate) fn naming_the_client(mut self, user_agent: HeaderValue) -> Self {
        self.user_agent = user_agent;
        self
    }

    /// How long before its expiry a token is renewed, instead of a fifth of
    /// its lifetime, a minute at most. It is never more than half the token's
    /// lifetime, so that a token serves half of it at least. A time of 0 is
    /// the default, as in the Go and TypeScript sources.
    pub fn with_renew_before(mut self, renew_before: Duration) -> Self {
        self.renew_before = (!renew_before.is_zero()).then_some(renew_before);
        self
    }

    /// Puts the source on the clock `now` instead of the system's, as the Go
    /// and TypeScript sources take one. The source decides by it when a
    /// token is renewed and whether a token it keeps is still valid, and the
    /// expiry that [`access_token`](ApiKey::access_token) gives is the time
    /// `now` reads at the start of an exchange, plus the lifetime of its
    /// token. A caller that compares the expiry with a clock of its own, or a
    /// test, gives that clock here.
    ///
    /// Without a clock given, the source decides on the monotonic clock of
    /// the system, which no change of the wall clock moves, and reports the
    /// expiry on the wall clock.
    ///
    /// ```
    /// use std::time::{Duration, SystemTime};
    /// use sous_client::ApiKey;
    ///
    /// // The clock of a program that keeps its time an hour ahead of the system's.
    /// let key = ApiKey::new("https://tikti.example.com/v1/oauth2/token", "sk_live")?
    ///     .with_clock(|| SystemTime::now() + Duration::from_secs(3600));
    /// # let _ = key;
    /// # Ok::<(), sous_client::Error>(())
    /// ```
    pub fn with_clock(mut self, now: impl Fn() -> SystemTime + Send + Sync + 'static) -> Self {
        self.clock.given = Some(Box::new(now));
        self
    }

    /// Makes the requests of the source with `http`, the client of the
    /// crate's own that a [`Client`](crate::Client) sends its calls with,
    /// unless the source has one already.
    pub(crate) fn sharing_own_client(mut self, http: &reqwest::Client) -> Self {
        if self.http.is_none() {
            self.http = Some(http.clone());
        }
        self
    }

    /// The token that [`token`](TokenSource::token) gives, with when it
    /// expires, for a caller that stores the token or shows how long it
    /// lasts.
    ///
    /// ```no_run
    /// # async fn run() -> sous_client::Result<()> {
    /// use sous_client::ApiKey;
    ///
    /// let key = ApiKey::new("https://tikti.example.com/v1/oauth2/token", "sk_live")?;
    /// let token = key.access_token().await?;
    /// println!("a token until {:?}", token.expires_at);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn access_token(&self) -> Result<AccessToken> {
        let mut state = self.state.lock().await;
        let now = self.clock.now();
        if let Some(cached) = &state.token {
            if now < cached.refresh_at {
                return Ok(cached.access_token());
            }
        }
        match self.exchange(&mut state).await {
            Ok(token) => Ok(token),
            // A token that has not expired keeps serving while Tikti is
            // out of reach, and the next exchange waits a while instead of
            // following each call.
            Err(err) => match &mut state.token {
                Some(cached) if now < cached.expires_at => {
                    let left = cached.expires_at.duration_since(now).unwrap_or_default();
                    cached.refresh_at = later(now, RENEWAL_PAUSE.min(left / 2));
                    Ok(cached.access_token())
                }
                _ => Err(err),
            },
        }
    }

    fn http(&self) -> Result<reqwest::Client> {
        match &self.http {
            Some(http) => Ok(http.clone()),
            None => crate::client::default_http_client(),
        }
    }

    /// The token URL, read from the control plane the first time.
    async fn token_url(&self, state: &mut State, http: &reqwest::Client) -> Result<Url> {
        if let Some(url) = &state.token_url {
            return Ok(url.clone());
        }
        let url = match &self.endpoint {
            Endpoint::TokenUrl(url) => url.clone(),
            Endpoint::Provider(base) => {
                let provider = PathBuilder::new().lit("v1/auth/provider").build(base)?;
                let answer = http
                    .get(provider)
                    .header(ACCEPT, "application/json")
                    .header(USER_AGENT, self.user_agent.clone())
                    .timeout(self.exchange_timeout)
                    .send()
                    .await
                    .map_err(|e| token_error(ApiKeyError::Provider(Box::new(Error::Http(e)))))?;
                let status = answer.status();
                let headers = answer.headers().clone();
                let raw = read_bounded(answer)
                    .await
                    .map_err(|e| token_error(ApiKeyError::Provider(Box::new(Error::Http(e)))))?
                    .ok_or_else(|| {
                        token_error(ApiKeyError::Provider(Box::new(Error::Protocol {
                            operation: "getLoginInfo",
                            reason: format!("the answer holds more than {MAX_ANSWER_BYTES} bytes"),
                        })))
                    })?;
                if !status.is_success() {
                    let err = Error::from_answer(status.as_u16(), &headers, &raw);
                    return Err(token_error(ApiKeyError::Provider(Box::new(err))));
                }
                let info: LoginInfo = serde_json::from_slice(&raw).map_err(|source| {
                    token_error(ApiKeyError::Provider(Box::new(Error::Decode {
                        operation: "getLoginInfo",
                        source,
                    })))
                })?;
                http_url("token_url", &info.token_url)
                    .map_err(|e| token_error(ApiKeyError::Provider(Box::new(e))))?
            }
        };
        state.token_url = Some(url.clone());
        Ok(url)
    }

    /// Exchanges the key for a new token and caches it.
    async fn exchange(&self, state: &mut State) -> Result<AccessToken> {
        // The lifetime of the token counts from here, as in the TypeScript
        // SDK: slow answers, of the token URL or of the control plane that
        // names it, must not stretch the token past the time Tikti gave it.
        let (started, started_as_reported) = self.clock.start();
        let http = self.http()?;
        let token_url = self.token_url(state, &http).await?;
        let form = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "client_credentials")
            .append_pair("client_secret", &self.key)
            .finish();
        let answer = http
            .post(token_url)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(ACCEPT, "application/json")
            .header(USER_AGENT, self.user_agent.clone())
            .body(form)
            .timeout(self.exchange_timeout)
            .send()
            .await
            .map_err(|e| token_error(ApiKeyError::Http(e)))?;
        let status = answer.status().as_u16();
        let raw = read_bounded(answer)
            .await
            .map_err(|e| token_error(ApiKeyError::Http(e)))?
            .ok_or_else(|| {
                token_error(ApiKeyError::TooLarge {
                    limit: MAX_ANSWER_BYTES,
                })
            })?;

        #[derive(Default, Deserialize)]
        struct Answer {
            #[serde(default)]
            access_token: String,
            #[serde(default)]
            expires_in: i64,
            #[serde(default)]
            error: String,
        }
        let body: Answer = serde_json::from_slice(&raw).unwrap_or_default();
        match status {
            400 | 401 => {
                return Err(token_error(ApiKeyError::Refused {
                    status,
                    reason: body.error,
                }));
            }
            200 => {}
            _ => return Err(token_error(ApiKeyError::Unavailable { status })),
        }
        let lifetime = u64::try_from(body.expires_in).unwrap_or(0);
        if body.access_token.is_empty() || lifetime == 0 {
            return Err(token_error(ApiKeyError::NoToken));
        }
        let lifetime = Duration::from_secs(lifetime).min(MAX_LIFETIME);
        let margin = match self.renew_before {
            Some(renew_before) => renew_before.min(lifetime / 2),
            None => (lifetime / 5).min(MAX_RENEW_BEFORE),
        };
        let cached = Cached {
            value: body.access_token,
            refresh_at: later(started, lifetime - margin),
            expires_at: later(started, lifetime),
            reported_expires_at: later(started_as_reported, lifetime),
        };
        let token = cached.access_token();
        state.token = Some(cached);
        Ok(token)
    }
}

impl TokenSource for ApiKey {
    fn token(&self) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move { Ok(self.access_token().await?.token) })
    }

    fn renew<'a>(&'a self, rejected: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            let mut state = self.state.lock().await;
            if let Some(cached) = &state.token {
                // Another call renewed it already.
                if cached.value != rejected && self.clock.now() < cached.expires_at {
                    return Ok(Some(cached.value.clone()));
                }
            }
            state.token = None;
            let renewed = self.exchange(&mut state).await?;
            Ok(Some(renewed.token))
        })
    }
}

/// Parses an http or https URL.
pub(crate) fn http_url(name: &str, raw: &str) -> Result<Url> {
    let url = Url::parse(raw.trim())
        .map_err(|e| Error::InvalidArgument(format!("{name} {raw:?}: {e}")))?;
    if (url.scheme() != "http" && url.scheme() != "https") || !url.has_host() {
        return Err(Error::InvalidArgument(format!(
            "{name} must be an http or https URL, not {raw:?}"
        )));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(Error::InvalidArgument(format!(
            "{name} {raw:?} has a query or a fragment, which no call would keep"
        )));
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    /// A token URL that gives `tok-1` for an hour, once, and then answers
    /// every exchange with `then`.
    async fn one_token_then(then: ResponseTemplate) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "tok-1", "token_type": "Bearer", "expires_in": 3600
            })))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(then)
            .with_priority(2)
            .mount(&server)
            .await;
        server
    }

    /// Makes the token of `source` due for renewal, with `left` of its
    /// lifetime to go.
    async fn due_for_renewal(source: &ApiKey, left: Duration) {
        let mut state = source.state.lock().await;
        let cached = state.token.as_mut().expect("a token");
        let now = source.clock.now();
        cached.refresh_at = now;
        cached.expires_at = now + left;
    }

    async fn exchanges(server: &MockServer) -> usize {
        server.received_requests().await.unwrap_or_default().len()
    }

    /// The error of a token source that an [`ApiKey`] gave.
    fn api_key_error(err: &Error) -> &ApiKeyError {
        match err {
            Error::Token(inner) => inner.downcast_ref().expect("an ApiKeyError"),
            other => panic!("not a token error: {other:?}"),
        }
    }

    /// A token URL, or a control plane, that does not answer must not hold
    /// every call that waits for a token: each request of an exchange has a
    /// bound of its own.
    #[tokio::test]
    async fn a_request_of_an_exchange_ends_at_its_bound() {
        let slow = ResponseTemplate::new(200)
            .set_delay(Duration::from_secs(30))
            .set_body_json(json!({"access_token": "tok", "expires_in": 60}));
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(slow)
            .mount(&server)
            .await;
        let bound = Duration::from_millis(200);

        let mut source = ApiKey::new(&format!("{}/token", server.uri()), "sk").expect("source");
        assert_eq!(source.exchange_timeout, Duration::from_secs(15));
        source.exchange_timeout = bound;
        let started = Instant::now();
        let err = source.access_token().await.expect_err("no answer");
        assert!(started.elapsed() < Duration::from_secs(10), "{err}");
        match api_key_error(&err) {
            ApiKeyError::Http(cause) => assert!(cause.is_timeout(), "{cause}"),
            other => panic!("not a timeout: {other:?}"),
        }

        let mut source = ApiKey::from_provider(&server.uri(), "sk").expect("source");
        source.exchange_timeout = bound;
        let started = Instant::now();
        let err = source.access_token().await.expect_err("no answer");
        assert!(started.elapsed() < Duration::from_secs(10), "{err}");
        match api_key_error(&err) {
            ApiKeyError::Provider(cause) => {
                assert!(
                    matches!(&**cause, Error::Http(cause) if cause.is_timeout()),
                    "{cause}"
                );
            }
            other => panic!("not a timeout: {other:?}"),
        }
    }

    /// A token URL that gives `tok` for `lifetime` seconds, after `delay`.
    async fn token_url(lifetime: u64, delay: Duration) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(delay)
                    .set_body_json(json!({
                        "access_token": "tok", "token_type": "Bearer", "expires_in": lifetime
                    })),
            )
            .mount(&server)
            .await;
        server
    }

    /// A token is renewed a fifth of its lifetime before it expires, a
    /// minute at most, as in the Go SDK. A time given with
    /// `with_renew_before` is held to half the lifetime, and a time of 0 is
    /// the default, as in Go and TypeScript.
    #[tokio::test]
    async fn a_token_is_renewed_a_fifth_of_its_lifetime_before_it_expires_a_minute_at_most() {
        // The lifetime, the time given, and how long before its expiry the
        // token is renewed, in seconds.
        let want: [(u64, Option<u64>, u64); 7] = [
            (100, None, 20),
            (300, None, 60),
            (3600, None, 60),
            (5, None, 1),
            (100, Some(10), 10),
            (100, Some(90), 50),
            (100, Some(0), 20),
        ];
        let mut got = Vec::new();
        for (lifetime, renew_before, _) in want {
            let server = token_url(lifetime, Duration::ZERO).await;
            let mut source = ApiKey::new(&format!("{}/token", server.uri()), "sk").expect("source");
            if let Some(before) = renew_before {
                source = source.with_renew_before(Duration::from_secs(before));
            }
            source.access_token().await.expect("a token");
            let state = source.state.try_lock().expect("no call under way");
            let cached = state.token.as_ref().expect("a token");
            let ahead = cached
                .expires_at
                .duration_since(cached.refresh_at)
                .expect("a renewal before the expiry");
            got.push((lifetime, renew_before, ahead.as_secs()));
        }
        assert_eq!(got, want);
    }

    /// The lifetime of a token counts from the start of its exchange, as in
    /// the TypeScript SDK, for its renewal and for the expiry it reports: a
    /// slow answer does not stretch the token past the time Tikti gave it.
    #[tokio::test]
    async fn the_lifetime_of_a_token_counts_from_the_start_of_its_exchange() {
        let delay = Duration::from_millis(500);
        let lifetime = Duration::from_secs(100);
        let server = token_url(lifetime.as_secs(), delay).await;
        let source = ApiKey::new(&format!("{}/token", server.uri()), "sk").expect("source");
        let (before, before_on_the_clock) = (source.clock.now(), SystemTime::now());
        let token = source.access_token().await.expect("a token");

        let state = source.state.try_lock().expect("no call under way");
        let cached = state.token.as_ref().expect("a token");
        // How long after the call began each time is, past where it would be
        // if the exchange took no time. The answer came `delay` after it.
        let after_the_start = |at: SystemTime| at.duration_since(before).expect("after the start");
        let late = [
            after_the_start(cached.expires_at).saturating_sub(lifetime),
            after_the_start(cached.refresh_at).saturating_sub(lifetime - lifetime / 5),
            token
                .expires_at
                .duration_since(before_on_the_clock)
                .expect("an expiry after the call")
                .saturating_sub(lifetime),
        ];
        assert!(
            late.iter().all(|late| *late < delay),
            "the expiry, the renewal and the expiry reported are {late:?} late"
        );
    }

    /// Calls go on with the token they have, and the next exchange waits a
    /// while instead of following each of them.
    #[tokio::test]
    async fn a_renewal_that_failed_is_not_tried_again_at_once() {
        let server = one_token_then(ResponseTemplate::new(503)).await;
        let source = ApiKey::new(&format!("{}/token", server.uri()), "sk").expect("source");
        let first = source.access_token().await.expect("first");
        due_for_renewal(&source, Duration::from_secs(60)).await;

        assert_eq!(source.access_token().await.expect("kept"), first);
        assert_eq!(exchanges(&server).await, 2, "the renewal was tried");
        for _ in 0..3 {
            assert_eq!(source.access_token().await.expect("kept again"), first);
        }
        assert_eq!(exchanges(&server).await, 2, "and not again at once");

        // The pause is ten seconds, or half of what the token has left.
        let pause = |source: &ApiKey| {
            let state = source.state.try_lock().expect("no call under way");
            let cached = state.token.as_ref().expect("a token");
            let now = source.clock.now();
            cached.refresh_at.duration_since(now).unwrap_or_default()
        };
        let long = pause(&source);
        assert!(
            long > Duration::from_secs(9) && long <= RENEWAL_PAUSE,
            "{long:?}"
        );
        due_for_renewal(&source, Duration::from_secs(4)).await;
        assert_eq!(source.access_token().await.expect("kept"), first);
        let short = pause(&source);
        assert!(
            short > Duration::from_secs(1) && short <= Duration::from_secs(2),
            "{short:?}"
        );
    }
}
