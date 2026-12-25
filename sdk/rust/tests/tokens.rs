//! An API key is exchanged for tokens through client_credentials, cached, and
//! renewed before it expires and after a 401.

mod common;

use std::error::Error as _;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use common::*;
use serde_json::json;
use sous_client::{ApiKey, ApiKeyError, Client, Error, TokenSource};
use wiremock::matchers::{body_string_contains, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn provider(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/v1/auth/provider"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "provider": "tikti",
            "issuer": server.uri(),
            "token_url": format!("{}/v1/oauth2/token", server.uri()),
            "audience": "sous"
        })))
        .expect(1)
        .mount(server)
        .await;
}

fn token(value: &str, expires_in: u64) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "access_token": value, "token_type": "Bearer", "expires_in": expires_in
    }))
}

fn whoami() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_json(json!({"sub": "u1", "tenant": "acme", "roles": null, "expires_at": 9}))
}

#[tokio::test]
async fn the_key_is_exchanged_where_the_control_plane_says_and_the_token_is_cached() {
    let server = MockServer::start().await;
    provider(&server).await;
    Mock::given(method("POST"))
        .and(path("/v1/oauth2/token"))
        .and(header("content-type", "application/x-www-form-urlencoded"))
        .and(body_string_contains("grant_type=client_credentials"))
        .and(body_string_contains("client_secret=sk_live%2Fkey"))
        .respond_with(token("tok-1", 3600))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/whoami"))
        .and(header("authorization", "Bearer tok-1"))
        .respond_with(whoami())
        .expect(2)
        .mount(&server)
        .await;

    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .api_key(" sk_live/key\n")
        .build()
        .expect("client");
    let me = client.auth().whoami().await.expect("whoami");
    assert!(me.roles.is_empty());
    client
        .auth()
        .whoami()
        .await
        .expect("whoami with the cached token");
}

/// The paths of the requests the server received, each with its
/// `User-Agent`.
async fn agents(server: &MockServer) -> Vec<(String, Option<String>)> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| {
            let agent = r.headers.get("user-agent").and_then(|v| v.to_str().ok());
            (r.url.path().to_owned(), agent.map(str::to_owned))
        })
        .collect()
}

/// The requests of the source name the SDK in their `User-Agent`, after the
/// one the builder of the client was given, as the calls of the client do and
/// as the Go SDK does.
#[tokio::test]
async fn the_requests_of_the_source_name_the_sdk_after_the_agent_of_the_builder() {
    let server = MockServer::start().await;
    provider(&server).await;
    Mock::given(method("POST"))
        .and(path("/v1/oauth2/token"))
        .respond_with(token("tok-1", 3600))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/whoami"))
        .respond_with(whoami())
        .mount(&server)
        .await;
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .api_key("sk")
        .user_agent("deployer/2.0")
        .build()
        .expect("client");
    client.auth().whoami().await.expect("whoami");
    let agent = Some(format!(
        "deployer/2.0 sous-rust/{}",
        env!("CARGO_PKG_VERSION")
    ));
    assert_eq!(
        agents(&server).await,
        [
            ("/v1/auth/provider".to_owned(), agent.clone()),
            ("/v1/oauth2/token".to_owned(), agent.clone()),
            ("/v1/auth/whoami".to_owned(), agent),
        ]
    );
}

/// A source made on its own names the SDK alone, also when the builder of
/// its HTTP client names another agent.
#[tokio::test]
async fn a_source_of_its_own_names_the_sdk() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(token("tok-1", 3600))
        .mount(&server)
        .await;
    let token_url = format!("{}/token", server.uri());
    let source = ApiKey::new(&token_url, "sk").expect("source");
    source.token().await.expect("a token");
    let source = ApiKey::new(&token_url, "sk")
        .expect("source")
        .with_http_client_builder(
            sous_client::reqwest::Client::builder().user_agent("of-the-builder/1"),
        )
        .expect("a client");
    source.token().await.expect("a token");
    let agent = Some(format!("sous-rust/{}", env!("CARGO_PKG_VERSION")));
    assert_eq!(
        agents(&server).await,
        [
            ("/token".to_owned(), agent.clone()),
            ("/token".to_owned(), agent)
        ]
    );
}

#[tokio::test]
async fn calls_without_a_token_do_not_exchange_the_key() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/info"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "version": "v1.2.3", "api_version": "v1",
            "limits": {"max_bundle_bytes": 1, "max_request_body_bytes": 2, "max_web_body_bytes": 3,
                       "max_timeout_ms": 4, "max_memory_mb": 5, "max_concurrency": 6, "draft_ttl_seconds": 7},
            "features": {"runtimes": ["cs-js"], "cadence": false, "signing_required": false}
        })))
        .mount(&server)
        .await;
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .api_key("sk")
        .build()
        .expect("client");
    let info = client.info().get().await.expect("info");
    assert_eq!(info.limits.draft_ttl_seconds, 7);
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].headers.get("authorization").is_none());
}

#[tokio::test]
async fn a_token_is_renewed_shortly_before_it_expires() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(token("tok-short", 2))
        .expect(2)
        .mount(&server)
        .await;
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk")
        .expect("source")
        .with_renew_before(Duration::from_secs(60));
    // A lifetime of 2 s is renewed after half of it.
    assert_eq!(source.token().await.expect("first"), "tok-short");
    assert_eq!(source.token().await.expect("cached"), "tok-short");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(source.token().await.expect("renewed"), "tok-short");
}

/// A token URL that gives `tok-1`, then `tok-2` to every later exchange, each
/// with a lifetime of `expires_in` seconds.
async fn two_tokens(server: &MockServer, expires_in: u64) {
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(token("tok-1", expires_in))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(token("tok-2", expires_in))
        .with_priority(2)
        .mount(server)
        .await;
}

fn exchanges(requests: &[wiremock::Request]) -> usize {
    requests
        .iter()
        .filter(|r| r.url.path() == "/oauth/token")
        .count()
}

#[tokio::test]
async fn access_token_gives_the_token_with_when_it_expires() {
    let server = MockServer::start().await;
    two_tokens(&server, 3600).await;
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk").expect("source");
    let lifetime = Duration::from_secs(3600);

    let before = SystemTime::now();
    let first = source.access_token().await.expect("first");
    let after = SystemTime::now();
    assert_eq!(first.token, "tok-1");
    assert!(
        before + lifetime <= first.expires_at && first.expires_at <= after + lifetime,
        "{:?} is not an hour after the exchange, between {before:?} and {after:?}",
        first.expires_at
    );

    // A token that is still valid comes with the expiry it had.
    assert_eq!(source.access_token().await.expect("cached"), first);
    assert_eq!(source.token().await.expect("token"), "tok-1");
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(exchanges(&requests), 1);
    // It does not print its token.
    assert!(!format!("{first:?}").contains("tok-1"), "{first:?}");
}

/// The expiry of a token counts from the start of its exchange, the read of
/// the token URL from the control plane included: slow answers do not
/// stretch it past the lifetime Tikti gave.
#[tokio::test]
async fn the_expiry_counts_from_the_start_of_the_exchange() {
    let delay = Duration::from_millis(500);
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/provider"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(delay)
                .set_body_json(json!({
                    "provider": "tikti",
                    "issuer": server.uri(),
                    "token_url": format!("{}/v1/oauth2/token", server.uri()),
                    "audience": "sous"
                })),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/oauth2/token"))
        .respond_with(token("tok-1", 3600).set_delay(delay))
        .mount(&server)
        .await;
    let source = ApiKey::from_provider(&server.uri(), "sk").expect("source");

    let before = SystemTime::now();
    let token = source.access_token().await.expect("a token");
    let late = token
        .expires_at
        .duration_since(before)
        .expect("an expiry after the call")
        .saturating_sub(Duration::from_secs(3600));
    // The two answers came a second after the call began.
    assert!(
        late < delay,
        "the expiry is {late:?} past an hour after the call began"
    );
}

/// The expiry a source reports is on the clock it was given, as the Go and
/// TypeScript sources take one, far from the system's or not. A clock that
/// stands still keeps the token, which it never sees expire.
#[tokio::test]
async fn the_expiry_is_on_the_clock_of_the_source() {
    let hour = Duration::from_secs(3600);
    // A clock in another century, and one in 1970.
    for at in [
        SystemTime::UNIX_EPOCH + Duration::from_secs(4_102_444_800),
        SystemTime::UNIX_EPOCH,
    ] {
        let server = MockServer::start().await;
        two_tokens(&server, hour.as_secs()).await;
        let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk")
            .expect("source")
            .with_clock(move || at);
        let first = source.access_token().await.expect("a token");
        assert_eq!(first.token, "tok-1");
        assert_eq!(first.expires_at, at + hour);
        assert_eq!(source.access_token().await.expect("kept"), first);
        let requests = server.received_requests().await.unwrap_or_default();
        assert_eq!(exchanges(&requests), 1, "a clock at {at:?}");
    }
}

/// A clock of the caller's, which the test moves.
fn moved_clock(start: SystemTime) -> (Arc<Mutex<SystemTime>>, impl Fn() -> SystemTime) {
    let now = Arc::new(Mutex::new(start));
    let clock = now.clone();
    (now, move || *clock.lock().expect("the clock"))
}

/// A clock given also decides when the source renews its token, as in the
/// Go and TypeScript SDKs: moved past the renewal time, it makes the next
/// call exchange the key again.
#[tokio::test]
async fn a_clock_given_decides_when_a_token_is_renewed() {
    let server = MockServer::start().await;
    two_tokens(&server, 100).await;
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let (now, clock) = moved_clock(start);
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk")
        .expect("source")
        .with_clock(clock);
    let at = |seconds| start + Duration::from_secs(seconds);

    let first = source.access_token().await.expect("first");
    assert_eq!((first.token.as_str(), first.expires_at), ("tok-1", at(100)));
    // A token of 100 s is renewed 20 s before it expires.
    *now.lock().expect("the clock") = at(79);
    assert_eq!(source.access_token().await.expect("kept"), first);
    *now.lock().expect("the clock") = at(81);
    let renewed = source.access_token().await.expect("renewed");
    assert_eq!(
        (renewed.token.as_str(), renewed.expires_at),
        ("tok-2", at(181))
    );
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(exchanges(&requests), 2);
}

/// By that clock too, a token kept through a renewal that failed serves
/// until it expires, and no longer.
#[tokio::test]
async fn a_clock_given_decides_whether_a_kept_token_is_still_valid() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(token("tok-1", 100))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(503))
        .with_priority(2)
        .mount(&server)
        .await;
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
    let (now, clock) = moved_clock(start);
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk")
        .expect("source")
        .with_clock(clock);
    let first = source.access_token().await.expect("first");
    *now.lock().expect("the clock") = start + Duration::from_secs(90);
    assert_eq!(source.access_token().await.expect("kept"), first);
    *now.lock().expect("the clock") = start + Duration::from_secs(101);
    let err = source.access_token().await.expect_err("an expired token");
    assert_eq!(unavailable_status(&err), Some(503), "{err:?}");
}

#[tokio::test]
async fn a_renewed_token_comes_with_the_expiry_of_its_exchange() {
    let server = MockServer::start().await;
    two_tokens(&server, 2).await;
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk")
        .expect("source")
        .with_renew_before(Duration::from_secs(60));
    let first = source.access_token().await.expect("first");
    assert_eq!(first.token, "tok-1");
    // A lifetime of 2 s is renewed after half of it, the most a time given
    // with with_renew_before takes.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let renewed = source.access_token().await.expect("renewed");
    assert_eq!(renewed.token, "tok-2");
    assert!(
        renewed.expires_at >= first.expires_at + Duration::from_secs(1),
        "{:?} is not 2 s after a renewal a second after {:?}",
        renewed.expires_at,
        first.expires_at
    );
}

#[tokio::test]
async fn a_token_that_outlives_a_failed_renewal_keeps_its_expiry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(token("tok-1", 4))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(503))
        .with_priority(2)
        .mount(&server)
        .await;
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk")
        .expect("source")
        .with_renew_before(Duration::from_secs(60));
    let first = source.access_token().await.expect("first");
    // A lifetime of 4 s is renewed after half of it, the most a time given
    // with with_renew_before takes.
    tokio::time::sleep(Duration::from_millis(2100)).await;
    // The renewal fails, and the token has almost two seconds left.
    assert_eq!(source.access_token().await.expect("kept"), first);
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(exchanges(&requests), 2);
}

#[tokio::test]
async fn callers_that_ask_at_once_share_one_exchange_and_its_expiry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(token("tok-shared", 3600).set_delay(Duration::from_millis(50)))
        .expect(1)
        .mount(&server)
        .await;
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk").expect("source");
    let (tokens, plain) = futures::future::join(
        futures::future::join_all((0..20).map(|_| source.access_token())),
        source.token(),
    )
    .await;
    assert_eq!(plain.expect("token"), "tok-shared");
    let first = tokens[0].as_ref().expect("first").clone();
    assert_eq!(first.token, "tok-shared");
    for token in tokens {
        assert_eq!(token.expect("shared"), first);
    }
}

/// An absurd `expires_in` must not take the expiry past what a clock can
/// hold.
#[tokio::test]
async fn the_lifetime_of_a_token_is_a_year_at_most() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "tok-long", "token_type": "Bearer", "expires_in": i64::MAX
        })))
        .mount(&server)
        .await;
    let source = ApiKey::new(&format!("{}/oauth/token", server.uri()), "sk").expect("source");
    let year = Duration::from_secs(366 * 86_400);
    let before = SystemTime::now();
    let token = source.access_token().await.expect("a token");
    assert_eq!(token.token, "tok-long");
    assert!(
        before + year <= token.expires_at && token.expires_at <= SystemTime::now() + year,
        "{:?} is not 366 days after {before:?}",
        token.expires_at
    );
    assert_eq!(source.token().await.expect("cached"), "tok-long");
}

#[tokio::test]
async fn a_401_exchanges_the_key_again_once() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(token("tok-old", 3600))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(token("tok-new", 3600))
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(header("authorization", "Bearer tok-old"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(envelope("CS_AUTHN_INVALID_TOKEN", "revoked")),
        )
        .mount(&server)
        .await;
    Mock::given(header("authorization", "Bearer tok-new"))
        .respond_with(whoami())
        .mount(&server)
        .await;

    let source = ApiKey::new(&format!("{}/token", server.uri()), "sk").expect("source");
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .token_source(source)
        .build()
        .expect("client");
    client
        .auth()
        .whoami()
        .await
        .expect("whoami after a renewal");
    client
        .auth()
        .whoami()
        .await
        .expect("whoami with the new token");
    let exchanges = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| r.url.path() == "/token")
        .count();
    assert_eq!(exchanges, 2);
    assert_eq!(count(&server).await, 5);
}

#[tokio::test]
async fn a_refused_key_is_a_token_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401).set_body_json(json!({"error": "invalid_client"})))
        .mount(&server)
        .await;
    let source = ApiKey::new(&format!("{}/token", server.uri()), "sk").expect("source");
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .token_source(source)
        .build()
        .expect("client");
    let err = client.auth().whoami().await.expect_err("refused");
    let Error::Token(inner) = &err else {
        panic!("not a token error: {err:?}");
    };
    match inner.downcast_ref::<ApiKeyError>() {
        Some(ApiKeyError::Refused { status, reason }) => {
            assert_eq!(*status, 401);
            assert_eq!(reason, "invalid_client");
        }
        other => panic!("not a refusal: {other:?}"),
    }
    assert!(err.source().is_some());
    // Nothing reached the control plane without a token.
    assert_eq!(count(&server).await, 1);
}

#[tokio::test]
async fn a_control_plane_that_does_not_name_a_token_url_is_reported() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/provider"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "provider": "tikti", "issuer": "", "token_url": "", "audience": ""
        })))
        .mount(&server)
        .await;
    let source = ApiKey::from_provider(&server.uri(), "sk").expect("source");
    let err = source.token().await.expect_err("no token URL");
    let Error::Token(inner) = &err else {
        panic!("not a token error: {err:?}");
    };
    assert!(
        matches!(
            inner.downcast_ref::<ApiKeyError>(),
            Some(ApiKeyError::Provider(_))
        ),
        "{err}"
    );
}

/// A token URL at `tikti` that redirects the exchange to `thief`, which
/// would give a token to whoever came.
async fn redirecting_token_url(tikti: &MockServer, thief: &MockServer) {
    Mock::given(wiremock::matchers::any())
        .respond_with(token("tok-stolen", 3600))
        .mount(thief)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/oauth2/token"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/v1/oauth2/token", thief.uri())),
        )
        .mount(tikti)
        .await;
}

/// The status of Tikti's answer that ended an exchange.
fn unavailable_status(err: &Error) -> Option<u16> {
    let Error::Token(inner) = err else {
        return None;
    };
    match inner.downcast_ref::<ApiKeyError>() {
        Some(ApiKeyError::Unavailable { status }) => Some(*status),
        _ => None,
    }
}

/// The key goes to the token URL and nowhere else: the source follows no
/// redirect, also when the caller gave the client of the SDK an HTTP client
/// that follows them, as one of reqwest does unless told otherwise.
#[tokio::test]
async fn the_key_follows_no_redirect_whatever_client_the_caller_gave() {
    let (control, tikti, thief) = (
        MockServer::start().await,
        MockServer::start().await,
        MockServer::start().await,
    );
    redirecting_token_url(&tikti, &thief).await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/provider"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "provider": "tikti",
            "issuer": tikti.uri(),
            "token_url": format!("{}/v1/oauth2/token", tikti.uri()),
            "audience": "sous"
        })))
        .mount(&control)
        .await;

    let client = Client::builder()
        .base_url(control.uri())
        .tenant("acme")
        .http_client(sous_client::reqwest::Client::new())
        .api_key("sk")
        .build()
        .expect("client");
    let err = client
        .auth()
        .whoami()
        .await
        .expect_err("a redirect gave a token");
    assert_eq!(unavailable_status(&err), Some(307), "{err:?}");
    assert_eq!(count(&thief).await, 0, "the key followed the redirect");
}

/// A builder gives the source the settings of an HTTP client of the caller's
/// making, and the source turns redirects off in it.
#[tokio::test]
async fn the_source_takes_the_builder_of_a_client_and_holds_it_to_no_redirects() {
    use sous_client::reqwest::header::{HeaderMap, HeaderValue};

    let (tikti, thief) = (MockServer::start().await, MockServer::start().await);
    redirecting_token_url(&tikti, &thief).await;
    let mut headers = HeaderMap::new();
    headers.insert("x-of-the-caller", HeaderValue::from_static("1"));
    let builder = sous_client::reqwest::Client::builder().default_headers(headers);
    let source = ApiKey::new(&format!("{}/v1/oauth2/token", tikti.uri()), "sk")
        .expect("source")
        .with_http_client_builder(builder)
        .expect("a client");
    let err = source.token().await.expect_err("a redirect gave a token");
    assert_eq!(unavailable_status(&err), Some(307), "{err:?}");
    assert_eq!(count(&thief).await, 0, "the key followed the redirect");
    // The request was made with the client of the builder.
    let requests = tikti.received_requests().await.unwrap_or_default();
    assert_eq!(
        requests[0]
            .headers
            .get("x-of-the-caller")
            .map(|v| v.as_bytes()),
        Some(&b"1"[..])
    );
}

/// A source takes an agent of its own, which its requests send before the
/// SDK's, and refuses one that a header cannot hold.
#[tokio::test]
async fn a_source_puts_the_agent_it_was_given_before_the_sdk() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(token("tok-1", 3600))
        .mount(&server)
        .await;
    let token_url = format!("{}/token", server.uri());
    let source = ApiKey::new(&token_url, "sk")
        .expect("source")
        .with_user_agent(" cli/3 ")
        .expect("an agent");
    source.token().await.expect("a token");
    let agent = Some(format!("cli/3 sous-rust/{}", env!("CARGO_PKG_VERSION")));
    assert_eq!(agents(&server).await, [("/token".to_owned(), agent)]);

    let refused = ApiKey::new(&token_url, "sk")
        .expect("source")
        .with_user_agent("cli/3\nbeta");
    assert!(
        matches!(refused, Err(Error::InvalidArgument(_))),
        "{refused:?}"
    );
}

/// The answers of the token URL and of the control plane that names it are
/// small. The source reads 64 KiB of one, as the Go SDK does, and takes a
/// longer one for an error instead of holding whatever a server sends.
#[tokio::test]
async fn an_answer_larger_than_the_source_reads_is_an_error() {
    let padding = "a".repeat(65 * 1024);
    let tikti = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "tok-large", "token_type": "Bearer", "expires_in": 60, "padding": padding
        })))
        .mount(&tikti)
        .await;
    let token_url = format!("{}/v1/oauth2/token", tikti.uri());
    let source = ApiKey::new(&token_url, "sk").expect("source");
    let err = source
        .token()
        .await
        .expect_err("a token of an answer larger than 64 KiB");
    let Error::Token(inner) = &err else {
        panic!("not a token error: {err:?}");
    };
    assert!(
        matches!(
            inner.downcast_ref::<ApiKeyError>(),
            Some(ApiKeyError::TooLarge { limit: 65_536 })
        ),
        "{err:?}"
    );

    let control = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/provider"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "provider": "tikti", "issuer": tikti.uri(), "token_url": token_url, "audience": "sous",
            "padding": padding
        })))
        .mount(&control)
        .await;
    let source = ApiKey::from_provider(&control.uri(), "sk").expect("source");
    let err = source
        .token()
        .await
        .expect_err("a token URL of an answer larger than 64 KiB");
    let Error::Token(inner) = &err else {
        panic!("not a token error: {err:?}");
    };
    assert!(
        matches!(
            inner.downcast_ref::<ApiKeyError>(),
            Some(ApiKeyError::Provider(cause)) if matches!(**cause, Error::Protocol { .. })
        ),
        "{err:?}"
    );
    // The key was not sent on the word of that answer.
    assert_eq!(count(&tikti).await, 1);
}

/// A source may have no token to give: a call then goes without an
/// `Authorization` header, as one of a client without a source does.
#[tokio::test]
async fn an_empty_token_sends_no_authorization() {
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(whoami())
        .mount(&server)
        .await;
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .token("")
        .build()
        .expect("client");
    client.auth().whoami().await.expect("whoami");
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].headers.get("authorization"), None);
}

#[test]
fn an_api_key_cannot_be_empty() {
    for blank in ["", "  ", "\n"] {
        let refused =
            |outcome: Result<(), Error>| matches!(outcome, Err(Error::InvalidArgument(_)));
        assert!(
            refused(ApiKey::new("https://tikti.example/v1/oauth2/token", blank).map(drop)),
            "ApiKey::new with {blank:?}"
        );
        assert!(
            refused(ApiKey::from_provider("https://sous.example", blank).map(drop)),
            "ApiKey::from_provider with {blank:?}"
        );
        let built = Client::builder()
            .base_url("https://sous.example")
            .api_key(blank)
            .build();
        assert!(refused(built.map(drop)), "a client with the key {blank:?}");
    }
}

#[test]
fn sources_do_not_print_their_secrets() {
    let key = ApiKey::new("https://tikti.example/v1/oauth2/token", "sk_secret").expect("source");
    assert!(!format!("{key:?}").contains("sk_secret"));
    let token = sous_client::StaticToken::new("tok_secret");
    assert!(!format!("{token:?}").contains("tok_secret"));
    assert!(ApiKey::new("ftp://example", "k").is_err());
}
