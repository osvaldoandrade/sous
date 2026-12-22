//! An API key is exchanged for tokens through client_credentials, cached, and
//! renewed before it expires and after a 401.

mod common;

use std::error::Error as _;
use std::time::Duration;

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

#[test]
fn sources_do_not_print_their_secrets() {
    let key = ApiKey::new("https://tikti.example/v1/oauth2/token", "sk_secret").expect("source");
    assert!(!format!("{key:?}").contains("sk_secret"));
    let token = sous_client::StaticToken::new("tok_secret");
    assert!(!format!("{token:?}").contains("tok_secret"));
    assert!(ApiKey::new("ftp://example", "k").is_err());
}
