//! A call is repeated only when repeating it cannot do the work twice, and
//! only after an attempt that got no complete answer, 429 or 503.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::*;
use futures::future::BoxFuture;
use serde_json::json;
use sous_client::reqwest::Method;
use sous_client::types::ErrorCode;
use sous_client::{Client, Error, RetryPolicy, TokenSource};
use wiremock::matchers::{any, header, method};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn ok_status() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({"status": "ok"}))
}

fn alias() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_json(json!({"alias": "prod", "version": 2, "updated_at_ms": 1}))
}

async fn answers(server: &MockServer, verb: &str, statuses: &[u16], then: ResponseTemplate) {
    for status in statuses {
        Mock::given(method(verb))
            .respond_with(
                ResponseTemplate::new(*status)
                    .set_body_json(envelope("CS_RATE_LIMITED", "slow down")),
            )
            .up_to_n_times(1)
            .with_priority(1)
            .mount(server)
            .await;
    }
    Mock::given(method(verb))
        .respond_with(then)
        .with_priority(2)
        .mount(server)
        .await;
}

#[tokio::test]
async fn a_get_is_repeated_after_503_and_429() {
    let server = MockServer::start().await;
    answers(&server, "GET", &[503, 429], ok_status()).await;
    let status = client(&server)
        .health()
        .live()
        .await
        .expect("third attempt");
    assert_eq!(status.status, "ok");
    assert_eq!(count(&server).await, 3);
}

#[tokio::test]
async fn retry_after_is_waited_for() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "1")
                .set_body_json(envelope("CS_RATE_LIMITED", "slow down")),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ok_status())
        .with_priority(2)
        .mount(&server)
        .await;

    // A maximum backoff of 30 s, the default, takes a Retry-After of 1 s.
    let client = builder(&server)
        .retry(RetryPolicy::default())
        .build()
        .expect("client");
    let started = Instant::now();
    client.health().live().await.expect("second attempt");
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(count(&server).await, 2);
}

/// A `Retry-After` of 0 asks for no wait of its own: the call waits the
/// backoff of its policy, as it does without the header.
#[tokio::test]
async fn a_retry_after_of_zero_is_as_none() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(503)
                .insert_header("retry-after", "0")
                .set_body_json(envelope("CS_STORAGE_UNAVAILABLE", "down")),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ok_status())
        .with_priority(2)
        .mount(&server)
        .await;
    // A backoff between 150 and 300 ms.
    let backoff = Duration::from_millis(300);
    let client = builder(&server)
        .retry(RetryPolicy::default().with_backoff(backoff, backoff))
        .build()
        .expect("client");
    let started = Instant::now();
    client.health().live().await.expect("second attempt");
    assert!(
        started.elapsed() >= Duration::from_millis(140),
        "repeated after {:?}",
        started.elapsed()
    );
    assert_eq!(count(&server).await, 2);
}

/// `Retry-After` may be an HTTP date, as a proxy in front of Sous sends it.
#[tokio::test]
async fn retry_after_may_be_a_date() {
    let server = MockServer::start().await;
    // Between two and three seconds from now, in whole seconds.
    let at = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(3));
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", at.as_str())
                .set_body_json(envelope("CS_RATE_LIMITED", "slow down")),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ok_status())
        .with_priority(2)
        .mount(&server)
        .await;
    let client = builder(&server)
        .retry(RetryPolicy::default())
        .build()
        .expect("client");
    let started = Instant::now();
    client.health().live().await.expect("second attempt");
    assert!(
        started.elapsed() >= Duration::from_millis(1900),
        "repeated after {:?}, before {at}",
        started.elapsed()
    );
    assert_eq!(count(&server).await, 2);
}

#[tokio::test]
async fn a_retry_after_longer_than_the_maximum_backoff_is_returned_at_once() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(503)
                .insert_header("retry-after", "31")
                .set_body_json(envelope("CS_STORAGE_UNAVAILABLE", "down")),
        )
        .mount(&server)
        .await;
    // The default policy: a maximum backoff of 30 s.
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .build()
        .expect("client");
    let started = Instant::now();
    let err = client.health().ready().await.expect_err("503");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(err.retry_after(), Some(Duration::from_secs(31)));
    assert_eq!(err.code(), Some(&ErrorCode::StorageUnavailable));
    assert_eq!(count(&server).await, 1);
}

#[tokio::test]
async fn dropping_a_call_ends_its_wait_at_once() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "20")
                .set_body_json(envelope("CS_RATE_LIMITED", "slow down")),
        )
        .mount(&server)
        .await;
    // The default policy waits 20 s, within its 30 s; the deadline of the
    // caller comes first.
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .build()
        .expect("client");
    let started = Instant::now();
    let outcome = tokio::time::timeout(Duration::from_millis(300), client.health().live()).await;
    assert!(outcome.is_err(), "the deadline ends the call");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(count(&server).await, 1);
}

#[tokio::test]
async fn put_and_delete_are_repeated() {
    let server = MockServer::start().await;
    answers(&server, "PUT", &[503], alias()).await;
    answers(&server, "DELETE", &[429], ResponseTemplate::new(204)).await;
    let client = client(&server);
    client.aliases().set("hello", "prod", 2).await.expect("set");
    client
        .aliases()
        .delete("hello", "prod")
        .await
        .expect("deleted");
    assert_eq!(count(&server).await, 4);
}

#[tokio::test]
async fn a_post_without_an_idempotency_key_is_not_repeated() {
    let server = MockServer::start().await;
    answers(&server, "POST", &[503], ResponseTemplate::new(200)).await;
    let err = client(&server)
        .subscriptions()
        .enable("orders")
        .await
        .expect_err("503");
    assert_eq!(err.status(), Some(503));
    assert_eq!(count(&server).await, 1);
}

#[tokio::test]
async fn a_post_with_an_idempotency_key_is_repeated_with_the_same_key() {
    let server = MockServer::start().await;
    answers(
        &server,
        "POST",
        &[429, 503],
        ResponseTemplate::new(201).set_body_json(function("hello")),
    )
    .await;
    let function = client(&server)
        .functions()
        .create(&sous_client::types::CreateFunctionRequest::new("hello"))
        .idempotency_key("create-hello-1")
        .await
        .expect("third attempt");
    assert_eq!(function.name, "hello");
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests.len(), 3);
    for request in requests {
        assert_eq!(
            request.headers.get("idempotency-key").map(|v| v.as_bytes()),
            Some(&b"create-hello-1"[..])
        );
        assert_eq!(request.body, br#"{"name":"hello"}"#);
    }
}

/// The server takes a blank key for none, so a repeated POST could do its work
/// twice. A PUT of the control plane is as repeatable as it is without a key.
#[tokio::test]
async fn a_blank_idempotency_key_is_none() {
    for blank in ["", " ", " \t "] {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(
                ResponseTemplate::new(503)
                    .set_body_json(envelope("CS_STORAGE_UNAVAILABLE", "down")),
            )
            .mount(&server)
            .await;
        let client = client(&server);
        client
            .functions()
            .create(&sous_client::types::CreateFunctionRequest::new("hello"))
            .idempotency_key(blank)
            .await
            .expect_err("503");
        assert_eq!(count(&server).await, 1, "a POST, key {blank:?}");
        client
            .invocations()
            .http(Method::POST, "hello", "prod")
            .idempotency_key(blank)
            .await
            .expect_err("503");
        assert_eq!(
            count(&server).await,
            2,
            "through the gateway, key {blank:?}"
        );
        client
            .aliases()
            .set("hello", "prod", 2)
            .idempotency_key(blank)
            .await
            .expect_err("503");
        assert_eq!(count(&server).await, 5, "a PUT, key {blank:?}");
        for request in server.received_requests().await.unwrap_or_default() {
            assert!(!request.headers.contains_key("idempotency-key"));
        }
    }
}

#[tokio::test]
async fn the_rotation_of_a_signing_key_is_never_repeated() {
    let server = MockServer::start().await;
    answers(&server, "POST", &[503], ResponseTemplate::new(200)).await;
    let err = client(&server)
        .signing_keys()
        .rotate()
        .idempotency_key("rotate-key-1")
        .await
        .expect_err("503");
    assert_eq!(err.status(), Some(503));
    assert_eq!(count(&server).await, 1);
}

/// The server does not honour an `Idempotency-Key` on a rotation, whose
/// answer holds the private key and is never stored: the call sends none,
/// whatever the caller set, as the Go SDK does.
#[tokio::test]
async fn the_rotation_of_a_signing_key_sends_no_idempotency_key() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(503).set_body_json(envelope("CS_STORAGE_UNAVAILABLE", "down")),
        )
        .mount(&server)
        .await;
    client(&server)
        .signing_keys()
        .rotate()
        .idempotency_key("rotate-key-1")
        .await
        .expect_err("503");
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].headers.get("idempotency-key"), None);
}

#[tokio::test]
async fn a_call_is_never_repeated_after_500_or_504() {
    for status in [500, 504] {
        let server = MockServer::start().await;
        answers(&server, "GET", &[status], ok_status()).await;
        let err = client(&server).health().live().await.expect_err("no retry");
        assert_eq!(err.status(), Some(status));
        assert_eq!(count(&server).await, 1, "{status}");
    }
}

#[tokio::test]
async fn three_attempts_in_all_by_default_and_one_turns_retries_off() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(503).set_body_json(envelope("CS_CODEQ_UNAVAILABLE", "down")),
        )
        .mount(&server)
        .await;
    let err = client(&server).health().live().await.expect_err("503");
    assert_eq!(err.code(), Some(&ErrorCode::CodeQUnavailable));
    assert_eq!(count(&server).await, 3);

    server.reset().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let client = builder(&server)
        .retry(RetryPolicy::none())
        .build()
        .expect("client");
    client.health().live().await.expect_err("503");
    assert_eq!(count(&server).await, 1);
}

/// A policy of 0 attempts is the default of 3, as in the Go SDK.
#[tokio::test]
async fn a_policy_of_zero_attempts_makes_three() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(503).set_body_json(envelope("CS_CODEQ_UNAVAILABLE", "down")),
        )
        .mount(&server)
        .await;
    let client = builder(&server)
        .retry(RetryPolicy::new(0).with_backoff(Duration::from_millis(1), Duration::from_millis(5)))
        .build()
        .expect("client");
    client.health().live().await.expect_err("503");
    assert_eq!(count(&server).await, 3);
}

#[tokio::test]
async fn a_network_failure_before_any_answer_is_repeated_for_a_get() {
    let (url, accepted) = flaky_server(2).await;
    let client = Client::builder()
        .base_url(url)
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    let status = client.health().live().await.expect("third connection");
    assert_eq!(status.status, "ok");
    assert_eq!(accepted.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_network_failure_is_repeated_for_a_post_only_with_a_key() {
    let (url, accepted) = flaky_server(1).await;
    let client = Client::builder()
        .base_url(url)
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    let err = client
        .subscriptions()
        .disable("orders")
        .await
        .expect_err("dropped");
    assert!(matches!(err, Error::Http(_)), "{err:?}");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);

    let (url, accepted) = flaky_server(1).await;
    let client = Client::builder()
        .base_url(url)
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    // The answer is no subscription, so it fails to decode: what counts is
    // that the call was repeated.
    let err = client
        .subscriptions()
        .disable("orders")
        .idempotency_key("disable-orders-1")
        .await
        .expect_err("not a subscription");
    assert!(matches!(err, Error::Decode { .. }), "{err:?}");
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}

/// An answer whose body broke off while it was read is no complete answer:
/// a call that may be repeated is repeated, as after a network failure.
#[tokio::test]
async fn a_get_is_repeated_after_an_answer_whose_body_broke_off() {
    let (url, accepted) = scripted_server(vec![Connection::Break, Connection::Break]).await;
    let client = Client::builder()
        .base_url(url)
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    let status = client.health().live().await.expect("the third answer");
    assert_eq!(status.status, "ok");
    assert_eq!(accepted.load(Ordering::SeqCst), 3);
}

/// Through the gateway too: an answer of the function that broke off is no
/// answer of the function.
#[tokio::test]
async fn through_the_gateway_a_get_is_repeated_after_an_answer_whose_body_broke_off() {
    let (url, accepted) = scripted_server(vec![Connection::Break]).await;
    let client = Client::builder()
        .base_url(url.as_str())
        .gateway_url(url.as_str())
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    let answer = client
        .invocations()
        .http(Method::GET, "hello", "prod")
        .await
        .expect("the second answer");
    assert_eq!(answer.text(), r#"{"status":"ok"}"#);
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}

/// A call that must not be sent twice is not, and its error is that of the
/// body. The last attempt of a call that may be repeated ends the same way.
#[tokio::test]
async fn an_answer_whose_body_broke_off_is_repeated_for_a_post_only_with_a_key() {
    let client_of = |url: String| {
        Client::builder()
            .base_url(url)
            .tenant("acme")
            .retry(fast_retries())
            .build()
            .expect("client")
    };
    let (url, accepted) = scripted_server(vec![Connection::Break]).await;
    let err = client_of(url)
        .subscriptions()
        .disable("orders")
        .await
        .expect_err("broke off");
    assert!(matches!(err, Error::Http(_)), "{err:?}");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);

    let (url, accepted) = scripted_server(vec![Connection::Break]).await;
    // The answer is no subscription, so it fails to decode: what counts is
    // that the call was repeated.
    let err = client_of(url)
        .subscriptions()
        .disable("orders")
        .idempotency_key("disable-orders-1")
        .await
        .expect_err("not a subscription");
    assert!(matches!(err, Error::Decode { .. }), "{err:?}");
    assert_eq!(accepted.load(Ordering::SeqCst), 2);

    let (url, accepted) = scripted_server(vec![Connection::Break; 3]).await;
    let err = client_of(url)
        .health()
        .live()
        .await
        .expect_err("broke off three times");
    assert!(matches!(err, Error::Http(_)), "{err:?}");
    assert_eq!(accepted.load(Ordering::SeqCst), 3);
}

/// The most bytes the client reads of an answer, as the Go SDK does.
const MAX_ANSWER_BYTES: usize = 32 << 20;

/// What a call through the gateway gave: the length of the body it read, or
/// its error, which is `Error::AnswerTooLarge` for an answer too long.
fn read_or_failed(outcome: &sous_client::Result<sous_client::services::WebResponse>) -> String {
    match outcome {
        Ok(answer) => format!("read {} bytes", answer.body.len()),
        Err(err @ Error::AnswerTooLarge { limit, .. }) => {
            assert_eq!(*limit, MAX_ANSWER_BYTES);
            err.to_string()
        }
        Err(err) => format!("{err:?}"),
    }
}

/// The client reads 32 MiB of an answer at most, as the Go SDK does: a
/// longer one is an error, and the call is not repeated, since the same
/// request would get the same answer. An answer of 32 MiB is read.
#[tokio::test]
async fn an_answer_longer_than_the_client_reads_ends_the_call_at_once() {
    let too_long = format!(
        "the answer to invokeWebGet is larger than the {MAX_ANSWER_BYTES} bytes the client reads"
    );
    for (size, want) in [
        (MAX_ANSWER_BYTES + 1, too_long.clone()),
        (MAX_ANSWER_BYTES, format!("read {MAX_ANSWER_BYTES} bytes")),
    ] {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_body_raw(vec![b'a'; size], "text/plain"))
            .mount(&server)
            .await;
        let outcome = client(&server)
            .invocations()
            .http(Method::GET, "hello", "prod")
            .await;
        assert_eq!(read_or_failed(&outcome), want);
        assert_eq!(count(&server).await, 1, "{size} bytes");
    }

    // An answer without a length is read up to the bound, and no further.
    let (url, accepted) = scripted_server(vec![Connection::Chunked(MAX_ANSWER_BYTES + 1)]).await;
    let client = Client::builder()
        .base_url(url.as_str())
        .gateway_url(url.as_str())
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    let outcome = client
        .invocations()
        .http(Method::GET, "hello", "prod")
        .await;
    assert_eq!(read_or_failed(&outcome), too_long);
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
}

/// A token source whose first token is refused, and that counts renewals.
#[derive(Default)]
struct Rotating {
    renewals: AtomicUsize,
}

impl TokenSource for Rotating {
    fn token(&self) -> BoxFuture<'_, sous_client::Result<String>> {
        Box::pin(async { Ok("old".to_owned()) })
    }

    fn renew<'a>(
        &'a self,
        rejected: &'a str,
    ) -> BoxFuture<'a, sous_client::Result<Option<String>>> {
        Box::pin(async move {
            assert_eq!(rejected, "old");
            self.renewals.fetch_add(1, Ordering::SeqCst);
            Ok(Some("new".to_owned()))
        })
    }
}

#[tokio::test]
async fn a_401_renews_the_token_once_and_repeats_the_call_once() {
    let server = MockServer::start().await;
    Mock::given(header("authorization", "Bearer old"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(envelope("CS_AUTHN_EXPIRED_TOKEN", "expired")),
        )
        .mount(&server)
        .await;
    Mock::given(header("authorization", "Bearer new"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sub": "u1", "tenant": "acme", "roles": ["admin"], "expires_at": 9
        })))
        .mount(&server)
        .await;

    let source = Arc::new(Rotating::default());
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .token_source(source.clone())
        .build()
        .expect("client");
    // A POST without a key is repeated too: a 401 did nothing.
    let me = client.auth().whoami().await.expect("renewed");
    assert_eq!(me.sub, "u1");
    let _ = client.subscriptions().enable("orders").await;
    assert_eq!(source.renewals.load(Ordering::SeqCst), 2);
    assert_eq!(count(&server).await, 4);
}

#[tokio::test]
async fn a_second_401_is_the_error() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(401).set_body_json(envelope("CS_AUTHN_INVALID_TOKEN", "no")),
        )
        .mount(&server)
        .await;
    let source = Arc::new(Rotating::default());
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .token_source(source.clone())
        .build()
        .expect("client");
    let err = client.auth().whoami().await.expect_err("401");
    assert_eq!(err.code(), Some(&ErrorCode::AuthnInvalidToken));
    assert_eq!(source.renewals.load(Ordering::SeqCst), 1);
    assert_eq!(count(&server).await, 2);
}

/// A source that gives another token each time it is asked, `t1`, `t2` and
/// on, and `renewed` after a 401.
#[derive(Default)]
struct Counting {
    asked: AtomicUsize,
}

impl TokenSource for Counting {
    fn token(&self) -> BoxFuture<'_, sous_client::Result<String>> {
        Box::pin(async move {
            let n = self.asked.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(format!("t{n}"))
        })
    }

    fn renew<'a>(
        &'a self,
        _rejected: &'a str,
    ) -> BoxFuture<'a, sous_client::Result<Option<String>>> {
        Box::pin(async { Ok(Some("renewed".to_owned())) })
    }
}

/// The tokens the requests the server received carried, in order.
async fn bearers(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| {
            let value = r.headers.get("authorization");
            value.and_then(|v| v.to_str().ok()).unwrap_or("").to_owned()
        })
        .collect()
}

/// The client asks the source for the token before each attempt, as the Go
/// and TypeScript SDKs do, so that an attempt after a long wait does not
/// carry a token that expired meanwhile. The attempt after a 401 sends the
/// token the renewal gave.
#[tokio::test]
async fn each_attempt_asks_the_source_for_its_token() {
    let me = ResponseTemplate::new(200).set_body_json(json!({
        "sub": "u1", "tenant": "acme", "roles": [], "expires_at": 9
    }));
    let server = MockServer::start().await;
    answers(&server, "GET", &[503, 429], me.clone()).await;
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .token_source(Counting::default())
        .retry(fast_retries())
        .build()
        .expect("client");
    client.auth().whoami().await.expect("the third attempt");
    assert_eq!(
        bearers(&server).await,
        ["Bearer t1", "Bearer t2", "Bearer t3"]
    );

    let server = MockServer::start().await;
    for (priority, status) in [(1, 401), (2, 503)] {
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(status)
                    .set_body_json(envelope("CS_AUTHN_EXPIRED_TOKEN", "no")),
            )
            .up_to_n_times(1)
            .with_priority(priority)
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .respond_with(me)
        .with_priority(3)
        .mount(&server)
        .await;
    let client = Client::builder()
        .base_url(server.uri())
        .tenant("acme")
        .token_source(Counting::default())
        .retry(fast_retries())
        .build()
        .expect("client");
    client
        .auth()
        .whoami()
        .await
        .expect("the attempt after the 503");
    assert_eq!(
        bearers(&server).await,
        ["Bearer t1", "Bearer renewed", "Bearer t2"]
    );
}

#[tokio::test]
async fn a_static_token_cannot_be_renewed() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(401).set_body_json(envelope("CS_AUTHN_EXPIRED_TOKEN", "expired")),
        )
        .mount(&server)
        .await;
    let err = client(&server).auth().whoami().await.expect_err("401");
    assert_eq!(err.status(), Some(401));
    assert_eq!(count(&server).await, 1);
}
