//! Sync and async invocations, waiting for an activation, and the gateway.

mod common;

use std::time::Duration;

use common::*;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use sous_client::reqwest::Method;
use sous_client::types::{ActivationStatus, ErrorCode, InvokeRef};
use sous_client::{Client, TokenSource};
use wiremock::matchers::{body_json, header, method, path, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const INVOKE: &str = "/v1/tenants/acme/namespaces/default/functions/hello:invoke";
const ACTIVATION: &str = "/v1/tenants/acme/activations/act-1";

/// A token source that gives `old`, and `new` in its place once it is refused.
struct Renewing;

impl TokenSource for Renewing {
    fn token(&self) -> BoxFuture<'_, sous_client::Result<String>> {
        Box::pin(async { Ok("old".to_owned()) })
    }

    fn renew<'a>(
        &'a self,
        _rejected: &'a str,
    ) -> BoxFuture<'a, sous_client::Result<Option<String>>> {
        Box::pin(async { Ok(Some("new".to_owned())) })
    }
}

#[tokio::test]
async fn sync_sends_the_reference_the_mode_and_the_event() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(INVOKE))
        .and(body_json(
            json!({"ref": {"alias": "prod"}, "mode": "sync", "event": {"x": 1}}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "activation_id": "act-1", "status": "success", "duration_ms": 12, "error": null,
            "result": {"statusCode": 200, "headers": {"content-type": "text/plain"}, "body": "ok"}
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(INVOKE))
        .and(body_json(
            json!({"ref": {"version": 3}, "mode": "sync", "event": null}),
        ))
        .respond_with(
            ResponseTemplate::new(504)
                .set_body_json(envelope("CS_RUNTIME_TIMEOUT", "activation act-2 timed out")),
        )
        .expect(1)
        .mount(&server)
        .await;

    let client = client(&server);
    let outcome = client
        .invocations()
        .sync("hello", "prod", &json!({"x": 1}))
        .await
        .expect("outcome");
    assert_eq!(outcome.status, ActivationStatus::Success);
    let result = outcome.result.expect("a result");
    assert_eq!(result.status_code, 200);
    assert_eq!(result.body.as_deref(), Some("ok"));

    let err = client
        .invocations()
        .sync("hello", InvokeRef::version(3), &Value::Null)
        .await
        .expect_err("504");
    assert_eq!(err.code(), Some(&ErrorCode::RuntimeTimeout));
}

#[tokio::test]
async fn async_queues_and_wait_holds_until_the_activation_is_final() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(INVOKE))
        .and(body_json(
            json!({"ref": {"version": 2}, "mode": "async", "event": ["a"]}),
        ))
        .respond_with(
            ResponseTemplate::new(202)
                .insert_header("location", ACTIVATION)
                .set_body_json(json!({"activation_id": "act-1", "status": "queued"})),
        )
        .mount(&server)
        .await;
    for status in ["queued", "running"] {
        Mock::given(method("GET"))
            .and(path(ACTIVATION))
            .and(query_param("wait", "1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", status)))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .and(query_param("wait", "1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", "success")))
        .with_priority(2)
        .mount(&server)
        .await;

    let client = client(&server);
    let queued = client
        .invocations()
        .async_("hello", 2, &["a"])
        .await
        .expect("queued");
    assert_eq!(queued.status, ActivationStatus::Queued);
    let done = client
        .invocations()
        .wait(&queued.activation_id)
        .each(Duration::from_secs(1))
        .await
        .expect("final");
    assert_eq!(done.status, ActivationStatus::Success);
    assert_eq!(count(&server).await, 4);
}

#[tokio::test]
async fn wait_asks_for_a_minute_at_a_time_by_default() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .and(query_param("wait", "60"))
        .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", "timeout")))
        .expect(1)
        .mount(&server)
        .await;
    let done = client(&server)
        .invocations()
        .wait("act-1")
        .await
        .expect("final");
    assert_eq!(done.status, ActivationStatus::Timeout);

    let one = client(&server)
        .activations()
        .get("act-1")
        .wait(Duration::from_millis(1500))
        .await;
    assert!(one.is_err(), "no mock for wait=1500ms");
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests[1].url.query(), Some("wait=1500ms"));
}

#[tokio::test]
async fn http_goes_to_the_gateway_with_any_method_and_subpath() {
    let control = MockServer::start().await;
    let gateway = MockServer::start().await;
    Mock::given(method("PATCH"))
        .and(path("/v1/web/acme/default/hello/prod/items/42"))
        .and(query_param("dry", "true"))
        .and(header("x-trace", "abc"))
        .and(header("content-type", "application/json"))
        .and(header("authorization", "Bearer t0"))
        .and(header("idempotency-key", "patch-item-42"))
        .respond_with(|request: &Request| {
            assert_eq!(request.body, br#"{"qty":2}"#);
            ResponseTemplate::new(418)
                .insert_header("x-cs-idempotency-replay", "1")
                .set_body_string("teapot")
        })
        .expect(1)
        .mount(&gateway)
        .await;
    Mock::given(method("OPTIONS"))
        .and(path("/v1/web/acme/default/hello/7"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&gateway)
        .await;

    let client = Client::builder()
        .base_url(control.uri())
        .gateway_url(gateway.uri())
        .tenant("acme")
        .token("t0")
        .build()
        .expect("client");
    let answer = client
        .invocations()
        .http(Method::PATCH, "hello", "prod")
        .path("items/42")
        .query("dry", "true")
        .header("X-Trace", "abc")
        .json(&json!({"qty": 2}))
        .idempotency_key("patch-item-42")
        .await
        .expect("the function's answer");
    assert_eq!(answer.status, 418);
    assert!(answer.is_replay());
    assert_eq!(answer.text(), "teapot");
    let err = answer.error_for_status().expect_err("418");
    assert_eq!(err.code(), Some(&ErrorCode::Internal));
    assert_eq!(err.status(), Some(418));

    let answer = client
        .invocations()
        .http(Method::OPTIONS, "hello", 7)
        .await
        .expect("options");
    assert!(answer.is_success());
    assert_eq!(count(&control).await, 0);
}

#[tokio::test]
async fn the_gateways_own_errors_read_as_api_errors() {
    let gateway = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "1")
                .set_body_json(envelope("CS_RATE_LIMITED", "slow down")),
        )
        .mount(&gateway)
        .await;
    let err = client(&gateway)
        .invocations()
        .http(Method::POST, "hello", "prod")
        .body("raw")
        .await
        .expect_err("the gateway's 429");
    // A POST without a key is not repeated.
    assert_eq!(count(&gateway).await, 1);
    assert_eq!(err.code(), Some(&ErrorCode::RateLimited));
    assert_eq!(err.retry_after(), Some(Duration::from_secs(1)));
}

async fn gateway_answering(status: u16, envelope_body: bool) -> MockServer {
    let gateway = MockServer::start().await;
    let first = if envelope_body {
        ResponseTemplate::new(status).set_body_json(envelope("CS_CONCURRENCY_LIMIT", "busy"))
    } else {
        ResponseTemplate::new(status).set_body_string("the function is busy")
    };
    Mock::given(wiremock::matchers::any())
        .respond_with(first)
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&gateway)
        .await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200).set_body_string("done"))
        .with_priority(2)
        .mount(&gateway)
        .await;
    gateway
}

#[tokio::test]
async fn through_the_gateway_a_get_is_repeated_after_the_gateways_own_429_or_503() {
    for status in [429, 503] {
        let gateway = gateway_answering(status, true).await;
        let answer = client(&gateway)
            .invocations()
            .http(Method::GET, "hello", "prod")
            .await
            .expect("second attempt");
        assert_eq!(answer.text(), "done");
        assert_eq!(count(&gateway).await, 2, "{status}");
    }
}

#[tokio::test]
async fn through_the_gateway_the_functions_own_503_is_its_answer() {
    let gateway = gateway_answering(503, false).await;
    let answer = client(&gateway)
        .invocations()
        .http(Method::GET, "hello", "prod")
        .await
        .expect("the function's answer");
    assert_eq!(answer.status, 503);
    assert_eq!(answer.text(), "the function is busy");
    assert_eq!(count(&gateway).await, 1);
}

#[tokio::test]
async fn an_answer_marked_as_the_functions_is_its_answer_even_in_the_envelope() {
    for status in [400, 401, 429, 500, 503] {
        let gateway = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("x-cs-answer-from", "function")
                    .set_body_json(envelope("CS_RATE_LIMITED", "from the function")),
            )
            .mount(&gateway)
            .await;
        let answer = common::builder(&gateway)
            .token_source(std::sync::Arc::new(Renewing))
            .build()
            .expect("client")
            .invocations()
            .http(Method::POST, "hello", "prod")
            .idempotency_key("web-call-0001")
            .await
            .expect("the function's answer");
        assert_eq!(answer.status, status);
        let body: Value = answer.json().expect("json");
        assert_eq!(body["error"]["message"], "from the function");
        // Neither repeated nor sent again with a renewed token.
        assert_eq!(count(&gateway).await, 1, "{status}");
    }
}

/// Without the mark, as from a gateway older than it, an answer is the
/// gateway's own error only with a status of 400 or more, a JSON content type
/// and an envelope whose code starts with `CS_`. Any other answer is the
/// function's: it is no error, and no reason to renew a token or to send the
/// request again.
#[tokio::test]
async fn an_unmarked_answer_is_the_gateways_own_only_in_its_envelope() {
    let envelope = r#"{"error":{"code":"CS_AUTHN_EXPIRED_TOKEN","message":"expired"}}"#;
    let cases: [(&str, u16, &str, &str, bool); 8] = [
        (
            "the envelope of the gateway",
            401,
            "application/json",
            envelope,
            true,
        ),
        (
            "with a charset",
            401,
            "application/json; charset=utf-8",
            envelope,
            true,
        ),
        (
            "a JSON type by its suffix, in any case",
            401,
            "Application/Problem+JSON",
            envelope,
            true,
        ),
        (
            "the envelope as text",
            401,
            "text/plain; charset=utf-8",
            envelope,
            false,
        ),
        (
            "the envelope without a content type",
            401,
            "",
            envelope,
            false,
        ),
        (
            "a status below 400",
            302,
            "application/json",
            envelope,
            false,
        ),
        (
            "a code that is not of Sous",
            401,
            "application/json",
            r#"{"error":{"code":"MINE","message":"my own"}}"#,
            false,
        ),
        (
            "a body that is no envelope",
            401,
            "application/json",
            r#"{"error":"log in to this app"}"#,
            false,
        ),
    ];
    for (name, status, content_type, body, gateways) in cases {
        let gateway = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status).set_body_raw(body, content_type))
            .mount(&gateway)
            .await;
        let outcome = common::builder(&gateway)
            .token_source(std::sync::Arc::new(Renewing))
            .build()
            .expect("client")
            .invocations()
            .http(Method::POST, "hello", "prod")
            .body("{}")
            .await;
        let requests = gateway.received_requests().await.unwrap_or_default();
        let tokens: Vec<&str> = requests
            .iter()
            .filter_map(|r| r.headers.get("authorization")?.to_str().ok())
            .collect();
        if gateways {
            // The gateway's own 401 renews the token once, and the request
            // is sent once more.
            let err = outcome.expect_err(name);
            assert_eq!(err.code(), Some(&ErrorCode::AuthnExpiredToken), "{name}");
            assert_eq!(tokens, ["Bearer old", "Bearer new"], "{name}");
            continue;
        }
        let answer = outcome.unwrap_or_else(|err| panic!("{name}: {err}"));
        assert_eq!(answer.status, status, "{name}");
        assert_eq!(answer.text(), body, "{name}");
        assert_eq!(tokens, ["Bearer old"], "{name}");
    }
}

#[tokio::test]
async fn the_gateways_own_401_still_renews_the_token() {
    let gateway = MockServer::start().await;
    Mock::given(header("authorization", "Bearer old"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(envelope("CS_AUTHN_EXPIRED_TOKEN", "expired")),
        )
        .mount(&gateway)
        .await;
    Mock::given(header("authorization", "Bearer new"))
        .respond_with(ResponseTemplate::new(200).set_body_string("done"))
        .mount(&gateway)
        .await;
    let answer = common::builder(&gateway)
        .token_source(std::sync::Arc::new(Renewing))
        .build()
        .expect("client")
        .invocations()
        .http(Method::POST, "hello", "prod")
        .await
        .expect("renewed");
    assert_eq!(answer.text(), "done");
    assert_eq!(count(&gateway).await, 2);
}

#[tokio::test]
async fn through_the_gateway_other_methods_are_repeated_only_with_a_key() {
    for verb in [Method::PUT, Method::DELETE, Method::PATCH, Method::POST] {
        let gateway = gateway_answering(503, true).await;
        let err = client(&gateway)
            .invocations()
            .http(verb.clone(), "hello", "prod")
            .await
            .expect_err("not repeated");
        assert_eq!(err.status(), Some(503), "{verb}");
        assert_eq!(count(&gateway).await, 1, "{verb}");

        let gateway = gateway_answering(503, true).await;
        let answer = client(&gateway)
            .invocations()
            .http(verb.clone(), "hello", "prod")
            .idempotency_key("web-call-0001")
            .await
            .expect("repeated with its key");
        assert_eq!(answer.status, 200, "{verb}");
        assert_eq!(count(&gateway).await, 2, "{verb}");
    }
}

#[tokio::test]
async fn sbom_answers_the_bytes_of_the_document() {
    let server = MockServer::start().await;
    let document = br#"{"bomFormat":"CycloneDX","specVersion":"1.5"}"#;
    Mock::given(method("GET"))
        .and(path(
            "/v1/tenants/acme/namespaces/default/functions/hello/versions/4/sbom",
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(&document[..], "application/vnd.cyclonedx+json; version=1.5"),
        )
        .mount(&server)
        .await;
    let sbom = client(&server)
        .versions()
        .sbom("hello", 4)
        .await
        .expect("sbom");
    assert_eq!(&sbom[..], &document[..]);
}

#[tokio::test]
async fn through_the_gateway_a_head_is_not_repeated_after_429_or_503() {
    for status in [429, 503] {
        for key in [None, Some("head-call-0001")] {
            let gateway = gateway_answering(status, true).await;
            let mut request = client(&gateway)
                .invocations()
                .http(Method::HEAD, "hello", "prod");
            if let Some(key) = key {
                request = request.idempotency_key(key);
            }
            let answer = request.await.expect("the answer as it is");
            assert_eq!(answer.status, status);
            assert_eq!(count(&gateway).await, 1, "{status} {key:?}");
        }
    }
}

#[tokio::test]
async fn through_the_gateway_a_head_is_repeated_after_a_network_failure() {
    let (url, accepted) = flaky_server(1).await;
    let client = Client::builder()
        .base_url(url)
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    let answer = client
        .invocations()
        .http(Method::HEAD, "hello", "prod")
        .await
        .expect("second connection");
    assert_eq!(answer.status, 200);
    assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 2);
}
