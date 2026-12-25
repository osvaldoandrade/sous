//! Every answer outside 2xx becomes `Error::Api`, envelope or not.

mod common;

use std::time::Duration;

use common::*;
use serde_json::json;
use sous_client::types::ErrorCode;
use sous_client::{Error, RetryPolicy};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const FUNCTION: &str = "/v1/tenants/acme/namespaces/default/functions/hello";

#[tokio::test]
async fn an_envelope_becomes_an_api_error_with_its_fields() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/tenants/acme/namespaces/default/functions"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"error": {
            "code": "CS_VALIDATION_NAME_INVALID",
            "message": "name: must match ^[a-z][a-z0-9_-]{2,63}$",
            "request_id": "req_01",
            "details": [{"field": "name", "message": "must match ^[a-z][a-z0-9_-]{2,63}$"}]
        }})))
        .mount(&server)
        .await;

    let err = client(&server)
        .functions()
        .create(&sous_client::types::CreateFunctionRequest::new("X"))
        .await
        .expect_err("400");
    match &err {
        Error::Api {
            status,
            code,
            message,
            request_id,
            retry_after,
            details,
            ..
        } => {
            assert_eq!(*status, 400);
            assert_eq!(*code, ErrorCode::ValidationNameInvalid);
            assert!(message.starts_with("name: must match"));
            assert_eq!(request_id.as_deref(), Some("req_01"));
            assert_eq!(*retry_after, None);
            assert_eq!(details.len(), 1);
            assert_eq!(details[0].field, "name");
        }
        other => panic!("not an API error: {other:?}"),
    }
    let text = err.to_string();
    assert!(
        text.contains("CS_VALIDATION_NAME_INVALID") && text.contains("req_01"),
        "{text}"
    );
}

#[tokio::test]
async fn an_answer_that_is_not_an_envelope_is_cs_internal_with_the_start_of_its_body() {
    let server = MockServer::start().await;
    let html = format!("<html><body>{}</body></html>", "Bad Gateway ".repeat(100));
    Mock::given(method("GET"))
        .and(path(FUNCTION))
        .respond_with(
            ResponseTemplate::new(502)
                .insert_header("x-request-id", "req_proxy")
                .set_body_raw(html.clone(), "text/html"),
        )
        .mount(&server)
        .await;

    let err = client(&server)
        .functions()
        .get("hello")
        .await
        .expect_err("502");
    match err {
        Error::Api {
            status,
            code,
            message,
            request_id,
            details,
            ..
        } => {
            assert_eq!(status, 502);
            assert_eq!(code, ErrorCode::Internal);
            assert!(message.starts_with("<html><body>Bad Gateway"), "{message}");
            assert!(message.len() <= 512 && html.starts_with(&message));
            assert_eq!(request_id.as_deref(), Some("req_proxy"));
            assert!(details.is_empty());
        }
        other => panic!("not an API error: {other:?}"),
    }
}

#[tokio::test]
async fn json_that_is_not_an_envelope_and_an_empty_body_are_cs_internal_too() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(FUNCTION))
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({"message": "oops"})))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path(FUNCTION))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let client = builder(&server)
        .retry(RetryPolicy::none())
        .build()
        .expect("client");

    let err = client.functions().get("hello").await.expect_err("500");
    assert_eq!(err.code(), Some(&ErrorCode::Internal));
    assert!(err.to_string().contains(r#"{"message":"oops"}"#), "{err}");

    match client.functions().delete("hello").await.expect_err("503") {
        Error::Api { code, message, .. } => {
            assert_eq!(code, ErrorCode::Internal);
            assert_eq!(message, "503 Service Unavailable");
        }
        other => panic!("not an API error: {other:?}"),
    }
}

#[tokio::test]
async fn retry_after_and_an_unknown_code_are_kept() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(409)
                .insert_header("retry-after", "7")
                .set_body_json(envelope("CS_SOMETHING_NEW", "in progress")),
        )
        .mount(&server)
        .await;

    let err = client(&server)
        .subscriptions()
        .enable("orders")
        .await
        .expect_err("409");
    assert_eq!(err.retry_after(), Some(Duration::from_secs(7)));
    assert_eq!(
        err.code(),
        Some(&ErrorCode::Other("CS_SOMETHING_NEW".into()))
    );
    assert_eq!(err.request_id(), Some("req_test"));
}

/// The `retry_after` of an error is what the three SDKs read of the header:
/// none for a number that is not digits alone, and a day at most.
#[tokio::test]
async fn the_retry_after_of_an_error_is_digits_alone_and_a_day_at_most() {
    for (header, want) in [
        ("+3", None),
        ("3.5", None),
        ("100000", Some(Duration::from_secs(86_400))),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("retry-after", header)
                    .set_body_json(envelope("CS_RATE_LIMITED", "slow down")),
            )
            .mount(&server)
            .await;
        // A POST without a key is not repeated: the first answer is the error.
        let err = client(&server)
            .subscriptions()
            .enable("orders")
            .await
            .expect_err("429");
        assert_eq!(err.retry_after(), want, "Retry-After: {header}");
    }
}

#[tokio::test]
async fn a_workflow_that_breaks_replay_lists_its_violations() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(422).set_body_json(json!({"error": {
            "code": "CS_WORKFLOW_NON_DETERMINISTIC",
            "message": "the workflow calls Date.now",
            "request_id": "req_wf",
            "violations": [{"file": "function.js", "line": 3, "column": 9, "pattern": "Date.now", "message": "use the workflow clock"}]
        }})))
        .mount(&server)
        .await;

    let err = client(&server)
        .versions()
        .publish("wf", &Default::default())
        .await
        .expect_err("422");
    match err {
        Error::Api {
            code, violations, ..
        } => {
            assert_eq!(code, ErrorCode::WorkflowNonDeterministic);
            assert_eq!(violations.len(), 1);
            assert_eq!(violations[0].pattern, "Date.now");
            assert_eq!(violations[0].line, 3);
        }
        other => panic!("not an API error: {other:?}"),
    }
}

#[tokio::test]
async fn a_function_that_ran_and_failed_is_not_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "activation_id": "a1", "status": "error", "result": null, "duration_ms": 4,
            "error": {"type": "TypeError", "message": "x is undefined"}
        })))
        .mount(&server)
        .await;

    let outcome = client(&server)
        .invocations()
        .sync("hello", "prod", &json!({}))
        .await
        .expect("an outcome");
    assert_eq!(outcome.status.as_str(), "error");
    assert_eq!(
        outcome.error.and_then(|e| e.message).as_deref(),
        Some("x is undefined")
    );
}

#[tokio::test]
async fn an_answer_of_another_shape_is_a_decode_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
        .mount(&server)
        .await;

    let err = client(&server).info().get().await.expect_err("decode");
    assert!(
        matches!(
            err,
            Error::Decode {
                operation: "getInfo",
                ..
            }
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn no_answer_is_the_error_of_reqwest_wrapped() {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("addr").port()
    };
    let client = sous_client::Client::builder()
        .base_url(format!("http://127.0.0.1:{port}"))
        .tenant("acme")
        .retry(fast_retries())
        .build()
        .expect("client");
    let err = client.health().live().await.expect_err("no server");
    match err {
        Error::Http(inner) => assert!(inner.is_connect() || inner.is_request(), "{inner:?}"),
        other => panic!("not a network error: {other:?}"),
    }
}
