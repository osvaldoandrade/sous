//! The options of the client and of a call.

mod common;

use common::*;
use serde_json::json;
use sous_client::types::{
    CreateFunctionRequest, FunctionRef, OverlapPolicy, UpdateScheduleRequest,
};
use sous_client::{Call, Client, Error};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[test]
fn the_client_is_send_sync_and_cheap_to_clone() {
    fn send_sync<T: Send + Sync + Clone>() {}
    fn send<T: Send>() {}
    send_sync::<Client>();
    send::<Call<()>>();
    send::<sous_client::CallFuture<()>>();
}

#[test]
fn a_client_needs_a_base_url() {
    let err = Client::builder()
        .tenant("acme")
        .build()
        .expect_err("no base URL");
    assert!(matches!(err, Error::InvalidArgument(_)));
    let err = Client::builder()
        .base_url("localhost:8080")
        .tenant("acme")
        .build()
        .expect_err("not a URL");
    assert!(matches!(err, Error::InvalidArgument(_)));
    for url in ["http://localhost:8080/?x=1", "http://localhost:8080/#top"] {
        let err = Client::builder().base_url(url).build().expect_err(url);
        assert!(matches!(err, Error::InvalidArgument(_)), "{url}");
    }

    let client = Client::builder()
        .base_url("http://localhost:8080")
        .tenant("acme")
        .build()
        .expect("client");
    assert_eq!(client.namespace(), "default");
    assert_eq!(client.gateway_url(), client.base_url());
}

#[test]
fn with_namespace_and_with_tenant_change_one_field() {
    let client = Client::builder()
        .base_url("http://localhost:8080")
        .tenant("acme")
        .namespace("payments")
        .build()
        .expect("client");
    let other = client.with_namespace("billing");
    assert_eq!((other.tenant(), other.namespace()), ("acme", "billing"));
    let other = client.with_tenant("globex");
    assert_eq!((other.tenant(), other.namespace()), ("globex", "payments"));
    assert_eq!((client.tenant(), client.namespace()), ("acme", "payments"));
}

#[tokio::test]
async fn a_call_carries_the_user_agent_the_token_and_its_options() {
    let server = MockServer::start().await;
    let agent = format!("deployer/2.0 sous-rust/{}", env!("CARGO_PKG_VERSION"));
    Mock::given(method("POST"))
        .and(path("/v1/tenants/globex/namespaces/billing/functions"))
        .and(header("user-agent", agent.as_str()))
        .and(header("authorization", "Bearer t0"))
        .and(header("accept", "application/json"))
        .and(header("content-type", "application/json"))
        .and(header("idempotency-key", "create-hello-2"))
        .and(header("x-request-id", "req_mine"))
        .respond_with(ResponseTemplate::new(200).set_body_json(function("hello")))
        .expect(1)
        .mount(&server)
        .await;
    let client = builder(&server)
        .user_agent("deployer/2.0")
        .build()
        .expect("client")
        .with_tenant("globex")
        .with_namespace("billing");
    let function = client
        .functions()
        .create(&CreateFunctionRequest {
            runtime: Some("cs-js".into()),
            ..CreateFunctionRequest::new("hello")
        })
        .idempotency_key("create-hello-2")
        .request_id("req_mine")
        .await
        .expect("created");
    assert_eq!(function.name, "hello");
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests[0].body, br#"{"name":"hello","runtime":"cs-js"}"#);
}

/// A request id that is empty or blank sends no `X-Request-Id`. One with a
/// character other than visible ASCII, a space or a tab fails the call
/// before anything is sent, as `HeaderValue` refuses it.
#[tokio::test]
async fn a_request_id_is_sent_only_when_it_names_one() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status": "ok"})))
        .mount(&server)
        .await;
    let client = client(&server);
    for id in ["", "  ", "\t", "req 1\tok~"] {
        client.health().live().request_id(id).await.expect("a call");
    }
    let sent: Vec<Option<String>> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| {
            let id = r.headers.get("x-request-id").and_then(|v| v.to_str().ok());
            id.map(str::to_owned)
        })
        .collect();
    assert_eq!(sent, [None, None, None, Some("req 1\tok~".to_owned())]);

    for id in [
        "req\n1",
        "req\r1",
        "req\u{0}1",
        "req\u{7f}1",
        "réq-1",
        "req\u{a0}1",
    ] {
        let err = client.health().live().request_id(id).await.expect_err(id);
        assert!(matches!(err, Error::InvalidArgument(_)), "{id:?}: {err:?}");
    }
    assert_eq!(count(&server).await, 4);
}

#[tokio::test]
async fn health_info_and_the_provider_go_without_a_token() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/healthz"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status": "ok"})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/provider"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "provider": "tikti", "issuer": "https://tikti", "token_url": "https://tikti/v1/oauth2/token", "audience": "sous"
        })))
        .mount(&server)
        .await;
    let client = client(&server);
    client.health().live().await.expect("live");
    let provider = client.auth().provider().await.expect("provider");
    assert_eq!(provider.token_url, "https://tikti/v1/oauth2/token");
    for request in server.received_requests().await.unwrap_or_default() {
        assert!(
            request.headers.get("authorization").is_none(),
            "{}",
            request.url
        );
    }
}

#[tokio::test]
async fn a_schedule_is_updated_by_a_put_of_the_request_under_its_name() {
    let server = MockServer::start().await;
    let nightly = json!({
        "tenant": "acme", "namespace": "payments", "name": "nightly", "every_seconds": 0, "overlap_policy": "queue",
        "ref": {"function": "report", "version": 3}, "payload": {"full": false}, "enabled": true, "created_at_ms": 7,
        "kind": "cron", "cron": "0 4 * * *", "tz": "UTC"
    });
    Mock::given(method("PUT"))
        .and(path(
            "/v1/tenants/acme/namespaces/payments/schedules/nightly",
        ))
        .and(header("idempotency-key", "update-nightly-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&nightly))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path(
            "/v1/tenants/acme/namespaces/payments/schedules/absent",
        ))
        .respond_with(
            ResponseTemplate::new(404)
                .set_body_json(envelope("CS_NOT_FOUND", "schedule not found")),
        )
        .expect(1)
        .mount(&server)
        .await;
    let schedules = client(&server).with_namespace("payments").schedules();
    let request = UpdateScheduleRequest {
        overlap_policy: Some(OverlapPolicy::Queue),
        r#ref: FunctionRef::version("report", 3),
        payload: Some(json!({"full": false})),
        cron: Some("0 4 * * *".into()),
        tz: Some("UTC".into()),
        ..Default::default()
    };
    let updated = schedules
        .update("nightly", &request)
        .idempotency_key("update-nightly-1")
        .await
        .expect("updated");
    assert_eq!(serde_json::to_value(&updated).expect("json"), nightly);
    // The body is the request, with what it leaves out left out: the name is
    // of the path alone.
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[0].body).expect("body"),
        json!({"overlap_policy": "queue", "ref": {"function": "report", "version": 3}, "payload": {"full": false}, "cron": "0 4 * * *", "tz": "UTC"})
    );
    let err = schedules.update("absent", &request).await.expect_err("404");
    assert!(err.is_not_found(), "{err}");
}

#[tokio::test]
async fn a_delete_answered_204_is_unit() {
    let server = MockServer::start().await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(204))
        .expect(3)
        .mount(&server)
        .await;
    let client = client(&server);
    client.functions().delete("hello").await.expect("deleted");
    client.schedules().delete("nightly").await.expect("deleted");
    client.workers().delete("payments").await.expect("deleted");
}

#[tokio::test]
async fn a_client_without_a_tenant_learns_it_and_refuses_what_names_one() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/auth/whoami"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sub": "u1", "tenant": "acme", "roles": [], "expires_at": 9
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/tenants/acme/namespaces/default/functions/hello"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "function": function("hello"), "aliases": [], "latest_version": null
        })))
        .mount(&server)
        .await;
    let client = Client::builder()
        .base_url(server.uri())
        .token("t0")
        .build()
        .expect("a client without a tenant");
    assert_eq!(client.tenant(), "");

    for err in [
        client.functions().get("hello").await.err(),
        client.activations().get("a1").await.err(),
        client.signing_keys().rotate().await.err(),
        client
            .invocations()
            .http(sous_client::reqwest::Method::GET, "hello", "prod")
            .await
            .err(),
    ] {
        assert!(matches!(err, Some(Error::NoTenant)), "{err:?}");
    }
    assert_eq!(count(&server).await, 0);

    let me = client
        .auth()
        .whoami()
        .await
        .expect("whoami needs no tenant");
    let client = client.with_tenant(&me.tenant);
    client
        .functions()
        .get("hello")
        .await
        .expect("with the tenant");
}
