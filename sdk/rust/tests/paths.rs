//! Every path parameter reaches the server as one segment.

mod common;

use common::*;
use serde_json::json;
use sous_client::Error;
use sous_client::reqwest::Method;
use sous_client::types::UpdateScheduleRequest;
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(404).set_body_json(envelope("CS_NOT_FOUND", "no")))
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn names_holding_slashes_queries_fragments_and_dots_are_one_segment() {
    let server = server().await;
    let client = client(&server);

    let names = [
        "a/b",
        "x?y=1",
        "x#frag",
        "../admin",
        "a/../../b",
        "50% off",
        "ü",
    ];
    for name in names {
        let err = client.functions().get(name).await.expect_err("404");
        assert!(err.is_not_found(), "{name}: {err}");
    }
    assert_eq!(
        paths(&server).await,
        [
            "/v1/tenants/acme/namespaces/default/functions/a%2Fb",
            "/v1/tenants/acme/namespaces/default/functions/x%3Fy%3D1",
            "/v1/tenants/acme/namespaces/default/functions/x%23frag",
            "/v1/tenants/acme/namespaces/default/functions/..%2Fadmin",
            "/v1/tenants/acme/namespaces/default/functions/a%2F..%2F..%2Fb",
            "/v1/tenants/acme/namespaces/default/functions/50%25%20off",
            "/v1/tenants/acme/namespaces/default/functions/%C3%BC",
        ]
    );
    for request in server.received_requests().await.unwrap_or_default() {
        assert!(request.url.query().is_none(), "{}", request.url);
        assert!(request.url.fragment().is_none(), "{}", request.url);
    }
}

#[tokio::test]
async fn every_parameter_of_a_path_is_escaped() {
    let server = server().await;
    let client = client(&server).with_tenant("t/x").with_namespace("ns?q");

    let _ = client.aliases().get("fn#1", "al/../x").await;
    let _ = client.versions().get("f/n", 3).await;
    let _ = client.activations().tree("a/../b").await;
    let _ = client.subscriptions().enable("s/x").await;
    let _ = client.signing_keys().revoke("k?1").await;
    let _ = client
        .invocations()
        .sync("f/../g", "prod", &json!({}))
        .await;
    let _ = client
        .schedules()
        .update("s/../t", &UpdateScheduleRequest::default())
        .await;
    assert_eq!(
        paths(&server).await,
        [
            "/v1/tenants/t%2Fx/namespaces/ns%3Fq/functions/fn%231/aliases/al%2F..%2Fx",
            "/v1/tenants/t%2Fx/namespaces/ns%3Fq/functions/f%2Fn/versions/3",
            "/v1/tenants/t%2Fx/activations/a%2F..%2Fb/tree",
            "/v1/tenants/t%2Fx/namespaces/ns%3Fq/subscriptions/s%2Fx:enable",
            "/v1/tenants/t%2Fx/signing-keys/k%3F1:revoke",
            "/v1/tenants/t%2Fx/namespaces/ns%3Fq/functions/f%2F..%2Fg:invoke",
            "/v1/tenants/t%2Fx/namespaces/ns%3Fq/schedules/s%2F..%2Ft",
        ]
    );
}

#[tokio::test]
async fn a_name_that_is_a_dot_segment_is_refused_before_any_request() {
    let server = server().await;
    let client = client(&server);

    for name in ["..", ".", ""] {
        let err = client.functions().get(name).await.expect_err("refused");
        assert!(
            matches!(err, Error::InvalidArgument(_)),
            "{name:?}: {err:?}"
        );
        let err = client
            .with_namespace(name)
            .schedules()
            .get("nightly")
            .await
            .expect_err("refused");
        assert!(
            matches!(err, Error::InvalidArgument(_)),
            "{name:?}: {err:?}"
        );
    }
    let err = client
        .invocations()
        .http(Method::GET, "hello", "prod")
        .path("a/../../../other")
        .await
        .expect_err("refused");
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert_eq!(count(&server).await, 0);
}

#[tokio::test]
async fn a_gateway_path_keeps_its_slashes_and_escapes_the_rest() {
    let server = server().await;
    let client = client(&server);

    let err = client
        .invocations()
        .http(Method::GET, "he/llo", "prod")
        .path("/a b/c?d/#e/")
        .query("q", "1 2")
        .await
        .expect_err("the gateway's 404");
    assert!(err.is_not_found());
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].url.path(),
        "/v1/web/acme/default/he%2Fllo/prod/a%20b/c%3Fd/%23e/"
    );
    assert_eq!(requests[0].url.query(), Some("q=1+2"));
}
