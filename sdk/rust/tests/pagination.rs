//! `list` reads every item, page after page; `list_page` reads one page.

mod common;

use common::*;
use futures::{StreamExt, TryStreamExt};
use serde_json::json;
use sous_client::types::{ActivationListOptions, ActivationStatus, AuditListOptions, ListOptions};
use wiremock::matchers::{method, path, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

const FUNCTIONS: &str = "/v1/tenants/acme/namespaces/default/functions";

async fn pages(server: &MockServer) {
    let page = |names: &[&str], next: &str| {
        ResponseTemplate::new(200).set_body_json(json!({
            "items": names.iter().map(|n| function(n)).collect::<Vec<_>>(),
            "next_cursor": next
        }))
    };
    Mock::given(method("GET"))
        .and(path(FUNCTIONS))
        .and(query_param_is_missing("cursor"))
        .respond_with(page(&["alpha", "bravo"], "c1"))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(FUNCTIONS))
        .and(query_param("cursor", "c1"))
        .respond_with(page(&[], "c2"))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path(FUNCTIONS))
        .and(query_param("cursor", "c2"))
        .respond_with(page(&["charlie"], ""))
        .mount(server)
        .await;
}

#[tokio::test]
async fn list_follows_the_cursors_to_the_last_page() {
    let server = MockServer::start().await;
    pages(&server).await;
    let names: Vec<String> = client(&server)
        .functions()
        .list(ListOptions::with_limit(2))
        .map_ok(|f| f.name)
        .try_collect()
        .await
        .expect("every function");
    assert_eq!(names, ["alpha", "bravo", "charlie"]);
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert!(
            request.url.query().unwrap_or_default().contains("limit=2"),
            "{}",
            request.url
        );
    }
}

#[tokio::test]
async fn list_reads_pages_only_as_far_as_it_is_read() {
    let server = MockServer::start().await;
    pages(&server).await;
    let first: Vec<_> = client(&server)
        .functions()
        .list(ListOptions::default())
        .take(2)
        .collect()
        .await;
    assert_eq!(first.len(), 2);
    assert_eq!(count(&server).await, 1);
}

#[tokio::test]
async fn list_page_reads_one_page_from_a_cursor() {
    let server = MockServer::start().await;
    pages(&server).await;
    let page = client(&server)
        .functions()
        .list_page(&ListOptions {
            limit: None,
            cursor: Some("c1".into()),
        })
        .await
        .expect("page");
    assert!(page.items.is_empty());
    assert_eq!(page.next_cursor, "c2");
    assert!(page.has_next());
}

#[tokio::test]
async fn a_failed_page_ends_the_stream_with_its_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(query_param_is_missing("cursor"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"items": [{"name": "ns1"}], "next_cursor": "c1"})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(query_param("cursor", "c1"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(envelope("CS_VALIDATION_FAILED", "cursor")),
        )
        .mount(&server)
        .await;
    let items: Vec<_> = client(&server)
        .namespaces()
        .list(ListOptions::default())
        .collect()
        .await;
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].as_ref().map(|n| n.name.as_str()).ok(), Some("ns1"));
    assert_eq!(items[1].as_ref().err().and_then(|e| e.status()), Some(400));
}

#[tokio::test]
async fn the_filters_of_activations_and_audit_are_sent() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"items": [], "next_cursor": ""})),
        )
        .mount(&server)
        .await;
    let client = client(&server);
    let activations: Vec<_> = client
        .activations()
        .list(ActivationListOptions {
            namespace: Some("payments".into()),
            function: Some("reconcile".into()),
            status: Some(ActivationStatus::Error),
            since: Some(10),
            until: Some(20),
            limit: Some(5),
            cursor: None,
        })
        .try_collect()
        .await
        .expect("activations");
    assert!(activations.is_empty());
    let events: Vec<_> = client
        .audit()
        .list(AuditListOptions {
            since: Some(1),
            actor: Some("u 1".into()),
            action: Some("function.publish".into()),
            ..Default::default()
        })
        .try_collect()
        .await
        .expect("events");
    assert!(events.is_empty());
    let queries: Vec<String> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| format!("{}?{}", r.url.path(), r.url.query().unwrap_or_default()))
        .collect();
    assert_eq!(
        queries,
        [
            "/v1/tenants/acme/activations?namespace=payments&function=reconcile&status=error&since=10&until=20&limit=5",
            "/v1/tenants/acme/audit?since=1&actor=u+1&action=function.publish",
        ]
    );
}
