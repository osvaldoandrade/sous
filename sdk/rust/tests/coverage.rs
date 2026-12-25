//! Every operation of `api/openapi/openapi.json` has a method, which sends
//! the operation's HTTP method to its path.
//!
//! The `match` below names a method for each operationId, so that the
//! compiler checks that the method exists; an operation it does not name
//! fails the test. Three operations are left out by name: they are not part of
//! the client API.

mod common;

use std::collections::BTreeSet;

use common::*;
use futures::StreamExt;
use serde_json::{Value, json};
use sous_client::Client;
use sous_client::reqwest::Method;
use sous_client::types::{
    ActivationListOptions, AppliedEgressPolicy, AuditListOptions, CreateFunctionRequest,
    CreateScheduleRequest, CreateSubscriptionRequest, CreateWorkerBindingRequest, FunctionRef,
    ListOptions, LogOptions, PublishVersionRequest, UpdateScheduleRequest,
    UpdateSubscriptionRequest, UploadDraftRequest,
};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The operations that are not part of the client API.
const EXCLUDED: &[&str] = &["getMetrics", "getOpenAPIJSON", "getOpenAPIYAML"];

const METHODS: &[&str] = &[
    "get", "put", "post", "delete", "patch", "head", "options", "trace",
];

struct Operation {
    id: String,
    method: String,
    path: String,
}

fn operations() -> Vec<Operation> {
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../api/openapi/openapi.json"
    );
    let raw = std::fs::read(file).expect("read api/openapi/openapi.json");
    let doc: Value = serde_json::from_slice(&raw).expect("parse api/openapi/openapi.json");
    let mut found = Vec::new();
    for (path, item) in doc["paths"].as_object().expect("paths") {
        for (method, operation) in item.as_object().expect("path item") {
            if !METHODS.contains(&method.as_str()) {
                continue;
            }
            found.push(Operation {
                id: operation["operationId"]
                    .as_str()
                    .expect("operationId")
                    .to_owned(),
                method: method.to_uppercase(),
                path: path.clone(),
            });
        }
    }
    found
}

/// Whether `actual`, a path as sent, is an instance of the template of the
/// document: `{x}` is one segment, `{x}:verb` one segment that ends in
/// `:verb`, and `{path}` the rest of the path.
fn instance_of(template: &str, actual: &str) -> bool {
    let template: Vec<&str> = template.split('/').collect();
    let actual: Vec<&str> = actual.split('/').collect();
    for (i, part) in template.iter().enumerate() {
        let Some(segment) = actual.get(i) else {
            return false;
        };
        if *part == "{path}" {
            return actual[i..].iter().all(|s| !s.is_empty());
        }
        let matched = match part.split_once('}') {
            Some((open, suffix)) if open.starts_with('{') => {
                segment.len() > suffix.len() && segment.ends_with(suffix)
            }
            _ => part == segment,
        };
        if !matched {
            return false;
        }
    }
    template.len() == actual.len()
}

/// Calls the method of operation `id`, and every other method that sends it.
/// It returns whether the operation goes to the gateway.
async fn call(client: &Client, id: &str) -> bool {
    let list = ListOptions::default;
    match id {
        "getHealth" => drop(client.health().live().await),
        "getReadiness" => drop(client.health().ready().await),
        "getInfo" => drop(client.info().get().await),
        "getLoginInfo" => drop(client.auth().provider().await),
        "getWhoami" => drop(client.auth().whoami().await),
        "listNamespaces" => {
            drop(client.namespaces().list_page(&list()).await);
            drop(Box::pin(client.namespaces().list(list())).next().await);
        }
        "createFunction" => drop(
            client
                .functions()
                .create(&CreateFunctionRequest::new("hello"))
                .await,
        ),
        "listFunctions" => {
            drop(client.functions().list_page(&list()).await);
            drop(Box::pin(client.functions().list(list())).next().await);
        }
        "getFunction" => drop(client.functions().get("hello").include_deleted().await),
        "deleteFunction" => drop(client.functions().delete("hello").await),
        "uploadDraft" => drop(
            client
                .functions()
                .upload_draft(
                    "hello",
                    UploadDraftRequest::from_files([("function.js", "x")]),
                )
                .await,
        ),
        "publishVersion" => drop(
            client
                .versions()
                .publish(
                    "hello",
                    &PublishVersionRequest {
                        draft_id: "drf_1".into(),
                        ..Default::default()
                    },
                )
                .signature("k1:c2ln")
                .await,
        ),
        "listVersions" => {
            drop(client.versions().list_page("hello", &list()).await);
            drop(
                Box::pin(client.versions().list("hello", list()))
                    .next()
                    .await,
            );
        }
        "getVersion" => drop(client.versions().get("hello", 1).await),
        "getVersionSBOM" => drop(client.versions().sbom("hello", 1).await),
        "setAlias" => drop(client.aliases().set("hello", "prod", 1).await),
        "getAlias" => drop(client.aliases().get("hello", "prod").await),
        "listAliases" => {
            drop(client.aliases().list_page("hello", &list()).await);
            drop(
                Box::pin(client.aliases().list("hello", list()))
                    .next()
                    .await,
            );
        }
        "deleteAlias" => drop(client.aliases().delete("hello", "prod").await),
        "invokeFunction" => {
            drop(client.invocations().sync("hello", "prod", &json!({})).await);
            drop(client.invocations().async_("hello", 1, &json!({})).await);
        }
        "listActivations" => {
            drop(
                client
                    .activations()
                    .list_page(&ActivationListOptions::default())
                    .await,
            );
            drop(
                Box::pin(client.activations().list(ActivationListOptions::default()))
                    .next()
                    .await,
            );
        }
        "getActivation" => {
            drop(client.activations().get("act-1").await);
            drop(client.invocations().wait("act-1").await);
        }
        "getActivationLogs" => {
            drop(
                client
                    .logs()
                    .list_page("act-1", &LogOptions::default())
                    .await,
            );
            drop(
                Box::pin(client.logs().list("act-1", LogOptions::default()))
                    .next()
                    .await,
            );
            drop(
                Box::pin(client.logs().follow("act-1", LogOptions::default()))
                    .next()
                    .await,
            );
        }
        "getActivationTree" => drop(client.activations().tree("act-1").await),
        "createSchedule" => drop(
            client
                .schedules()
                .create(&CreateScheduleRequest {
                    name: "nightly".into(),
                    every_seconds: Some(60),
                    r#ref: FunctionRef::alias("hello", "prod"),
                    ..Default::default()
                })
                .await,
        ),
        "listSchedules" => {
            drop(client.schedules().list_page(&list()).await);
            drop(Box::pin(client.schedules().list(list())).next().await);
        }
        "getSchedule" => drop(client.schedules().get("nightly").await),
        "updateSchedule" => drop(
            client
                .schedules()
                .update(
                    "nightly",
                    &UpdateScheduleRequest {
                        every_seconds: Some(30),
                        r#ref: FunctionRef::version("hello", 2),
                        ..Default::default()
                    },
                )
                .await,
        ),
        "deleteSchedule" => drop(client.schedules().delete("nightly").await),
        "createWorkerBinding" => drop(client.workers().create(&binding()).await),
        "listWorkerBindings" => {
            drop(client.workers().list_page(&list()).await);
            drop(Box::pin(client.workers().list(list())).next().await);
        }
        "getWorkerBinding" => drop(client.workers().get("payments").await),
        "updateWorkerBinding" => drop(client.workers().update("payments", &binding()).await),
        "deleteWorkerBinding" => drop(client.workers().delete("payments").await),
        "createSubscription" => drop(
            client
                .subscriptions()
                .create(&CreateSubscriptionRequest {
                    name: "orders".into(),
                    topic: "orders.created".into(),
                    r#ref: FunctionRef::alias("hello", "prod"),
                    ..Default::default()
                })
                .await,
        ),
        "listSubscriptions" => {
            drop(client.subscriptions().list_page(&list()).await);
            drop(Box::pin(client.subscriptions().list(list())).next().await);
        }
        "getSubscription" => drop(client.subscriptions().get("orders").await),
        "updateSubscription" => drop(
            client
                .subscriptions()
                .update(
                    "orders",
                    &UpdateSubscriptionRequest {
                        topic: "orders.updated".into(),
                        r#ref: FunctionRef::version("hello", 2),
                        ..Default::default()
                    },
                )
                .await,
        ),
        "deleteSubscription" => drop(client.subscriptions().delete("orders").await),
        "enableSubscription" => drop(client.subscriptions().enable("orders").await),
        "disableSubscription" => drop(client.subscriptions().disable("orders").await),
        "getEgressPolicy" => drop(client.egress().get().await),
        "putEgressPolicy" => drop(client.egress().put(&AppliedEgressPolicy::default()).await),
        "getAuditHistory" => {
            drop(client.audit().list_page(&AuditListOptions::default()).await);
            drop(
                Box::pin(client.audit().list(AuditListOptions::default()))
                    .next()
                    .await,
            );
        }
        "rotateSigningKey" => drop(client.signing_keys().rotate().await),
        "getActiveSigningKey" => drop(client.signing_keys().active().await),
        "revokeSigningKey" => drop(client.signing_keys().revoke("k1").await),
        "invokeWebGet" | "invokeWebPost" | "invokeWebPut" | "invokeWebPatch"
        | "invokeWebDelete" => {
            let method =
                Method::from_bytes(id.trim_start_matches("invokeWeb").to_uppercase().as_bytes())
                    .expect("method");
            drop(
                client
                    .invocations()
                    .http(method, "hello", "prod")
                    .body("x")
                    .await,
            );
            return true;
        }
        "invokeWebPathGet"
        | "invokeWebPathPost"
        | "invokeWebPathPut"
        | "invokeWebPathPatch"
        | "invokeWebPathDelete" => {
            let method = Method::from_bytes(
                id.trim_start_matches("invokeWebPath")
                    .to_uppercase()
                    .as_bytes(),
            )
            .expect("method");
            drop(
                client
                    .invocations()
                    .http(method, "hello", 3)
                    .path("a/b")
                    .await,
            );
            return true;
        }
        other => panic!("operation {other} has no method in the Rust SDK"),
    }
    false
}

fn binding() -> CreateWorkerBindingRequest {
    CreateWorkerBindingRequest {
        name: "payments".into(),
        domain: "d".into(),
        tasklist: "t".into(),
        worker_id: "w".into(),
        activity_map: [("Charge".to_owned(), FunctionRef::alias("hello", "prod"))].into(),
        ..Default::default()
    }
}

async fn answering_404() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(404).set_body_json(envelope("CS_NOT_FOUND", "no")))
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn every_operation_has_a_method_that_sends_it() {
    let operations = operations();
    assert!(
        operations.len() >= 59,
        "found only {} operations",
        operations.len()
    );
    let ids: BTreeSet<&str> = operations.iter().map(|o| o.id.as_str()).collect();
    for excluded in EXCLUDED {
        assert!(
            ids.contains(excluded),
            "the exclusion {excluded} is not an operation of the document"
        );
    }

    let control = answering_404().await;
    let gateway = answering_404().await;
    let client = builder(&control)
        .gateway_url(gateway.uri())
        .build()
        .expect("client");

    let mut problems = Vec::new();
    for operation in operations
        .iter()
        .filter(|o| !EXCLUDED.contains(&o.id.as_str()))
    {
        let (control_before, gateway_before) = (count(&control).await, count(&gateway).await);
        let to_gateway = call(&client, &operation.id).await;
        let (server, before, other, other_before) = if to_gateway {
            (&gateway, gateway_before, &control, control_before)
        } else {
            (&control, control_before, &gateway, gateway_before)
        };
        if count(other).await != other_before {
            problems.push(format!(
                "{}: a request went to the wrong server",
                operation.id
            ));
        }
        let requests = server.received_requests().await.unwrap_or_default();
        let sent = &requests[before..];
        if sent.is_empty() {
            problems.push(format!("{}: no request was sent", operation.id));
        }
        for request in sent {
            if request.method.as_str() != operation.method
                || !instance_of(&operation.path, request.url.path())
            {
                problems.push(format!(
                    "{}: sent {} {}, the document says {} {}",
                    operation.id,
                    request.method,
                    request.url.path(),
                    operation.method,
                    operation.path
                ));
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn the_template_matcher_reads_the_forms_of_the_document() {
    assert!(instance_of(
        "/v1/tenants/{tenant}/audit",
        "/v1/tenants/acme/audit"
    ));
    assert!(!instance_of(
        "/v1/tenants/{tenant}/audit",
        "/v1/tenants/acme/audit/x"
    ));
    assert!(instance_of(
        "/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke",
        "/v1/tenants/acme/namespaces/default/functions/hello:invoke"
    ));
    assert!(!instance_of(
        "/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke",
        "/v1/tenants/acme/namespaces/default/functions/hello"
    ));
    assert!(instance_of(
        "/v1/web/{tenant}/{namespace}/{function}/{ref}/{path}",
        "/v1/web/acme/default/hello/3/a/b"
    ));
    assert!(!instance_of(
        "/v1/web/{tenant}/{namespace}/{function}/{ref}",
        "/v1/web/acme/default/hello/3/a"
    ));
}
