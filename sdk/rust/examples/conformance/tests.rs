//! The interpreter against a mock server: methods, templates, generators,
//! saving, eventually, timeouts and cleanup.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value, json};
use sous_client::{Client, RetryPolicy};
use wiremock::matchers::{any, body_json, header, method, path, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use crate::dispatch::{self, METHODS};
use crate::format::{Scenario, suite_dir};
use crate::matching::Outcome;
use crate::runner::{self, Context};

const FUNCTIONS: &str = "/v1/tenants/acme/namespaces/default/functions";

fn envelope(status: u16, code: &str) -> ResponseTemplate {
    ResponseTemplate::new(status)
        .set_body_json(json!({"error": {"code": code, "message": code, "request_id": "req_t"}}))
}

fn client(server: &MockServer, token: &str, tenant: &str) -> Client {
    Client::builder()
        .base_url(server.uri())
        .tenant(tenant)
        .token(token)
        .retry(
            RetryPolicy::default().with_backoff(Duration::from_millis(1), Duration::from_millis(2)),
        )
        .build()
        .expect("client")
}

/// A context whose principals call the mock server with static tokens named
/// after them.
fn context(server: &MockServer) -> Context {
    let mut principals = BTreeMap::new();
    principals.insert("default".to_owned(), client(server, "default", "acme"));
    principals.insert("reader".to_owned(), client(server, "reader", "acme"));
    principals.insert("throttled".to_owned(), client(server, "throttled", "slow"));
    principals.insert("admin".to_owned(), client(server, "admin", "admin-dev"));
    let mut env = BTreeMap::new();
    env.insert("tenant".to_owned(), "acme".to_owned());
    env.insert("other_tenant".to_owned(), "globex".to_owned());
    env.insert("throttled_tenant".to_owned(), "slow".to_owned());
    env.insert("admin_tenant".to_owned(), "admin-dev".to_owned());
    Context {
        principals,
        env,
        fixtures: suite_dir().join("fixtures"),
    }
}

fn scenario(value: Value) -> Scenario {
    serde_json::from_value(value).expect("scenario")
}

fn function(name: &str) -> Value {
    json!({
        "tenant": "acme", "namespace": "default", "name": name, "runtime": "cs-js",
        "entry": "function.js", "handler": "default", "created_at_ms": 5, "deleted_at_ms": null
    })
}

async fn requests(server: &MockServer) -> Vec<Request> {
    server.received_requests().await.unwrap_or_default()
}

/// The rows of the table of methods of `sdk/conformance/README.md`: each
/// method and its arguments.
fn spec_methods() -> Vec<(String, Vec<String>)> {
    let readme = std::fs::read_to_string(suite_dir().join("README.md")).expect("README.md");
    let section = readme
        .split("\n## Methods\n")
        .nth(1)
        .and_then(|rest| rest.split("\n## ").next())
        .expect("a section ## Methods");
    let mut rows = Vec::new();
    let mut in_table = false;
    for line in section.lines() {
        if line.starts_with("| Method |") {
            in_table = true;
            continue;
        }
        if !in_table {
            continue;
        }
        if !line.starts_with('|') {
            if !rows.is_empty() {
                break;
            }
            continue;
        }
        let cells: Vec<&str> = line.split('|').map(str::trim).collect();
        let Some(name) = cells
            .get(1)
            .and_then(|c| c.strip_prefix('`'))
            .and_then(|c| c.strip_suffix('`'))
        else {
            continue;
        };
        let args = cells
            .get(2)
            .map(|c| {
                c.split(',')
                    .map(|a| a.trim().trim_matches('`').to_owned())
                    .filter(|a| !a.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        rows.push((name.to_owned(), args));
    }
    rows
}

/// A value for an argument, of the kind the suite gives it.
fn dummy(method: &str, arg: &str) -> Value {
    match arg {
        "version" => json!(1),
        "method" => json!("POST"),
        "fixture" => json!("hello"),
        "idempotency_key" => json!("conformance-key-01"),
        "query" => json!({}),
        "config" => json!({}),
        "headers" => json!({"x-conformance": "1"}),
        "body" if method == "invocations.http" => json!("raw body"),
        // One object that every request of the suite reads: each type takes
        // its fields and ignores the others.
        "body" => json!({
            "name": "conf-x", "files": {"function.js": "eA=="}, "draft_id": "drf_1", "version": 1,
            "ref": {"function": "conf-x", "alias": "live"}, "event": {}, "topic": "t",
            "domain": "d", "tasklist": "t", "worker_id": "w", "activity_map": {}
        }),
        _ => json!("conf-x"),
    }
}

#[tokio::test]
async fn every_method_of_the_spec_has_a_call_of_the_sdk() {
    let spec = spec_methods();
    assert!(
        spec.len() >= 61,
        "found {} methods in the README",
        spec.len()
    );
    let names: BTreeSet<&str> = spec.iter().map(|(n, _)| n.as_str()).collect();
    let known: BTreeSet<&str> = METHODS.iter().copied().collect();
    assert_eq!(
        names, known,
        "the methods of the README and of the runner differ"
    );

    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(envelope(404, "CS_NOT_FOUND"))
        .mount(&server)
        .await;
    let client = client(&server, "default", "acme");
    let fixtures = suite_dir().join("fixtures");
    for (name, args) in &spec {
        let mut values = Map::new();
        for arg in args {
            let arg = arg.trim_end_matches('?');
            values.insert(arg.to_owned(), dummy(name, arg));
        }
        let before = requests(&server).await.len();
        let outcome = dispatch::call(&client, name, &values, &fixtures).await;
        assert!(
            matches!(outcome, Outcome::ApiError { status: 404, .. }),
            "{name}: {outcome:?}"
        );
        assert!(
            requests(&server).await.len() > before,
            "{name} sent nothing"
        );
    }
}

/// A step of `functions.deploy` without a function leaves the name to the
/// SDK: the one the manifest of the fixture names, before the directory's.
#[tokio::test]
async fn a_deploy_without_a_function_is_named_by_the_manifest_of_its_fixture() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(envelope(404, "CS_NOT_FOUND"))
        .mount(&server)
        .await;
    let client = client(&server, "default", "acme");
    let mut values = Map::new();
    values.insert("fixture".to_owned(), json!("named"));
    let outcome = dispatch::call(
        &client,
        "functions.deploy",
        &values,
        &suite_dir().join("fixtures"),
    )
    .await;
    assert!(
        matches!(outcome, Outcome::ApiError { status: 404, .. }),
        "{outcome:?}"
    );
    let asked: Vec<String> = requests(&server)
        .await
        .iter()
        .map(|r| format!("{} {}", r.method, r.url.path()))
        .collect();
    assert_eq!(
        asked.first().map(String::as_str),
        Some("GET /v1/tenants/acme/namespaces/default/functions/named-by-manifest"),
        "{asked:?}"
    );
}

#[tokio::test]
async fn every_call_of_the_scenarios_is_a_method_of_the_runner() {
    let suite = crate::format::Suite::load(&suite_dir().join("scenarios.json")).expect("suite");
    for scenario in &suite.scenarios {
        for step in scenario.steps.iter().chain(&scenario.cleanup) {
            assert!(
                METHODS.contains(&step.call.as_str()),
                "{}: {}",
                scenario.name,
                step.call
            );
        }
    }
}

#[tokio::test]
async fn templates_flow_into_calls_and_saves_into_later_steps() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(FUNCTIONS))
        .respond_with(|request: &Request| {
            let body: Value = serde_json::from_slice(&request.body).expect("json");
            ResponseTemplate::new(201)
                .set_body_json(function(body["name"].as_str().unwrap_or_default()))
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "function": function("whatever"), "aliases": [], "latest_version": null
        })))
        .mount(&server)
        .await;

    let ctx = context(&server);
    let result = runner::run(
        &ctx,
        &scenario(json!({
            "name": "flow", "description": "",
            "vars": {"fn": "conf-${run}-flow", "t": "${env.tenant}"},
            "steps": [
                {"call": "functions.create", "args": {"body": {"name": "${fn}"}},
                 "expect": {"result": {"name": "${fn}", "tenant": "${t}", "created_at_ms": {"$type": "integer", "$gte": 1}}},
                 "save": {"made": "name", "whole": ".", "created": "created_at_ms"}},
                {"call": "functions.get", "args": {"function": "${made}"}},
                {"call": "functions.create", "args": {"body": "${whole}"},
                 "expect": {"result": {"created_at_ms": "${created}"}}}
            ]
        })),
    )
    .await;
    assert_eq!(result, Ok(()));
    let sent = requests(&server).await;
    assert_eq!(sent.len(), 3);
    let first: Value = serde_json::from_slice(&sent[0].body).expect("json");
    let name = first["name"].as_str().expect("name").to_owned();
    assert!(
        name.starts_with("conf-")
            && name.ends_with("-flow")
            && name.len() == "conf--flow".len() + 8,
        "{name}"
    );
    assert_eq!(sent[1].url.path(), format!("{FUNCTIONS}/{name}"));
    // The whole result saved by "." went back as an object: the fields of
    // the request that it has.
    let third: Value = serde_json::from_slice(&sent[2].body).expect("json");
    assert_eq!(
        third,
        json!({"name": name, "runtime": "cs-js", "entry": "function.js", "handler": "default"})
    );
}

#[tokio::test]
async fn a_step_calls_as_its_principal_for_its_tenant_and_namespace() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/tenants/globex/namespaces/conf-ns/functions/f1"))
        .and(header("authorization", "Bearer reader"))
        .respond_with(envelope(403, "CS_AUTHZ_RESOURCE_MISMATCH"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/tenants/slow/namespaces/other/functions/f1"))
        .and(header("authorization", "Bearer throttled"))
        .respond_with(envelope(404, "CS_NOT_FOUND"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/tenants/admin-dev/signing-keys/active"))
        .and(header("authorization", "Bearer admin"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "kid": "k1", "algorithm": "ed25519", "public_key": "AAEC", "created_at_ms": 1
        })))
        .expect(1)
        .mount(&server)
        .await;
    let result = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "who", "description": "", "namespace": "conf-ns",
            "steps": [
                {"call": "functions.get", "as": "reader", "tenant": "${env.other_tenant}",
                 "args": {"function": "f1"},
                 "expect": {"error": {"status": 403, "code": "CS_AUTHZ_RESOURCE_MISMATCH", "retry_after": "absent"}}},
                {"call": "functions.get", "as": "throttled", "namespace": "other",
                 "args": {"function": "f1"},
                 "expect": {"error": {"status": 404}}},
                {"call": "signingKeys.active", "as": "admin",
                 "expect": {"result": {"kid": "k1", "public_key": "AAEC", "private_key": null, "revoked_at_ms": null}}}
            ]
        })),
    )
    .await;
    assert_eq!(result, Ok(()));
}

#[tokio::test]
async fn generators_fill_the_arguments() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/info"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "version": "v9", "api_version": "v1",
            "limits": {"max_bundle_bytes": 10, "max_request_body_bytes": 1, "max_web_body_bytes": 1,
                       "max_timeout_ms": 1, "max_memory_mb": 1, "max_concurrency": 1, "draft_ttl_seconds": 1},
            "features": {"runtimes": ["cs-js"], "cadence": false, "signing_required": false}
        })))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(envelope(413, "CS_BUNDLE_TOO_LARGE"))
        .mount(&server)
        .await;
    let result = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "gen", "description": "",
            "steps": [
                {"call": "info.get", "save": {"max": "limits.max_bundle_bytes"}},
                {"call": "functions.uploadDraft",
                 "args": {"function": "big", "body": {"files": {"function.js": {"$base64_fill": {"bytes": "${max}", "plus": 1}}}}},
                 "expect": {"error": {"status": 413, "code": "CS_BUNDLE_TOO_LARGE"}}},
                {"call": "functions.uploadDraft",
                 "args": {"function": "fixture", "body": {"files": {"$fixture_files": "hello"}}},
                 "expect": {"error": {"status": 413}}}
            ]
        })),
    )
    .await;
    assert_eq!(result, Ok(()));
    let sent = requests(&server).await;
    let fill: Value = serde_json::from_slice(&sent[1].body).expect("json");
    let bytes = STANDARD
        .decode(fill["files"]["function.js"].as_str().expect("base64"))
        .expect("base64");
    assert_eq!(bytes, vec![b'a'; 11]);
    let files: Value = serde_json::from_slice(&sent[2].body).expect("json");
    let names: BTreeSet<&str> = files["files"]
        .as_object()
        .expect("files")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(names, BTreeSet::from(["function.js", "manifest.json"]));
}

#[tokio::test]
async fn eventually_tries_again_until_the_outcome_meets_the_expectation() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(envelope(404, "CS_NOT_FOUND"))
        .up_to_n_times(2)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "chunks": ["[info] one"], "cursor": "1", "next_cursor": "", "truncated": false
        })))
        .with_priority(2)
        .mount(&server)
        .await;
    let started = Instant::now();
    let result = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "later", "description": "",
            "steps": [{"call": "logs.listPage", "args": {"activation_id": "a1"},
                       "eventually": {"timeout_ms": 5000, "interval_ms": 100},
                       "expect": {"result": {"chunks": [{"$contains": "one"}]}}}]
        })),
    )
    .await;
    assert_eq!(result, Ok(()));
    assert_eq!(requests(&server).await.len(), 3);
    assert!(started.elapsed() >= Duration::from_millis(200));
}

#[tokio::test]
async fn eventually_gives_up_with_the_last_outcome() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(envelope(404, "CS_NOT_FOUND"))
        .mount(&server)
        .await;
    let started = Instant::now();
    let why = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "never", "description": "",
            "steps": [{"name": "wait for it", "call": "activations.get", "args": {"activation_id": "a1"},
                       "eventually": {"timeout_ms": 300, "interval_ms": 50}}]
        })),
    )
    .await
    .expect_err("never a result");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert!(
        why.starts_with("step 1 (activations.get \"wait for it\")"),
        "{why}"
    );
    assert!(why.contains("404 CS_NOT_FOUND"), "{why}");
    assert!(requests(&server).await.len() >= 3);
}

#[tokio::test]
async fn an_attempt_longer_than_the_timeout_is_a_failure() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"status": "ok"}))
                .set_delay(Duration::from_millis(500)),
        )
        .mount(&server)
        .await;
    let why = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "slow", "description": "",
            "steps": [{"call": "health.live", "timeout_ms": 100}]
        })),
    )
    .await
    .expect_err("too slow");
    assert!(why.contains("longer than 100 ms"), "{why}");
}

#[tokio::test]
async fn the_steps_stop_at_the_first_failure_and_the_cleanup_runs_anyway() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(201).set_body_json(function("made")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(envelope(500, "CS_INTERNAL"))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(envelope(404, "CS_NOT_FOUND"))
        .mount(&server)
        .await;
    let why = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "stop", "description": "",
            "steps": [
                {"call": "functions.create", "args": {"body": {"name": "made"}}, "save": {"fn": "name"}},
                {"call": "functions.get", "args": {"function": "${fn}"}},
                {"call": "functions.get", "args": {"function": "never-asked"}, "save": {"never": "function.name"}}
            ],
            "cleanup": [
                {"call": "functions.delete", "args": {"function": "${fn}"}},
                {"call": "functions.delete", "args": {"function": "${never}"}}
            ]
        })),
    )
    .await
    .expect_err("the second step fails");
    assert!(why.starts_with("step 2 (functions.get)"), "{why}");
    assert!(why.contains("500 CS_INTERNAL"), "{why}");
    let sent: Vec<String> = requests(&server)
        .await
        .iter()
        .map(|r| format!("{} {}", r.method, r.url.path()))
        .collect();
    // The third step did not run; the cleanup deleted what was saved, which
    // was gone (404), and skipped what was not.
    assert_eq!(
        sent,
        [
            format!("POST {FUNCTIONS}"),
            format!("GET {FUNCTIONS}/made"),
            format!("DELETE {FUNCTIONS}/made"),
        ]
    );
}

#[tokio::test]
async fn a_cleanup_that_fails_fails_a_scenario_that_passed_and_is_reported_after_one_that_failed() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/healthz"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status": "ok"})))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(envelope(403, "CS_AUTHZ_DENIED"))
        .mount(&server)
        .await;
    let passing = json!({
        "name": "dirty", "description": "",
        "steps": [{"call": "health.live", "expect": {"result": {"status": "ok"}}}],
        "cleanup": [{"call": "schedules.delete", "args": {"name": "nightly"}}]
    });
    let why = runner::run(&context(&server), &scenario(passing))
        .await
        .expect_err("cleanup failed");
    assert!(
        why.starts_with("cleanup step 1 (schedules.delete)"),
        "{why}"
    );
    assert!(why.contains("403 CS_AUTHZ_DENIED"), "{why}");

    let failing = json!({
        "name": "dirty", "description": "",
        "steps": [{"call": "health.live", "expect": {"result": {"status": "down"}}}],
        "cleanup": [{"call": "schedules.delete", "args": {"name": "nightly"}}]
    });
    let why = runner::run(&context(&server), &scenario(failing))
        .await
        .expect_err("step failed");
    assert!(why.starts_with("step 1 (health.live)"), "{why}");
    assert!(why.contains("; and cleanup step 1"), "{why}");
}

#[tokio::test]
async fn a_save_that_leads_nowhere_and_a_var_of_another_var_fail() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status": "ok"})))
        .mount(&server)
        .await;
    let why = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "nowhere", "description": "",
            "steps": [{"call": "health.live", "save": {"x": "status.deeper"}}]
        })),
    )
    .await
    .expect_err("no such path");
    assert!(why.contains("leads nowhere"), "{why}");

    let why = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "vars", "description": "",
            "vars": {"a": "x", "b": "${a}"},
            "steps": [{"call": "health.live"}]
        })),
    )
    .await
    .expect_err("vars use run and env only");
    assert!(why.starts_with("vars.b"), "{why}");
    assert_eq!(requests(&server).await.len(), 1);
}

#[tokio::test]
async fn the_gateway_answers_as_status_headers_and_body() {
    let control = MockServer::start().await;
    let gateway = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/web/acme/default/hello/live/a/b"))
        .and(query_param("q", "1"))
        .and(header("x-trace", "t1"))
        .and(header("idempotency-key", "web-key-0001"))
        .respond_with(|request: &Request| {
            assert_eq!(request.body, b"ping");
            ResponseTemplate::new(418)
                .append_header("x-many", "a")
                .append_header("x-many", "b")
                .set_body_string("pong")
        })
        .mount(&gateway)
        .await;
    Mock::given(method("GET"))
        .respond_with(envelope(429, "CS_RATE_LIMITED").insert_header("retry-after", "120"))
        .mount(&gateway)
        .await;
    let client = Client::builder()
        .base_url(control.uri())
        .gateway_url(gateway.uri())
        .tenant("acme")
        .token("default")
        .build()
        .expect("client");
    let fixtures = suite_dir().join("fixtures");
    let args = json!({
        "function": "hello", "ref": "live", "method": "POST", "subpath": "a/b",
        "query": {"q": 1}, "headers": {"X-Trace": "t1"}, "body": "ping",
        "idempotency_key": "web-key-0001"
    });
    let outcome = dispatch::call(
        &client,
        "invocations.http",
        args.as_object().expect("args"),
        &fixtures,
    )
    .await;
    let Outcome::Result(result) = outcome else {
        panic!("not a result: {outcome:?}");
    };
    assert_eq!(result["status"], json!(418));
    assert_eq!(result["headers"]["x-many"], json!("a, b"));
    assert_eq!(result["body"], json!("pong"));

    let args = json!({"function": "hello", "ref": "1", "method": "GET"});
    let outcome = dispatch::call(
        &client,
        "invocations.http",
        args.as_object().expect("args"),
        &fixtures,
    )
    .await;
    assert_eq!(
        outcome,
        Outcome::ApiError {
            status: 429,
            code: "CS_RATE_LIMITED".into(),
            retry_after: Some(Duration::from_secs(120)),
        }
    );
    assert_eq!(requests(&control).await.len(), 0);
}

#[tokio::test]
async fn invocations_take_their_body_without_a_mode() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_json(
            json!({"ref": {"alias": "live"}, "mode": "async", "event": {"name": "x"}}),
        ))
        .respond_with(
            ResponseTemplate::new(202)
                .set_body_json(json!({"activation_id": "a1", "status": "queued"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let result = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "async", "description": "",
            "steps": [
                {"call": "invocations.async",
                 "args": {"function": "f", "body": {"ref": {"alias": "live"}, "event": {"name": "x"}}},
                 "expect": {"result": {"activation_id": {"$type": "string", "$not": ""}, "status": "queued"}}},
                {"call": "invocations.sync",
                 "args": {"function": "f", "body": {"ref": {"alias": "live"}, "mode": "async"}},
                 "expect": {"error": {"status": 400}}}
            ]
        })),
    )
    .await
    .expect_err("a mode in the body is the runner's failure");
    assert!(why_is(&result, "step 2"), "{result}");
    assert!(
        result.contains("the mode is the method's to set"),
        "{result}"
    );
}

fn why_is(why: &str, prefix: &str) -> bool {
    why.starts_with(prefix)
}

#[tokio::test]
async fn logs_list_gives_lines_and_sbom_its_document() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/tenants/acme/activations/a1/logs"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            "{\"offset\":0,\"line\":\"[info] one\"}\n{\"eof\":true,\"next_cursor\":\"1\",\"truncated\":false}\n",
            "application/x-ndjson",
        ))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("{FUNCTIONS}/f/versions/1/sbom")))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            r#"{"bomFormat":"CycloneDX","specVersion":"1.5"}"#,
            "application/vnd.cyclonedx+json",
        ))
        .mount(&server)
        .await;
    let result = runner::run(
        &context(&server),
        &scenario(json!({
            "name": "reads", "description": "",
            "steps": [
                {"call": "logs.list", "args": {"activation_id": "a1"},
                 "expect": {"result": ["[info] one"], "list": {"count": 1}}},
                {"call": "logs.follow", "args": {"activation_id": "a1"},
                 "expect": {"result": [{"offset": 0, "line": {"$contains": "one"}}]}},
                {"call": "versions.sbom", "args": {"function": "f", "version": 1},
                 "expect": {"result": {"bomFormat": "CycloneDX"}}}
            ]
        })),
    )
    .await;
    assert_eq!(result, Ok(()));
}

#[test]
fn the_environment_names_every_variable_that_is_missing() {
    let why = Context::from_env(|name| (name == "SOUS_STACK_TENANT").then(|| "acme".to_owned()))
        .err()
        .expect("missing variables");
    for name in [
        "SOUS_CONFORMANCE_BASE_URL",
        "SOUS_CONFORMANCE_GATEWAY_URL",
        "SOUS_STACK_LOGIN_CREDENTIAL",
        "SOUS_STACK_READER_CREDENTIAL",
        "SOUS_STACK_OTHER_TENANT",
        "SOUS_STACK_THROTTLED_TENANT",
        "SOUS_STACK_THROTTLED_CREDENTIAL",
        "SOUS_STACK_ADMIN_TENANT",
        "SOUS_STACK_ADMIN_CREDENTIAL",
    ] {
        assert!(why.contains(name), "{why}");
    }
    assert!(!why.contains("SOUS_STACK_TENANT,"), "{why}");

    let ctx = Context::from_env(|name| match name {
        "SOUS_CONFORMANCE_BASE_URL" => Some("http://127.0.0.1:8080".into()),
        "SOUS_CONFORMANCE_GATEWAY_URL" => Some("http://127.0.0.1:8081".into()),
        "SOUS_STACK_TENANT" => Some("acme".into()),
        "SOUS_STACK_OTHER_TENANT" => Some("globex".into()),
        "SOUS_STACK_THROTTLED_TENANT" => Some("slow".into()),
        "SOUS_STACK_ADMIN_TENANT" => Some("admin-dev".into()),
        n if n.ends_with("_CREDENTIAL") => Some("key".into()),
        _ => None,
    })
    .expect("context");
    assert_eq!(ctx.principals["throttled"].tenant(), "slow");
    assert_eq!(ctx.principals["reader"].tenant(), "acme");
    assert_eq!(ctx.principals["admin"].tenant(), "admin-dev");
    assert_eq!(
        ctx.principals["default"].gateway_url().as_str(),
        "http://127.0.0.1:8081/"
    );
    assert_eq!(ctx.env["other_tenant"], "globex");
    assert_eq!(ctx.env["admin_tenant"], "admin-dev");
    assert_eq!(ctx.fixtures, suite_dir().join("fixtures"));

    // SOUS_CONFORMANCE_FIXTURES names the fixtures when it is set.
    let ctx = Context::from_env(|name| match name {
        "SOUS_CONFORMANCE_BASE_URL" => Some("http://127.0.0.1:8080".into()),
        "SOUS_CONFORMANCE_GATEWAY_URL" => Some("http://127.0.0.1:8081".into()),
        "SOUS_CONFORMANCE_FIXTURES" => Some("/srv/suite/fixtures".into()),
        n if n.ends_with("_TENANT") => Some("acme".into()),
        n if n.ends_with("_CREDENTIAL") => Some("key".into()),
        _ => None,
    })
    .expect("context");
    assert_eq!(
        ctx.fixtures,
        std::path::PathBuf::from("/srv/suite/fixtures")
    );
}
