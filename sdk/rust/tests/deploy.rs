//! `deploy` reads a function directory and creates, uploads, and publishes
//! naming the alias, as `cs` does; `upload_draft` takes files or an archive.

mod common;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use common::*;
use serde_json::{Value, json};
use sous_client::services::{DeployOptions, DraftUpload};
use sous_client::signing::SignRequest;
use sous_client::types::{ErrorCode, VersionAuthz, VersionConfig};
use sous_client::{Bytes, Error};
use wiremock::matchers::{body_json, header, method, path, path_regex};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const FUNCTIONS: &str = "/v1/tenants/acme/namespaces/default/functions";
const HELLO: &str = "/v1/tenants/acme/namespaces/default/functions/hello";

/// A directory of its own under the system's temporary directory.
struct TempDir(PathBuf);

impl TempDir {
    fn new(files: &[(&str, &[u8])]) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "sous-client-deploy-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        for (name, bytes) in files {
            let file = dir.join(name);
            std::fs::create_dir_all(file.parent().expect("parent")).expect("mkdir");
            std::fs::write(file, bytes).expect("write");
        }
        TempDir(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const MANIFEST: &str = r#"{
  "name": "hello",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 0 },
  "capabilities": { "kv": { "prefixes": [], "ops": [] }, "codeq": { "publishTopics": [] }, "http": { "allowHosts": [], "timeoutMs": 1500 } },
  "imports": { "greet": { "path": "lib/greet.js" }, "zod": { "url": "https://mirror.example/zod.js" } }
}"#;

/// A manifest without imports, which a deploy can sign.
const PLAIN_MANIFEST: &str = r#"{
  "name": "hello",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 4 },
  "capabilities": { "kv": { "prefixes": ["ctr:"], "ops": ["get"] }, "codeq": { "publishTopics": [] }, "http": { "allowHosts": [], "timeoutMs": 1500 } }
}"#;

const CODE: &[u8] = b"export default async () => ({ statusCode: 200, body: 'hi' });\n";
const LIB: &[u8] = b"export const greet = (n) => `hi ${n}`;\n";

/// The configuration a deploy of `MANIFEST` sends: its limits and
/// capabilities, with a timeout and the roles that may run it over HTTP.
fn full_config(timeout_ms: i64, http_roles: Value) -> Value {
    json!({
        "timeout_ms": timeout_ms, "memory_mb": 64, "max_concurrency": 0,
        "env": {}, "secrets": [],
        "authz": {"invoke_http_roles": http_roles, "invoke_schedule_roles": [], "invoke_cadence_roles": []},
        "capabilities": {
            "kv": {"prefixes": [], "ops": []},
            "codeq": {"publish_topics": []},
            "http": {"allow_hosts": [], "timeout_ms": 1500}
        }
    })
}

fn decoded(files: &Value, name: &str) -> Vec<u8> {
    STANDARD
        .decode(
            files[name]
                .as_str()
                .unwrap_or_else(|| panic!("no {name} in {files}")),
        )
        .expect("base64")
}

/// A control plane that takes the upload of the files of `function_dir` and
/// their publish. It answers a `setAlias` too, which a deploy does not send,
/// so that a test can tell what one sent.
async fn upload_and_publish(server: &MockServer) {
    Mock::given(method("PUT"))
        .and(path(format!("{HELLO}/draft")))
        .and(header("content-type", "application/json"))
        .respond_with(|request: &Request| {
            let body: Value = serde_json::from_slice(&request.body).expect("json");
            let files = &body["files"];
            assert_eq!(files.as_object().map(|f| f.len()), Some(3), "{files}");
            assert_eq!(decoded(files, "manifest.json"), MANIFEST.as_bytes());
            assert_eq!(decoded(files, "function.js"), CODE);
            assert_eq!(decoded(files, "lib/greet.js"), LIB);
            ResponseTemplate::new(200).set_body_json(json!({
                "draft_id": "drf_1", "sha256": "ab", "size_bytes": 99, "expires_at_ms": 5
            }))
        })
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!("{HELLO}/versions")))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "version": 7, "sha256": "cd", "published_at_ms": 6
        })))
        .expect(1)
        .mount(server)
        .await;
    Mock::given(method("PUT"))
        .and(path(format!("{HELLO}/aliases/prod")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "alias": "prod", "version": 7, "updated_at_ms": 8
        })))
        .mount(server)
        .await;
}

/// The requests the server received, each as its method and path.
async fn sent(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| format!("{} {}", r.method, r.url.path()))
        .collect()
}

/// The body of the publish the server received.
async fn publish_body(server: &MockServer) -> Value {
    let requests = server.received_requests().await.unwrap_or_default();
    let publish = requests
        .iter()
        .find(|r| r.method.as_str() == "POST" && r.url.path() == format!("{HELLO}/versions"))
        .expect("a publish");
    serde_json::from_slice(&publish.body).expect("json")
}

fn function_dir() -> TempDir {
    TempDir::new(&[
        ("manifest.json", MANIFEST.as_bytes()),
        ("function.js", CODE),
        ("lib/greet.js", LIB),
        ("README.md", b"not part of the bundle"),
    ])
}

/// The publish names the alias, as in the Go SDK: the server writes the
/// version and points the alias at it in one operation, so a deploy does
/// both or neither. Nothing follows the publish.
#[tokio::test]
async fn deploy_creates_a_missing_function_then_uploads_and_publishes_naming_the_alias() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(HELLO))
        .respond_with(
            ResponseTemplate::new(404)
                .set_body_json(envelope("CS_NOT_FOUND", "function not found")),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(FUNCTIONS))
        .and(body_json(json!({
            "name": "hello", "runtime": "cs-js", "entry": "function.js", "handler": "default"
        })))
        .respond_with(ResponseTemplate::new(201).set_body_json(function("hello")))
        .expect(1)
        .mount(&server)
        .await;
    upload_and_publish(&server).await;

    let dir = function_dir();
    let deployed = client(&server)
        .functions()
        .deploy(dir.path(), DeployOptions::with_alias("prod"))
        .await
        .expect("deployed");
    assert!(deployed.created);
    assert_eq!(deployed.function.name, "hello");
    assert_eq!(deployed.draft.draft_id, "drf_1");
    assert_eq!(deployed.version.version, 7);
    assert_eq!(
        sent(&server).await,
        [
            format!("GET {HELLO}"),
            format!("POST {FUNCTIONS}"),
            format!("PUT {HELLO}/draft"),
            format!("POST {HELLO}/versions"),
        ]
    );
    // The whole configuration, every field explicit: the manifest's limits,
    // maxConcurrency 0 included, and its capabilities; and the alias.
    assert_eq!(
        publish_body(&server).await,
        json!({"draft_id": "drf_1", "config": full_config(3000, json!([])), "alias": "prod"})
    );
    // The alias the publish pointed at the version.
    let alias = deployed.alias.expect("an alias");
    assert_eq!(
        (alias.alias.as_str(), alias.version, alias.updated_at_ms),
        ("prod", 7, 6)
    );
}

#[tokio::test]
async fn deploy_keeps_a_function_that_exists_and_the_config_of_the_options() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(HELLO))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "function": function("hello"), "aliases": [], "latest_version": null
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(FUNCTIONS))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    upload_and_publish(&server).await;

    let dir = function_dir();
    let options = DeployOptions {
        alias: Some("prod".into()),
        config: VersionConfig {
            timeout_ms: Some(9000),
            authz: Some(VersionAuthz {
                invoke_http_roles: Some(vec!["role:app".into()]),
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    let deployed = client(&server)
        .functions()
        .deploy(dir.path(), options)
        .await
        .expect("deployed");
    assert!(!deployed.created);
    assert_eq!(
        publish_body(&server).await,
        json!({"draft_id": "drf_1", "config": full_config(9000, json!(["role:app"])), "alias": "prod"})
    );
}

/// A function is missing when the server says so with `CS_NOT_FOUND`, as in
/// the Go SDK. A 404 of another code, such as the plain answer of a server
/// that does not have the route, is no missing function: the deploy ends
/// with it, and creates nothing.
#[tokio::test]
async fn deploy_creates_a_function_only_when_the_server_says_it_is_missing() {
    for answer in [
        ResponseTemplate::new(404).set_body_raw("404 page not found\n", "text/plain"),
        ResponseTemplate::new(404).set_body_json(json!({"message": "no route"})),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(HELLO))
            .respond_with(answer)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(FUNCTIONS))
            .respond_with(ResponseTemplate::new(201).set_body_json(function("hello")))
            .mount(&server)
            .await;
        let dir = plain_dir();
        let err = client(&server)
            .functions()
            .deploy(dir.path(), DeployOptions::default())
            .await
            .expect_err("a 404 that is no missing function");
        let sent: Vec<String> = server
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .map(|r| format!("{} {}", r.method, r.url.path()))
            .collect();
        assert_eq!(sent, [format!("GET {HELLO}")], "{err:?}");
        assert_eq!(err.status(), Some(404), "{err:?}");
        assert_eq!(err.code(), Some(&ErrorCode::Internal), "{err:?}");
    }
}

/// A control plane that has every function, of the runtime given, and
/// answers each step of a deploy of it.
async fn every_function(server: &MockServer, runtime: &'static str) {
    Mock::given(method("GET"))
        .and(path_regex(format!("^{FUNCTIONS}/[^/]+$")))
        .respond_with(move |request: &Request| {
            let name = request.url.path().rsplit('/').next().unwrap_or_default();
            let mut function = function(name);
            function["runtime"] = json!(runtime);
            ResponseTemplate::new(200).set_body_json(json!({
                "function": function, "aliases": [], "latest_version": null
            }))
        })
        .mount(server)
        .await;
    Mock::given(method("PUT"))
        .and(path_regex(format!("^{FUNCTIONS}/[^/]+/draft$")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "draft_id": "drf_1", "sha256": "ab", "size_bytes": 9, "expires_at_ms": 5
        })))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex(format!("^{FUNCTIONS}/[^/]+/versions$")))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "version": 7, "sha256": "cd", "published_at_ms": 6
        })))
        .mount(server)
        .await;
}

/// A deploy names the function as its options do, or else as the manifest
/// does, or else by the base name of the directory.
#[tokio::test]
async fn deploy_names_the_function_as_its_options_its_manifest_or_its_directory() {
    let server = MockServer::start().await;
    every_function(&server, "cs-js").await;
    let client = client(&server);
    // The function a deploy of a directory named from-directory, with this
    // manifest, publishes.
    let deployed = async |manifest: &str, name: Option<&str>, inside: &str| {
        let parent = TempDir::new(&[
            ("from-directory/manifest.json", manifest.as_bytes()),
            ("from-directory/function.js", b"x"),
            ("from-directory/lib/notes.txt", b"x"),
        ]);
        let options = DeployOptions {
            name: name.map(str::to_owned),
            ..Default::default()
        };
        client
            .functions()
            .deploy(parent.path().join("from-directory").join(inside), options)
            .await
            .map(|deployed| deployed.function.name)
    };
    for (manifest, name, inside, want) in [
        (
            r#"{"name":"from-manifest"}"#,
            Some("from-options"),
            "",
            "from-options",
        ),
        (r#"{"name":"from-manifest"}"#, None, "", "from-manifest"),
        ("{}", None, "", "from-directory"),
        // An empty name in the options is none.
        (r#"{"name":"from-manifest"}"#, Some(""), "", "from-manifest"),
        // A blank name in the manifest is none, and so is null.
        (r#"{"name":"  "}"#, None, "", "from-directory"),
        (r#"{"name":null}"#, None, "", "from-directory"),
        // The base name is that of the absolute path.
        ("{}", None, "lib/..", "from-directory"),
    ] {
        let got = deployed(manifest, name, inside).await;
        assert_eq!(
            got.as_deref().map_err(ToString::to_string),
            Ok(want),
            "{manifest} with the name {name:?} of the options"
        );
    }
    let before = count(&server).await;
    let err = deployed(r#"{"name":5}"#, None, "")
        .await
        .expect_err("a name that is not a string");
    assert!(matches!(err, Error::Manifest { .. }), "{err:?}");
    assert_eq!(count(&server).await, before);
}

/// The server takes a file of a bundle only under a clean relative path, and
/// reads an import by its path as the manifest writes it. An import whose
/// path is no such name is refused before anything is sent, in the words the
/// three SDKs share.
#[tokio::test]
async fn deploy_refuses_an_import_that_is_no_clean_relative_path() {
    let server = MockServer::start().await;
    every_function(&server, "cs-js").await;
    let client = client(&server);
    for path in [
        "./lib/x.js",
        "lib/../lib/x.js",
        "../secret.js",
        "/etc/hosts",
        "lib//x.js",
        "lib/./x.js",
        "lib\\x.js",
        "lib/",
    ] {
        let manifest = json!({"name": "hello", "imports": {"util": {"path": path}}}).to_string();
        let dir = TempDir::new(&[
            ("manifest.json", manifest.as_bytes()),
            ("function.js", b"x"),
            ("lib/x.js", b"x"),
        ]);
        let err = client
            .functions()
            .deploy(dir.path(), DeployOptions::default())
            .await
            .expect_err("an import that is no clean relative path");
        let want = format!(
            "the import \"util\" names {path:?}, which is not a clean relative path inside \
             the function directory: the server refuses such a file name"
        );
        assert!(
            matches!(&err, Error::Manifest { reason, .. } if *reason == want),
            "{path}: {err:?}"
        );
    }
    assert_eq!(count(&server).await, 0);

    // A blank path names no file, as on the server.
    let dir = TempDir::new(&[
        (
            "manifest.json",
            br#"{"name":"hello","imports":{"zod":{"path":"  ","url":"https://mirror.example/zod.js"}}}"#,
        ),
        ("function.js", b"x"),
    ]);
    client
        .functions()
        .deploy(dir.path(), DeployOptions::default())
        .await
        .expect("an import with a blank path");
}

/// No file of the bundle is read through a symbolic link that leads out of
/// the directory: the function of a repository from somewhere else would send
/// a file of this machine as its code.
#[cfg(unix)]
#[tokio::test]
async fn deploy_reads_no_file_through_a_link_out_of_the_directory() {
    use std::os::unix::fs::symlink;

    let server = MockServer::start().await;
    every_function(&server, "cs-js").await;
    let client = client(&server);
    let outside = TempDir::new(&[
        ("secret.js", b"a file of this machine"),
        ("manifest.json", br#"{"name":"hello"}"#),
        ("lib/secret.js", b"a file of this machine"),
    ]);
    let refused = async |dir: &TempDir, file: &str| {
        let err = client
            .functions()
            .deploy(dir.path(), DeployOptions::default())
            .await
            .expect_err("a link out of the directory");
        assert!(
            matches!(&err, Error::Io { path, source }
                if path.ends_with(file) && source.kind() == std::io::ErrorKind::InvalidInput),
            "{file}: {err:?}"
        );
    };

    let entry = TempDir::new(&[("manifest.json", br#"{"name":"hello"}"#)]);
    symlink(
        outside.path().join("secret.js"),
        entry.path().join("function.js"),
    )
    .expect("link");
    refused(&entry, "function.js").await;

    let manifest = TempDir::new(&[("function.js", b"x")]);
    symlink(
        outside.path().join("manifest.json"),
        manifest.path().join("manifest.json"),
    )
    .expect("link");
    refused(&manifest, "manifest.json").await;

    let on_the_way = TempDir::new(&[
        (
            "manifest.json",
            br#"{"name":"hello","imports":{"s":{"path":"lib/secret.js"}}}"#,
        ),
        ("function.js", b"x"),
    ]);
    symlink(outside.path().join("lib"), on_the_way.path().join("lib")).expect("link");
    refused(&on_the_way, "lib/secret.js").await;
    assert_eq!(count(&server).await, 0);

    // A link that stays inside is followed, and so is a directory that is
    // itself a link.
    let inside = TempDir::new(&[
        ("manifest.json", br#"{"name":"hello"}"#),
        ("src/function.js", b"inside"),
    ]);
    symlink("src/function.js", inside.path().join("function.js")).expect("link");
    let via_link = outside.path().join("current");
    symlink(inside.path(), &via_link).expect("link");
    for dir in [inside.path(), via_link.as_path()] {
        client
            .functions()
            .deploy(dir, DeployOptions::default())
            .await
            .expect("a link inside the directory");
    }
    let uploads: Vec<Value> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| r.method.as_str() == "PUT")
        .map(|r| serde_json::from_slice(&r.body).expect("json"))
        .collect();
    assert_eq!(uploads.len(), 2);
    for upload in uploads {
        assert_eq!(decoded(&upload["files"], "function.js"), b"inside");
    }
}

/// A symbolic link whose target is an absolute path is refused wherever it
/// leads, inside the directory too, as the Go SDK refuses it: of the file,
/// of a directory on the way to it, or met through another link. A link with
/// a relative target that stays inside is the way to share a file.
#[cfg(unix)]
#[tokio::test]
async fn deploy_refuses_a_link_whose_target_is_an_absolute_path() {
    use std::os::unix::fs::symlink;

    let server = MockServer::start().await;
    every_function(&server, "cs-js").await;
    let client = client(&server);
    let refused = async |dir: &TempDir, file: &str| {
        let outcome = client
            .functions()
            .deploy(dir.path(), DeployOptions::default())
            .await;
        assert!(
            matches!(&outcome, Err(Error::Io { path, source })
                if path.ends_with(file) && source.kind() == std::io::ErrorKind::InvalidInput),
            "{file}: {outcome:?}"
        );
    };

    let entry = TempDir::new(&[
        ("manifest.json", br#"{"name":"hello"}"#),
        ("src/function.js", b"inside"),
    ]);
    symlink(
        entry.path().join("src/function.js"),
        entry.path().join("function.js"),
    )
    .expect("link");
    refused(&entry, "function.js").await;

    let on_the_way = TempDir::new(&[
        (
            "manifest.json",
            br#"{"name":"hello","imports":{"g":{"path":"lib/greet.js"}}}"#,
        ),
        ("function.js", b"x"),
        ("vendor/greet.js", b"inside"),
    ]);
    symlink(
        on_the_way.path().join("vendor"),
        on_the_way.path().join("lib"),
    )
    .expect("link");
    refused(&on_the_way, "lib/greet.js").await;

    let through = TempDir::new(&[
        ("manifest.json", br#"{"name":"hello"}"#),
        ("src/function.js", b"inside"),
    ]);
    symlink(through.path().join("src"), through.path().join("absolute")).expect("link");
    symlink("absolute/function.js", through.path().join("function.js")).expect("link");
    refused(&through, "function.js").await;
    assert_eq!(count(&server).await, 0);

    // A relative target that climbs and comes down again inside is followed.
    let relative = TempDir::new(&[
        (
            "manifest.json",
            br#"{"name":"hello","imports":{"g":{"path":"lib/greet.js"}}}"#,
        ),
        ("function.js", b"x"),
        ("vendor/greet.js", b"inside"),
    ]);
    std::fs::create_dir(relative.path().join("lib")).expect("mkdir");
    symlink("../vendor/greet.js", relative.path().join("lib/greet.js")).expect("link");
    client
        .functions()
        .deploy(relative.path(), DeployOptions::default())
        .await
        .expect("a relative link inside the directory");
}

/// The deploy reads each capability of the manifest by its type, as the Go
/// and TypeScript deploys do: lists of strings, and a whole number for
/// `http.timeoutMs`. A member, a group or the capabilities of another type,
/// or a list with a null item, is refused before anything is sent, naming
/// the member.
#[tokio::test]
async fn deploy_reads_each_capability_of_the_manifest_by_its_type() {
    let server = MockServer::start().await;
    every_function(&server, "cs-js").await;
    let client = client(&server);
    let deployed = async |capabilities: Value| {
        let manifest = json!({"name": "hello", "capabilities": capabilities}).to_string();
        let dir = TempDir::new(&[
            ("manifest.json", manifest.as_bytes()),
            ("function.js", b"x"),
        ]);
        client
            .functions()
            .deploy(dir.path(), DeployOptions::default())
            .await
    };
    let mut not_refused = Vec::new();
    for (capabilities, member) in [
        (
            json!({"kv": {"prefixes": ["a/", null]}}),
            "capabilities.kv.prefixes",
        ),
        (json!({"kv": {"ops": 5}}), "capabilities.kv.ops"),
        (
            json!({"http": {"timeoutMs": "x"}}),
            "capabilities.http.timeoutMs",
        ),
        (
            json!({"http": {"timeoutMs": 1.5}}),
            "capabilities.http.timeoutMs",
        ),
        (
            json!({"http": {"allowHosts": "a.example"}}),
            "capabilities.http.allowHosts",
        ),
        (
            json!({"codeq": {"publishTopics": [true]}}),
            "capabilities.codeq.publishTopics",
        ),
        (
            json!({"invoke": {"functions": [1]}}),
            "capabilities.invoke.functions",
        ),
        (json!({"kv": ["a/"]}), "capabilities.kv"),
        (json!("all"), "capabilities"),
    ] {
        match deployed(capabilities.clone()).await {
            Err(Error::Manifest { reason, .. }) if reason.starts_with(&format!("{member} ")) => {}
            Ok(_) => not_refused.push(format!("{capabilities} was deployed")),
            Err(err) => not_refused.push(format!("{capabilities}: {err}")),
        }
    }
    assert!(not_refused.is_empty(), "{not_refused:#?}");
    assert_eq!(count(&server).await, 0);

    // Null, as a member or a group, counts as absent, and what the deploy
    // does not read stays unread.
    deployed(json!({
        "kv": {"prefixes": null, "ops": ["get"], "ttl": "1h"},
        "codeq": null,
        "http": {"timeoutMs": null},
        "invoke": {"functions": null},
        "queues": 5
    }))
    .await
    .expect("deployed");
    let requests = server.received_requests().await.unwrap_or_default();
    let publish = requests
        .iter()
        .find(|r| r.method.as_str() == "POST")
        .expect("a publish");
    let body: Value = serde_json::from_slice(&publish.body).expect("json");
    assert_eq!(
        body["config"]["capabilities"],
        json!({
            "kv": {"prefixes": null, "ops": ["get"]},
            "codeq": {"publish_topics": null},
            "http": {"allow_hosts": null, "timeout_ms": 0}
        })
    );
}

/// A function that exists runs on the runtime it was created with: a deploy
/// of a manifest that names another is refused before anything is uploaded.
#[tokio::test]
async fn deploy_refuses_a_function_of_another_runtime_than_the_manifests() {
    let server = MockServer::start().await;
    every_function(&server, "cs-python").await;
    let client = client(&server);
    for manifest in [
        r#"{"name":"hello"}"#,
        r#"{"name":"hello","runtime":"cs-js"}"#,
    ] {
        let dir = TempDir::new(&[
            ("manifest.json", manifest.as_bytes()),
            ("function.js", b"x"),
        ]);
        let err = client
            .functions()
            .deploy(dir.path(), DeployOptions::default())
            .await
            .expect_err("a function of another runtime");
        assert!(
            matches!(&err, Error::Manifest { reason, .. }
                if reason == "it names the runtime cs-js, and the function hello runs on cs-python"),
            "{manifest}: {err:?}"
        );
    }
    let sent: Vec<String> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| format!("{} {}", r.method, r.url.path()))
        .collect();
    assert_eq!(sent, [format!("GET {HELLO}"), format!("GET {HELLO}")]);

    // The runtime of the function is deployed.
    let dir = TempDir::new(&[
        (
            "manifest.json",
            br#"{"name":"hello","runtime":"cs-python"}"#,
        ),
        ("function.py", b"x"),
    ]);
    client
        .functions()
        .deploy(dir.path(), DeployOptions::default())
        .await
        .expect("the same runtime");
}

/// A control plane where `hello` does not exist, which answers every step of
/// its deploy. The steps in `unavailable`, each a method and a path, are
/// answered 503 once before.
async fn control_plane(server: &MockServer, unavailable: &[(&str, &str)]) {
    for (verb, to) in unavailable {
        Mock::given(method(*verb))
            .and(path(*to))
            .respond_with(ResponseTemplate::new(503).set_body_json(envelope(
                "CS_STORAGE_UNAVAILABLE",
                "CefasDB is out of reach",
            )))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(server)
            .await;
    }
    let steps = [
        (
            "GET",
            HELLO.to_owned(),
            ResponseTemplate::new(404)
                .set_body_json(envelope("CS_NOT_FOUND", "function not found")),
        ),
        (
            "POST",
            FUNCTIONS.to_owned(),
            ResponseTemplate::new(201).set_body_json(function("hello")),
        ),
        (
            "PUT",
            format!("{HELLO}/draft"),
            ResponseTemplate::new(200).set_body_json(json!({
                "draft_id": "drf_1", "sha256": "ab", "size_bytes": 99, "expires_at_ms": 5
            })),
        ),
        (
            "POST",
            format!("{HELLO}/versions"),
            ResponseTemplate::new(201).set_body_json(json!({
                "version": 7, "sha256": "cd", "published_at_ms": 6
            })),
        ),
    ];
    for (verb, to, answer) in steps {
        Mock::given(method(verb))
            .and(path(to))
            .respond_with(answer)
            .mount(server)
            .await;
    }
}

/// The `Idempotency-Key` of a request, if it carries one.
fn idempotency_key(request: &Request) -> Option<String> {
    let key = request.headers.get("idempotency-key")?;
    Some(key.to_str().expect("a key in ASCII").to_owned())
}

fn plain_dir() -> TempDir {
    TempDir::new(&[
        ("manifest.json", PLAIN_MANIFEST.as_bytes()),
        ("function.js", CODE),
    ])
}

/// A POST of the control plane is repeated only with a key, so the create
/// and the publish of a deploy each carry one, made anew for each deploy.
#[tokio::test]
async fn deploy_gives_its_create_and_its_publish_keys_of_their_own() {
    let server = MockServer::start().await;
    control_plane(&server, &[]).await;
    let dir = plain_dir();
    let functions = client(&server).functions();
    for _ in 0..2 {
        functions
            .deploy(dir.path(), DeployOptions::with_alias("prod"))
            .await
            .expect("deployed");
    }

    let mut keys = Vec::new();
    for request in server.received_requests().await.unwrap_or_default() {
        let sent = format!("{} {}", request.method, request.url.path());
        match (request.method.as_str(), idempotency_key(&request)) {
            ("POST", Some(key)) => {
                // 32 hexadecimal characters, as the Go and TypeScript SDKs
                // make them: within the [A-Za-z0-9_-]{8,128} of the server.
                assert!(
                    key.len() == 32 && key.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
                    "{sent} carries the key {key:?}"
                );
                keys.push(key);
            }
            ("POST", None) => panic!("{sent} carries no Idempotency-Key"),
            // A GET and a PUT of the control plane are repeated as they are.
            (_, key) => assert_eq!(key, None, "{sent}"),
        }
    }
    // The create and the publish of each of the two deploys.
    assert_eq!(keys.len(), 4, "{keys:?}");
    let distinct: std::collections::HashSet<&String> = keys.iter().collect();
    assert_eq!(distinct.len(), 4, "{keys:?}");
}

/// A deploy sends the request id of its options with each of its requests,
/// as the Go and TypeScript deploys do: the read of the function, its
/// creation, the upload and the publish. One that a header cannot hold stops
/// it before anything is sent.
#[tokio::test]
async fn deploy_sends_its_request_id_with_each_request() {
    let server = MockServer::start().await;
    control_plane(&server, &[]).await;
    let dir = plain_dir();
    let functions = client(&server).functions();
    functions
        .deploy(
            dir.path(),
            DeployOptions::with_alias("prod").with_request_id("req_deploy_1"),
        )
        .await
        .expect("deployed");
    let ids: Vec<(String, Option<String>)> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| {
            let id = r.headers.get("x-request-id").and_then(|v| v.to_str().ok());
            (
                format!("{} {}", r.method, r.url.path()),
                id.map(str::to_owned),
            )
        })
        .collect();
    let id = Some("req_deploy_1".to_owned());
    assert_eq!(
        ids,
        [
            (format!("GET {HELLO}"), id.clone()),
            (format!("POST {FUNCTIONS}"), id.clone()),
            (format!("PUT {HELLO}/draft"), id.clone()),
            (format!("POST {HELLO}/versions"), id),
        ]
    );

    let err = functions
        .deploy(
            dir.path(),
            DeployOptions::default().with_request_id("req\ndeploy"),
        )
        .await
        .expect_err("an id that a header cannot hold");
    assert!(matches!(err, Error::InvalidArgument(_)), "{err:?}");
    assert_eq!(count(&server).await, 4);
}

#[tokio::test]
async fn deploy_repeats_a_create_and_a_publish_answered_503_under_the_same_key() {
    let versions = format!("{HELLO}/versions");
    let cases: [(&str, Vec<(&str, &str)>); 3] = [
        ("the create", vec![("POST", FUNCTIONS)]),
        ("the publish", vec![("POST", &versions)]),
        ("both", vec![("POST", FUNCTIONS), ("POST", &versions)]),
    ];
    for (name, unavailable) in cases {
        let server = MockServer::start().await;
        control_plane(&server, &unavailable).await;
        let dir = plain_dir();
        let deployed = client(&server)
            .functions()
            .deploy(dir.path(), DeployOptions::with_alias("prod"))
            .await
            .unwrap_or_else(|err| panic!("a 503 on {name} ended the deploy: {err}"));
        assert!(deployed.created, "{name}");
        assert_eq!(deployed.version.version, 7, "{name}");
        assert_eq!(deployed.alias.map(|a| a.version), Some(7), "{name}");

        let requests = server.received_requests().await.unwrap_or_default();
        // Each of the four steps once, and the refused ones once more.
        assert_eq!(requests.len(), 4 + unavailable.len(), "{name}");
        for (verb, to) in unavailable {
            let keys: Vec<Option<String>> = requests
                .iter()
                .filter(|r| r.method.as_str() == verb && r.url.path() == to)
                .map(idempotency_key)
                .collect();
            assert_eq!(keys.len(), 2, "{name}: {verb} {to}");
            assert!(keys[0].is_some(), "{name}: {verb} {to} carries no key");
            assert_eq!(
                keys[0], keys[1],
                "{name}: {verb} {to} is repeated under its key"
            );
        }
    }
}

#[tokio::test]
async fn deploy_reports_a_directory_it_cannot_use() {
    let server = MockServer::start().await;
    let client = client(&server);

    let empty = TempDir::new(&[("notes.txt", b"x")]);
    let err = client
        .functions()
        .deploy(empty.path(), DeployOptions::default())
        .await
        .expect_err("no manifest");
    assert!(
        matches!(&err, Error::Io { path, .. } if path.ends_with("manifest.json")),
        "{err:?}"
    );

    let broken = TempDir::new(&[("manifest.json", b"{not json")]);
    let err = client
        .functions()
        .deploy(broken.path(), DeployOptions::default())
        .await
        .expect_err("bad manifest");
    assert!(matches!(err, Error::Manifest { .. }), "{err:?}");

    let python = TempDir::new(&[("manifest.json", br#"{"name":"py","runtime":"cs-python"}"#)]);
    let err = client
        .functions()
        .deploy(python.path(), DeployOptions::default())
        .await
        .expect_err("no function.py");
    assert!(
        matches!(&err, Error::Io { path, .. } if path.ends_with("function.py")),
        "{err:?}"
    );

    let escaping = TempDir::new(&[
        (
            "manifest.json",
            br#"{"name":"esc","imports":{"x":{"path":"../outside.js"}}}"#,
        ),
        ("function.js", b"x"),
    ]);
    let err = client
        .functions()
        .deploy(escaping.path(), DeployOptions::default())
        .await
        .expect_err("an import outside the function");
    assert!(matches!(err, Error::Manifest { .. }), "{err:?}");
    assert_eq!(count(&server).await, 0);
}

#[tokio::test]
async fn upload_draft_takes_the_files_or_an_archive() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(format!("{HELLO}/draft")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "draft_id": "drf_2", "sha256": "ef", "size_bytes": 3, "expires_at_ms": 9
        })))
        .mount(&server)
        .await;
    let client = client(&server);
    let gzip = Bytes::from_static(&[0x1f, 0x8b, 0x08, 0x00]);
    client
        .functions()
        .upload_draft("hello", DraftUpload::Gzip(gzip.clone()))
        .await
        .expect("gzip");
    client
        .functions()
        .upload_draft("hello", DraftUpload::Tar(Bytes::from_static(b"tar")))
        .await
        .expect("tar");
    client
        .functions()
        .upload_draft(
            "hello",
            sous_client::types::UploadDraftRequest::from_files([("function.js", "x")]),
        )
        .await
        .expect("files");
    let requests = server.received_requests().await.unwrap_or_default();
    let kinds: Vec<_> = requests
        .iter()
        .map(|r| {
            r.headers
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    assert_eq!(
        kinds,
        ["application/gzip", "application/x-tar", "application/json"]
    );
    assert_eq!(requests[0].body, gzip.to_vec());
    assert_eq!(requests[2].body, br#"{"files":{"function.js":"eA=="}}"#);
}

#[tokio::test]
async fn deploy_signs_exactly_the_configuration_it_sends() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(HELLO))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "function": function("hello"), "aliases": [], "latest_version": null
        })))
        .mount(&server)
        .await;
    let sha = "ab".repeat(32);
    Mock::given(method("PUT"))
        .and(path(format!("{HELLO}/draft")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "draft_id": "drf_9", "sha256": sha, "size_bytes": 1, "expires_at_ms": 2
        })))
        .mount(&server)
        .await;
    let signed: Arc<Mutex<Option<SignRequest>>> = Arc::default();
    let seen = signed.clone();
    Mock::given(method("POST"))
        .and(path(format!("{HELLO}/versions")))
        .respond_with(move |request: &Request| {
            // The header is the signature of the request the callback got,
            // whose configuration is the one of the body.
            let body: Value = serde_json::from_slice(&request.body).expect("json");
            let config: VersionConfig =
                serde_json::from_value(body["config"].clone()).expect("config");
            let header = request
                .headers
                .get("x-cs-signature")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            let request = seen.lock().expect("lock").clone().expect("signed");
            assert_eq!(request.config, config);
            assert_eq!(header, format!("k1:{}", request.function));
            ResponseTemplate::new(201).set_body_json(json!({
                "version": 8, "sha256": "ab", "published_at_ms": 3
            }))
        })
        .expect(1)
        .mount(&server)
        .await;

    let dir = TempDir::new(&[
        ("manifest.json", PLAIN_MANIFEST.as_bytes()),
        ("function.js", CODE),
    ]);
    let keep = signed.clone();
    let options = DeployOptions::default().with_signer(move |draft, request| {
        assert_eq!(draft.draft_id, "drf_9");
        let header = format!("k1:{}", request.function);
        *keep.lock().expect("lock") = Some(request);
        async move { Ok(header) }
    });
    let deployed = client(&server)
        .functions()
        .deploy(dir.path(), options)
        .await
        .expect("signed");
    assert_eq!(deployed.version.version, 8);
    let request = signed.lock().expect("lock").clone().expect("signed");
    assert_eq!(request.bundle_sha256, [0xab; 32]);
    assert_eq!(
        (request.tenant.as_str(), request.namespace.as_str()),
        ("acme", "default")
    );
    assert_eq!(request.function, "hello");
    assert_eq!(request.config, deployed.config);
    assert_eq!(request.config.timeout_ms, Some(3000));
    assert!(request.config.capabilities.is_some());

    // A callback that fails stops the deploy before the publish.
    let options = DeployOptions::default()
        .with_signer(|_, _| async { Err(Error::token("no signing key at hand")) });
    let err = client(&server)
        .functions()
        .deploy(dir.path(), options)
        .await
        .expect_err("not signed");
    assert!(matches!(err, Error::Token(_)), "{err:?}");
}

#[tokio::test]
async fn deploy_refuses_to_sign_a_function_with_imports_before_it_sends_anything() {
    let server = MockServer::start().await;
    let dir = function_dir();
    let options = DeployOptions::default().with_signer(|_, _| async { Ok("k1:x".to_owned()) });
    let err = client(&server)
        .functions()
        .deploy(dir.path(), options)
        .await
        .expect_err("imports cannot be signed");
    match &err {
        Error::Manifest { reason, .. } => assert!(reason.contains("imports"), "{reason}"),
        other => panic!("not a manifest error: {other:?}"),
    }
    assert_eq!(count(&server).await, 0);
}

#[tokio::test]
async fn deploy_refuses_a_runtime_it_does_not_know() {
    let server = MockServer::start().await;
    let dir = TempDir::new(&[
        ("manifest.json", br#"{"name":"rb","runtime":"cs-ruby"}"#),
        ("function.js", b"x"),
    ]);
    let err = client(&server)
        .functions()
        .deploy(dir.path(), DeployOptions::default())
        .await
        .expect_err("cs-ruby");
    assert!(matches!(err, Error::Manifest { .. }), "{err:?}");
    assert_eq!(count(&server).await, 0);
}
