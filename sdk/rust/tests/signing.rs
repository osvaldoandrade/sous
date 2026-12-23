//! A signed deploy, against a control plane that verifies the signature as
//! the server does: over the configuration of the publish with the
//! manifest's defaults filled in.

#![cfg(feature = "ed25519")]

mod common;

use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use common::*;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use serde_json::{Value, json};
use sous_client::Error;
use sous_client::services::DeployOptions;
use sous_client::signing::{Ed25519Signer, SignRequest, signature_header, signing_payload};
use sous_client::types::{
    Durability, ErrorCode, Logs, RotatedSigningKey, SamplingPolicy, VersionAuthz, VersionConfig,
};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const HELLO: &str = "/v1/tenants/acme/namespaces/default/functions/hello";
const KID: &str = "kid_0123456789ab";

/// The sha256 the control plane gives the draft: of "example bundle".
const DRAFT_SHA: &str = "b5790eaab58e675da4a3732b7a53afea7b61c87bc3810b06772c64fae9f986ec";

const MANIFEST: &str = r#"{
  "name": "hello",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 4 },
  "capabilities": {
    "kv": { "prefixes": ["ctr:"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["jobs.*"] },
    "http": { "allowHosts": ["api.example.com"], "timeoutMs": 1500 }
  }
}"#;

/// What the server does to the configuration of a publish before it
/// verifies it (withManifestDefaults of internal/app/publish), written here
/// apart from the crate.
fn server_defaults(mut config: VersionConfig, manifest: &Value) -> VersionConfig {
    let limit = |name: &str| manifest["limits"][name].as_i64().unwrap_or(0);
    if config.timeout_ms.unwrap_or(0) == 0 {
        config.timeout_ms = Some(limit("timeoutMs"));
    }
    if config.memory_mb.unwrap_or(0) == 0 {
        config.memory_mb = Some(limit("memoryMb"));
    }
    if config.max_concurrency.unwrap_or(0) == 0 {
        config.max_concurrency = Some(limit("maxConcurrency"));
    }
    if config.capabilities.is_none() {
        let caps = &manifest["capabilities"];
        let shaped = json!({
            "kv": {"prefixes": caps["kv"]["prefixes"], "ops": caps["kv"]["ops"]},
            "codeq": {"publish_topics": caps["codeq"]["publishTopics"]},
            "http": {"allow_hosts": caps["http"]["allowHosts"], "timeout_ms": caps["http"]["timeoutMs"].as_i64().unwrap_or(0)},
        });
        config.capabilities = shaped.as_object().cloned();
    }
    if config.durability.is_none() {
        config.durability = manifest["durability"].as_str().map(Durability::from);
    }
    if config.sampling.is_none() && manifest["sampling"].is_object() {
        let sampling = &manifest["sampling"];
        config.sampling = Some(SamplingPolicy {
            mode: sampling["mode"].as_str().map(str::to_owned),
            head_per_minute: sampling["headPerMinute"].as_i64(),
            tail_on_error: sampling["tailOnError"].as_bool(),
            tail_on_slow_ms: sampling["tailOnSlowMs"].as_i64(),
            probability: sampling["probability"].as_f64(),
        });
    }
    if config.logs.is_none() {
        config.logs = manifest["logs"].as_str().map(Logs::from);
    }
    config
}

/// A control plane that stores the manifest of the draft and verifies the
/// signature of the publish with `public`.
async fn verifying_server(public: [u8; 32]) -> MockServer {
    let server = MockServer::start().await;
    let manifest: Arc<Mutex<Option<Value>>> = Arc::default();
    Mock::given(method("GET"))
        .and(path(HELLO))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "function": function("hello"), "aliases": [], "latest_version": null
        })))
        .mount(&server)
        .await;
    let stored = manifest.clone();
    Mock::given(method("PUT"))
        .and(path(format!("{HELLO}/draft")))
        .respond_with(move |request: &Request| {
            let body: Value = serde_json::from_slice(&request.body).expect("json");
            let raw = STANDARD
                .decode(body["files"]["manifest.json"].as_str().expect("manifest"))
                .expect("base64");
            *stored.lock().expect("lock") =
                Some(serde_json::from_slice(&raw).expect("manifest json"));
            ResponseTemplate::new(200).set_body_json(json!({
                "draft_id": "drf_1", "sha256": DRAFT_SHA, "size_bytes": 10, "expires_at_ms": 1
            }))
        })
        .mount(&server)
        .await;
    let key = VerifyingKey::from_bytes(&public).expect("public key");
    Mock::given(method("POST"))
        .and(path(format!("{HELLO}/versions")))
        .respond_with(move |request: &Request| {
            let body: Value = serde_json::from_slice(&request.body).expect("json");
            let sent: VersionConfig =
                serde_json::from_value(body["config"].clone()).expect("config");
            let manifest = manifest.lock().expect("lock").clone().expect("a draft");
            let stored = server_defaults(sent, &manifest);
            let header = request
                .headers
                .get("x-cs-signature")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            let (kid, signature) = header.split_once(':').unwrap_or_default();
            let signature = STANDARD
                .decode(signature)
                .ok()
                .and_then(|s| Signature::from_slice(&s).ok());
            let signed =
                SignRequest::new(DRAFT_SHA, "acme", "default", "hello", stored).expect("request");
            let payload = signing_payload(kid, &signed);
            match signature {
                Some(signature) if kid == KID && key.verify(&payload, &signature).is_ok() => {
                    ResponseTemplate::new(201).set_body_json(json!({
                        "version": 1, "sha256": DRAFT_SHA, "published_at_ms": 2
                    }))
                }
                _ => ResponseTemplate::new(400).set_body_json(envelope(
                    "CS_SIGNATURE_INVALID",
                    "the signature does not verify",
                )),
            }
        })
        .mount(&server)
        .await;
    server
}

struct Dir(std::path::PathBuf);

impl Dir {
    fn new() -> Dir {
        Dir::with_manifest(MANIFEST)
    }

    fn with_manifest(manifest: &str) -> Dir {
        let dir = std::env::temp_dir().join(format!(
            "sous-client-signing-{}-{}",
            std::process::id(),
            run_id()
        ));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("manifest.json"), manifest).expect("manifest");
        std::fs::write(
            dir.join("function.js"),
            "export default () => ({statusCode: 200})",
        )
        .expect("code");
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::SeqCst)
}

fn roles_only() -> VersionConfig {
    VersionConfig {
        authz: Some(VersionAuthz {
            invoke_http_roles: Some(vec!["cs:function:invoke:http".into()]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_signed_deploy_verifies_against_the_configuration_the_server_stores() {
    let signer = Ed25519Signer::new(KID, &[1u8; 32]).expect("signer");
    let server = verifying_server(signer.public_key()).await;
    let dir = Dir::new();
    let options = DeployOptions {
        config: roles_only(),
        ..DeployOptions::default()
    }
    .with_ed25519(signer);
    let deployed = client(&server)
        .functions()
        .deploy(&dir.0, options)
        .await
        .expect("a signature the server accepts");
    assert_eq!(deployed.version.version, 1);
    // The capabilities the options left out were sent, from the manifest.
    let capabilities = Value::Object(deployed.config.capabilities.expect("capabilities"));
    assert_eq!(capabilities["codeq"], json!({"publish_topics": ["jobs.*"]}));
}

#[tokio::test]
async fn a_signed_deploy_covers_the_durability_of_the_options_or_of_the_manifest() {
    let async_manifest = MANIFEST.replace(
        r#""handler": "default","#,
        r#""handler": "default", "durability": "async","#,
    );
    let cases = [
        (async_manifest.as_str(), None, Some(Durability::Async)),
        (MANIFEST, Some(Durability::Async), Some(Durability::Async)),
        (
            async_manifest.as_str(),
            Some(Durability::Sync),
            Some(Durability::Sync),
        ),
        (MANIFEST, None, None),
    ];
    for (manifest, given, want) in cases {
        let signer = Ed25519Signer::new(KID, &[1u8; 32]).expect("signer");
        let server = verifying_server(signer.public_key()).await;
        let dir = Dir::with_manifest(manifest);
        let options = DeployOptions {
            config: VersionConfig {
                durability: given.clone(),
                ..roles_only()
            },
            ..DeployOptions::default()
        }
        .with_ed25519(signer);
        let deployed = client(&server)
            .functions()
            .deploy(&dir.0, options)
            .await
            .expect("a signature the server accepts");
        assert_eq!(deployed.config.durability, want, "given {given:?}");
    }
}

#[tokio::test]
async fn a_signed_deploy_covers_the_sampling_of_the_options_or_of_the_manifest() {
    let tail_manifest = MANIFEST.replace(
        r#""handler": "default","#,
        r#""handler": "default", "sampling": {"mode": "tail", "tailOnError": true, "tailOnSlowMs": 250},"#,
    );
    let tail = SamplingPolicy {
        mode: Some("tail".into()),
        tail_on_error: Some(true),
        tail_on_slow_ms: Some(250),
        ..SamplingPolicy::default()
    };
    let head = SamplingPolicy {
        mode: Some("head".into()),
        head_per_minute: Some(10),
        ..SamplingPolicy::default()
    };
    let cases = [
        (tail_manifest.as_str(), None, Some(tail)),
        (MANIFEST, Some(head.clone()), Some(head.clone())),
        (tail_manifest.as_str(), Some(head.clone()), Some(head)),
        (MANIFEST, None, None),
    ];
    for (manifest, given, want) in cases {
        let signer = Ed25519Signer::new(KID, &[1u8; 32]).expect("signer");
        let server = verifying_server(signer.public_key()).await;
        let dir = Dir::with_manifest(manifest);
        let options = DeployOptions {
            config: VersionConfig {
                sampling: given.clone(),
                ..roles_only()
            },
            ..DeployOptions::default()
        }
        .with_ed25519(signer);
        let deployed = client(&server)
            .functions()
            .deploy(&dir.0, options)
            .await
            .expect("a signature the server accepts");
        assert_eq!(deployed.config.sampling, want, "given {given:?}");
    }
}

#[tokio::test]
async fn a_signed_deploy_covers_the_logs_of_the_options_or_of_the_manifest() {
    let live_manifest = MANIFEST.replace(
        r#""handler": "default","#,
        r#""handler": "default", "logs": "live","#,
    );
    let cases = [
        (live_manifest.as_str(), None, Some(Logs::Live)),
        (MANIFEST, Some(Logs::Live), Some(Logs::Live)),
        (live_manifest.as_str(), Some(Logs::End), Some(Logs::End)),
        (MANIFEST, None, None),
    ];
    for (manifest, given, want) in cases {
        let signer = Ed25519Signer::new(KID, &[1u8; 32]).expect("signer");
        let server = verifying_server(signer.public_key()).await;
        let dir = Dir::with_manifest(manifest);
        let options = DeployOptions {
            config: VersionConfig {
                logs: given.clone(),
                ..roles_only()
            },
            ..DeployOptions::default()
        }
        .with_ed25519(signer);
        let deployed = client(&server)
            .functions()
            .deploy(&dir.0, options)
            .await
            .expect("a signature the server accepts");
        assert_eq!(deployed.config.logs, want, "given {given:?}");
    }
}

#[tokio::test]
async fn a_signature_of_the_configuration_without_its_defaults_is_refused() {
    // What a signer did before: it signed the configuration of the options,
    // which the server fills in before it verifies.
    let signer = Ed25519Signer::new(KID, &[1u8; 32]).expect("signer");
    let server = verifying_server(signer.public_key()).await;
    let dir = Dir::new();
    let options = DeployOptions::default().with_signer(move |_, request| {
        let partial = SignRequest {
            config: roles_only(),
            ..request
        };
        let header = signature_header(KID, &signer.sign_payload(&signing_payload(KID, &partial)));
        async move { Ok(header) }
    });
    let options = DeployOptions {
        config: roles_only(),
        ..options
    };
    let err = client(&server)
        .functions()
        .deploy(&dir.0, options)
        .await
        .expect_err("refused");
    assert_eq!(err.code(), Some(&ErrorCode::SignatureInvalid));
    assert!(matches!(err, Error::Api { status: 400, .. }));
}

#[test]
fn the_key_of_a_rotation_signs_as_its_seed() {
    let seed = Ed25519Signer::new(KID, &[7u8; 32]).expect("seed");
    let mut pair = vec![7u8; 32];
    pair.extend_from_slice(&seed.public_key());
    let rotated: RotatedSigningKey = serde_json::from_value(json!({
        "kid": KID, "algorithm": "ed25519",
        "public_key": STANDARD.encode(seed.public_key()),
        "private_key": STANDARD.encode(&pair),
        "created_at_ms": 1
    }))
    .expect("rotated key");
    let from_rotation = Ed25519Signer::from_rotated(&rotated).expect("signer");
    assert_eq!(from_rotation.kid(), KID);
    let request =
        SignRequest::new(DRAFT_SHA, "acme", "default", "hello", roles_only()).expect("request");
    assert_eq!(from_rotation.sign(&request), seed.sign(&request));
}
