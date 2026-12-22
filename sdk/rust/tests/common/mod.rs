//! Helpers shared by the tests, which run the client against a mock server.

#![allow(dead_code, unreachable_pub)]

use std::time::Duration;

use serde_json::{Value, json};
use sous_client::{Client, ClientBuilder, RetryPolicy};
use wiremock::MockServer;

pub const TENANT: &str = "acme";

/// A retry policy whose backoff does not slow the tests down.
pub fn fast_retries() -> RetryPolicy {
    RetryPolicy::default().with_backoff(Duration::from_millis(1), Duration::from_millis(5))
}

/// A builder of a client of `server`, for tenant `acme`, with a static token.
pub fn builder(server: &MockServer) -> ClientBuilder {
    Client::builder()
        .base_url(server.uri())
        .tenant(TENANT)
        .token("t0")
        .retry(fast_retries())
}

pub fn client(server: &MockServer) -> Client {
    builder(server).build().expect("client")
}

/// The error envelope of the API.
pub fn envelope(code: &str, message: &str) -> Value {
    json!({"error": {"code": code, "message": message, "request_id": "req_test"}})
}

pub fn function(name: &str) -> Value {
    json!({
        "tenant": TENANT, "namespace": "default", "name": name, "runtime": "cs-js",
        "entry": "function.js", "handler": "default", "created_at_ms": 1, "deleted_at_ms": null
    })
}

pub fn activation(id: &str, status: &str) -> Value {
    json!({
        "activation_id": id, "tenant": TENANT, "namespace": "default", "function": "hello",
        "ref": {"function": "hello", "alias": "prod"},
        "trigger": {"type": "api", "source": {}},
        "status": status, "start_ms": 1, "result_truncated": false
    })
}

/// The paths of the requests the server received, as sent: escaped.
pub async fn paths(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| r.url.path().to_owned())
        .collect()
}

/// The number of requests the server received.
pub async fn count(server: &MockServer) -> usize {
    server.received_requests().await.unwrap_or_default().len()
}

/// A server that closes the first `drops` connections without an answer, and
/// answers the others `200 {"status":"ok"}`. It returns its URL and the
/// number of connections it accepted.
pub async fn flaky_server(
    drops: usize,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            if counter.fetch_add(1, Ordering::SeqCst) < drops {
                drop(socket);
                continue;
            }
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 16 * 1024];
                let mut read = 0;
                while let Ok(n) = socket.read(&mut buffer[read..]).await {
                    read += n;
                    if n == 0 || buffer[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                let body = r#"{"status":"ok"}"#;
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(answer.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), accepted)
}
