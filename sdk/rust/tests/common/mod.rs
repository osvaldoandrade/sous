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
    scripted_server(vec![Connection::Drop; drops]).await
}

/// What a raw server does with one of its connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Connection {
    /// It closes the connection without an answer.
    Drop,
    /// It answers with the head of `200 {"status":"ok"}` and the start of its
    /// body, then closes the connection: a body that breaks off.
    Break,
    /// It answers `200` with a body of that many bytes, in chunks and without
    /// a length.
    Chunked(usize),
}

/// A server that does what `script` says with its first connections, one
/// each, and answers the others `200 {"status":"ok"}`. It returns its URL and
/// the number of connections it accepted.
pub async fn scripted_server(
    script: Vec<Connection>,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let what = script.get(counter.fetch_add(1, Ordering::SeqCst)).copied();
            if what == Some(Connection::Drop) {
                drop(socket);
                continue;
            }
            tokio::spawn(async move {
                read_request(&mut socket).await;
                if let Some(Connection::Chunked(size)) = what {
                    write_chunked(&mut socket, size).await;
                    return;
                }
                let body = r#"{"status":"ok"}"#;
                let sent = match what {
                    Some(Connection::Break) => &body[..body.len() / 2],
                    _ => body,
                };
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{sent}",
                    body.len()
                );
                let _ = socket.write_all(answer.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), accepted)
}

/// Answers `200` with a body of `size` bytes, in chunks of a MiB and without
/// a length. A client that stops reading ends it.
async fn write_chunked(socket: &mut tokio::net::TcpStream, size: usize) {
    use tokio::io::AsyncWriteExt;

    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n";
    if socket.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    let bytes = vec![b'a'; 1 << 20];
    let mut left = size;
    while left > 0 {
        let n = left.min(bytes.len());
        let chunk = [format!("{n:x}\r\n").as_bytes(), &bytes[..n], b"\r\n"].concat();
        if socket.write_all(&chunk).await.is_err() {
            return;
        }
        left -= n;
    }
    let _ = socket.write_all(b"0\r\n\r\n").await;
}

/// Reads a request whole, its body included, so that closing the connection
/// after the answer does not reset it.
async fn read_request(socket: &mut tokio::net::TcpStream) {
    use tokio::io::AsyncReadExt;

    let mut read = Vec::new();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        if let Some(end) = read.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&read[..end]).to_ascii_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|value| value.trim().parse().ok())
                .unwrap_or(0);
            if read.len() >= end + 4 + length {
                return;
            }
        }
        match socket.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(n) => read.extend_from_slice(&buffer[..n]),
        }
    }
}
