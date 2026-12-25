//! The log of an activation: a page as JSON, every line as NDJSON, and a log
//! followed until it ends.

mod common;

use std::time::{Duration, Instant};

use common::*;
use futures::TryStreamExt;
use serde_json::json;
use sous_client::Error;
use sous_client::types::{LogEntry, LogOptions};
use wiremock::matchers::{method, path, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

const LOGS: &str = "/v1/tenants/acme/activations/act-1/logs";
const ACTIVATION: &str = "/v1/tenants/acme/activations/act-1";

fn ndjson(entries: &[(i64, &str)], eof: bool, next: &str) -> ResponseTemplate {
    let mut body = String::new();
    for (offset, line) in entries {
        body.push_str(&json!({"offset": offset, "line": line}).to_string());
        body.push('\n');
    }
    body.push_str(&json!({"eof": eof, "next_cursor": next, "truncated": false}).to_string());
    body.push('\n');
    ResponseTemplate::new(200).set_body_raw(body, "application/x-ndjson")
}

fn lines(entries: &[LogEntry]) -> Vec<(i64, &str)> {
    entries
        .iter()
        .map(|e| (e.offset, e.line.as_str()))
        .collect()
}

#[tokio::test]
async fn list_page_reads_the_json_page() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "2"))
        .and(query_param("limit", "2"))
        .and(query_param_is_missing("format"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "chunks": ["[info] c", "[info] d"], "cursor": "4", "next_cursor": "4", "truncated": false
        })))
        .mount(&server)
        .await;
    let page = client(&server)
        .logs()
        .list_page(
            "act-1",
            &LogOptions {
                cursor: Some("2".into()),
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .expect("page");
    assert_eq!(page.chunks, ["[info] c", "[info] d"]);
    assert_eq!(page.next_cursor, "4");
}

#[tokio::test]
async fn list_reads_the_pages_of_the_stored_log_as_ndjson() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("format", "ndjson"))
        .and(query_param_is_missing("cursor"))
        .respond_with(ndjson(
            &[(0, "[info] a"), (1, "[error] b\n    at f")],
            false,
            "2",
        ))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("format", "ndjson"))
        .and(query_param("cursor", "2"))
        .respond_with(ndjson(&[(2, "[info] c")], true, "3"))
        .mount(&server)
        .await;
    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .list(
            "act-1",
            LogOptions {
                limit: Some(2),
                ..Default::default()
            },
        )
        .try_collect()
        .await
        .expect("log");
    assert_eq!(
        lines(&entries),
        [(0, "[info] a"), (1, "[error] b\n    at f"), (2, "[info] c")]
    );
    let requests = server.received_requests().await.unwrap_or_default();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].headers.get("accept").map(|v| v.as_bytes()),
        Some(&b"application/x-ndjson"[..])
    );
}

/// A page with fewer lines than its limit is not the end of the log: more
/// may have been written since. A list reads on, to a page without a line or
/// to the trailer that says `eof`, as the Go and TypeScript SDKs do.
#[tokio::test]
async fn list_reads_on_after_a_page_that_is_not_full() {
    let server = MockServer::start().await;
    for (cursor, page) in [
        (None, ndjson(&[(0, "a"), (1, "b")], false, "2")),
        (Some("2"), ndjson(&[(2, "c")], false, "3")),
        (Some("3"), ndjson(&[], false, "3")),
    ] {
        let mock = Mock::given(method("GET")).and(path(LOGS));
        let mock = match cursor {
            None => mock.and(query_param_is_missing("cursor")),
            Some(cursor) => mock.and(query_param("cursor", cursor)),
        };
        mock.respond_with(page).expect(1).mount(&server).await;
    }
    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .list("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("log");
    assert_eq!(lines(&entries), [(0, "a"), (1, "b"), (2, "c")]);
}

/// A server that names the cursor of a page as its next one is not read for
/// ever.
#[tokio::test]
async fn list_ends_at_a_cursor_that_does_not_move() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .respond_with(ndjson(&[(5, "again")], false, "5"))
        .mount(&server)
        .await;
    let entries: Vec<LogEntry> = tokio::time::timeout(
        Duration::from_secs(5),
        client(&server)
            .logs()
            .list("act-1", LogOptions::default())
            .try_collect(),
    )
    .await
    .expect("the list ends")
    .expect("log");
    // The first page, and the one that names its own cursor.
    assert_eq!(lines(&entries), [(5, "again"), (5, "again")]);
    assert_eq!(count(&server).await, 2);
}

/// v1 only grows: a later server may write lines of a kind this crate does
/// not know between those of the log. They are skipped, in a list and in a
/// follow, and are no lines of the log.
#[tokio::test]
async fn a_line_of_an_unknown_kind_is_skipped() {
    let server = MockServer::start().await;
    let body = [
        json!({"offset": 0, "line": "a"}),
        json!({"heartbeat": true}),
        json!({"notice": "of a newer server", "at": 3}),
        json!({"offset": 1, "line": "b", "stream": "stderr"}),
        json!({"eof": true, "next_cursor": "2", "truncated": false}),
    ]
    .map(|line| format!("{line}\n"))
    .concat();
    Mock::given(method("GET"))
        .and(path(LOGS))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, "application/x-ndjson"))
        .mount(&server)
        .await;
    let logs = client(&server).logs();
    let listed: Vec<LogEntry> = logs
        .list("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("list");
    assert_eq!(lines(&listed), [(0, "a"), (1, "b")]);
    let followed: Vec<LogEntry> = logs
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("follow");
    assert_eq!(lines(&followed), [(0, "a"), (1, "b")]);
}

/// A page of a log sends a `limit` only when the caller names one, as the
/// Go and TypeScript SDKs do: the server pages by its own otherwise.
#[tokio::test]
async fn a_page_of_a_log_sends_a_limit_only_when_the_caller_names_one() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .respond_with(ndjson(&[(0, "a")], true, "1"))
        .mount(&server)
        .await;
    let logs = client(&server).logs();
    let limit = |limit| LogOptions {
        limit,
        ..Default::default()
    };
    for options in [limit(None), limit(Some(7))] {
        let listed: Vec<LogEntry> = logs
            .list("act-1", options.clone())
            .try_collect()
            .await
            .expect("list");
        let followed: Vec<LogEntry> = logs
            .follow("act-1", options)
            .try_collect()
            .await
            .expect("follow");
        assert_eq!(lines(&listed), lines(&followed));
    }
    let limits: Vec<Option<String>> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| {
            let limit = r.url.query_pairs().find(|(k, _)| k == "limit");
            limit.map(|(_, v)| v.into_owned())
        })
        .collect();
    assert_eq!(limits, [None, None, Some("7".into()), Some("7".into())]);
}

#[tokio::test]
async fn list_ends_at_an_empty_page() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .respond_with(ndjson(&[], false, "0"))
        .expect(1)
        .mount(&server)
        .await;
    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .list("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("an empty log");
    assert!(entries.is_empty());
}

#[tokio::test]
async fn follow_waits_for_the_activation_and_ends_at_eof() {
    let server = MockServer::start().await;
    // While the activation runs its log reads empty.
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param_is_missing("cursor"))
        .respond_with(ndjson(&[], false, "0"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "0"))
        .respond_with(ndjson(&[], false, "0"))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "0"))
        .respond_with(ndjson(
            &[(0, "[info] started"), (1, "[info] done")],
            true,
            "2",
        ))
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .and(query_param_is_missing("wait"))
        .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", "running")))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", "success")))
        .with_priority(2)
        .mount(&server)
        .await;

    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("log");
    assert_eq!(lines(&entries), [(0, "[info] started"), (1, "[info] done")]);
    assert_eq!(
        paths(&server).await,
        [LOGS, ACTIVATION, LOGS, ACTIVATION, LOGS],
        "log, activation (running), log, activation (success), log"
    );
    // The reads of the log are held while the activation runs, and the last
    // one, once it ended, is not; the reads of the activation are not held.
    let waits: Vec<Option<String>> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| {
            r.url
                .query_pairs()
                .find(|(k, _)| k == "wait")
                .map(|(_, v)| v.into_owned())
        })
        .collect();
    assert_eq!(
        waits,
        [Some("60".into()), None, Some("60".into()), None, None]
    );
}

#[tokio::test]
async fn follow_reads_a_live_log_as_it_is_written() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param_is_missing("cursor"))
        .and(query_param("wait", "60"))
        .respond_with(ndjson(&[(0, "a")], false, "1"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "1"))
        .and(query_param("wait", "60"))
        .respond_with(ndjson(&[], false, "1"))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "1"))
        .and(query_param("wait", "60"))
        .respond_with(ndjson(&[(1, "b")], false, "2"))
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "2"))
        .respond_with(ndjson(&[], true, "2"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", "running")))
        .expect(1)
        .mount(&server)
        .await;
    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("log");
    assert_eq!(lines(&entries), [(0, "a"), (1, "b")]);
    assert_eq!(paths(&server).await, [LOGS, LOGS, ACTIVATION, LOGS, LOGS]);
}

#[tokio::test]
async fn follow_goes_on_with_a_live_log_of_an_activation_not_yet_on_record() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param_is_missing("cursor"))
        .respond_with(ndjson(&[(0, "a")], false, "1"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "1"))
        .respond_with(ndjson(&[], false, "1"))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "1"))
        .respond_with(ndjson(&[(1, "b")], true, "2"))
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .respond_with(
            ResponseTemplate::new(404).set_body_json(envelope("CS_NOT_FOUND", "activation")),
        )
        .mount(&server)
        .await;
    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("log");
    assert_eq!(lines(&entries), [(0, "a"), (1, "b")]);
}

#[tokio::test]
async fn following_an_activation_that_is_nowhere_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .respond_with(ndjson(&[], false, "0"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .respond_with(
            ResponseTemplate::new(404).set_body_json(envelope("CS_NOT_FOUND", "activation")),
        )
        .mount(&server)
        .await;
    let result: Result<Vec<LogEntry>, Error> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await;
    assert_eq!(result.expect_err("404").status(), Some(404));
}

#[tokio::test]
async fn follow_ends_at_a_final_activation_whose_log_never_says_eof() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param_is_missing("cursor"))
        .respond_with(ndjson(&[(0, "[info] only")], false, "1"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "1"))
        .respond_with(ndjson(&[], false, "1"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", "error")))
        .expect(1)
        .mount(&server)
        .await;

    let started = Instant::now();
    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("log");
    assert_eq!(lines(&entries), [(0, "[info] only")]);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_page_without_its_trailer_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw("{\"offset\":0,\"line\":\"x\"}\n", "application/x-ndjson"),
        )
        .mount(&server)
        .await;
    let result: Result<Vec<LogEntry>, Error> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await;
    assert!(matches!(result, Err(Error::Protocol { .. })), "{result:?}");
}

#[tokio::test]
async fn an_error_of_the_server_ends_the_stream() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(403).set_body_json(envelope("CS_AUTHZ_DENIED", "no")))
        .mount(&server)
        .await;
    let result: Result<Vec<LogEntry>, Error> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await;
    assert_eq!(result.expect_err("403").status(), Some(403));
}

#[tokio::test]
async fn follow_goes_on_after_a_page_whose_trailer_has_no_cursor() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param_is_missing("cursor"))
        .respond_with(ndjson(&[(0, "a")], false, ""))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(LOGS))
        .and(query_param("cursor", "1"))
        .respond_with(ndjson(&[(1, "b")], true, "2"))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACTIVATION))
        .respond_with(ResponseTemplate::new(200).set_body_json(activation("act-1", "success")))
        .mount(&server)
        .await;
    let entries: Vec<LogEntry> = client(&server)
        .logs()
        .follow("act-1", LogOptions::default())
        .try_collect()
        .await
        .expect("log");
    assert_eq!(lines(&entries), [(0, "a"), (1, "b")]);
}
