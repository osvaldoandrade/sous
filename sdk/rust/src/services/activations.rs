use std::future::IntoFuture;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{self, Stream};
use reqwest::Method;
use serde::Deserialize;

use super::invocations::{MAX_WAIT, wait_param};
use super::paginate;
use crate::client::{Call, Client, sleep};
use crate::error::{Error, Result};
use crate::path::PathBuilder;
use crate::types::{
    Activation, ActivationListOptions, ActivationLogs, ActivationTree, ErrorCode, List, LogEntry,
    LogOptions,
};

/// The activations of the tenant.
#[derive(Clone, Debug)]
pub struct Activations {
    client: Client,
}

impl Activations {
    pub(crate) fn new(client: Client) -> Self {
        Activations { client }
    }

    fn path(&self, activation_id: &str) -> PathBuilder {
        self.client
            .tenant_path()
            .lit("activations")
            .param("activation_id", activation_id)
    }

    /// `listActivations`: one page of the finished activations the query
    /// selects, newest first.
    pub fn list_page(&self, options: &ActivationListOptions) -> Call<List<Activation>> {
        self.client
            .call(
                "listActivations",
                Method::GET,
                self.client.tenant_path().lit("activations"),
            )
            .query_opt("namespace", options.namespace.as_deref())
            .query_opt("function", options.function.as_deref())
            .query_opt(
                "status",
                options.status.as_ref().map(|s| s.as_str().to_owned()),
            )
            .query_opt("since", options.since)
            .query_opt("until", options.until)
            .query_opt("limit", options.limit)
            .query_opt(
                "cursor",
                options.cursor.as_deref().filter(|c| !c.is_empty()),
            )
    }

    /// `listActivations`: every activation the query selects, page after
    /// page. A page may hold fewer activations than the limit, or none, and
    /// still have a next one.
    pub fn list(
        &self,
        options: ActivationListOptions,
    ) -> impl Stream<Item = Result<Activation>> + Send + 'static + use<> {
        let this = self.clone();
        let first = options.cursor.clone();
        paginate(first, move |cursor| {
            this.list_page(&ActivationListOptions {
                cursor,
                ..options.clone()
            })
            .into_future()
        })
    }

    /// `getActivation`: the record of an activation. Add
    /// [`wait`](Call::<Activation>::wait) to hold the answer while it runs, or
    /// use [`Invocations::wait`](crate::services::Invocations::wait) to wait
    /// until it is final.
    pub fn get(&self, activation_id: &str) -> Call<Activation> {
        self.client
            .call("getActivation", Method::GET, self.path(activation_id))
    }

    /// `getActivationTree`: the activation and those its code started.
    pub fn tree(&self, activation_id: &str) -> Call<ActivationTree> {
        self.client.call(
            "getActivationTree",
            Method::GET,
            self.path(activation_id).lit("tree"),
        )
    }
}

/// The logs of activations.
#[derive(Clone, Debug)]
pub struct Logs {
    client: Client,
}

/// How many times a log is read again, after its activation ended, before a
/// page without `eof` is taken as its end.
const MAX_REREADS: u32 = 3;

/// A read of a log that the server answered sooner than this did not hold
/// it, and the next is made only after a pause, from `FIRST_PAUSE` doubling
/// up to `LONGEST_PAUSE`.
const HELD_AT_LEAST: Duration = Duration::from_secs(1);
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(2);

impl Logs {
    pub(crate) fn new(client: Client) -> Self {
        Logs { client }
    }

    fn path(&self, activation_id: &str) -> PathBuilder {
        self.client
            .tenant_path()
            .lit("activations")
            .param("activation_id", activation_id)
            .lit("logs")
    }

    /// `getActivationLogs` as JSON: one page of the log.
    pub fn list_page(&self, activation_id: &str, options: &LogOptions) -> Call<ActivationLogs> {
        self.client
            .call("getActivationLogs", Method::GET, self.path(activation_id))
            .query_opt(
                "cursor",
                options.cursor.as_deref().filter(|c| !c.is_empty()),
            )
            .query_opt("limit", options.limit)
    }

    /// `getActivationLogs` as NDJSON: every line of the log stored now, page
    /// after page, with its offset. It ends at the trailer that says `eof`, or
    /// at a page without a line; the log of an activation that still runs
    /// reads as the lines written so far when it is live, and as empty
    /// otherwise.
    pub fn list(
        &self,
        activation_id: &str,
        options: LogOptions,
    ) -> impl Stream<Item = Result<LogEntry>> + Send + 'static + use<> {
        LogStream::new(self.client.clone(), activation_id, options, false).into_stream()
    }

    /// `getActivationLogs` as NDJSON, followed: every line of the log, waiting
    /// for more while the activation is queued or running. Each read asks the
    /// server to hold its answer until there is a line (`wait`), so that the
    /// lines of a function whose log is live come as they are written; after
    /// a page without one, the activation is read to learn whether it ended.
    /// It ends at the trailer that says `eof`, or, once the activation is
    /// final, at the end of its log. A log may be stored a moment after the
    /// record of its activation, so a page without a line is then read again
    /// three times at most, counted from the end whatever lines come between,
    /// 100 ms after it and twice as long before each next read: the follow
    /// waits 700 ms at most once the activation ended, and reads the page
    /// after one with lines at once. A follower that read lines goes on while
    /// the activation is not on record yet, as a call whose caller waits is
    /// not until it ends.
    ///
    /// ```no_run
    /// # async fn run(client: sous_client::Client, id: &str) -> sous_client::Result<()> {
    /// use futures::TryStreamExt;
    /// use sous_client::types::LogOptions;
    ///
    /// let mut lines = Box::pin(client.logs().follow(id, LogOptions::default()));
    /// while let Some(entry) = lines.try_next().await? {
    ///     println!("{:>4} {}", entry.offset, entry.line);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn follow(
        &self,
        activation_id: &str,
        options: LogOptions,
    ) -> impl Stream<Item = Result<LogEntry>> + Send + 'static + use<> {
        LogStream::new(self.client.clone(), activation_id, options, true).into_stream()
    }
}

/// A line of an NDJSON page: a [`LogEntry`], which has an `offset`, the
/// trailer, which has `eof`, or a line of a kind this crate does not know.
#[derive(Deserialize)]
struct Line {
    #[serde(default)]
    offset: Option<i64>,
    #[serde(default)]
    line: Option<String>,
    #[serde(default)]
    eof: Option<bool>,
    #[serde(default)]
    next_cursor: Option<String>,
}

/// The lines of the body of a page, which the client read whole, so that a
/// page whose body broke off is read again as any call is.
struct Lines {
    body: Bytes,
}

impl Lines {
    /// The next line, its line break included, or `None` at the end of the
    /// body.
    fn next(&mut self) -> Option<Bytes> {
        if self.body.is_empty() {
            return None;
        }
        let end = self
            .body
            .iter()
            .position(|b| *b == b'\n')
            .map_or(self.body.len(), |at| at + 1);
        Some(self.body.split_to(end))
    }
}

enum Phase {
    /// Ask for the page at the cursor.
    Fetch,
    /// Read the page.
    Read(Lines),
    /// Read the activation, to learn whether it ended.
    Wait,
    /// Read the page again after a pause.
    Pause(Duration),
    /// The stream ended.
    Done,
}

struct LogStream {
    logs: Logs,
    activation_id: String,
    cursor: Option<String>,
    /// The lines of a page, when the caller named a number; the server pages
    /// by its own otherwise.
    limit: Option<u32>,
    each: Duration,
    follow: bool,
    phase: Phase,
    entries: u32,
    /// The offset of the last line of the page read so far.
    last_offset: Option<i64>,
    terminal: bool,
    rereads: u32,
    /// Whether lines of the log were read, or the stream started past some.
    read: bool,
    /// When the last read of the log began, and the pause before the next
    /// one if the server did not hold it.
    fetched: Instant,
    pause: Duration,
    /// How the stream pauses between two reads: with [`sleep`], which tests
    /// replace to see the pauses without waiting for them.
    pauser: Pauser,
}

/// How a stream of a log pauses between two reads.
type Pauser = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

impl LogStream {
    fn new(client: Client, activation_id: &str, options: LogOptions, follow: bool) -> Self {
        let cursor = options.cursor.filter(|c| !c.is_empty());
        LogStream {
            logs: Logs::new(client),
            activation_id: activation_id.to_owned(),
            read: cursor.is_some(),
            cursor,
            limit: options.limit.map(|limit| limit.clamp(1, 500)),
            each: options
                .wait
                .unwrap_or(MAX_WAIT)
                .clamp(Duration::from_millis(1), MAX_WAIT),
            follow,
            phase: Phase::Fetch,
            entries: 0,
            last_offset: None,
            terminal: false,
            rereads: 0,
            fetched: Instant::now(),
            pause: FIRST_PAUSE,
            pauser: Arc::new(|duration| Box::pin(sleep(duration))),
        }
    }

    fn into_stream(self) -> impl Stream<Item = Result<LogEntry>> + Send + 'static {
        stream::try_unfold(self, |mut state| async move {
            Ok(state.next().await?.map(|entry| (entry, state)))
        })
    }

    async fn next(&mut self) -> Result<Option<LogEntry>> {
        loop {
            match &mut self.phase {
                Phase::Done => return Ok(None),
                Phase::Fetch => {
                    let hold = (self.follow && !self.terminal).then(|| wait_param(self.each));
                    self.fetched = Instant::now();
                    let answer = self
                        .logs
                        .client
                        .call::<ActivationLogs>(
                            "getActivationLogs",
                            Method::GET,
                            self.logs.path(&self.activation_id),
                        )
                        .query("format", "ndjson")
                        .query_opt("wait", hold.as_deref())
                        .query_opt("cursor", self.cursor.as_deref())
                        .query_opt("limit", self.limit)
                        .accept(Some("application/x-ndjson"))
                        .response()
                        .await?;
                    self.entries = 0;
                    self.last_offset = None;
                    self.phase = Phase::Read(Lines { body: answer.body });
                }
                Phase::Read(lines) => {
                    let Some(raw) = lines.next() else {
                        return Err(Error::Protocol {
                            operation: "getActivationLogs",
                            reason: "the page of the log ended without its trailer".into(),
                        });
                    };
                    if raw.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    let line: Line =
                        serde_json::from_slice(&raw).map_err(|source| Error::Decode {
                            operation: "getActivationLogs",
                            source,
                        })?;
                    match (line.eof, line.offset) {
                        (Some(eof), _) => self.end_of_page(eof, line.next_cursor),
                        (None, Some(offset)) => {
                            self.entries += 1;
                            self.read = true;
                            self.last_offset = Some(offset);
                            return Ok(Some(LogEntry {
                                offset,
                                line: line.line.unwrap_or_default(),
                            }));
                        }
                        // v1 only grows: a line of another kind, which a
                        // later server may add, is no line of the log.
                        (None, None) => {}
                    }
                }
                Phase::Wait => {
                    match self
                        .logs
                        .client
                        .activations()
                        .get(&self.activation_id)
                        .await
                    {
                        Ok(activation) => self.terminal = activation.status.is_terminal(),
                        // A call whose caller waits is on record only once
                        // it ended; the live log of one that runs is there
                        // before.
                        Err(err) if self.read && err.code() == Some(&ErrorCode::NotFound) => {}
                        Err(err) => return Err(err),
                    }
                    if !self.terminal && self.fetched.elapsed() < HELD_AT_LEAST {
                        (self.pauser)(self.pause).await;
                        self.pause = (self.pause * 2).min(LONGEST_PAUSE);
                    }
                    self.phase = Phase::Fetch;
                }
                Phase::Pause(pause) => {
                    (self.pauser)(*pause).await;
                    self.phase = Phase::Fetch;
                }
            }
        }
    }

    /// What follows the trailer of a page.
    fn end_of_page(&mut self, eof: bool, next_cursor: Option<String>) {
        let read_from = self.cursor.take();
        self.cursor = match (next_cursor.filter(|c| !c.is_empty()), self.last_offset) {
            (Some(next), _) => Some(next),
            // A trailer without a cursor would read the page again: go on
            // after its last line.
            (None, Some(last)) => Some((last + 1).to_string()),
            (None, None) => read_from.clone(),
        };
        if self.entries > 0 {
            self.pause = FIRST_PAUSE;
        }
        self.phase = if eof {
            Phase::Done
        } else if !self.follow {
            // A list reads on while its pages hold lines, full or not: a
            // page without one is the end of what is stored now. A cursor
            // that does not move would read the same page for ever.
            if self.entries > 0 && self.cursor != read_from {
                Phase::Fetch
            } else {
                Phase::Done
            }
        } else if self.entries > 0 {
            // Lines came, of a full page or of a live log: there may be more
            // already. The page sent no limit unless the caller named one, so
            // a full page is not told from another, as in the Go SDK.
            Phase::Fetch
        } else if !self.terminal {
            Phase::Wait
        } else {
            // The activation ended, and its log may be stored a moment after
            // its record: read it again a few times before taking the end of
            // what is stored as the end of the log, 100 ms after this page
            // and twice as long before each next read. The reads count from
            // the end, whatever lines come between, so that the follow waits
            // 700 ms at most once the activation ended.
            self.rereads += 1;
            if self.rereads > MAX_REREADS {
                Phase::Done
            } else {
                Phase::Pause(FIRST_PAUSE * (1 << (self.rereads - 1)))
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A follower of a log whose activation ended, with the options a caller
    /// gives by default.
    fn after_the_end() -> LogStream {
        let client = Client::builder()
            .base_url("http://127.0.0.1:9")
            .tenant("acme")
            .build()
            .expect("client");
        let mut stream = LogStream::new(client, "act-1", LogOptions::default(), true);
        stream.terminal = true;
        stream
    }

    /// A page that held lines may not be the last, full or not: without a
    /// limit of the caller's, the follower cannot tell a full page, and reads
    /// the next at once, as the Go SDK does.
    #[test]
    fn after_the_end_a_page_with_lines_is_followed_by_the_next_at_once() {
        let mut stream = after_the_end();
        stream.entries = 2;
        stream.last_offset = Some(1);
        stream.end_of_page(false, Some("2".into()));
        assert!(matches!(stream.phase, Phase::Fetch));
        assert_eq!(stream.cursor.as_deref(), Some("2"));
    }

    /// Once the activation ended, a page without a line is read again three
    /// times at most, 100 ms after it and twice as long before each next
    /// read, as the three SDKs do.
    #[test]
    fn after_the_end_an_empty_page_is_read_again_three_times_at_most() {
        let mut stream = after_the_end();
        let mut pauses = Vec::new();
        for _ in 0..4 {
            stream.end_of_page(false, Some("0".into()));
            pauses.push(match stream.phase {
                Phase::Pause(pause) => Some(pause),
                Phase::Done => None,
                _ => panic!("neither a pause nor the end"),
            });
        }
        let ms = |ms| Some(Duration::from_millis(ms));
        assert_eq!(pauses, [ms(100), ms(200), ms(400), None]);
    }

    /// The three reads again count from the end of the activation, whatever
    /// lines come between, so that the follow waits 700 ms at most after the
    /// end; a page with lines is followed by the next read at once. The
    /// scenario of the Go SDK's TestFollowReadsAnEndedLogThreeTimesMoreAtMost:
    /// pages empty, empty, empty, empty, lines, then empty; an activation
    /// that runs, runs, then succeeds; a server that answers at once.
    #[tokio::test]
    async fn the_reads_after_the_end_count_from_the_end_whatever_lines_come_between() {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use serde_json::json;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let pages = AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path("/v1/tenants/acme/activations/act-1/logs"))
            .respond_with(move |_: &wiremock::Request| {
                let body = match pages.fetch_add(1, Ordering::SeqCst) {
                    4 => concat!(
                        "{\"offset\":0,\"line\":\"a\"}\n{\"offset\":1,\"line\":\"b\"}\n",
                        "{\"eof\":false,\"next_cursor\":\"2\",\"truncated\":false}\n"
                    ),
                    _ => "{\"eof\":false,\"next_cursor\":\"\",\"truncated\":false}\n",
                };
                ResponseTemplate::new(200).set_body_raw(body, "application/x-ndjson")
            })
            .mount(&server)
            .await;
        let reads = AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path("/v1/tenants/acme/activations/act-1"))
            .respond_with(move |_: &wiremock::Request| {
                let status = match reads.fetch_add(1, Ordering::SeqCst) {
                    0 | 1 => "running",
                    _ => "success",
                };
                ResponseTemplate::new(200).set_body_json(json!({
                    "activation_id": "act-1", "tenant": "acme", "namespace": "default",
                    "function": "hello", "ref": {"function": "hello", "alias": "prod"},
                    "trigger": {"type": "api", "source": {}},
                    "status": status, "start_ms": 1, "result_truncated": false
                }))
            })
            .mount(&server)
            .await;

        let client = Client::builder()
            .base_url(server.uri())
            .tenant("acme")
            .build()
            .expect("client");
        let mut stream = LogStream::new(client, "act-1", LogOptions::default(), true);
        let pauses = Arc::new(Mutex::new(Vec::new()));
        let seen = pauses.clone();
        stream.pauser = Arc::new(move |pause| {
            seen.lock().expect("pauses").push(pause);
            Box::pin(async {})
        });
        let entries: Vec<LogEntry> = futures::TryStreamExt::try_collect(stream.into_stream())
            .await
            .expect("the log");

        assert_eq!(entries.len(), 2);
        let ms = Duration::from_millis;
        assert_eq!(
            *pauses.lock().expect("pauses"),
            [ms(100), ms(200), ms(100), ms(200), ms(400)]
        );
        let paths: Vec<String> = server
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .map(|r| {
                r.url
                    .path()
                    .rsplit('/')
                    .next()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect();
        let count = |last: &str| paths.iter().filter(|p| *p == last).count();
        assert_eq!((count("logs"), count("act-1")), (8, 3), "{paths:?}");
    }
}
