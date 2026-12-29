//! The log, codeQ, the secrets, the heartbeats of Cadence activities, the
//! workflows of Cadence and the calls of other functions.

use std::collections::BTreeMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::abi;
use crate::error::{CsError, check, code};
use crate::kv::to_json;
use crate::response::{HttpResponse, Response};

/// Lines of the activation's log, read with `cs fn logs`: `[level]
/// message`, with the secrets of the version replaced by `[redacted]`.
pub mod log {
    use crate::abi;

    fn write(level: i32, message: &str) {
        // The log has no failure a function can act on.
        let _ = abi::log_write(level, message.as_bytes());
    }

    /// Writes `[info] message`.
    pub fn info(message: &str) {
        write(abi::CS_LOG_INFO, message);
    }

    /// Writes `[warn] message`.
    pub fn warn(message: &str) {
        write(abi::CS_LOG_WARN, message);
    }

    /// Writes `[error] message`.
    pub fn error(message: &str) {
        write(abi::CS_LOG_ERROR, message);
    }
}

/// Messages on the codeQ topics of the tenant.
pub mod codeq {
    use serde::Serialize;

    use crate::abi;
    use crate::error::{CsError, check};
    use crate::kv::to_json;

    /// Publishes payload, JSON or text, on topic, which must match one of
    /// `capabilities.codeq.publishTopics`; topics under `cs.` are the
    /// platform's.
    pub fn publish(topic: &str, payload: &[u8]) -> Result<(), CsError> {
        check(abi::codeq_publish(topic.as_bytes(), payload)).map(drop)
    }

    /// Publishes payload as JSON.
    pub fn publish_json<T: Serialize + ?Sized>(topic: &str, payload: &T) -> Result<(), CsError> {
        publish(topic, &to_json(payload)?)
    }
}

/// The secrets the version's configuration names (`config.secrets`),
/// fetched when the invocation starts.
pub mod env {
    use crate::abi;
    use crate::error::{CsError, check, code};

    /// The value of the secret name, or `None` when the version has no
    /// such secret.
    pub fn get(name: &str) -> Result<Option<String>, CsError> {
        check(abi::env_get(name.as_bytes()))?
            .map(|bytes| {
                String::from_utf8(bytes).map_err(|_| {
                    CsError::new(
                        code::CS_VALIDATION_FAILED,
                        format!("the secret {name} is not UTF-8"),
                    )
                })
            })
            .transpose()
    }

    /// The names of the secrets, sorted.
    pub fn list() -> Result<Vec<String>, CsError> {
        let bytes = check(abi::env_list())?.unwrap_or_default();
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        serde_json::from_slice(&bytes).map_err(|e| {
            CsError::new(
                code::CS_INTERNAL,
                format!("the host answered names that are not a JSON array: {e}"),
            )
        })
    }
}

/// The Cadence activity the invocation runs, when it runs one: its trigger
/// is `cadence`, and its event a [`CadenceEvent`](crate::CadenceEvent); and
/// the workflows of the domains the manifest lists in
/// `capabilities.cadence.domains`, which must be domains of the tenant.
///
/// A call of the workflow API to another domain fails with
/// `CS_RUNTIME_CAPABILITY_DENIED`; one Cadence cannot serve with
/// `CS_CADENCE_UNAVAILABLE`, which calling again may change; one of a domain,
/// workflow or run Cadence does not have, or of a run that closed already
/// for a signal, a cancellation or a termination, with `CS_NOT_FOUND`; and
/// one of a request the host cannot take with `CS_VALIDATION_FAILED`.
///
/// ```
/// use serde_json::json;
/// use sous_function::{CsError, cadence};
/// use sous_function::cadence::{WorkflowRef, WorkflowStart};
///
/// fn order(id: &str) -> Result<Option<serde_json::Value>, CsError> {
///     let run = cadence::start_workflow(&WorkflowStart {
///         input: Some(json!({ "order": id })),
///         ..WorkflowStart::new("orders", format!("order-{id}"), "OrderFlow", "orders", 3600.0)
///     })?;
///     let order = WorkflowRef::new("orders", run.workflow_id).with_run_id(run.run_id);
///     cadence::signal_workflow(&order, "paid", Some(&json!({ "amount": 7 })))?;
///     cadence::workflow_result_json(&order, Some(5_000))
/// }
/// ```
pub mod cadence {
    use std::collections::BTreeMap;

    use serde::de::DeserializeOwned;
    use serde::{Deserialize, Serialize};
    use serde_json::{Map, Value};

    use crate::abi;
    use crate::error::{CsError, check, code};
    use crate::kv::to_json;

    /// Records a heartbeat of the activity, with details as its progress:
    /// any JSON value, as bytes, or no bytes for none.
    ///
    /// An activity with a heartbeat timeout sends one more often than that,
    /// or Cadence times it out. The invoker sends at most
    /// `cs_cadence_poller.heartbeat.max_per_second` heartbeats of an
    /// activity a second; a call that comes sooner returns at once.
    ///
    /// A heartbeat is also how the activity hears that its workflow asked to
    /// cancel it: the call then fails with
    /// [`CS_CADENCE_CANCELED`](crate::code::CS_CADENCE_CANCELED), and so
    /// does every heartbeat after it. A handler that returns that error, as
    /// `?` does, ends the invocation as canceled, as a cs-js function ends
    /// that does not catch it, and the activity is answered as canceled. A
    /// handler that cleans up first returns the error when it is done, and
    /// one that answers instead completes the activity.
    ///
    /// ```
    /// use serde_json::json;
    /// use sous_function::{CsError, cadence, code};
    ///
    /// fn export(pages: u32) -> Result<(), CsError> {
    ///     for page in 0..pages {
    ///         // ... write the page ...
    ///         if let Err(error) = cadence::heartbeat_json(&json!({ "page": page })) {
    ///             if error.code() == code::CS_CADENCE_CANCELED {
    ///                 // ... remove what was written ...
    ///             }
    ///             return Err(error);
    ///         }
    ///     }
    ///     Ok(())
    /// }
    /// ```
    ///
    /// Only the error of the last host call that failed ends the invocation
    /// as that error (see [`CsError`]). When a host call of the cleaning up
    /// failed too, a new heartbeat reports the cancellation again.
    ///
    /// The call also fails with `CS_RUNTIME_CAPABILITY_DENIED` when the
    /// invocation is no Cadence activity, with `CS_VALIDATION_FAILED` when
    /// details are not JSON, and with `CS_CADENCE_HEARTBEAT_FAILED` when
    /// Cadence could not be told, which calling again may change.
    pub fn heartbeat(details: &[u8]) -> Result<(), CsError> {
        check(abi::cadence_heartbeat(details)).map(drop)
    }

    /// [`heartbeat`] with details as JSON.
    pub fn heartbeat_json<T: Serialize + ?Sized>(details: &T) -> Result<(), CsError> {
        heartbeat(&to_json(details)?)
    }

    /// A run of a workflow: the one `run_id` names, or, without it, the open
    /// run of `workflow_id`, or else its last one.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct WorkflowRef {
        /// The Cadence domain of the workflow.
        pub domain: String,
        /// The ID of the workflow.
        pub workflow_id: String,
        /// The ID of the run.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub run_id: Option<String>,
    }

    impl WorkflowRef {
        /// The open run of workflow_id, or else its last one.
        pub fn new(domain: impl Into<String>, workflow_id: impl Into<String>) -> Self {
            Self {
                domain: domain.into(),
                workflow_id: workflow_id.into(),
                run_id: None,
            }
        }

        /// The run run_id of the workflow.
        #[must_use]
        pub fn with_run_id(mut self, run_id: impl Into<String>) -> Self {
            self.run_id = Some(run_id.into());
            self
        }
    }

    /// A start of a run of a workflow: its domain, its ID and type, the task
    /// list its decisions go to, how long it may take, in seconds, and the
    /// rest the host contract names, each left out when it is `None`.
    #[derive(Debug, Clone, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct WorkflowStart {
        /// The Cadence domain of the workflow.
        pub domain: String,
        /// The ID of the workflow.
        pub workflow_id: String,
        /// The type of the workflow.
        pub workflow_type: String,
        /// The task list the decisions of the run go to.
        pub task_list: String,
        /// The input of the run, any JSON value.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub input: Option<Value>,
        /// How long the run may take.
        pub execution_start_to_close_timeout_seconds: f64,
        /// How long a decision task may take; 10 when left out.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub task_start_to_close_timeout_seconds: Option<f64>,
        /// `AllowDuplicateFailedOnly`, `AllowDuplicate`, `RejectDuplicate` or
        /// `TerminateIfRunning`: whether an ID an earlier run used may start
        /// another. Cadence applies `AllowDuplicateFailedOnly` when it is left
        /// out.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub workflow_id_reuse_policy: Option<String>,
        /// How Cadence starts the run again after it failed:
        /// `{initialIntervalSeconds, backoffCoefficient,
        /// maximumIntervalSeconds, maximumAttempts, nonRetriableErrorReasons,
        /// expirationIntervalSeconds}`.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub retry_policy: Option<Value>,
        /// A cron expression: Cadence starts a run at every time it names.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub cron_schedule: Option<String>,
        /// Values Cadence keeps with the run, which a description shows.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub memo: Option<BTreeMap<String, Value>>,
        /// The search attributes the run starts with, by name. Cadence takes
        /// the names its cluster has registered, each with a value of the
        /// type of the attribute, and refuses a start that names another
        /// with `CS_VALIDATION_FAILED`.
        #[serde(skip_serializing_if = "Option::is_none")]
        pub search_attributes: Option<BTreeMap<String, Value>>,
    }

    impl WorkflowStart {
        /// A start of a run of workflow_type, with the ID workflow_id, on the
        /// task list task_list of domain, which may take
        /// execution_timeout_seconds; nothing else set.
        pub fn new(
            domain: impl Into<String>,
            workflow_id: impl Into<String>,
            workflow_type: impl Into<String>,
            task_list: impl Into<String>,
            execution_timeout_seconds: f64,
        ) -> Self {
            Self {
                domain: domain.into(),
                workflow_id: workflow_id.into(),
                workflow_type: workflow_type.into(),
                task_list: task_list.into(),
                execution_start_to_close_timeout_seconds: execution_timeout_seconds,
                ..Self::default()
            }
        }
    }

    /// A run a start started.
    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[serde(rename_all = "camelCase")]
    #[non_exhaustive]
    pub struct WorkflowRun {
        /// The ID of the workflow.
        pub workflow_id: String,
        /// The ID of the run.
        pub run_id: String,
    }

    /// What Cadence knows of a run.
    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[serde(rename_all = "camelCase")]
    #[non_exhaustive]
    pub struct WorkflowDescription {
        /// The ID of the workflow.
        pub workflow_id: String,
        /// The ID of the run.
        pub run_id: String,
        /// The type of the workflow.
        pub workflow_type: String,
        /// The task list of the run.
        pub task_list: String,
        /// `OPEN` or `CLOSED`.
        pub status: String,
        /// How a closed run ended: `COMPLETED`, `FAILED`, `CANCELED`,
        /// `TERMINATED`, `CONTINUED_AS_NEW` or `TIMED_OUT`; `None` while it is
        /// open.
        pub close_status: Option<String>,
        /// When the run started, in Unix milliseconds.
        pub start_time_ms: i64,
        /// When it closed; `None` while it is open.
        pub close_time_ms: Option<i64>,
        /// What the start kept with the run.
        #[serde(default)]
        pub memo: BTreeMap<String, Value>,
        /// The search attributes of the run: those of its start, with what
        /// its workflow set since.
        #[serde(default)]
        pub search_attributes: BTreeMap<String, Value>,
    }

    /// The request of a call: the members of base and those of more that are
    /// not `None`.
    fn request<T: Serialize>(base: &T, more: &[(&str, Option<Value>)]) -> Result<Vec<u8>, CsError> {
        let mut members = match serde_json::to_value(base) {
            Ok(Value::Object(members)) => members,
            _ => Map::new(),
        };
        for (name, value) in more {
            if let Some(value) = value {
                members.insert((*name).to_string(), value.clone());
            }
        }
        to_json(&Value::Object(members))
    }

    /// What a call that answers JSON answered, as T.
    fn decoded<T: DeserializeOwned>(answer: Option<Vec<u8>>) -> Result<T, CsError> {
        let bytes = answer.unwrap_or_default();
        serde_json::from_slice(&bytes).map_err(|e| {
            CsError::new(
                code::CS_INTERNAL,
                format!("the host answered what the call does not answer: {e}"),
            )
        })
    }

    /// Bytes a workflow answered, as JSON of T.
    fn json_of<T: DeserializeOwned>(bytes: Option<Vec<u8>>) -> Result<Option<T>, CsError> {
        bytes
            .map(|b| {
                serde_json::from_slice(&b).map_err(|e| {
                    CsError::new(
                        code::CS_VALIDATION_FAILED,
                        format!("the workflow did not answer the JSON expected: {e}"),
                    )
                })
            })
            .transpose()
    }

    fn text(value: Option<&str>) -> Option<Value> {
        value.map(|v| Value::String(v.to_string()))
    }

    /// Starts a run of a workflow and returns it. It fails with
    /// `CS_ALREADY_EXISTS` when an open run holds the workflow ID, or the
    /// policy of reuse of the start refuses it.
    pub fn start_workflow(start: &WorkflowStart) -> Result<WorkflowRun, CsError> {
        let answer = check(abi::cadence_workflow_answer(
            "cs_cadence_start_workflow",
            &request(start, &[])?,
        ))?;
        decoded(answer)
    }

    /// Sends a signal, with input, to a run.
    pub fn signal_workflow(
        run: &WorkflowRef,
        signal_name: &str,
        input: Option<&Value>,
    ) -> Result<(), CsError> {
        let request = request(
            run,
            &[
                ("signalName", text(Some(signal_name))),
                ("input", input.cloned()),
            ],
        )?;
        check(abi::cadence_workflow_done(
            "cs_cadence_signal_workflow",
            &request,
        ))
        .map(drop)
    }

    /// Sends a signal to the open run of the workflow ID of start, which it
    /// starts first when the ID has none, and returns the run the signal went
    /// to.
    pub fn signal_with_start_workflow(
        start: &WorkflowStart,
        signal_name: &str,
        signal_input: Option<&Value>,
    ) -> Result<WorkflowRun, CsError> {
        let request = request(
            start,
            &[
                ("signalName", text(Some(signal_name))),
                ("signalInput", signal_input.cloned()),
            ],
        )?;
        decoded(check(abi::cadence_workflow_answer(
            "cs_cadence_signal_with_start_workflow",
            &request,
        ))?)
    }

    /// Asks a run a query, with args, and returns the bytes the workflow
    /// answered, or `None` when it answered nothing. It fails with
    /// `CS_CADENCE_QUERY_FAILED` when the workflow answered with a failure.
    pub fn query_workflow(
        run: &WorkflowRef,
        query_type: &str,
        args: Option<&Value>,
    ) -> Result<Option<Vec<u8>>, CsError> {
        let request = request(
            run,
            &[
                ("queryType", text(Some(query_type))),
                ("args", args.cloned()),
            ],
        )?;
        check(abi::cadence_workflow_answer(
            "cs_cadence_query_workflow",
            &request,
        ))
    }

    /// [`query_workflow`] with the answer decoded from JSON.
    pub fn query_workflow_json<T: DeserializeOwned>(
        run: &WorkflowRef,
        query_type: &str,
        args: Option<&Value>,
    ) -> Result<Option<T>, CsError> {
        json_of(query_workflow(run, query_type, args)?)
    }

    /// Asks a run to cancel itself, for cause; asking twice is no failure.
    pub fn cancel_workflow(run: &WorkflowRef, cause: Option<&str>) -> Result<(), CsError> {
        let request = request(run, &[("cause", text(cause))])?;
        check(abi::cadence_workflow_done(
            "cs_cadence_cancel_workflow",
            &request,
        ))
        .map(drop)
    }

    /// Ends a run at once, for reason, with details.
    pub fn terminate_workflow(
        run: &WorkflowRef,
        reason: Option<&str>,
        details: Option<&Value>,
    ) -> Result<(), CsError> {
        let request = request(
            run,
            &[("reason", text(reason)), ("details", details.cloned())],
        )?;
        check(abi::cadence_workflow_done(
            "cs_cadence_terminate_workflow",
            &request,
        ))
        .map(drop)
    }

    /// What Cadence knows of a run.
    pub fn describe_workflow(run: &WorkflowRef) -> Result<WorkflowDescription, CsError> {
        decoded(check(abi::cadence_workflow_answer(
            "cs_cadence_describe_workflow",
            &request(run, &[])?,
        ))?)
    }

    /// Waits until a run closes, timeout_ms at the most and never past half a
    /// second before the deadline of the invocation, and returns the bytes it
    /// completed with, or `None` when it completed with nothing. It fails with
    /// `CS_CADENCE_WORKFLOW_FAILED` when the run failed, timed out, was
    /// canceled or was terminated, and with `CS_RUNTIME_TIMEOUT` when it is
    /// still open as the wait ends.
    pub fn workflow_result(
        run: &WorkflowRef,
        timeout_ms: Option<u32>,
    ) -> Result<Option<Vec<u8>>, CsError> {
        let request = request(run, &[("timeoutMs", timeout_ms.map(Value::from))])?;
        check(abi::cadence_workflow_answer(
            "cs_cadence_workflow_result",
            &request,
        ))
    }

    /// [`workflow_result`] with the result decoded from JSON.
    pub fn workflow_result_json<T: DeserializeOwned>(
        run: &WorkflowRef,
        timeout_ms: Option<u32>,
    ) -> Result<Option<T>, CsError> {
        json_of(workflow_result(run, timeout_ms)?)
    }
}

/// The request of [`invoke`].
#[derive(Serialize)]
struct InvokeRequest<'a> {
    #[serde(rename = "ref")]
    reference: &'a str,
    event: serde_json::Value,
    #[serde(rename = "timeoutMs", skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u32>,
}

/// What a function [`invoke`] called answered, under the response rule: its
/// status, headers and body, and the activation that ran it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Invoked {
    /// The activation that ran the function.
    #[serde(default)]
    pub activation_id: String,
    /// The status.
    pub status_code: u16,
    /// The headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// The body; base64 when `is_base64_encoded`.
    #[serde(default)]
    pub body: String,
    /// Whether the body is base64.
    #[serde(default)]
    pub is_base64_encoded: bool,
}

impl Invoked {
    /// The bytes of the body.
    pub fn bytes(&self) -> Result<Vec<u8>, CsError> {
        if !self.is_base64_encoded {
            return Ok(self.body.clone().into_bytes());
        }
        STANDARD.decode(&self.body).map_err(|e| {
            CsError::new(
                code::CS_VALIDATION_FAILED,
                format!("the body is not base64: {e}"),
            )
        })
    }

    /// The body as text.
    pub fn text(&self) -> Result<String, CsError> {
        String::from_utf8(self.bytes()?)
            .map_err(|_| CsError::new(code::CS_VALIDATION_FAILED, "the body is not UTF-8"))
    }

    /// The body decoded from JSON; `None` when there is none.
    pub fn json<T: DeserializeOwned>(&self) -> Result<Option<T>, CsError> {
        let bytes = self.bytes()?;
        if bytes.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(&bytes).map(Some).map_err(|e| {
            CsError::new(
                code::CS_VALIDATION_FAILED,
                format!("the body is not the JSON expected: {e}"),
            )
        })
    }
}

impl From<Invoked> for Response {
    /// What the function answered, as this function's own answer.
    fn from(invoked: Invoked) -> Self {
        let mut http = HttpResponse::new(invoked.status_code);
        for (name, value) in invoked.headers {
            http = http.header(name, value);
        }
        let http = match (invoked.is_base64_encoded, invoked.body.is_empty()) {
            (_, true) => http,
            (false, false) => http.body(invoked.body),
            (true, false) => match STANDARD.decode(&invoked.body) {
                Ok(bytes) => http.bytes(&bytes),
                Err(_) => http.body(invoked.body),
            },
        };
        http.into()
    }
}

/// Calls a function of the tenant and waits for its answer.
///
/// reference is `function`, `namespace/function`, and `@alias` or
/// `@version` after it (the latest version without); the function must be
/// one of the manifest's `capabilities.invoke.functions`, or the call fails
/// with `CS_RUNTIME_CAPABILITY_DENIED`. It runs as an activation of its own,
/// a child of this one, until the earlier of this function's deadline, its
/// own timeout and `timeout_ms`. It fails with `CS_INVOKE_FAILED` when the
/// function failed, with [`CsError::function_error`] when it chose a code,
/// `CS_RUNTIME_TIMEOUT` when it ran out of time, `CS_NOT_FOUND`,
/// `CS_INVOKE_DEPTH_EXCEEDED`, and `CS_CONCURRENCY_LIMIT` or
/// `CS_TENANT_INFLIGHT_LIMIT` when there is no room for it now.
pub fn invoke<T: Serialize + ?Sized>(
    reference: &str,
    event: &T,
    timeout_ms: Option<u32>,
) -> Result<Invoked, CsError> {
    let event = serde_json::to_value(event).map_err(|e| {
        CsError::new(
            code::CS_VALIDATION_FAILED,
            format!("the event is not JSON: {e}"),
        )
    })?;
    let request = to_json(&InvokeRequest {
        reference,
        event,
        timeout_ms,
    })?;
    let bytes = check(abi::invoke(&request))?.unwrap_or_default();
    serde_json::from_slice(&bytes).map_err(|e| {
        CsError::new(
            code::CS_INTERNAL,
            format!("the host answered a call that is not a response: {e}"),
        )
    })
}
