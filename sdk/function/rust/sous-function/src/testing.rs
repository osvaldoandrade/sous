//! A host for the tests of the crate, which answers the calls as cs-wasm
//! does: through the stand-ins of the imports, with statuses, buffers from
//! cs_alloc and the last failure. Keys under `ok:` are allowed; requests go
//! to api.example.com; functions under billing/ may be called; the
//! workflows of the Cadence domain orders may be started and talked to; and
//! the invocation is a Cadence activity once a test says so.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use serde_json::{Value, json};

use crate::abi::host::{Failure, Host, install as install_host};
use crate::abi::{
    CS_ERR_CANCELED, CS_ERR_CAP_DENIED, CS_ERR_HOST_FAILURE, CS_ERR_INVALID_ARG, CS_KV_IF_ABSENT,
};

#[derive(Default)]
pub(crate) struct State {
    pub(crate) kv: BTreeMap<String, Vec<u8>>,
    pub(crate) logs: Vec<String>,
    pub(crate) published: Vec<(String, Vec<u8>)>,
    pub(crate) env: BTreeMap<String, String>,
    pub(crate) requests: Vec<Value>,
    /// Whether the invocation is a Cadence activity, whose heartbeats are
    /// recorded, and whether its workflow asked to cancel it.
    pub(crate) activity: bool,
    pub(crate) cancel_requested: bool,
    /// The details of the heartbeats recorded.
    pub(crate) heartbeats: Vec<Vec<u8>>,
    /// The calls of the workflow API: the import and the request.
    pub(crate) workflow_calls: Vec<(String, Value)>,
}

/// What the host of a test saw.
#[derive(Clone, Default)]
pub(crate) struct Seen(Rc<RefCell<State>>);

impl Seen {
    pub(crate) fn lines(&self) -> Vec<String> {
        self.0.borrow().logs.clone()
    }

    pub(crate) fn state(&self) -> std::cell::RefMut<'_, State> {
        self.0.borrow_mut()
    }
}

/// Puts a host of the tests in place for this thread.
pub(crate) fn install() -> Seen {
    let seen = Seen::default();
    install_host(Fake(seen.clone()));
    seen
}

struct Fake(Seen);

fn failure(status: i32, code: &str, message: &str, retryable: bool) -> Failure {
    Failure {
        status,
        json: json!({"code": code, "message": message, "retryable": retryable}).to_string(),
    }
}

fn allowed(key: &[u8]) -> Result<String, Failure> {
    let key = String::from_utf8_lossy(key).into_owned();
    if key.starts_with("ok:") {
        return Ok(key);
    }
    Err(failure(
        CS_ERR_CAP_DENIED,
        "CS_RUNTIME_CAPABILITY_DENIED",
        "kv prefix not allowed",
        false,
    ))
}

fn json_of(bytes: &[u8]) -> Option<Value> {
    serde_json::from_slice(bytes).ok()
}

impl Host for Fake {
    fn log(&mut self, level: i32, msg: &[u8]) {
        let level = ["info", "warn", "error"]
            .get(level as usize)
            .unwrap_or(&"info");
        self.0
            .state()
            .logs
            .push(format!("[{level}] {}", String::from_utf8_lossy(msg)));
    }

    fn kv_get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, Failure> {
        let key = allowed(key)?;
        Ok(self.0.state().kv.get(&key).cloned())
    }

    fn kv_set(&mut self, key: &[u8], value: &[u8], _ttl: i32) -> Result<(), Failure> {
        let key = allowed(key)?;
        self.0.state().kv.insert(key, value.to_vec());
        Ok(())
    }

    fn kv_del(&mut self, key: &[u8]) -> Result<(), Failure> {
        let key = allowed(key)?;
        self.0.state().kv.remove(&key);
        Ok(())
    }

    fn kv_incr(&mut self, key: &[u8], by: i64, _ttl: i32) -> Result<i64, Failure> {
        let key = allowed(key)?;
        let mut state = self.0.state();
        let now = match state.kv.get(&key) {
            None => 0,
            Some(v) => json_of(v).and_then(|v| v.as_i64()).ok_or_else(|| {
                failure(
                    CS_ERR_INVALID_ARG,
                    "CS_VALIDATION_FAILED",
                    "the value is not an integer",
                    false,
                )
            })?,
        };
        let sum = now + by;
        state.kv.insert(key, sum.to_string().into_bytes());
        Ok(sum)
    }

    fn kv_set_if(
        &mut self,
        key: &[u8],
        value: &[u8],
        condition: i32,
        expected: &[u8],
        _ttl: i32,
    ) -> Result<bool, Failure> {
        let key = allowed(key)?;
        let mut state = self.0.state();
        let holds = match (condition, state.kv.get(&key)) {
            (CS_KV_IF_ABSENT, current) => current.is_none(),
            (_, Some(current)) => {
                json_of(current).is_some() && json_of(current) == json_of(expected)
            }
            (_, None) => false,
        };
        if holds {
            state.kv.insert(key, value.to_vec());
        }
        Ok(holds)
    }

    fn codeq_publish(&mut self, topic: &[u8], payload: &[u8]) -> Result<(), Failure> {
        self.0.state().published.push((
            String::from_utf8_lossy(topic).into_owned(),
            payload.to_vec(),
        ));
        Ok(())
    }

    fn http_fetch(&mut self, request: &[u8]) -> Result<Vec<u8>, Failure> {
        let request = json_of(request).unwrap_or_default();
        self.0.state().requests.push(request.clone());
        if !request["url"]
            .as_str()
            .unwrap_or_default()
            .starts_with("https://api.example.com/")
        {
            return Err(failure(
                CS_ERR_CAP_DENIED,
                "CS_RUNTIME_CAPABILITY_DENIED",
                "http host not allowed",
                false,
            ));
        }
        Ok(json!({"status": 201, "headers": {"content-type": "application/json"}, "body": "eyJvayI6dHJ1ZX0=", "isBase64Encoded": true})
            .to_string()
            .into_bytes())
    }

    fn env_get(&mut self, name: &[u8]) -> Result<Option<Vec<u8>>, Failure> {
        Ok(self
            .0
            .state()
            .env
            .get(&*String::from_utf8_lossy(name))
            .map(|v| v.clone().into_bytes()))
    }

    fn env_list(&mut self) -> Result<Vec<u8>, Failure> {
        let names: Vec<String> = self.0.state().env.keys().cloned().collect();
        Ok(serde_json::to_vec(&names).unwrap_or_default())
    }

    fn invoke(&mut self, request: &[u8]) -> Result<Vec<u8>, Failure> {
        let request = json_of(request).unwrap_or_default();
        self.0.state().requests.push(request.clone());
        match request["ref"].as_str().unwrap_or_default() {
            "billing/charge" => Ok(json!({
                "activationId": "act-child", "statusCode": 200, "headers": {"content-type": "application/json"},
                "body": request["event"].to_string(), "isBase64Encoded": false
            })
            .to_string()
            .into_bytes()),
            "billing/decline" => Err(Failure {
                status: CS_ERR_HOST_FAILURE,
                json: json!({"code": "CS_INVOKE_FAILED", "message": "billing/decline failed", "retryable": false,
                    "functionError": {"code": "CARD_DECLINED", "message": "the card was declined", "retryable": false}})
                .to_string(),
            }),
            _ => Err(failure(CS_ERR_CAP_DENIED, "CS_RUNTIME_CAPABILITY_DENIED", "invoke not allowed", false)),
        }
    }

    fn cadence_heartbeat(&mut self, details: &[u8]) -> Result<(), Failure> {
        let mut state = self.0.state();
        if !details.is_empty() && json_of(details).is_none() {
            return Err(failure(
                CS_ERR_INVALID_ARG,
                "CS_VALIDATION_FAILED",
                "the details of the heartbeat are not JSON",
                false,
            ));
        }
        if !state.activity {
            return Err(failure(
                CS_ERR_CAP_DENIED,
                "CS_RUNTIME_CAPABILITY_DENIED",
                "cadence heartbeat only for cadence trigger",
                false,
            ));
        }
        state.heartbeats.push(details.to_vec());
        if state.cancel_requested {
            return Err(failure(
                CS_ERR_CANCELED,
                "CS_CADENCE_CANCELED",
                "the workflow requested the cancellation of this activity",
                false,
            ));
        }
        Ok(())
    }

    fn cadence_workflow(
        &mut self,
        import: &str,
        request: &[u8],
    ) -> Result<Option<Vec<u8>>, Failure> {
        let request = json_of(request).ok_or_else(|| {
            failure(
                CS_ERR_INVALID_ARG,
                "CS_VALIDATION_FAILED",
                "the request is not a JSON object of the members of the call",
                false,
            )
        })?;
        self.0
            .state()
            .workflow_calls
            .push((import.to_string(), request.clone()));
        if request["domain"] != "orders" {
            return Err(failure(
                CS_ERR_CAP_DENIED,
                "CS_RUNTIME_CAPABILITY_DENIED",
                "the Cadence domain is not one of capabilities.cadence.domains",
                false,
            ));
        }
        let answer = match import {
            "cs_cadence_start_workflow" | "cs_cadence_signal_with_start_workflow" => {
                Some(json!({"workflowId": request["workflowId"], "runId": "run-1"}))
            }
            "cs_cadence_query_workflow" if request["queryType"] == "silent" => None,
            "cs_cadence_query_workflow" => Some(json!({"state": "paid", "args": request["args"]})),
            "cs_cadence_describe_workflow" => Some(json!({
                "workflowId": request["workflowId"], "runId": "run-1", "workflowType": "OrderFlow", "taskList": "orders",
                "status": "CLOSED", "closeStatus": "COMPLETED", "startTimeMs": 1, "closeTimeMs": 2, "memo": {"owner": "rust"},
                "searchAttributes": {"CustomKeywordField": "paid", "CustomIntField": 7}
            })),
            "cs_cadence_workflow_result" if request["workflowId"] == "failed" => {
                return Err(failure(
                    CS_ERR_HOST_FAILURE,
                    "CS_CADENCE_WORKFLOW_FAILED",
                    "the run run-1 of workflow failed failed",
                    false,
                ));
            }
            "cs_cadence_workflow_result" => Some(json!({"total": 9})),
            _ => None,
        };
        Ok(answer.map(|a| a.to_string().into_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::install;
    use crate::code;
    use crate::{cadence, codeq, env, http, invoke, kv, last_error, log};

    #[test]
    fn kv_stores_reads_and_removes() {
        let seen = install();
        assert_eq!(kv::get("ok:a").expect("get"), None);
        kv::set("ok:a", b"raw", 0).expect("set");
        assert_eq!(kv::get("ok:a").expect("get").as_deref(), Some(&b"raw"[..]));
        kv::set_json("ok:j", &json!({"n": 1}), 60).expect("set");
        assert_eq!(
            kv::get_json::<Value>("ok:j").expect("get"),
            Some(json!({"n": 1}))
        );
        assert_eq!(
            kv::get_json::<u8>("ok:a").expect_err("not JSON").code(),
            code::CS_VALIDATION_FAILED
        );
        kv::del("ok:a").expect("del");
        assert!(!seen.state().kv.contains_key("ok:a"));
    }

    #[test]
    fn kv_counts_and_sets_on_a_condition() {
        install();
        assert_eq!(kv::incr("ok:n", 2, 0).expect("incr"), 2);
        assert_eq!(kv::incr("ok:n", 3, 3600).expect("incr"), 5);
        assert!(kv::set_if("ok:lock", b"\"first\"", kv::Condition::Absent, 0).expect("set_if"));
        assert!(!kv::set_if("ok:lock", b"\"second\"", kv::Condition::Absent, 0).expect("set_if"));
        assert!(
            kv::set_if_json("ok:lock", "third", kv::Condition::Equals(b"\"first\""), 30)
                .expect("set_if")
        );
        assert_eq!(
            kv::get_json::<String>("ok:lock").expect("get").as_deref(),
            Some("third")
        );
        kv::set("ok:text", b"\"x\"", 0).expect("set");
        let error = kv::incr("ok:text", 1, 0).expect_err("not an integer");
        assert_eq!(
            (error.code(), error.retryable()),
            (code::CS_VALIDATION_FAILED, Some(false))
        );
    }

    #[test]
    fn a_refused_call_says_why() {
        install();
        let error = kv::get("nope:1").expect_err("refused");
        assert_eq!(error.code(), code::CS_RUNTIME_CAPABILITY_DENIED);
        assert_eq!(error.message(), "kv prefix not allowed");
        assert_eq!(error.retryable(), Some(false));
        assert_eq!(
            error.to_string(),
            "CS_RUNTIME_CAPABILITY_DENIED: kv prefix not allowed"
        );
        assert_eq!(last_error(), Some(error.clone()));
        // A call that succeeds leaves the last failure as it was.
        kv::set("ok:a", b"1", 0).expect("set");
        assert_eq!(last_error(), Some(error));
    }

    #[test]
    fn logs_codeq_and_secrets() {
        let seen = install();
        seen.state().env.insert("API_KEY".into(), "s3cr3t".into());
        seen.state().env.insert("OTHER".into(), "x".into());
        log::info("a");
        log::warn("b");
        log::error("c");
        assert_eq!(seen.lines(), ["[info] a", "[warn] b", "[error] c"]);
        codeq::publish_json("jobs.done", &json!({"id": 1})).expect("publish");
        codeq::publish("jobs.raw", b"text").expect("publish");
        assert_eq!(
            seen.state().published[0],
            ("jobs.done".to_string(), br#"{"id":1}"#.to_vec())
        );
        assert_eq!(env::get("API_KEY").expect("get").as_deref(), Some("s3cr3t"));
        assert_eq!(env::get("NOPE").expect("get"), None);
        assert_eq!(env::list().expect("list"), ["API_KEY", "OTHER"]);
    }

    #[test]
    fn a_request_and_its_answer() {
        let seen = install();
        let request = http::Request::post("https://api.example.com/x")
            .header("x-id", "1")
            .json(&json!({"q": 1}))
            .expect("JSON")
            .timeout_ms(500);
        let answer = http::fetch(&request).expect("fetch");
        assert!(answer.ok());
        assert_eq!(answer.status, 201);
        assert_eq!(answer.text().expect("text"), r#"{"ok":true}"#);
        assert_eq!(answer.json::<Value>().expect("JSON"), json!({"ok": true}));
        assert_eq!(
            seen.state().requests[0],
            json!({"url": "https://api.example.com/x", "method": "POST",
                "headers": {"content-type": "application/json", "x-id": "1"}, "body": "{\"q\":1}", "timeoutMs": 500})
        );
        http::fetch(&http::Request::get("https://api.example.com/b").bytes(&[0, 1]))
            .expect("fetch");
        assert_eq!(seen.state().requests[1]["body"], "AAE=");
        assert_eq!(seen.state().requests[1]["isBase64Encoded"], true);
        let refused =
            http::fetch(&http::Request::get("https://other.example/")).expect_err("refused");
        assert_eq!(refused.code(), code::CS_RUNTIME_CAPABILITY_DENIED);
    }

    #[test]
    fn a_function_calls_another() {
        let seen = install();
        let answer = invoke("billing/charge", &json!({"amount": 3}), Some(1000)).expect("invoke");
        assert_eq!(answer.activation_id, "act-child");
        assert_eq!(
            answer.json::<Value>().expect("JSON"),
            Some(json!({"amount": 3}))
        );
        assert_eq!(
            seen.state().requests[0],
            json!({"ref": "billing/charge", "event": {"amount": 3}, "timeoutMs": 1000})
        );
        let response = crate::Response::from(answer).encode();
        assert_eq!(
            String::from_utf8(response).expect("UTF-8"),
            r#"{"statusCode":200,"headers":{"content-type":"application/json"},"body":"{\"amount\":3}"}"#
        );

        let failed = invoke("billing/decline", &Value::Null, None).expect_err("failed");
        assert_eq!(failed.code(), code::CS_INVOKE_FAILED);
        let chosen = failed
            .function_error()
            .expect("the failure the function chose");
        assert_eq!(
            (chosen.code(), chosen.retryable()),
            ("CARD_DECLINED", Some(false))
        );
        assert_eq!(
            invoke("other", &1, None).expect_err("refused").code(),
            code::CS_RUNTIME_CAPABILITY_DENIED
        );
    }

    #[test]
    fn an_activity_records_heartbeats() {
        let seen = install();
        seen.state().activity = true;
        cadence::heartbeat(b"").expect("a heartbeat without details");
        cadence::heartbeat(br#""half way""#).expect("a heartbeat");
        cadence::heartbeat_json(&json!({"done": 40, "total": 100})).expect("a heartbeat");
        assert_eq!(
            seen.state().heartbeats,
            [
                &b""[..],
                &br#""half way""#[..],
                &br#"{"done":40,"total":100}"#[..]
            ]
        );
        let error = cadence::heartbeat(b"half way").expect_err("not JSON");
        assert_eq!(
            (error.code(), error.retryable()),
            (code::CS_VALIDATION_FAILED, Some(false))
        );
        assert_eq!(seen.state().heartbeats.len(), 3);
    }

    #[test]
    fn a_heartbeat_outside_an_activity_is_refused() {
        let seen = install();
        let error = cadence::heartbeat_json(&json!({"done": 1})).expect_err("refused");
        assert_eq!(
            (error.code(), error.retryable()),
            (code::CS_RUNTIME_CAPABILITY_DENIED, Some(false))
        );
        assert!(seen.state().heartbeats.is_empty());
    }

    #[test]
    fn a_heartbeat_tells_of_the_cancellation() {
        let seen = install();
        seen.state().activity = true;
        cadence::heartbeat_json(&json!({"done": 1})).expect("a heartbeat");
        seen.state().cancel_requested = true;
        // Every heartbeat from then on says so.
        for _ in 0..2 {
            let error = cadence::heartbeat_json(&json!({"done": 2})).expect_err("canceled");
            assert_eq!(
                (error.code(), error.retryable()),
                (code::CS_CADENCE_CANCELED, Some(false))
            );
            assert_eq!(last_error(), Some(error));
        }
        assert_eq!(seen.state().heartbeats.len(), 3);
    }

    #[test]
    fn a_function_starts_and_talks_to_workflows() {
        use cadence::{WorkflowRef, WorkflowStart};

        let seen = install();
        let start = WorkflowStart {
            input: Some(json!({"sku": "a-1"})),
            task_start_to_close_timeout_seconds: Some(15.0),
            workflow_id_reuse_policy: Some("RejectDuplicate".into()),
            memo: Some([("owner".to_string(), json!("rust"))].into()),
            search_attributes: Some([("CustomKeywordField".to_string(), json!("paid"))].into()),
            ..WorkflowStart::new("orders", "order-7", "OrderFlow", "orders", 3600.0)
        };
        let run = cadence::start_workflow(&start).expect("a start");
        assert_eq!(
            (run.workflow_id.as_str(), run.run_id.as_str()),
            ("order-7", "run-1")
        );
        let order = WorkflowRef::new("orders", run.workflow_id).with_run_id(run.run_id);
        cadence::signal_workflow(&order, "paid", Some(&json!({"amount": 7}))).expect("a signal");
        let cart = cadence::signal_with_start_workflow(
            &WorkflowStart::new("orders", "cart-1", "CartFlow", "orders", 60.0),
            "add",
            None,
        )
        .expect("a signal with a start");
        assert_eq!(cart.workflow_id, "cart-1");
        let state: Option<Value> =
            cadence::query_workflow_json(&order, "state", Some(&json!(["full"]))).expect("a query");
        assert_eq!(state, Some(json!({"state": "paid", "args": ["full"]})));
        assert_eq!(
            cadence::query_workflow(&order, "silent", None).expect("a query of nothing"),
            None
        );
        cadence::cancel_workflow(&order, Some("late")).expect("a cancellation");
        cadence::terminate_workflow(&order, Some("stuck"), Some(&json!({"step": 3})))
            .expect("a termination");
        let described = cadence::describe_workflow(&WorkflowRef::new("orders", "order-7"))
            .expect("a description");
        assert_eq!(
            (
                described.status.as_str(),
                described.close_status.as_deref(),
                described.close_time_ms,
                described.memo.get("owner")
            ),
            ("CLOSED", Some("COMPLETED"), Some(2), Some(&json!("rust")))
        );
        assert_eq!(
            described.search_attributes,
            [
                ("CustomKeywordField".to_string(), json!("paid")),
                ("CustomIntField".to_string(), json!(7))
            ]
            .into()
        );
        let total: Option<Value> =
            cadence::workflow_result_json(&order, Some(1500)).expect("a result");
        assert_eq!(total, Some(json!({"total": 9})));

        let calls = seen.state().workflow_calls.clone();
        let requests: Vec<(&str, &Value)> = calls.iter().map(|(i, r)| (i.as_str(), r)).collect();
        assert_eq!(
            requests[0],
            (
                "cs_cadence_start_workflow",
                &json!({
                    "domain": "orders", "workflowId": "order-7", "workflowType": "OrderFlow", "taskList": "orders",
                    "input": {"sku": "a-1"}, "executionStartToCloseTimeoutSeconds": 3600.0,
                    "taskStartToCloseTimeoutSeconds": 15.0, "workflowIdReusePolicy": "RejectDuplicate",
                    "memo": {"owner": "rust"}, "searchAttributes": {"CustomKeywordField": "paid"}
                })
            )
        );
        assert_eq!(
            requests[1],
            (
                "cs_cadence_signal_workflow",
                &json!({"domain": "orders", "workflowId": "order-7", "runId": "run-1", "signalName": "paid", "input": {"amount": 7}})
            )
        );
        assert_eq!(
            requests[2],
            (
                "cs_cadence_signal_with_start_workflow",
                &json!({"domain": "orders", "workflowId": "cart-1", "workflowType": "CartFlow", "taskList": "orders",
                    "executionStartToCloseTimeoutSeconds": 60.0, "signalName": "add"})
            )
        );
        assert_eq!(
            requests[5],
            (
                "cs_cadence_cancel_workflow",
                &json!({"domain": "orders", "workflowId": "order-7", "runId": "run-1", "cause": "late"})
            )
        );
        assert_eq!(
            requests[6],
            (
                "cs_cadence_terminate_workflow",
                &json!({"domain": "orders", "workflowId": "order-7", "runId": "run-1", "reason": "stuck", "details": {"step": 3}})
            )
        );
        assert_eq!(
            requests[8],
            (
                "cs_cadence_workflow_result",
                &json!({"domain": "orders", "workflowId": "order-7", "runId": "run-1", "timeoutMs": 1500})
            )
        );
    }

    #[test]
    fn a_workflow_call_that_fails_says_why() {
        use cadence::{WorkflowRef, WorkflowStart};

        install();
        let refused = cadence::start_workflow(&WorkflowStart::new("billing", "w", "T", "t", 1.0))
            .expect_err("another domain");
        assert_eq!(
            (refused.code(), refused.retryable()),
            (code::CS_RUNTIME_CAPABILITY_DENIED, Some(false))
        );
        let failed = cadence::workflow_result(&WorkflowRef::new("orders", "failed"), None)
            .expect_err("a run that failed");
        assert_eq!(
            (failed.code(), failed.retryable()),
            (code::CS_CADENCE_WORKFLOW_FAILED, Some(false))
        );
        assert_eq!(last_error(), Some(failed));
        let not_json: Result<Option<Vec<u32>>, _> =
            cadence::query_workflow_json(&WorkflowRef::new("orders", "w"), "state", None);
        assert_eq!(
            not_json.expect_err("an answer of another shape").code(),
            code::CS_VALIDATION_FAILED
        );
    }

    #[test]
    fn a_status_says_what_failed_where_the_host_says_no_more() {
        install();
        for (status, want) in [
            (crate::abi::CS_ERR_INVALID_ARG, code::CS_VALIDATION_FAILED),
            (
                crate::abi::CS_ERR_CAP_DENIED,
                code::CS_RUNTIME_CAPABILITY_DENIED,
            ),
            (crate::abi::CS_ERR_HOST_FAILURE, code::CS_INTERNAL),
            (crate::abi::CS_ERR_CANCELED, code::CS_CADENCE_CANCELED),
            (-99, code::CS_INTERNAL),
        ] {
            assert_eq!(
                crate::error::from_status(status).code(),
                want,
                "status {status}"
            );
        }
    }
}
