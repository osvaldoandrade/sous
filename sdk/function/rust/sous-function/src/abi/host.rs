//! What stands in for the imports of the host where no host runs the
//! module: a build for the workstation, such as `cargo test` of a function.
//! Each stand-in has the signature of its import and keeps to the same
//! conventions, so the code above them is the code that runs in cs-wasm.
//!
//! There is no platform here: every call fails with `CS_INTERNAL`, which
//! `cs_last_error` answers, the log goes to standard error, and `cs_fail`
//! and `cs_fail_last` panic with the failure. The tests of the crate put a [`Host`] of their
//! own in its place.
//!
//! # Safety
//!
//! Each stand-in takes what its import takes: pointers to as many readable
//! bytes as the lengths say, and a writable `CsBuf` or `i64`.

use std::cell::RefCell;

use super::{CS_ERR_HOST_FAILURE, CS_NONE, CS_OK, CsBuf, cs_alloc};

/// Why a call failed: its status, and what `cs_last_error` answers.
pub(crate) struct Failure {
    pub(crate) status: i32,
    pub(crate) json: String,
}

/// The host a call reaches. Every call fails unless a host says otherwise.
pub(crate) trait Host {
    fn log(&mut self, level: i32, msg: &[u8]) {
        eprintln!(
            "[{}] {}",
            ["info", "warn", "error"]
                .get(level as usize)
                .unwrap_or(&"info"),
            String::from_utf8_lossy(msg)
        );
    }
    fn kv_get(&mut self, _key: &[u8]) -> Result<Option<Vec<u8>>, Failure> {
        Err(unavailable())
    }
    fn kv_set(&mut self, _key: &[u8], _value: &[u8], _ttl_seconds: i32) -> Result<(), Failure> {
        Err(unavailable())
    }
    fn kv_del(&mut self, _key: &[u8]) -> Result<(), Failure> {
        Err(unavailable())
    }
    fn kv_incr(&mut self, _key: &[u8], _by: i64, _ttl_seconds: i32) -> Result<i64, Failure> {
        Err(unavailable())
    }
    fn kv_set_if(
        &mut self,
        _key: &[u8],
        _value: &[u8],
        _condition: i32,
        _expected: &[u8],
        _ttl: i32,
    ) -> Result<bool, Failure> {
        Err(unavailable())
    }
    fn codeq_publish(&mut self, _topic: &[u8], _payload: &[u8]) -> Result<(), Failure> {
        Err(unavailable())
    }
    fn http_fetch(&mut self, _request: &[u8]) -> Result<Vec<u8>, Failure> {
        Err(unavailable())
    }
    fn env_get(&mut self, _name: &[u8]) -> Result<Option<Vec<u8>>, Failure> {
        Err(unavailable())
    }
    fn env_list(&mut self) -> Result<Vec<u8>, Failure> {
        Err(unavailable())
    }
    fn invoke(&mut self, _request: &[u8]) -> Result<Vec<u8>, Failure> {
        Err(unavailable())
    }
    fn cadence_heartbeat(&mut self, _details: &[u8]) -> Result<(), Failure> {
        Err(unavailable())
    }
    /// A call of the workflow API of Cadence, by the name of its import,
    /// with its request; what it answers, for a call that answers.
    fn cadence_workflow(
        &mut self,
        _import: &str,
        _request: &[u8],
    ) -> Result<Option<Vec<u8>>, Failure> {
        Err(unavailable())
    }
}

/// The failure of a call where no host runs the module.
fn unavailable() -> Failure {
    Failure {
        status: CS_ERR_HOST_FAILURE,
        json: r#"{"code":"CS_INTERNAL","message":"the host calls of cs-wasm run only in a module that cs-wasm runs","retryable":false}"#
            .to_string(),
    }
}

/// The host of a workstation, which has none of the platform.
struct Workstation;

impl Host for Workstation {}

thread_local! {
    static HOST: RefCell<Box<dyn Host>> = RefCell::new(Box::new(Workstation));
    static LAST_ERROR: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Puts host in place of the one of this thread, and forgets the last
/// failure.
#[cfg(test)]
pub(crate) fn install(host: impl Host + 'static) {
    HOST.with(|h| *h.borrow_mut() = Box::new(host));
    LAST_ERROR.with(|e| *e.borrow_mut() = None);
}

fn with_host<T>(call: impl FnOnce(&mut dyn Host) -> T) -> T {
    HOST.with(|h| call(h.borrow_mut().as_mut()))
}

/// The status of an answer, kept as the last failure when it failed.
fn status<T>(answer: Result<T, Failure>, then: impl FnOnce(T) -> i32) -> i32 {
    match answer {
        Ok(value) => then(value),
        Err(failure) => {
            LAST_ERROR.with(|e| *e.borrow_mut() = Some(failure.json));
            failure.status
        }
    }
}

/// Writes bytes in room from cs_alloc, as the host does, and where they are
/// in out.
unsafe fn write(out: *mut CsBuf, bytes: &[u8]) -> i32 {
    let (ptr, len) = if bytes.is_empty() {
        (std::ptr::null_mut(), 0)
    } else {
        let ptr = cs_alloc(u32::try_from(bytes.len()).unwrap_or(u32::MAX));
        // SAFETY: cs_alloc gave room for bytes.len() bytes.
        unsafe { ptr.copy_from_nonoverlapping(bytes.as_ptr(), bytes.len()) };
        (ptr, bytes.len())
    };
    // SAFETY: out is writable.
    unsafe { out.write(CsBuf { ptr, len }) };
    CS_OK
}

unsafe fn bytes<'a>(ptr: *const u8, len: u32) -> &'a [u8] {
    if len == 0 {
        return &[];
    }
    // SAFETY: ptr is len readable bytes.
    unsafe { std::slice::from_raw_parts(ptr, len as usize) }
}

unsafe fn maybe(out: *mut CsBuf, answer: Result<Option<Vec<u8>>, Failure>) -> i32 {
    status(answer, |value| {
        value.map_or(CS_NONE, |b| {
            // SAFETY: out is writable.
            unsafe { write(out, &b) }
        })
    })
}

pub(crate) unsafe fn cs_log_write(level: i32, msg: *const u8, msg_len: u32) -> i32 {
    // SAFETY: as the import.
    let msg = unsafe { bytes(msg, msg_len) };
    with_host(|h| h.log(level, msg));
    CS_OK
}

pub(crate) unsafe fn cs_kv_get2(key: *const u8, key_len: u32, out: *mut CsBuf) -> i32 {
    // SAFETY: as the import.
    unsafe { maybe(out, with_host(|h| h.kv_get(bytes(key, key_len)))) }
}

pub(crate) unsafe fn cs_kv_set(
    key: *const u8,
    key_len: u32,
    value: *const u8,
    value_len: u32,
    ttl_seconds: i32,
) -> i32 {
    // SAFETY: as the import.
    let answer = with_host(|h| unsafe {
        h.kv_set(bytes(key, key_len), bytes(value, value_len), ttl_seconds)
    });
    status(answer, |()| CS_OK)
}

pub(crate) unsafe fn cs_kv_del(key: *const u8, key_len: u32) -> i32 {
    // SAFETY: as the import.
    let answer = with_host(|h| unsafe { h.kv_del(bytes(key, key_len)) });
    status(answer, |()| CS_OK)
}

pub(crate) unsafe fn cs_kv_incr(
    key: *const u8,
    key_len: u32,
    by: i64,
    ttl_seconds: i32,
    sum: *mut i64,
) -> i32 {
    // SAFETY: as the import.
    let answer = with_host(|h| unsafe { h.kv_incr(bytes(key, key_len), by, ttl_seconds) });
    // SAFETY: sum is writable.
    status(answer, |n| unsafe {
        sum.write(n);
        CS_OK
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn cs_kv_set_if(
    key: *const u8,
    key_len: u32,
    value: *const u8,
    value_len: u32,
    condition: i32,
    expected: *const u8,
    expected_len: u32,
    ttl_seconds: i32,
) -> i32 {
    // SAFETY: as the import.
    let answer = with_host(|h| unsafe {
        h.kv_set_if(
            bytes(key, key_len),
            bytes(value, value_len),
            condition,
            bytes(expected, expected_len),
            ttl_seconds,
        )
    });
    status(answer, |wrote| if wrote { CS_OK } else { CS_NONE })
}

pub(crate) unsafe fn cs_codeq_publish(
    topic: *const u8,
    topic_len: u32,
    payload: *const u8,
    payload_len: u32,
) -> i32 {
    // SAFETY: as the import.
    let answer = with_host(|h| unsafe {
        h.codeq_publish(bytes(topic, topic_len), bytes(payload, payload_len))
    });
    status(answer, |()| CS_OK)
}

pub(crate) unsafe fn cs_http_fetch2(request: *const u8, request_len: u32, out: *mut CsBuf) -> i32 {
    // SAFETY: as the import.
    unsafe {
        maybe(
            out,
            with_host(|h| h.http_fetch(bytes(request, request_len))).map(Some),
        )
    }
}

pub(crate) unsafe fn cs_env_get(name: *const u8, name_len: u32, out: *mut CsBuf) -> i32 {
    // SAFETY: as the import.
    unsafe { maybe(out, with_host(|h| h.env_get(bytes(name, name_len)))) }
}

pub(crate) unsafe fn cs_env_list(out: *mut CsBuf) -> i32 {
    // SAFETY: as the import.
    unsafe { maybe(out, with_host(|h| h.env_list()).map(Some)) }
}

pub(crate) unsafe fn cs_invoke(request: *const u8, request_len: u32, out: *mut CsBuf) -> i32 {
    // SAFETY: as the import.
    unsafe {
        maybe(
            out,
            with_host(|h| h.invoke(bytes(request, request_len))).map(Some),
        )
    }
}

pub(crate) unsafe fn cs_cadence_heartbeat(details: *const u8, details_len: u32) -> i32 {
    // SAFETY: as the import.
    let answer = with_host(|h| unsafe { h.cadence_heartbeat(bytes(details, details_len)) });
    status(answer, |()| CS_OK)
}

/// A stand-in of a call of the workflow API that answers in out.
unsafe fn workflow_answer(
    import: &str,
    request: *const u8,
    request_len: u32,
    out: *mut CsBuf,
) -> i32 {
    // SAFETY: as the import.
    unsafe {
        maybe(
            out,
            with_host(|h| h.cadence_workflow(import, bytes(request, request_len))),
        )
    }
}

/// A stand-in of a call of the workflow API that answers nothing.
unsafe fn workflow_done(import: &str, request: *const u8, request_len: u32) -> i32 {
    // SAFETY: as the import.
    let answer = with_host(|h| unsafe { h.cadence_workflow(import, bytes(request, request_len)) });
    status(answer, |_| CS_OK)
}

pub(crate) unsafe fn cs_cadence_start_workflow(
    request: *const u8,
    request_len: u32,
    out: *mut CsBuf,
) -> i32 {
    // SAFETY: as the import.
    unsafe { workflow_answer("cs_cadence_start_workflow", request, request_len, out) }
}

pub(crate) unsafe fn cs_cadence_signal_workflow(request: *const u8, request_len: u32) -> i32 {
    // SAFETY: as the import.
    unsafe { workflow_done("cs_cadence_signal_workflow", request, request_len) }
}

pub(crate) unsafe fn cs_cadence_signal_with_start_workflow(
    request: *const u8,
    request_len: u32,
    out: *mut CsBuf,
) -> i32 {
    // SAFETY: as the import.
    unsafe {
        workflow_answer(
            "cs_cadence_signal_with_start_workflow",
            request,
            request_len,
            out,
        )
    }
}

pub(crate) unsafe fn cs_cadence_query_workflow(
    request: *const u8,
    request_len: u32,
    out: *mut CsBuf,
) -> i32 {
    // SAFETY: as the import.
    unsafe { workflow_answer("cs_cadence_query_workflow", request, request_len, out) }
}

pub(crate) unsafe fn cs_cadence_cancel_workflow(request: *const u8, request_len: u32) -> i32 {
    // SAFETY: as the import.
    unsafe { workflow_done("cs_cadence_cancel_workflow", request, request_len) }
}

pub(crate) unsafe fn cs_cadence_terminate_workflow(request: *const u8, request_len: u32) -> i32 {
    // SAFETY: as the import.
    unsafe { workflow_done("cs_cadence_terminate_workflow", request, request_len) }
}

pub(crate) unsafe fn cs_cadence_describe_workflow(
    request: *const u8,
    request_len: u32,
    out: *mut CsBuf,
) -> i32 {
    // SAFETY: as the import.
    unsafe { workflow_answer("cs_cadence_describe_workflow", request, request_len, out) }
}

pub(crate) unsafe fn cs_cadence_workflow_result(
    request: *const u8,
    request_len: u32,
    out: *mut CsBuf,
) -> i32 {
    // SAFETY: as the import.
    unsafe { workflow_answer("cs_cadence_workflow_result", request, request_len, out) }
}

pub(crate) unsafe fn cs_last_error(out: *mut CsBuf) -> i32 {
    let last = LAST_ERROR.with(|e| e.borrow().clone());
    // SAFETY: as the import.
    unsafe { maybe(out, Ok(last.map(String::into_bytes))) }
}

pub(crate) unsafe fn cs_fail_last() -> ! {
    let last = LAST_ERROR.with(|e| e.borrow().clone());
    panic!(
        "cs_fail_last: {}",
        last.as_deref()
            .unwrap_or("no host call failed in this invocation")
    )
}

pub(crate) unsafe fn cs_fail(failure: *const u8, failure_len: u32) -> ! {
    // SAFETY: as the import.
    let failure = unsafe { bytes(failure, failure_len) };
    panic!("cs_fail: {}", String::from_utf8_lossy(failure))
}
