//! The host ABI of cs-wasm, `spec/wasm/cs_host.h` of the repository, and the
//! only code of the crate that is unsafe.
//!
//! On `wasm32` the imports come from the module `env` of the host. On other
//! targets, where no host runs the module, [`host`] stands in for them with
//! the same signatures, so that the crate and the functions built on it
//! build and test on a workstation; there every call fails.
//!
//! The rest of the crate calls the safe functions below, which keep to the
//! conventions of the header:
//!
//! - bytes pass as a pointer and a length of 32 bits;
//! - a call that answers bytes takes a [`CsBuf`] it fills in: on `CS_OK` the
//!   host asked [`cs_alloc`] for exactly `len` bytes, copied the answer there
//!   and wrote where it is, and the bytes are the module's;
//! - a negative status is a failure, which `cs_last_error` answers.
//!
//! A test of the repository (`internal/runtime/wasm`) holds the declarations
//! of `imports` to the header: names, parameters and results.
#![allow(unsafe_code)]

use std::alloc::{Layout, alloc, dealloc};
use std::ptr::{self, NonNull};

#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod host;

/// The call succeeded.
pub(crate) const CS_OK: i32 = 0;
/// It succeeded with nothing to answer.
pub(crate) const CS_NONE: i32 = 1;
/// An argument the host cannot take.
pub(crate) const CS_ERR_INVALID_ARG: i32 = -1;
/// The call was refused.
pub(crate) const CS_ERR_CAP_DENIED: i32 = -2;
/// Anything else the call failed with.
pub(crate) const CS_ERR_HOST_FAILURE: i32 = -3;
/// The workflow asked to cancel the Cadence activity the invocation runs,
/// which `cs_cadence_heartbeat` alone answers.
pub(crate) const CS_ERR_CANCELED: i32 = -4;

/// The levels of `cs_log_write`.
pub(crate) const CS_LOG_INFO: i32 = 0;
pub(crate) const CS_LOG_WARN: i32 = 1;
pub(crate) const CS_LOG_ERROR: i32 = 2;

/// The conditions of `cs_kv_set_if`.
pub(crate) const CS_KV_IF_ABSENT: i32 = 0;
pub(crate) const CS_KV_IF_EQUALS: i32 = 1;

/// Bytes the host answers: where they are in the memory of the module, and
/// how many. On `wasm32` it is two little-endian u32, as `cs_buf`.
#[repr(C)]
pub(crate) struct CsBuf {
    pub(crate) ptr: *mut u8,
    pub(crate) len: usize,
}

#[cfg(target_arch = "wasm32")]
const _: () = assert!(size_of::<CsBuf>() == 8, "a cs_buf is two little-endian u32");

#[cfg(target_arch = "wasm32")]
mod imports {
    use super::CsBuf;

    #[link(wasm_import_module = "env")]
    unsafe extern "C" {
        pub(crate) fn cs_log_write(level: i32, msg: *const u8, msg_len: u32) -> i32;
        pub(crate) fn cs_kv_get2(key: *const u8, key_len: u32, out: *mut CsBuf) -> i32;
        pub(crate) fn cs_kv_set(
            key: *const u8,
            key_len: u32,
            value: *const u8,
            value_len: u32,
            ttl_seconds: i32,
        ) -> i32;
        pub(crate) fn cs_kv_del(key: *const u8, key_len: u32) -> i32;
        pub(crate) fn cs_kv_incr(
            key: *const u8,
            key_len: u32,
            by: i64,
            ttl_seconds: i32,
            sum: *mut i64,
        ) -> i32;
        pub(crate) fn cs_kv_set_if(
            key: *const u8,
            key_len: u32,
            value: *const u8,
            value_len: u32,
            condition: i32,
            expected: *const u8,
            expected_len: u32,
            ttl_seconds: i32,
        ) -> i32;
        pub(crate) fn cs_codeq_publish(
            topic: *const u8,
            topic_len: u32,
            payload: *const u8,
            payload_len: u32,
        ) -> i32;
        pub(crate) fn cs_http_fetch2(request: *const u8, request_len: u32, out: *mut CsBuf) -> i32;
        pub(crate) fn cs_env_get(name: *const u8, name_len: u32, out: *mut CsBuf) -> i32;
        pub(crate) fn cs_env_list(out: *mut CsBuf) -> i32;
        pub(crate) fn cs_last_error(out: *mut CsBuf) -> i32;
        pub(crate) fn cs_fail(failure: *const u8, failure_len: u32) -> !;
        pub(crate) fn cs_fail_last() -> !;
        pub(crate) fn cs_invoke(request: *const u8, request_len: u32, out: *mut CsBuf) -> i32;
        pub(crate) fn cs_cadence_heartbeat(details: *const u8, details_len: u32) -> i32;
        pub(crate) fn cs_cadence_start_workflow(
            request: *const u8,
            request_len: u32,
            out: *mut CsBuf,
        ) -> i32;
        pub(crate) fn cs_cadence_signal_workflow(request: *const u8, request_len: u32) -> i32;
        pub(crate) fn cs_cadence_signal_with_start_workflow(
            request: *const u8,
            request_len: u32,
            out: *mut CsBuf,
        ) -> i32;
        pub(crate) fn cs_cadence_query_workflow(
            request: *const u8,
            request_len: u32,
            out: *mut CsBuf,
        ) -> i32;
        pub(crate) fn cs_cadence_cancel_workflow(request: *const u8, request_len: u32) -> i32;
        pub(crate) fn cs_cadence_terminate_workflow(request: *const u8, request_len: u32) -> i32;
        pub(crate) fn cs_cadence_describe_workflow(
            request: *const u8,
            request_len: u32,
            out: *mut CsBuf,
        ) -> i32;
        pub(crate) fn cs_cadence_workflow_result(
            request: *const u8,
            request_len: u32,
            out: *mut CsBuf,
        ) -> i32;
    }
}

#[cfg(target_arch = "wasm32")]
use imports::*;

#[cfg(not(target_arch = "wasm32"))]
use host::{
    cs_cadence_cancel_workflow, cs_cadence_describe_workflow, cs_cadence_heartbeat,
    cs_cadence_query_workflow, cs_cadence_signal_with_start_workflow, cs_cadence_signal_workflow,
    cs_cadence_start_workflow, cs_cadence_terminate_workflow, cs_cadence_workflow_result,
    cs_codeq_publish, cs_env_get, cs_env_list, cs_fail, cs_fail_last, cs_http_fetch2, cs_invoke,
    cs_kv_del, cs_kv_get2, cs_kv_incr, cs_kv_set, cs_kv_set_if, cs_last_error, cs_log_write,
};

/// Room for size bytes, which the host fills: the request of `handle` and
/// what a call answers. Null when there is none.
#[cfg_attr(target_arch = "wasm32", unsafe(no_mangle))]
pub extern "C" fn cs_alloc(size: u32) -> *mut u8 {
    let Ok(layout) = Layout::array::<u8>(size as usize) else {
        return ptr::null_mut();
    };
    if layout.size() == 0 {
        return NonNull::dangling().as_ptr();
    }
    // SAFETY: the layout has a size above zero.
    unsafe { alloc(layout) }
}

/// Frees size bytes at ptr, which `cs_alloc(size)` gave: the response of
/// `handle`, once the host read it.
///
/// # Safety
///
/// ptr is null, or came from `cs_alloc(size)` and is not freed yet.
#[cfg_attr(target_arch = "wasm32", unsafe(no_mangle))]
pub unsafe extern "C" fn cs_free(ptr: *mut u8, size: u32) {
    if ptr.is_null() || size == 0 {
        return;
    }
    if let Ok(layout) = Layout::array::<u8>(size as usize) {
        // SAFETY: the caller says cs_alloc(size) gave ptr, with this layout.
        unsafe { dealloc(ptr, layout) }
    }
}

/// The length of bytes, as the ABI takes it. A module has less than 4 GiB.
fn len32(bytes: &[u8]) -> u32 {
    u32::try_from(bytes.len()).unwrap_or(u32::MAX)
}

/// Takes the bytes a call answered in buf.
fn take(buf: CsBuf) -> Vec<u8> {
    if buf.ptr.is_null() || buf.len == 0 {
        return Vec::new();
    }
    // SAFETY: on CS_OK the host wrote in buf bytes it copied into room that
    // cs_alloc(len) gave, which nothing else owns; cs_alloc allocates as a
    // Vec<u8> of capacity len does.
    unsafe { Vec::from_raw_parts(buf.ptr, buf.len, buf.len) }
}

/// What a call that answers bytes answered: the bytes on `CS_OK`, `None` on
/// `CS_NONE`, the status otherwise.
fn answered(call: impl FnOnce(*mut CsBuf) -> i32) -> Result<Option<Vec<u8>>, i32> {
    let mut buf = CsBuf {
        ptr: ptr::null_mut(),
        len: 0,
    };
    match call(&mut buf) {
        CS_OK => Ok(Some(take(buf))),
        CS_NONE => Ok(None),
        status => Err(status),
    }
}

/// Whether a call that answers nothing succeeded: true on `CS_OK`, false on
/// `CS_NONE`, the status otherwise.
fn done(status: i32) -> Result<bool, i32> {
    match status {
        CS_OK => Ok(true),
        CS_NONE => Ok(false),
        status => Err(status),
    }
}

pub(crate) fn log_write(level: i32, msg: &[u8]) -> Result<bool, i32> {
    // SAFETY: msg is len32(msg) readable bytes.
    done(unsafe { cs_log_write(level, msg.as_ptr(), len32(msg)) })
}

pub(crate) fn kv_get(key: &[u8]) -> Result<Option<Vec<u8>>, i32> {
    // SAFETY: key is readable; out is a CsBuf the host may write.
    answered(|out| unsafe { cs_kv_get2(key.as_ptr(), len32(key), out) })
}

pub(crate) fn kv_set(key: &[u8], value: &[u8], ttl_seconds: i32) -> Result<bool, i32> {
    // SAFETY: key and value are readable.
    done(unsafe {
        cs_kv_set(
            key.as_ptr(),
            len32(key),
            value.as_ptr(),
            len32(value),
            ttl_seconds,
        )
    })
}

pub(crate) fn kv_del(key: &[u8]) -> Result<bool, i32> {
    // SAFETY: key is readable.
    done(unsafe { cs_kv_del(key.as_ptr(), len32(key)) })
}

pub(crate) fn kv_incr(key: &[u8], by: i64, ttl_seconds: i32) -> Result<i64, i32> {
    let mut sum = 0i64;
    // SAFETY: key is readable; sum is an i64 the host may write.
    done(unsafe { cs_kv_incr(key.as_ptr(), len32(key), by, ttl_seconds, &mut sum) })?;
    Ok(sum)
}

pub(crate) fn kv_set_if(
    key: &[u8],
    value: &[u8],
    condition: i32,
    expected: &[u8],
    ttl_seconds: i32,
) -> Result<bool, i32> {
    // SAFETY: key, value and expected are readable.
    done(unsafe {
        cs_kv_set_if(
            key.as_ptr(),
            len32(key),
            value.as_ptr(),
            len32(value),
            condition,
            expected.as_ptr(),
            len32(expected),
            ttl_seconds,
        )
    })
}

pub(crate) fn codeq_publish(topic: &[u8], payload: &[u8]) -> Result<bool, i32> {
    // SAFETY: topic and payload are readable.
    done(unsafe {
        cs_codeq_publish(
            topic.as_ptr(),
            len32(topic),
            payload.as_ptr(),
            len32(payload),
        )
    })
}

pub(crate) fn http_fetch(request: &[u8]) -> Result<Option<Vec<u8>>, i32> {
    // SAFETY: request is readable; out is a CsBuf the host may write.
    answered(|out| unsafe { cs_http_fetch2(request.as_ptr(), len32(request), out) })
}

pub(crate) fn env_get(name: &[u8]) -> Result<Option<Vec<u8>>, i32> {
    // SAFETY: name is readable; out is a CsBuf the host may write.
    answered(|out| unsafe { cs_env_get(name.as_ptr(), len32(name), out) })
}

pub(crate) fn env_list() -> Result<Option<Vec<u8>>, i32> {
    // SAFETY: out is a CsBuf the host may write.
    answered(|out| unsafe { cs_env_list(out) })
}

pub(crate) fn last_error() -> Result<Option<Vec<u8>>, i32> {
    // SAFETY: out is a CsBuf the host may write.
    answered(|out| unsafe { cs_last_error(out) })
}

pub(crate) fn invoke(request: &[u8]) -> Result<Option<Vec<u8>>, i32> {
    // SAFETY: request is readable; out is a CsBuf the host may write.
    answered(|out| unsafe { cs_invoke(request.as_ptr(), len32(request), out) })
}

pub(crate) fn cadence_heartbeat(details: &[u8]) -> Result<bool, i32> {
    // SAFETY: details is readable.
    done(unsafe { cs_cadence_heartbeat(details.as_ptr(), len32(details)) })
}

/// Fails the invocation with failure, `{code, message, retryable}` as JSON.
pub(crate) fn fail(failure: &[u8]) -> ! {
    // SAFETY: failure is readable; cs_fail does not return.
    unsafe { cs_fail(failure.as_ptr(), len32(failure)) }
}

/// Fails the invocation with the last failure of a host call, the one
/// `cs_last_error` answers, as an error the function did not handle.
pub(crate) fn fail_last() -> ! {
    // SAFETY: cs_fail_last takes nothing and does not return.
    unsafe { cs_fail_last() }
}

/// Ends the invocation as a module that trapped: an Exception without a
/// code of the function.
pub(crate) fn trap() -> ! {
    #[cfg(target_arch = "wasm32")]
    {
        core::arch::wasm32::unreachable()
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        panic!("the function ended the invocation")
    }
}

/// The answer of `handle`: the bytes, handed to the host as
/// `(ptr << 32) | len`, or 0 for none. The host reads them and then frees
/// them with [`cs_free`].
fn answer(bytes: Vec<u8>) -> u64 {
    if bytes.is_empty() {
        return 0;
    }
    let len = bytes.len();
    let ptr = Box::into_raw(bytes.into_boxed_slice()).cast::<u8>();
    pack(ptr as usize, len)
}

/// `(ptr << 32) | len`, as `cs_pack` of the header.
fn pack(ptr: usize, len: usize) -> u64 {
    ((ptr as u64) << 32) | (len as u64 & 0xffff_ffff)
}

/// The body of the export `handle` that `#[handler]` writes: takes the
/// request, calls dispatch with it, and answers what it answers, or ends
/// the invocation with what it failed with.
///
/// # Safety
///
/// request is the start of len bytes that `cs_alloc(len)` gave, which the
/// host wrote and hands over: the host calls `handle` so.
pub unsafe fn handle(
    request: *mut u8,
    len: u32,
    dispatch: fn(&[u8]) -> crate::private::Outcome,
) -> u64 {
    crate::private::log_panics();
    let request = if request.is_null() || len == 0 {
        Vec::new()
    } else {
        // SAFETY: the caller hands over len bytes at request from
        // cs_alloc(len), allocated as a Vec<u8> of that capacity.
        unsafe { Vec::from_raw_parts(request, len as usize, len as usize) }
    };
    match dispatch(&request) {
        crate::private::Outcome::Answer(bytes) => answer(bytes),
        crate::private::Outcome::Fail(error) => crate::private::end(&error),
    }
}

/// The calls of the workflow API of Cadence that answer bytes, by the name of
/// their import.
pub(crate) fn cadence_workflow_answer(
    import: &str,
    request: &[u8],
) -> Result<Option<Vec<u8>>, i32> {
    let call = match import {
        "cs_cadence_start_workflow" => cs_cadence_start_workflow,
        "cs_cadence_signal_with_start_workflow" => cs_cadence_signal_with_start_workflow,
        "cs_cadence_query_workflow" => cs_cadence_query_workflow,
        "cs_cadence_describe_workflow" => cs_cadence_describe_workflow,
        "cs_cadence_workflow_result" => cs_cadence_workflow_result,
        _ => return Err(CS_ERR_INVALID_ARG),
    };
    // SAFETY: request is readable; out is a CsBuf the host may write.
    answered(|out| unsafe { call(request.as_ptr(), len32(request), out) })
}

/// The calls of the workflow API of Cadence that answer nothing, by the name
/// of their import.
pub(crate) fn cadence_workflow_done(import: &str, request: &[u8]) -> Result<bool, i32> {
    let call = match import {
        "cs_cadence_signal_workflow" => cs_cadence_signal_workflow,
        "cs_cadence_cancel_workflow" => cs_cadence_cancel_workflow,
        "cs_cadence_terminate_workflow" => cs_cadence_terminate_workflow,
        _ => return Err(CS_ERR_INVALID_ARG),
    };
    // SAFETY: request is readable.
    done(unsafe { call(request.as_ptr(), len32(request)) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alloc_and_free_hand_out_room() {
        let ptr = cs_alloc(16);
        assert!(!ptr.is_null());
        // SAFETY: cs_alloc(16) gave ptr.
        unsafe {
            ptr.write_bytes(7, 16);
            cs_free(ptr, 16);
            cs_free(ptr::null_mut(), 0);
        }
        assert!(!cs_alloc(0).is_null());
    }

    #[test]
    fn bytes_a_call_answers_are_the_modules() {
        let ptr = cs_alloc(3);
        // SAFETY: cs_alloc(3) gave ptr.
        unsafe { ptr.copy_from_nonoverlapping(b"abc".as_ptr(), 3) };
        assert_eq!(take(CsBuf { ptr, len: 3 }), b"abc");
        assert!(
            take(CsBuf {
                ptr: ptr::null_mut(),
                len: 0
            })
            .is_empty()
        );
    }

    #[test]
    fn an_answer_packs_where_and_how_long() {
        assert_eq!(pack(0x1000, 5), 0x0000_1000_0000_0005);
        assert_eq!(pack(0xffff_fff0, 0x10), 0xffff_fff0_0000_0010);
        assert_eq!(answer(Vec::new()), 0);
    }

    #[test]
    fn statuses_become_results() {
        assert_eq!(done(CS_OK), Ok(true));
        assert_eq!(done(CS_NONE), Ok(false));
        assert_eq!(done(CS_ERR_CAP_DENIED), Err(-2));
        assert_eq!(answered(|_| CS_NONE), Ok(None));
        assert_eq!(answered(|_| CS_ERR_INVALID_ARG), Err(-1));
        assert_eq!(answered(|_| CS_ERR_HOST_FAILURE), Err(-3));
        assert_eq!(done(CS_ERR_CANCELED), Err(-4));
    }
}
