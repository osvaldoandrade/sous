//! The key-value store of the tenant.
//!
//! A key must start with one of the manifest's `capabilities.kv.prefixes`,
//! and the operation must be in `capabilities.kv.ops`: `get`, `set`, `del`,
//! `incr`, `setIf`; otherwise the call fails with
//! [`CS_RUNTIME_CAPABILITY_DENIED`](crate::code::CS_RUNTIME_CAPABILITY_DENIED).
//! Values are bytes, JSON by convention: the other runtimes write values as
//! JSON and read JSON back as values, so [`get_json`] and [`set_json`] share
//! keys with them.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::abi;
use crate::error::{CsError, check, code};

/// A TTL as the ABI takes it: 0 for none, and at most `i32::MAX` seconds.
fn ttl(seconds: u32) -> i32 {
    i32::try_from(seconds).unwrap_or(i32::MAX)
}

/// The value of key, or `None` when it has none.
pub fn get(key: &str) -> Result<Option<Vec<u8>>, CsError> {
    check(abi::kv_get(key.as_bytes()))
}

/// The value of key decoded from JSON, or `None` when it has none.
pub fn get_json<T: DeserializeOwned>(key: &str) -> Result<Option<T>, CsError> {
    let Some(bytes) = get(key)? else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes).map(Some).map_err(|e| {
        CsError::new(
            code::CS_VALIDATION_FAILED,
            format!("the value of {key} is not the JSON expected: {e}"),
        )
    })
}

/// Stores value under key; a `ttl_seconds` above 0 makes it expire.
pub fn set(key: &str, value: &[u8], ttl_seconds: u32) -> Result<(), CsError> {
    check(abi::kv_set(key.as_bytes(), value, ttl(ttl_seconds))).map(drop)
}

/// Stores value as JSON under key; a `ttl_seconds` above 0 makes it expire.
pub fn set_json<T: Serialize + ?Sized>(
    key: &str,
    value: &T,
    ttl_seconds: u32,
) -> Result<(), CsError> {
    set(key, &to_json(value)?, ttl_seconds)
}

/// Removes key.
pub fn del(key: &str) -> Result<(), CsError> {
    check(abi::kv_del(key.as_bytes())).map(drop)
}

/// Adds by to the integer under key, 0 when it has none, and returns the
/// sum, atomically: increments at once all count. `ttl_seconds` is how long
/// a key it creates lives; a key that has a value keeps its expiry. Fails
/// with `CS_VALIDATION_FAILED` when the value is not an integer or the sum
/// passes 2^53-1 either way, and with `CS_STORAGE_CAS_FAILED` when the key
/// kept changing; calling again may succeed.
pub fn incr(key: &str, by: i64, ttl_seconds: u32) -> Result<i64, CsError> {
    check(abi::kv_incr(key.as_bytes(), by, ttl(ttl_seconds)))
}

/// Where [`set_if`] writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Condition<'a> {
    /// Where the key has no value.
    Absent,
    /// Where the key holds a value equal to this JSON, compared as JSON.
    Equals(&'a [u8]),
}

/// Stores value under key only where condition holds, atomically, and
/// returns whether it did. A `ttl_seconds` above 0 makes what it stores
/// expire.
pub fn set_if(
    key: &str,
    value: &[u8],
    condition: Condition<'_>,
    ttl_seconds: u32,
) -> Result<bool, CsError> {
    let (condition, expected) = match condition {
        Condition::Absent => (abi::CS_KV_IF_ABSENT, &[][..]),
        Condition::Equals(expected) => (abi::CS_KV_IF_EQUALS, expected),
    };
    check(abi::kv_set_if(
        key.as_bytes(),
        value,
        condition,
        expected,
        ttl(ttl_seconds),
    ))
}

/// [`set_if`] with value as JSON.
pub fn set_if_json<T: Serialize + ?Sized>(
    key: &str,
    value: &T,
    condition: Condition<'_>,
    ttl_seconds: u32,
) -> Result<bool, CsError> {
    set_if(key, &to_json(value)?, condition, ttl_seconds)
}

pub(crate) fn to_json<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, CsError> {
    serde_json::to_vec(value).map_err(|e| {
        CsError::new(
            code::CS_VALIDATION_FAILED,
            format!("the value is not JSON: {e}"),
        )
    })
}
