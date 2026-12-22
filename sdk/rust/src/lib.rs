//! A client of the HTTP API v1 of [Sous](https://github.com/osvaldoandrade/sous),
//! an open-source FaaS: the types of its requests and answers, so far.

#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations, rust_2018_idioms, unreachable_pub)]
#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]
#![allow(clippy::result_large_err)]

mod error;
pub mod types;

pub use error::{Error, Result};
