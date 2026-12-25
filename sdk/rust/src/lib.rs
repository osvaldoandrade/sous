//! A client of the HTTP API v1 of [Sous](https://github.com/osvaldoandrade/sous),
//! an open-source FaaS.
//!
//! The crate follows the design every Sous SDK shares, in
//! [`sdk/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md):
//! the same options, errors, retries and lists, and one method per operation
//! of [`api/openapi/openapi.yaml`](https://github.com/osvaldoandrade/sous/blob/main/api/openapi/openapi.yaml),
//! named in snake_case.
//!
//! # A client
//!
//! A [`Client`] is built once and shared; it is cheap to clone and
//! `Send + Sync`. It needs the control plane's URL, and usually a tenant and
//! a token source:
//!
//! ```no_run
//! # async fn run() -> sous_client::Result<()> {
//! use sous_client::Client;
//!
//! let client = Client::builder()
//!     .base_url("http://localhost:8080")
//!     .gateway_url("http://localhost:8081")
//!     .tenant("acme")
//!     .namespace("payments")
//!     .api_key(std::env::var("SOUS_API_KEY").unwrap_or_default())
//!     .build()?;
//!
//! let me = client.auth().whoami().await?;
//! println!("{} of tenant {}", me.sub, me.tenant);
//! # Ok(())
//! # }
//! ```
//!
//! [`ClientBuilder::api_key`] exchanges a Tikti API key for tokens and renews
//! them; [`ClientBuilder::token`] sends a fixed token. A call answered 401 asks
//! the source for a new token once, and repeats the call once.
//! [`Client::with_namespace`] and [`Client::with_tenant`] return a copy for
//! another namespace or tenant. A client without a tenant refuses the calls
//! that name one with [`Error::NoTenant`], until it is given one.
//!
//! # Calls
//!
//! The services of the client group the operations: `client.functions()`,
//! `client.versions()`, `client.invocations()`, and so on, in
//! [`services`]. A method returns a [`Call`], which is sent when it is awaited
//! and takes options before, such as an `Idempotency-Key`. Dropping the future
//! cancels the call.
//!
//! ```no_run
//! # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
//! use sous_client::services::DeployOptions;
//!
//! // Create the function if needed, upload its files, publish, and point prod at it.
//! let deployed = client
//!     .functions()
//!     .deploy("functions/hello", DeployOptions::with_alias("prod"))
//!     .await?;
//!
//! // Run it and wait for the answer.
//! let outcome = client
//!     .invocations()
//!     .sync("hello", "prod", &serde_json::json!({"name": "Ada"}))
//!     .await?;
//! println!("version {} answered {:?}", deployed.version.version, outcome.result);
//!
//! // Or queue it, and wait for the activation.
//! let queued = client.invocations().async_("hello", "prod", &()).await?;
//! let done = client.invocations().wait(&queued.activation_id).await?;
//! println!("{} ended {}", done.activation_id, done.status);
//! # Ok(())
//! # }
//! ```
//!
//! # Signing
//!
//! A publish of an installation that requires signatures carries
//! `X-CS-Signature`. [`DeployOptions::with_signer`](services::DeployOptions::with_signer)
//! signs a deploy: its callback gets a [`signing::SignRequest`] with exactly
//! the configuration the publish sends, which the deploy fills in from the
//! manifest as the server would, and returns the header that
//! [`signing::signing_payload`] and [`signing::signature_header`] write. With
//! the feature `ed25519`, `signing::Ed25519Signer` signs with the key that
//! [`SigningKeys::rotate`](services::SigningKeys::rotate) answers. A manifest
//! that declares imports cannot be signed before its publish, which adds them
//! to the bundle; a signed deploy refuses it before it sends anything.
//!
//! # Errors
//!
//! Every answer outside 2xx is [`Error::Api`], with the fields of the error
//! envelope: status, `CS_*` code, message, request id, `Retry-After` and
//! details. An answer that is not an envelope, such as a proxy's HTML page, is
//! `CS_INTERNAL` with the start of the body as its message. A call that got no
//! complete answer, none at all or one whose body broke off, is
//! [`Error::Http`]; one whose answer is longer than the 32 MiB the client
//! reads is [`Error::AnswerTooLarge`].
//!
//! ```no_run
//! # async fn run(client: sous_client::Client) {
//! use sous_client::Error;
//! use sous_client::types::ErrorCode;
//!
//! match client.functions().get("missing").await {
//!     Ok(detail) => println!("{}", detail.function.name),
//!     Err(Error::Api { code: ErrorCode::NotFound, .. }) => println!("no such function"),
//!     Err(err) => eprintln!("{err}"),
//! }
//! # }
//! ```
//!
//! A function that ran and failed is not an error:
//! [`Invocations::sync`](services::Invocations::sync) answers with its
//! activation, whose status says how it ended.
//!
//! # Retries
//!
//! A call is repeated only when repeating it cannot do the work twice — a
//! call with an `Idempotency-Key`, a `GET`, `PUT` or `DELETE` of the control
//! plane, or a `GET` or `HEAD` through the gateway — after an attempt that got
//! no complete answer, or after 429 or 503, as the [`RetryPolicy`] says. It is
//! never repeated after 500 or 504.
//!
//! # Lists
//!
//! Each list has `list_page`, which reads one page, and `list`, a
//! [`Stream`](futures::Stream) of every item, page after page:
//!
//! ```no_run
//! # async fn run(client: sous_client::Client) -> sous_client::Result<()> {
//! use futures::TryStreamExt;
//! use sous_client::types::ListOptions;
//!
//! let names: Vec<String> = client
//!     .functions()
//!     .list(ListOptions::with_limit(50))
//!     .map_ok(|function| function.name)
//!     .try_collect()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Runtime
//!
//! The calls run on Tokio, as `reqwest` does; the crate uses Tokio's timer to
//! wait between retries and while it follows a log, and nothing else of it.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]
#![warn(
    missing_docs,
    missing_debug_implementations,
    rust_2018_idioms,
    unreachable_pub
)]
#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]
// `Error::Api` is the struct variant every Sous SDK shares, with the fields of
// the error envelope; boxing them would change how callers match it. Errors
// are the cold path, so their size costs a copy, not a cache line on success.
#![allow(clippy::result_large_err)]

mod client;
mod error;
mod path;
mod retry;
pub mod services;
pub mod signing;
mod token;
pub mod types;

pub use client::{Call, CallFuture, Client, ClientBuilder, DEFAULT_NAMESPACE};
pub use error::{Error, Result};
pub use retry::RetryPolicy;
pub use token::{AccessToken, ApiKey, ApiKeyError, StaticToken, TokenSource};

pub use bytes::Bytes;
pub use reqwest;

/// The examples of `README.md`, compiled as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
