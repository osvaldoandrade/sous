# sous-client

The Rust client of the HTTP API v1 of [Sous](https://github.com/osvaldoandrade/sous), an open-source FaaS.

It follows the design every Sous SDK shares, in [`sdk/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md): the same options, tokens, errors, retries and lists, and one method per operation of [`api/openapi/openapi.yaml`](https://github.com/osvaldoandrade/sous/blob/main/api/openapi/openapi.yaml), in snake_case. The Go and TypeScript SDKs have the same names.

```bash
cargo add sous-client
cargo add tokio --features macros,rt-multi-thread
```

The crate is released with Sous, under the version of its tag.

The crate is edition 2024 and needs Rust 1.85 or later (`rust-version`). Its calls run on Tokio, as `reqwest` does. TLS is rustls; no OpenSSL is needed.

The feature `ed25519` adds `signing::Ed25519Signer`, which signs publishes with a key of the tenant (see [Signing](#signing)); without it, the crate signs nothing and does not depend on an Ed25519 implementation:

```bash
cargo add sous-client --features ed25519
```

## A client

```rust,no_run
use sous_client::Client;

#[tokio::main]
async fn main() -> sous_client::Result<()> {
    let client = Client::builder()
        .base_url("http://localhost:8080") // the control plane
        .gateway_url("http://localhost:8081") // the HTTP gateway
        .tenant("acme")
        .namespace("payments")
        .api_key(std::env::var("SOUS_API_KEY").unwrap_or_default())
        .build()?;

    let me = client.auth().whoami().await?;
    println!("{} of tenant {}", me.sub, me.tenant);
    Ok(())
}
```

| Option | Meaning | Default |
|---|---|---|
| `base_url` | the control plane (`cs_control.http.addr`) | none, required |
| `gateway_url` | the HTTP gateway, for `invocations().http` | `base_url` |
| `tenant` | the tenant of every call that names one | none: empty until `with_tenant` |
| `namespace` | the namespace of namespaced calls | `default` |
| `token_source`, `token`, `api_key` | where the bearer token comes from | none: calls go without a token |
| `http_client` | an injected `reqwest::Client` | a client of the crate's own, without redirects |
| `retry` | the `RetryPolicy` | 3 attempts |
| `user_agent` | put before `sous-rust/<version>`, in the calls and in the requests of the source of `api_key` | `sous-rust/<version>` |

The client is `Send + Sync` and cheap to clone. `with_namespace(ns)` and `with_tenant(t)` return a copy that differs in that field.

A client may start without a tenant, to learn it from `auth().whoami()`. Until `with_tenant` gives it one, every call that names the tenant fails with `Error::NoTenant` before it is sent; `health()`, `info()` and `auth()` need none.

## Tokens

A `TokenSource` gives the bearer token of each call. The client asks it before each attempt of a call, so that an attempt made after a long wait, such as a `Retry-After`, does not carry a token that expired meanwhile. Two ship with the crate:

- `StaticToken`, a fixed token: `.token("...")`.
- `ApiKey`, a Tikti API key of the tenant, exchanged through OAuth 2.0 `client_credentials`. `.api_key("...")` reads the token URL from `GET /v1/auth/provider`; `ApiKey::new(token_url, key)` names it. The token is cached and renewed a fifth of its lifetime before it expires, a minute at most, as in the Go SDK; `ApiKey::with_renew_before` sets another time, which is held to half the lifetime, and of which 0 is the default. The lifetime counts from the start of the exchange that gave the token, so slow answers do not stretch it. A renewal that fails leaves the token in use until it expires, and is tried again after ten seconds, or half of what the token has left. Each request of an exchange may take 15 seconds, whatever the timeouts of the calls that wait for its token, and the source reads 64 KiB of its answer at most: a longer one is an error. The source makes those requests with an HTTP client that follows no redirects, since they carry the key: one of the crate's own, and never the `http_client` given to the builder, which it cannot hold to that. `ApiKey::with_http_client_builder(builder)` gives the exchange the proxies, the certificates and the timeouts of a `reqwest::ClientBuilder` of your making, with redirects turned off. The requests of the source name the crate in their `User-Agent`, `sous-rust/<version>`, after the `user_agent` of the builder of the client for the source of `.api_key`, or after the agent that `ApiKey::with_user_agent` gives; the source sets it over a user agent of the `reqwest::ClientBuilder`.

`ApiKey::access_token()` gives that token with when it expires, for a program that stores the token or shows how long it lasts: an `AccessToken { token, expires_at }`, whose `expires_at` is a `SystemTime`, the `expires_in` of the exchange counted from its start. It is on the wall clock of the system, or on the clock that `ApiKey::with_clock` gives, for a program that compares it with a clock of its own or a test; the source then decides by that clock when it renews a token and whether a token it keeps is still valid, as the Go and TypeScript sources do with theirs. Without one, it decides on the monotonic clock of the system, which no change of the wall clock moves. An `Arc<ApiKey>` is a `TokenSource` too, so the program and its client can share one source:

```rust,no_run
# async fn run() -> sous_client::Result<()> {
use std::sync::Arc;
use sous_client::{ApiKey, Client};

let key = Arc::new(ApiKey::new("https://tikti.example.com/v1/oauth2/token", "sk_live")?);
let client = Client::builder()
    .base_url("http://localhost:8080")
    .tenant("acme")
    .token_source(key.clone())
    .build()?;
let token = key.access_token().await?;
println!("a token until {:?}", token.expires_at);
# let _ = client;
# Ok(())
# }
```

A call answered 401 asks the source for a new token once and repeats the call once. A static token cannot be renewed, so its 401 is returned. A source that gives an empty token sends none: the call carries no `Authorization` header. An API key that is empty is refused when the source, or the client, is built. The health checks, `/v1/info` and `/v1/auth/provider` go without a token.

## Calls

Each method returns a `Call`, which is sent when it is awaited. Options go before the `await`:

```rust,no_run
# async fn run(client: sous_client::Client) -> sous_client::Result<()> {
use sous_client::types::CreateFunctionRequest;

let function = client
    .functions()
    .create(&CreateFunctionRequest::new("hello"))
    .idempotency_key("create-hello-0001")
    .request_id("req_deploy_42")
    .await?;
# Ok(())
# }
```

`request_id` sends `X-Request-Id`, which the server logs the call under: an id that is empty or only white space sends none, and one with a character other than visible ASCII, a space or a tab fails the call with `Error::InvalidArgument` before anything is sent.

Dropping the future cancels the call; wrap it in `tokio::time::timeout` to bound it.

## Errors

Every answer outside 2xx is `Error::Api { status, code, message, request_id, retry_after, details, .. }`, from the error envelope `{"error":{code,message,request_id,details}}`. An answer that is not an envelope, such as a proxy's HTML page, has the code `CS_INTERNAL` and the start of its body as the message. A call that got no complete answer is `Error::Http`, which wraps the `reqwest::Error`: no answer at all, or an answer whose body broke off while it was read, whatever its status. The client reads 32 MiB of an answer at most, as the Go SDK does: a longer one is `Error::AnswerTooLarge`, read no further, and the call is not repeated, since the same request would get it again.

```rust,no_run
# async fn run(client: sous_client::Client) {
use sous_client::Error;
use sous_client::types::ErrorCode;

match client.functions().get("missing").await {
    Ok(detail) => println!("{}", detail.function.name),
    Err(Error::Api { code: ErrorCode::NotFound, .. }) => println!("no such function"),
    Err(err) => eprintln!("{err}"),
}
# }
```

A function that ran and failed is not an error: `invocations().sync` answers with the activation's status (`error`, `timeout`) and its error, and the caller decides.

## Retries

A call is repeated only when repeating it cannot do the work twice:

- any call that carries an `Idempotency-Key`, whatever its method;
- a `GET`, `PUT` or `DELETE` of the control plane;
- a `GET` or `HEAD` through the gateway (`invocations().http`), whose other methods may reach a function that is not idempotent.

`signing_keys().rotate()` sends no `Idempotency-Key`, even when given one, and is never repeated: the server does not honour a key on a rotation, whose answer holds the private key and is never stored, so a repeat would rotate twice.

A call is repeated after an attempt that got no complete answer: no answer at all, or one whose body broke off while it was read. It is repeated after 429 or 503 too, waiting for `Retry-After` when the answer has one and otherwise for an exponential backoff with jitter. Through the gateway only the gateway's own 429 and 503 count; an answer marked `X-CS-Answer-From: function` is the function's, whatever its body, and without the mark an answer is the gateway's only with a status of 400 or more, a JSON content type and the error envelope with a `CS_` code. The same holds for the 401 that renews the token. The answer to a `HEAD` has no body to tell the two apart, so a `HEAD` through the gateway is repeated only after an attempt that got no answer. Nothing is repeated after 500 or 504. The default is 3 attempts in all, and `RetryPolicy::new(0)` is the default too, as in the Go SDK; `RetryPolicy::none()`, one attempt, turns retries off.

A `Retry-After` is a whole number of seconds, written in digits alone, or an HTTP date in the IMF-fixdate form, `Sun, 06 Nov 1994 08:49:37 GMT`, and is waited for whole; anything else, such as `+3`, `1.5` or a date of the older RFC 850 or asctime forms, counts as absent, and so does one of 0 or of a time that has passed: the call waits its backoff. One that asks for more than a day counts as a day, also in the `retry_after` of an error. One that asks for more than the policy's maximum backoff, 30 s by default, is not: the call is not repeated, and its `Error::Api` comes back at once with its `retry_after`, for the caller to decide. Dropping the call, or a `tokio::time::timeout` around it, ends a wait at once.

## Lists

Each list has `list_page`, one page, and `list`, a `Stream` of every item, page after page:

```rust,no_run
# async fn run(client: sous_client::Client) -> sous_client::Result<()> {
use futures::TryStreamExt;
use sous_client::types::ListOptions;

let page = client.functions().list_page(&ListOptions::with_limit(10)).await?;
let all: Vec<_> = client.functions().list(ListOptions::default()).try_collect().await?;
# Ok(())
# }
```

## Services and methods

| Service | Methods | Operations |
|---|---|---|
| `health()` | `live`, `ready` | `getHealth`, `getReadiness` |
| `info()` | `get` | `getInfo` |
| `auth()` | `provider`, `whoami` | `getLoginInfo`, `getWhoami` |
| `namespaces()` | `list`, `list_page` | `listNamespaces` |
| `functions()` | `create`, `list`, `list_page`, `get`, `delete`, `upload_draft`, `deploy` | `createFunction`, `listFunctions`, `getFunction`, `deleteFunction`, `uploadDraft` |
| `versions()` | `publish`, `list`, `list_page`, `get`, `sbom` | `publishVersion`, `listVersions`, `getVersion`, `getVersionSBOM` |
| `aliases()` | `set`, `get`, `list`, `list_page`, `delete` | `setAlias`, `getAlias`, `listAliases`, `deleteAlias` |
| `invocations()` | `sync`, `async_`, `wait`, `http` | `invokeFunction`, `getActivation` with `?wait=`, `invokeWeb*` |
| `activations()` | `list`, `list_page`, `get`, `tree` | `listActivations`, `getActivation`, `getActivationTree` |
| `logs()` | `list`, `list_page`, `follow` | `getActivationLogs` |
| `schedules()` | `create`, `list`, `list_page`, `get`, `update`, `delete` | `createSchedule`, `listSchedules`, `getSchedule`, `updateSchedule`, `deleteSchedule` |
| `workers()` | `create`, `list`, `list_page`, `get`, `update`, `delete` | `createWorkerBinding`, `listWorkerBindings`, `getWorkerBinding`, `updateWorkerBinding`, `deleteWorkerBinding` |
| `subscriptions()` | `create`, `list`, `list_page`, `get`, `update`, `delete`, `enable`, `disable` | `createSubscription`, `listSubscriptions`, `getSubscription`, `updateSubscription`, `deleteSubscription`, `enableSubscription`, `disableSubscription` |
| `egress()` | `get`, `put` | `getEgressPolicy`, `putEgressPolicy` |
| `audit()` | `list`, `list_page` | `getAuditHistory` |
| `signing_keys()` | `rotate`, `active`, `revoke` | `rotateSigningKey`, `getActiveSigningKey`, `revokeSigningKey` |

`getMetrics`, `getOpenAPIJSON` and `getOpenAPIYAML` have no method: they are not part of the client API. A test reads `api/openapi/openapi.json` and fails when another operation has no method, and another checks each type against its schema.

A few methods have options of their own: `functions().get(name).include_deleted()`, `versions().publish(..).signature("<kid>:<sig>")` and `activations().get(id).wait(duration)`.

### Invocations

```rust,no_run
# async fn run(client: sous_client::Client) -> sous_client::Result<()> {
use serde_json::json;
use sous_client::reqwest::Method;

// Sync: the function runs now.
let outcome = client.invocations().sync("hello", "prod", &json!({"name": "Ada"})).await?;

// Async: queued, then waited for with ?wait=, a minute at a time.
let queued = client.invocations().async_("hello", 3, &json!({})).await?;
let done = client.invocations().wait(&queued.activation_id).await?;

// Through the gateway, with any method and a path below the function.
let answer = client
    .invocations()
    .http(Method::POST, "hello", "prod")
    .path("greet/ada")
    .json(&json!({"loud": true}))
    .await?
    .error_for_status()?;
# Ok(())
# }
```

`async` is a keyword of Rust, so the async invocation is `async_`. `http` returns the function's answer whatever its status, and `error_for_status` turns a status outside 2xx into `Error::Api`; the gateway's own errors are `Error::Api` at once.

### Logs

`logs().list_page` reads one page as JSON. `logs().list` and `logs().follow` read NDJSON and yield each `LogEntry` with its offset, and skip a line of another kind, which a later server may add: `list` ends at the trailer that says `eof` or at a page without a line; `follow` waits while the activation runs, each read held by the server until there is a line, so that the lines of a function whose log is live come as they are written, and ends at `eof` or once the activation is final and its log is read. A log may be stored a moment after the record of its activation, so a page without a line is then read again three times at most, counted from the end whatever lines come between, 100 ms after it and twice as long before each next read: the follow waits 700 ms at most once the activation ended, and reads the page after one with lines at once. A page sends a `limit` only when `LogOptions::limit` names one; the server pages by its own otherwise.

```rust,no_run
# async fn run(client: sous_client::Client, id: &str) -> sous_client::Result<()> {
use futures::TryStreamExt;
use sous_client::types::LogOptions;

let mut lines = Box::pin(client.logs().follow(id, LogOptions::default()));
while let Some(entry) = lines.try_next().await? {
    println!("{:>4} {}", entry.offset, entry.line);
}
# Ok(())
# }
```

### Deploy

`functions().deploy(dir, options)` deploys a function directory as the CLI does:

1. It reads `manifest.json`, and refuses a runtime other than `cs-js`, `cs-python` and `cs-wasm`. It reads each capability it sends by its type, as the Go and TypeScript deploys do: `kv.prefixes`, `kv.ops`, `codeq.publishTopics`, `http.allowHosts` and `invoke.functions` are lists of strings, and `http.timeoutMs` is a whole number. One of another type, a list with a null item, or a group or `capabilities` that is not an object, is refused with `Error::Manifest`, which names it, such as `capabilities.kv.prefixes`, before anything is sent. Null counts as left out, and the members the deploy does not read are not read, whatever their type.
2. It creates the function when the server answers that it does not exist, with the code `CS_NOT_FOUND`; any other error, a 404 of another code included, such as that of a server without the route, ends the deploy. It refuses a function that exists on another runtime than the manifest's, with `Error::Manifest`, before it uploads anything.
3. It uploads a draft of `manifest.json`, the entry file of the runtime (`function.js`, `function.py` or `module.wasm`) and the files that the manifest's imports name by `path`, none of which may be outside the directory, nor be read through a symbolic link that leads out of it, or whose target is an absolute path, wherever it leads, as the Go SDK refuses it; a link with a relative target that stays inside is followed. A `path` is a clean relative one, such as `lib/zod.js`: `./lib/zod.js`, a `..` segment and an absolute path are refused with `Error::Manifest` before anything is sent, since the server takes no file under such a name.
4. It publishes the draft, naming the alias of the options, as the Go SDK does: the server writes the version and points the alias at it in one operation, so a deploy does both or neither. Nothing follows the publish.

The function is the one `DeployOptions::name` names, or else the `name` of the manifest, or else the one named as the directory, by the base name of its absolute path. A name of the options that is empty and one of the manifest that is blank count as none.

The create and the publish each carry a random `Idempotency-Key`, so they are repeated as the other steps are. The keys last for one `deploy`: calling it again makes new ones.

`DeployOptions::with_request_id(id)`, or the field `request_id`, sends one `X-Request-Id` with each request of the deploy: the read of the function, its creation, the upload and the publish. An id that is blank sends none, and one that a header cannot hold stops the deploy with `Error::InvalidArgument` before it sends anything.

The publish sends the whole configuration the version is stored with, every field explicit: the configuration of the options, with what the server would fill in from the manifest. A `timeout_ms`, `memory_mb` or `max_concurrency` left at `None` or 0 takes `limits.timeoutMs`, `limits.memoryMb` or `limits.maxConcurrency`, a `durability` or a `sampling` policy left at `None` takes the manifest's, and capabilities left out take the manifest's, as `{"kv": {"prefixes", "ops"}, "codeq": {"publish_topics"}, "http": {"allow_hosts", "timeout_ms"}}`. The server refuses other capabilities with `400 CS_VALIDATION_FAILED` for `config.capabilities`: the runtimes apply the manifest's and no others, so leave them out. `Deployment::config` is what was sent.

```rust,no_run
# async fn run(client: sous_client::Client) -> sous_client::Result<()> {
use sous_client::services::DeployOptions;

let deployed = client
    .functions()
    .deploy("functions/hello", DeployOptions::with_alias("prod"))
    .await?;
println!("{} v{}", deployed.function.name, deployed.version.version);
# Ok(())
# }
```

The directory is read with `std::fs`: a manifest and an entry file are small, and the calls that follow take far longer than reading them. `upload_draft` takes the files as JSON (`UploadDraftRequest::from_files`) or an archive (`DraftUpload::Gzip`, `DraftUpload::Tar`).

### Signing

When the installation requires signatures, a publish carries `X-CS-Signature`: the Ed25519 signature of a payload that covers the key, the bundle's sha256, the tenant, the namespace, the function and the digest of the configuration the version is stored with ([the configuration digest](https://github.com/osvaldoandrade/sous/blob/main/wiki/Managing-Functions-Signing-and-SBOM.md#the-configuration-digest)).

`DeployOptions::with_signer` takes a signing callback, called after the upload with the draft and a `SignRequest`: the sha256 of the draft, the tenant, the namespace, the function and exactly the configuration the publish sends. It returns the header. With the feature `ed25519`, `DeployOptions::with_ed25519` signs with an `Ed25519Signer`, which takes the 64-byte `private_key` that `signing_keys().rotate()` answers, or its 32-byte seed:

```rust,ignore
use sous_client::services::DeployOptions;
use sous_client::signing::Ed25519Signer;

let key = client.signing_keys().rotate().await?; // keep key.private_key: it is never shown again
let signer = Ed25519Signer::from_rotated(&key)?;
client
    .functions()
    .deploy("functions/hello", DeployOptions::with_alias("prod").with_ed25519(signer))
    .await?;
```

A manifest that declares imports cannot be signed by a client: the publish adds them to the bundle, so the published bundle's sha256 is not the draft's, and no client can know it before the publish. A deploy with a signer refuses such a function with `Error::Manifest` before it sends anything.

Module `signing` holds what a signer of one's own needs: `canonical_config` (RFC 8785, every member present, absent lists and objects as `[]` and `{}`), `config_digest`, `signing_payload(kid, &request)` (the layout of the wiki) and `signature_header(kid, signature)`. `versions().publish(..).signature(h)` sends a header on a publish of one's own. The tests pin the example of the wiki: its canonical bytes, its digest, its payload and its header.

## Choices of this crate

- `tokio` is a dependency with the `time` feature only, which `reqwest` already enables: the client sleeps between retries and while it follows a log. Nothing else of Tokio is used.
- `httpdate` reads a `Retry-After` that is a date, and writes it back to keep the IMF-fixdate form alone.
- `getrandom` gives the random bytes of the Idempotency-Keys of a deploy: those of the operating system, which the TLS of `reqwest` already builds on. A system that gives none ends the deploy with `Error::Random` before it sends anything.
- `Error::Api` also carries `violations`, the call sites of a publish refused with `CS_WORKFLOW_NON_DETERMINISTIC`. It is `#[non_exhaustive]`, so match it with `..`.
- A path parameter that is empty, `.` or `..` is refused with `Error::InvalidArgument` before any request: URL parsers resolve such a segment, escaped or not, so it would reach another route. Every other name is escaped as one segment, `/`, `?`, `#` and `%` included.
- The types of answers are `#[non_exhaustive]` and ignore unknown fields, so a newer server can add fields; an enumeration keeps a value it does not know in `Other`. An `ActivationStatus` it does not know counts as final.

## Conformance

The example `conformance` runs the scenarios of [`sdk/conformance`](https://github.com/osvaldoandrade/sous/tree/main/sdk/conformance), which every Sous SDK runs, against a Sous on the local stack. It reads `scenarios.json` and the fixtures of that directory, builds a client with an API key for each principal of the suite, and prints `PASS <name>` or `FAIL <name>: <reason>` for each scenario. It exits non-zero when a scenario fails, and when a variable it needs is missing.

```bash
env $(hack/stack/stack.sh env | xargs) \
  SOUS_CONFORMANCE_BASE_URL=http://127.0.0.1:8080 SOUS_CONFORMANCE_GATEWAY_URL=http://127.0.0.1:8081 \
  cargo run --locked --manifest-path sdk/rust/Cargo.toml --example conformance
```

`SOUS_CONFORMANCE_RUN`, a regular expression, runs only the scenarios whose names it matches. `cargo test` runs the tests of the runner's interpreter, against a mock server.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo doc --no-deps --all-features
```

The tests run against a mock server. CI also builds the crate with the Rust of `rust-version`. A valid release tag tests and packages the crate under the tag's version, and publishes it to crates.io when the repository's variable `PUBLISH_CLIENT_CRATE` is `true`.
