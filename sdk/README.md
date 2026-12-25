# Sous client SDKs

Sous has three client SDKs, built on the same contract and with the same names:

| Language | Where | Package |
|---|---|---|
| Go | [`client/`](../client) | `github.com/osvaldoandrade/sous/client` |
| TypeScript | [`sdk/typescript`](typescript) | `@osvaldoandrade/sous` |
| Rust | [`sdk/rust`](rust) | `sous-client` |

The contract is the v1 API:
- [`api/openapi/openapi.yaml`](../api/openapi/openapi.yaml);
- in Go, the types of package [`api`](../api).

The `cs` CLI is a thin shell over the Go SDK. The scenarios in [`sdk/conformance`](conformance) run against the real stack with every SDK, so the three behave alike.

These SDKs call the API from outside. The code of a function has packages of its own, in [`sdk/function`](function/README.md): the types of cs-js on npm (`@osvaldoandrade/sous-function`), the stubs of the module `cs` of cs-python on PyPI (`sous-function`), and the crate `sous-function` for cs-wasm in Rust.

This file is the design every SDK follows. A change to it changes all three.

## The client

One client holds the following options. Each language spells them its own way: `client.Options` in Go, an options object in TypeScript, a builder in Rust.

| Option | Meaning | Default |
|---|---|---|
| `BaseURL` | the control plane (`cs_control.http.addr`) | none, required |
| `GatewayURL` | the HTTP gateway, for `Invocations.HTTP` | `BaseURL` |
| `Tenant` | the tenant of every call that names one | none: empty until `WithTenant` |
| `Namespace` | the namespace of namespaced calls | `default` |
| `TokenSource` | where the bearer token comes from | none: calls go without a token |
| HTTP client | an injected HTTP client (`*http.Client`, `fetch`, `reqwest::Client`) | in Go and Rust a client of the SDK's own, never a process-wide default; in TypeScript the global `fetch`, as it is when the client is made |
| `Retry` | the retry policy below | 3 attempts |
| `UserAgent` | prefixed to `sous-go/<v>`, `sous-ts/<v>` or `sous-rust/<v>` | the SDK's own |

These calls return a copy of the client that differs in one field only:
- `WithNamespace(ns)`, `withNamespace(ns)`, `with_namespace(ns)`;
- `WithTenant(t)`, `withTenant(t)`, `with_tenant(t)`.

A client may start without a tenant, such as a login that learns the tenant from `Auth.Whoami`. Until `WithTenant` gives it one, every call that names the tenant fails with a "no tenant" error before it is sent (`client.ErrNoTenant` in Go). `Health`, `Info` and `Auth` need no tenant. `WithTenant` with an empty tenant gives a client without one.

Every call takes a context or a cancellation signal: `context.Context`, `AbortSignal`, or a future that can be dropped.

Every path segment is escaped. A name holding `/`, `?`, `#` or `..` reaches the server as one segment. It never becomes another route. A name that is empty, `.` or `..` is refused before anything is sent: a URL resolves the dots, escaped or not, to another route. The same holds for each segment of the path that `Invocations.HTTP` sends below a function.

## Tokens

A `TokenSource` gives the bearer token of a call. Each SDK ships two:
- **Static**: a fixed token.
- **API key**: a Tikti API key of the tenant, exchanged through `client_credentials` at the token URL. The token URL comes from `GET /v1/auth/provider` (`token_url`), or is passed explicitly. The token is cached and renewed shortly before it expires.

The API-key source also gives its token together with when it expires, for a caller that stores the token or shows how long it lasts, as the CLI does for a profile:

| | Go | TypeScript | Rust |
|---|---|---|---|
| the method of the source | `AccessToken(ctx)` of `APIKeySource` | `accessToken(request)` of `ApiKeyTokenSource` | `access_token()` of `ApiKey` |
| the token | `Token` | `token` | `token` |
| when it expires | `ExpiresAt` (`time.Time`) | `expiresAt` (`Date`) | `expires_at` (`SystemTime`) |

The expiry is the `expires_in` of the exchange, counted from the start of the exchange on the clock of the machine the SDK runs on, not on Tikti's: a time of the wall clock, to store, to show or to compare with the present. A token that took two seconds to come is taken to expire two seconds sooner. Each source takes another clock as an option (`Now`, `now`, `with_clock`), which also times its renewals. The method gives the token that the source gives a call, kept and renewed the same way, and callers that need a new token at once share one exchange whichever of the two they call.

What holds for the API-key source in every SDK:
- its requests carry the key, so they follow no redirect, whatever HTTP client the caller gave;
- they name the SDK in their `User-Agent`, as the calls do, after the product of the caller when the source is given one (`UserAgent`, `userAgent`, `with_user_agent`);
- each of them, the read of the token URL and the exchange of the key, ends after 15 s, or sooner when the call ends;
- it reads 64 KiB of an answer of the token URL or of `GET /v1/auth/provider` at most, and takes a longer one for an error;
- it renews a token a fifth of its lifetime before it expires, a minute at most. An option sets another time (`RenewBefore`, `renewBeforeMs`, `with_renew_before`), half of the lifetime at most; 0 is the default;
- callers that need a token while it is renewed, also while the one it has is still valid, wait for the exchange together;
- while an exchange fails, a token that has not expired is still given, and the next exchange waits, ten seconds at most, instead of following each call;
- a key that is empty is refused when the source is made.

A source may give an empty token, to send none: the call then carries no `Authorization` header.

Each attempt of a call asks the source for its token. A call answered with 401 asks the source for a new token once, then retries the call once; when the source cannot give one, the call fails with the error of the source, not with the 401. Credentials files and profiles belong to the CLI, not to the SDKs.

`Health.Live`, `Health.Ready`, `Info.Get` and `Auth.Provider` send no token, and do not ask the source for one: they answer while the identity provider is down.

## Errors

Every answer outside 2xx becomes one typed error. Its fields come from the error envelope `{"error":{code,message,request_id,details,violations}}`:

| Field | Go `*client.APIError` | TypeScript `SousApiError` | Rust `Error::Api` |
|---|---|---|---|
| HTTP status | `Status` | `status` | `status` |
| `CS_*` code | `Code` (`api.ErrorCode`) | `code` | `code` |
| message | `Message` | `message` | `message` |
| request id | `RequestID` | `requestId` | `request_id` |
| `Retry-After` | `RetryAfter` (`time.Duration`) | `retryAfter` (ms) | `retry_after` (`Option<Duration>`) |
| per-field details | `Details` | `details` | `details` |
| the call sites that break the replay of a workflow, for `CS_WORKFLOW_NON_DETERMINISTIC` | `Violations` | `violations` | `violations` |

An answer that is not an envelope, such as a proxy's HTML, still becomes this error, with code `CS_INTERNAL` and the start of the body as the message: its first 512 bytes, cut before a character that would not fit whole, without the spaces around them. Network failures stay the language's own error, wrapped.

An answer that the SDK reads whole is read up to 32 MiB. A longer one fails the call with an error that says so, and the call is not repeated: the same request would get the same answer.

A function that ran and failed is not an API error. `Invocations.Sync` returns the activation with its status and error, and the caller decides.

## Retries

A call is retried only when repeating it cannot do the work twice:
- any call that carries an `Idempotency-Key`, whatever its method;
- a `GET`, `PUT` or `DELETE` of the control plane;
- a `GET` or `HEAD` through the gateway (`Invocations.HTTP`). Its `PUT`, `PATCH`, `DELETE` and `POST` are retried only with a key, because the function behind them may not be idempotent.

`SigningKeys.Rotate` is never retried, even with a key: the server ignores the key of a rotation, so a repeated call would rotate twice. No SDK sends a key with it.

The call options take a key: `client.IdempotencyKey(k)` in Go, `{ idempotencyKey }` in TypeScript, `.idempotency_key(k)` in Rust.

They also take a request id, which the call sends as `X-Request-Id` with each of its requests, and which the server writes in its log and in the `request_id` of an error: `client.RequestID(id)`, `{ requestId }`, `.request_id(id)`. An id that is empty or blank sends none, and the server makes one. One with a character other than visible ASCII, a space or a tab fails the call before anything is sent.

A call is retried on:
- an attempt that got no complete answer: a network failure before any answer, or a body that broke off while it was read. Not an answer longer than the SDK reads, which the same request would get again;
- 429 and 503, waiting for `Retry-After` when the answer has one, otherwise for an exponential backoff with jitter. `Retry-After` is a whole number of seconds written in digits alone, or an HTTP date in the form IMF-fixdate, such as `Sun, 06 Nov 1994 08:49:37 GMT`, which must name a real time and its day of the week. Any other value counts as absent, as do 0 and a date that has passed, and one that asks for more than a day is a day. One that asks for more than the longest wait of the policy, 30 s by default, is not waited for: the call ends at once with that answer as its error, `Retry-After` included, and the caller decides.

Through the gateway, only the gateway's own 429 and 503 count. Any other answer is the function's, whatever its status, and is returned as it is. The same rule decides which answers of the gateway are errors, and which 401 renews the token:
- an answer with the header `X-CS-Answer-From: function` is the function's, also when its body is in the error envelope;
- without the header, an answer is the gateway's own error only when its status is 400 or more, its content type is JSON (`application/json`, or a type that ends in `+json`) and its body is the error envelope with a code that starts with `CS_`. Any other is the function's. Gateways older than the header send it on no answer.

An answer of the function is never an error of the call, never renews a token and is never a reason to send the request again. The answer to a `HEAD` has no body to tell the two apart: through the gateway it is the function's, so a `HEAD` is retried after a network failure alone.

It is never retried on 500 or 504: 504 means the function itself ran out of time.

The default policy is 3 attempts in all. A policy of 0 attempts is the default, and one of 1 attempt turns retries off.

## Lists

Every list route pages with `?limit=&cursor=` and answers `{items, next_cursor}`. Each list has two methods:

| | Go | TypeScript | Rust |
|---|---|---|---|
| every item, page after page | `List(ctx, opts) iter.Seq2[T, error]` | `list(opts): AsyncIterable<T>` | `list(opts) -> impl Stream<Item = Result<T>>` |
| one page | `ListPage(ctx, opts) (api.List[T], error)` | `listPage(opts): Promise<List<T>>` | `list_page(opts) -> Result<List<T>>` |

`List` ends at a page without a `next_cursor`, and at one that names its own cursor as the next, so that a server that repeats itself is not read for ever. `ListPage` returns the answer of its operation. The log of an activation pages by line offsets instead, so its methods differ:
- `Logs.ListPage` returns the operation's JSON answer, `ActivationLogs`: `chunks`, `next_cursor` and `truncated`;
- `Logs.List` and `Logs.Follow` yield `LogEntry` items, each with its `offset` and `line`, from the NDJSON form of the log. A line of that form that is neither an entry nor the trailer is skipped: v1 only grows, and a later server may add lines of another kind. `List` ends at the end of what is stored of the log, the trailer that says `eof` or a page without a line, and `Follow` also waits while the activation runs, each read of the log held by the server until there is a line (`wait`), and reads the activation after a page without one. Once the activation ended, its log is stored with its end or right after it: `Follow` reads it again at once, and after a page without a line three more times at most, 100, 200 and 400 ms apart, counted from the end whatever lines come between; then it ends. A page of a log asks for a `limit` only when the caller names one. An activation without a record (`CS_NOT_FOUND`) ends `Follow` with that error, unless it read a line or started from a cursor: then it goes on. The error proves neither that the activation does not exist nor that its function ended, and going on does not prove that it runs. `Follow` sets no limit of its own: the caller ends it, with the context in Go, the signal in TypeScript, or by dropping the stream in Rust.

## Waits

`Invocations.Wait`, `Activations.Get` with a wait and `Logs.Follow` ask the server to hold a read while the activation is queued or running (`?wait=`), 60 s at most. A wait goes as asked: in whole seconds, or in milliseconds when it is not whole seconds. A read that the server answered within a second, without holding it, is not made again at once: the next one waits 100 ms, and each after it twice as long, 2 s at most.

## Services and methods

Each operation of the OpenAPI document maps to one method, as in the table below. TypeScript uses the same names in camelCase: `sous.functions.create`, `sous.signingKeys.rotate`. Rust uses them in snake_case: `client.functions().create(..)`, `client.signing_keys().rotate()`.

Each SDK has a test that reads `api/openapi/openapi.json` and fails when an operation has no method.

| Service | Method | Operation |
|---|---|---|
| `Health` | `Live` | `getHealth` |
| | `Ready` | `getReadiness` |
| `Info` | `Get` | `getInfo` |
| `Auth` | `Provider` | `getLoginInfo` |
| | `Whoami` | `getWhoami` |
| `Namespaces` | `List`, `ListPage` | `listNamespaces` |
| `Functions` | `Create` | `createFunction` |
| | `List`, `ListPage` | `listFunctions` |
| | `Get` | `getFunction` |
| | `Delete` | `deleteFunction` |
| | `UploadDraft` | `uploadDraft` (JSON with base64 files, or a gzip tar) |
| | `Deploy` | helper: reads a function directory and its `manifest.json`, then creates the function when missing, uploads the draft, publishes and sets the alias |
| `Versions` | `Publish` | `publishVersion` |
| | `List`, `ListPage` | `listVersions` |
| | `Get` | `getVersion` |
| | `SBOM` | `getVersionSBOM` |
| `Aliases` | `Set` | `setAlias` |
| | `Get` | `getAlias` |
| | `List`, `ListPage` | `listAliases` |
| | `Delete` | `deleteAlias` |
| `Invocations` | `Sync` | `invokeFunction`, mode `sync` |
| | `Async` | `invokeFunction`, mode `async`: answers 202 with the activation id |
| | `Wait` | `getActivation` with `?wait=`, repeated until the activation is terminal or the context ends |
| | `HTTP` | `invokeWeb*`: a request to the gateway, with any method and subpath |
| `Activations` | `List`, `ListPage` | `listActivations` |
| | `Get` | `getActivation`, with an optional wait (`?wait=`) that the server holds the answer for while the activation is queued or running |
| | `Tree` | `getActivationTree` |
| `Logs` | `List`, `ListPage` | `getActivationLogs`: `ListPage` returns `ActivationLogs`, `List` yields `LogEntry` |
| | `Follow` | `getActivationLogs` as ndjson, followed until the activation is terminal |
| `Schedules` | `Create` | `createSchedule` |
| | `List`, `ListPage` | `listSchedules` |
| | `Get` | `getSchedule` |
| | `Update` | `updateSchedule` |
| | `Delete` | `deleteSchedule` |
| `Workers` | `Create` | `createWorkerBinding` |
| | `List`, `ListPage` | `listWorkerBindings` |
| | `Get` | `getWorkerBinding` |
| | `Update` | `updateWorkerBinding` |
| | `Delete` | `deleteWorkerBinding` |
| `Subscriptions` | `Create` | `createSubscription` |
| | `List`, `ListPage` | `listSubscriptions` |
| | `Get` | `getSubscription` |
| | `Update` | `updateSubscription` |
| | `Delete` | `deleteSubscription` |
| | `Enable` | `enableSubscription` |
| | `Disable` | `disableSubscription` |
| `Egress` | `Get` | `getEgressPolicy` |
| | `Put` | `putEgressPolicy` |
| `Audit` | `List`, `ListPage` | `getAuditHistory` |
| `SigningKeys` | `Rotate` | `rotateSigningKey` |
| | `Active` | `getActiveSigningKey` |
| | `Revoke` | `revokeSigningKey` |

Three operations have no method, because they are not part of the client API:
- `getMetrics`: Prometheus text, for scrapers;
- `getOpenAPIJSON` and `getOpenAPIYAML`: the document these SDKs are built from.

The coverage tests list them as exclusions, by name.

## Deploy

`Functions.Deploy` reads a function directory and publishes it. In TypeScript the directory is read by `deploy` of `@osvaldoandrade/sous/node`, and `functions.deploy` takes the files already read, so that it also runs where there are none to read. The steps are the same:
1. It reads `manifest.json`: its runtime, limits, capabilities and imports. It refuses a runtime other than `cs-js`, `cs-python` and `cs-wasm`.
2. It creates the function when it is missing, which the server says with the code `CS_NOT_FOUND`: another 404, such as a proxy's, ends the deploy. A function that exists keeps the runtime it was created with: when that is another than the manifest's, the deploy ends there, before it uploads anything, as the server would refuse the publish (`400 CS_VALIDATION_FAILED` for `manifest.runtime`).
3. It uploads a draft of `manifest.json`, the entry file of the runtime (`function.js`, `function.py` or `module.wasm`) and the files that the manifest's imports name by `path`. None may be outside the directory. A path is followed one name at a time, as Go's `os.Root` follows it: a symbolic link whose target is an absolute path is refused wherever it leads, and so is a relative one that climbs out of the directory, even to come back in; a relative link that stays inside is followed.
4. It publishes the draft.
5. It names the alias of the options, when they name one, in the publish: the server writes the version and the alias together, so a deploy moves the alias only with the version it publishes.

An import names its file by a clean relative path, which is how the server takes the files of a bundle: `lib/zod.js`, not `./lib/zod.js`, a path with a `..` segment or an absolute one. The server reads an import by its path as the manifest writes it, so a deploy refuses another path before it sends anything, in the same words in the three SDKs: `the import "zod" names "./lib/zod.js", which is not a clean relative path inside the function directory: the server refuses such a file name`. A blank path names no file.

The function is the one the options name. Without a name there, it is the one that `manifest.json` names in its `name`, which the server does not read; and without one there, the one named as the directory, by the base name of its absolute path. An empty name in the options and a blank one in the manifest count as none.

A member of the manifest that the deploy reads, of another type than its own, is refused before anything is sent, and so is a null item of one of its lists; a member that is null counts as absent. A `durability` or `logs` of the manifest goes to the server as written, and the server judges it. `functions.deploy` of TypeScript is given files and no directory, so it ends at the manifest's name and fails, before it sends anything, when there is none.

The creation and the publish are `POST`s, which the client repeats only with a key (see [Retries](#retries)). Deploy gives each an `Idempotency-Key` of its own, random and made anew by every deploy, so that the client repeats them after a 429, a 503 or a network failure as it repeats the other steps. Deploy also takes a request id among its options, and sends it with each of its requests.

The publish sends the whole configuration the version is stored with, every field explicit: the configuration of the options, with the server's defaults filled in.
- A `timeout_ms`, `memory_mb` or `max_concurrency` left at 0 takes `limits.timeoutMs`, `limits.memoryMb` or `limits.maxConcurrency` of the manifest.
- A `durability`, a `logs` setting or a `sampling` policy left out takes the manifest's; the `sampling` of the manifest, in camelCase, becomes `{"mode", "head_per_minute", "tail_on_error", "tail_on_slow_ms", "probability"}`. The signature covers the sampling, with every member, when there is a policy.
- Capabilities left out take the manifest's, as `{"kv": {"prefixes", "ops"}, "codeq": {"publish_topics"}, "http": {"allow_hosts", "timeout_ms"}}`, with `"invoke": {"functions"}` when the manifest lists functions under `capabilities.invoke`, and `"cadence": {"domains"}` when it lists domains under `capabilities.cadence`: a manifest that lists none has the configuration, and the signature, it had before. The server refuses other capabilities with `400 CS_VALIDATION_FAILED` for `config.capabilities`: the runtimes apply the manifest's and no others, so leave them out.

## Signing

A signature covers the bundle and the configuration the version is stored with: see [the configuration digest](../wiki/Managing-Functions-Signing-and-SBOM.md#the-configuration-digest).

Deploy takes an optional signing callback, called after the upload with the tenant, the namespace, the function, the draft and exactly the configuration the publish sends. The callback returns the `X-CS-Signature` header. `Versions.Publish` takes that header as a call option: `client.Signature(h)` in Go.

When the manifest declares imports, the publish adds them to the bundle, so the bundle's sha256 is not the draft's, and no client can know it before the publish. Deploy refuses to sign such a function, before it sends anything.

Each SDK ships two helpers for the callback, spelled in each language's case:
- `SigningPayload(kid, req)` returns the bytes to sign. It writes the canonical form of the configuration (RFC 8785, every member present, absent lists and objects as `[]` and `{}`), hashes it with SHA-256, and lays out the payload as the wiki describes.
- `Ed25519Signer(kid, key)` returns a signing callback. The key is the 64-byte private key that `SigningKeys.Rotate` returns, or its 32-byte seed.

Each SDK's tests pin the wiki's example: its canonical bytes, its digest, its payload and its header.

## Where the SDKs differ

The three follow this design, one rule for each behavior. They differ only where the language or its HTTP client decides, or where a difference was chosen on purpose:

- **Deadlines.** A Go context carries a deadline; a TypeScript signal and a Rust future do not. Go fits the hold of a read that waits (`Invocations.Wait`, `Activations.Get` with a wait, `Logs.Follow`) within the deadline of the context, in whole seconds, and does not start the wait before a retry that would end after it: it returns the error at once. TypeScript and Rust ask for the hold as given, and wait until the caller ends the call.
- **Redirects.** With an HTTP client the caller gave, a call follows redirects as that client does in Go and Rust. In TypeScript it follows none: `fetch` has a redirect mode for each request, and no policy of a client to keep to.
- **The HTTP client of the token source.** The source takes an HTTP client of the caller in Go and a `fetch` in TypeScript. In Rust it takes the builder of a client, since a `reqwest::Client` that is built cannot be held to no redirects.
- **A key in a file.** TypeScript ships `readApiKeyFile` in `@osvaldoandrade/sous/node`, since its main entry point also runs where there are no files to read, as in a browser; a Go or Rust program reads one with its standard library.
- **The answer of the gateway.** `Invocations.HTTP` returns the platform's `Response` in TypeScript, whose body streams to its caller, without the bound of 32 MiB, and `fetch` refuses a body with `GET` or `HEAD`. Go and Rust read the answer whole, 32 MiB at most.
- **Pages of a log.** TypeScript yields the entries of a page as its body arrives, since `fetch` gives a body as a stream; Go and Rust read a page whole before they yield its entries. A page longer than 32 MiB, which the limits of the server do not make, fails in the three, after the entries TypeScript yielded.
- **Whole numbers in the manifest.** `JSON.parse` reads `3000.0` and `1e3` as the number 3000, so TypeScript takes them where the manifest has a whole number; Go and Rust refuse them.

## Versions

The SDKs follow the server's releases and are published under the same tag:
- npm `@osvaldoandrade/sous`;
- crates.io `sous-client`;
- the Go module itself.

The release publishes the npm package and the crate only when a variable of the repository says so: see [Publishing](function/README.md#publishing).

Each SDK speaks API v1 and reads `GET /v1/info` to learn the server's limits and features.
