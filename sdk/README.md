# Sous client SDKs

Sous has three client SDKs, built on the same contract and with the same names:

| Language | Where | Package |
|---|---|---|
| Go | `client/` | `github.com/osvaldoandrade/sous/client` |
| TypeScript | [`sdk/typescript`](typescript) | `@osvaldoandrade/sous` |
| Rust | `sdk/rust` | `sous-client` |

The contract is the v1 API:
- [`api/openapi/openapi.yaml`](../api/openapi/openapi.yaml);
- in Go, the types of package [`api`](../api).

The `cs` CLI is a thin shell over the Go SDK. The scenarios in [`sdk/conformance`](conformance) run against the real stack with every SDK, so the three behave alike.

This file is the design every SDK follows. A change to it changes all three.

## The client

One client holds the following options. Each language spells them its own way: `client.Options` in Go, an options object in TypeScript, a builder in Rust.

| Option | Meaning | Default |
|---|---|---|
| `BaseURL` | the control plane (`cs_control.http.addr`) | none, required |
| `GatewayURL` | the HTTP gateway, for `Invocations.HTTP` | `BaseURL` |
| `Tenant` | the tenant of every call | none, required |
| `Namespace` | the namespace of namespaced calls | `default` |
| `TokenSource` | where the bearer token comes from | none: calls go without a token |
| HTTP client | an injected HTTP client (`*http.Client`, `fetch`, `reqwest::Client`) | a client of the SDK's own, never a process-wide default |
| `Retry` | the retry policy below | 3 attempts |
| `UserAgent` | prefixed to `sous-go/<v>`, `sous-ts/<v>` or `sous-rust/<v>` | the SDK's own |

These calls return a copy of the client that differs in one field only:
- `WithNamespace(ns)`, `withNamespace(ns)`, `with_namespace(ns)`;
- `WithTenant(t)`, `withTenant(t)`, `with_tenant(t)`.

Every call takes a context or a cancellation signal: `context.Context`, `AbortSignal`, or a future that can be dropped.

Every path segment is escaped. A name holding `/`, `?`, `#` or `..` reaches the server as one segment. It never becomes another route.

## Tokens

A `TokenSource` gives the bearer token of a call. Each SDK ships two:
- **Static**: a fixed token.
- **API key**: a Tikti API key of the tenant, exchanged through `client_credentials` at the token URL. The token URL comes from `GET /v1/auth/provider` (`token_url`), or is passed explicitly. The token is cached and renewed shortly before it expires.

A call answered with 401 asks the source for a new token once, then retries the call once. Credentials files and profiles belong to the CLI, not to the SDKs.

## Errors

Every answer outside 2xx becomes one typed error. Its fields come from the error envelope `{"error":{code,message,request_id,details}}`:

| Field | Go `*client.APIError` | TypeScript `SousApiError` | Rust `Error::Api` |
|---|---|---|---|
| HTTP status | `Status` | `status` | `status` |
| `CS_*` code | `Code` (`api.ErrorCode`) | `code` | `code` |
| message | `Message` | `message` | `message` |
| request id | `RequestID` | `requestId` | `request_id` |
| `Retry-After` | `RetryAfter` (`time.Duration`) | `retryAfter` (ms) | `retry_after` (`Option<Duration>`) |
| per-field details | `Details` | `details` | `details` |

An answer that is not an envelope, such as a proxy's HTML, still becomes this error, with code `CS_INTERNAL` and the start of the body as the message. Network failures stay the language's own error, wrapped.

A function that ran and failed is not an API error. `Invocations.Sync` returns the activation with its status and error, and the caller decides.

## Retries

A call is retried only when repeating it cannot do the work twice:
- `GET`, `PUT` and `DELETE`;
- a `POST` that carries an `Idempotency-Key`.

The call options take a key: `client.IdempotencyKey(k)` in Go, `{ idempotencyKey }` in TypeScript, `.idempotency_key(k)` in Rust.

A call is retried on:
- a network failure before any answer;
- 429 and 503, waiting for `Retry-After` when the answer has one, otherwise for an exponential backoff with jitter.

It is never retried on 500 or 504: 504 means the function itself ran out of time.

The default policy is 3 attempts in all, and a policy of 1 attempt turns retries off.

## Lists

Every list route pages with `?limit=&cursor=` and answers `{items, next_cursor}`. Each list has two methods:

| | Go | TypeScript | Rust |
|---|---|---|---|
| every item, page after page | `List(ctx, opts) iter.Seq2[T, error]` | `list(opts): AsyncIterable<T>` | `list(opts) -> impl Stream<Item = Result<T>>` |
| one page | `ListPage(ctx, opts) (api.List[T], error)` | `listPage(opts): Promise<List<T>>` | `list_page(opts) -> Result<List<T>>` |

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
| | `Get` | `getActivation` |
| | `Tree` | `getActivationTree` |
| `Logs` | `List`, `ListPage` | `getActivationLogs` |
| | `Follow` | `getActivationLogs` as ndjson, followed until the activation is terminal |
| `Schedules` | `Create` | `createSchedule` |
| | `List`, `ListPage` | `listSchedules` |
| | `Get` | `getSchedule` |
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

## Versions

The SDKs follow the server's releases and are published under the same tag:
- npm `@osvaldoandrade/sous`;
- crates.io `sous-client`;
- the Go module itself.

Each SDK speaks API v1 and reads `GET /v1/info` to learn the server's limits and features.
