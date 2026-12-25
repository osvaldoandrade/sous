# @osvaldoandrade/sous

The TypeScript client of the v1 API of Sous. It runs on Node 18 and later, Deno and Bun, and follows the design that the Go, TypeScript and Rust SDKs share, in [`sdk/README.md`](../README.md).

The core uses web standard APIs only: `fetch`, `AbortSignal`, `URL`, `TextEncoder` and `TextDecoder`, and `ReadableStream`. The helpers that read files are in a subpath of their own, `@osvaldoandrade/sous/node`.

The types of every request and answer are generated from the OpenAPI document of the API, [`api/openapi/openapi.yaml`](../../api/openapi/openapi.yaml). The [REST API](../../wiki/Developers-REST-API.md) page of the wiki explains what each call does.

## Install

```bash
npm install @osvaldoandrade/sous
```

## Quick start

```ts
import { SousClient, StaticTokenSource } from "@osvaldoandrade/sous";

const sous = new SousClient({
  baseUrl: "http://localhost:8080",
  gatewayUrl: "http://localhost:8081",
  tenant: "acme",
  tokenSource: new StaticTokenSource(process.env.SOUS_TOKEN ?? ""),
});

const run = await sous.invocations.sync("hello", { ref: { alias: "prod" }, event: { name: "Ada" } });
console.log(run.status, run.result);

for await (const fn of sous.functions.list()) {
  console.log(fn.name, fn.runtime);
}
```

The options of a client:

| Option | Meaning | Default |
|---|---|---|
| `baseUrl` | the control plane (`cs_control.http.addr`) | required |
| `gatewayUrl` | the HTTP gateway, for `invocations.http` | `baseUrl` |
| `tenant` | the tenant of every call that names one | none: empty until `withTenant` |
| `namespace` | the namespace of the calls that have one | `default` |
| `tokenSource` | where the bearer token comes from | none: calls go without a token |
| `fetch` | the fetch of every call | the global `fetch`, as it is when the client is made |
| `retry` | `{ maxAttempts, initialBackoffMs, maxBackoffMs }` | 3 attempts, waiting from 200 ms to 30 s |
| `userAgent` | a product name put before `sous-ts/<version>` | none |

A client is immutable. `withNamespace(ns)` and `withTenant(t)` return a copy that differs in that field only and shares the fetch, the token source and the retry policy:

```ts
const billing = sous.withNamespace("billing");
```

A client may start without a tenant, to learn it from `auth.whoami`, and `withTenant("")` gives a copy without one, as in the Go and Rust SDKs. Until `withTenant` gives it one, a call that names the tenant rejects with a `NoTenantError`, and nothing is sent; `health`, `info` and `auth` need no tenant:

```ts
const login = new SousClient({ baseUrl: "http://localhost:8080", tokenSource });
const sous = login.withTenant((await login.auth.whoami()).tenant);
```

Every method takes a last argument of options with a `signal`, an `AbortSignal` that ends the call, its retries and its waits, and a `requestId`, the `X-Request-Id` of the call, which the server writes in its log and in the `requestId` of an error, as `client.RequestID` of the Go SDK and `.request_id` of the Rust SDK send it:

```ts
const fn = await sous.functions.get("hello", { signal: AbortSignal.timeout(5_000), requestId: "release-42" });
```

Every request of the call carries the `requestId`: each attempt, and each page that a list or a log reads. Without one, or with an empty one, the server makes one. One that a header cannot hold, anything but visible ASCII, spaces and tabs, is a `TypeError`, before anything is sent.

The services are `health`, `info`, `auth`, `namespaces`, `functions`, `versions`, `aliases`, `invocations`, `activations`, `logs`, `schedules`, `workers`, `subscriptions`, `egress`, `audit` and `signingKeys`. Their methods are those of the table in [`sdk/README.md`](../README.md#services-and-methods), in camelCase: `sous.signingKeys.rotate()`, `sous.versions.sbom(...)`.

Each name in a path is escaped as one segment, so a name that holds `/`, `?` or `#` never names another route. A name that is `.`, `..` or empty is refused before any request: a URL would resolve it to another route.

## Authentication

A `TokenSource` gives the bearer token of each call. The SDK has two.

A static token:

```ts
import { StaticTokenSource } from "@osvaldoandrade/sous";

const tokenSource = new StaticTokenSource(token);
```

A Tikti API key of the tenant, exchanged for access tokens through OAuth 2.0 `client_credentials`:

```ts
import { ApiKeyTokenSource } from "@osvaldoandrade/sous";
import { readApiKeyFile } from "@osvaldoandrade/sous/node";

const tokenSource = new ApiKeyTokenSource({
  apiKey: await readApiKeyFile("/run/secrets/sous-api-key"),
  // The control plane names where Tikti exchanges the key: GET /v1/auth/provider.
  baseUrl: "http://localhost:8080",
  // Or name the token URL yourself:
  // tokenUrl: "https://tikti.example.com/v1/oauth2/token",
});
```

The token is cached and replaced shortly before it expires: a fifth of its lifetime before, a minute at most, as in the Go SDK. The `renewBeforeMs` option says how long before instead, half of the lifetime at most; 0 is the default. Calls that need a token at once share one exchange and wait for it, also while the token it replaces is still valid, as in the Go and Rust SDKs. A renewal that fails gives them the token while it is valid, and the next renewal waits ten seconds. A key that Tikti refuses is a `TokenExchangeError` whose `refused` is true. Each request of an exchange may take 15 seconds and follows no redirect, and the source reads 64 KiB of its answer at most: a longer one is an error. Its requests name the SDK in their User-Agent, `sous-ts/<version>`, after the product that the `userAgent` option of the source names, as those of the client do and as in the Go SDK.

`accessToken()` gives the same token with when it expires, for a program that stores the token or shows how long it lasts:

```ts
const { token, expiresAt } = await tokenSource.accessToken();
console.log(`a token until ${expiresAt.toISOString()}`);
```

`expiresAt` is a `Date`: the `expires_in` of the exchange, counted from its start on the clock of the source, which is `Date.now` unless the `now` option gives another.

A call answered with 401 asks the source for a new token once, and is sent once more with it. A source that gives an empty token sends none: the call carries no `Authorization` header. A source of your own implements one method:

```ts
import type { TokenRequest, TokenSource } from "@osvaldoandrade/sous";

const tokenSource: TokenSource = {
  async token({ refused }: TokenRequest = {}) {
    // refused is the token the server just answered with 401: give another one.
    return refused === undefined ? currentToken() : await freshToken();
  },
};
```

`health.live`, `health.ready`, `info.get` and `auth.provider` send no token and never ask the source for one, so they answer while the identity provider is down.

## Errors

Every answer outside 2xx is a `SousApiError`. Its fields come from the error envelope `{"error":{code,message,request_id,details}}`:

| Field | Meaning |
|---|---|
| `status` | the HTTP status |
| `code` | the `CS_*` code, such as `CS_NOT_FOUND` |
| `message` | the message of the envelope |
| `requestId` | the request id, to report with an incident |
| `retryAfter` | the wait that `Retry-After` asks for, in milliseconds, a day at most |
| `details` | the fields at fault of an invalid request |
| `violations` | the call sites of a workflow that is not deterministic |

An answer that is not an envelope, such as the HTML page of a proxy, is a `SousApiError` too, with the code `CS_INTERNAL`, and as the message the first 512 bytes of the body in UTF-8, cut between two characters and then trimmed, as in the Go and Rust SDKs.

```ts
import { SousApiError } from "@osvaldoandrade/sous";

try {
  await sous.functions.get("hello");
} catch (error) {
  if (error instanceof SousApiError && error.code === "CS_NOT_FOUND") {
    // create it
  } else {
    throw error;
  }
}
```

The other errors:
- `SousNetworkError`: no answer at all, or one whose body broke off while the SDK read it, that of an error too, with the error of the runtime as its `cause`. A call that may be repeated is sent again after one, as the retry policy allows. The `Response` that `invocations.http` returns is read by its caller: a body that breaks off there is the caller's to handle.
- `AnswerTooLargeError`: an answer larger than the client reads, 32 MiB, as in the Go SDK: a JSON answer, an error, an SBOM or a page of a log. The call ends at the bound, without reading the rest, and is not sent again, since the same request would get the same answer. The `Response` that `invocations.http` returns has no such bound: its caller reads it.
- `TokenExchangeError`: Tikti did not give a token.
- `SousError`: the base class of all of them, also thrown for a 2xx answer whose body is not the JSON the call reads.
- A call ended by its signal rejects with the signal's reason, an `AbortError` or a `TimeoutError`, as `fetch` does.

A function that ran and failed is not an error. `invocations.sync` returns the run, and its `status` and `error` tell what happened. A function that ran out of time is `CS_RUNTIME_TIMEOUT`, status 504.

## Retries

A call is retried only when repeating it cannot do the work twice:
- a call that carries an Idempotency-Key, whatever its method;
- a `GET`, `PUT` or `DELETE` of the control plane;
- a `GET` or `HEAD` through the gateway (`invocations.http`). Its other methods are retried only with a key, since the function behind them may not be idempotent.

It is retried after an attempt that got no complete answer, none at all or one whose body broke off while the SDK read it, that of an error too, and after 429 and 503, waiting for `Retry-After` when the answer has one and otherwise for an exponential backoff with jitter. `Retry-After` is a whole number of seconds in digits alone, such as `120`, or an HTTP date in the IMF-fixdate form, such as `Sun, 06 Nov 1994 08:49:37 GMT`: any other value counts as absent, and so do a wait of 0 and a time that has passed, while a wait of more than a day is a day, as in the Go SDK. It is never retried after 500 or 504, nor after an answer larger than the client reads. A wait is never longer than `maxBackoffMs`, 30 s by default as in the Go SDK: an answer whose `Retry-After` asks for longer is not waited for, and its `SousApiError` carries the `retryAfter` for the caller to decide on. The call's signal ends a wait at once. Through the gateway, only the gateway's own 429 and 503 count: an answer marked `X-CS-Answer-From: function` is the function's, whatever its body, and without the mark an answer is the gateway's only with a status of 400 or more, a JSON content type and the error envelope with a `CS_` code, of which the client reads 32 MiB at most: a longer answer is the function's. The function's answer is returned as it is. The same holds for the 401 that renews the token. A `HEAD` through the gateway is retried after a network failure alone: its answer has no body, so the gateway's own 429 or 503 cannot be told from the function's.

The default policy is 3 attempts in all, which `{ maxAttempts: 0 }` also gives, as in the Go SDK; `{ maxAttempts: 1 }` turns retries off, and a negative or fractional number of attempts is a `RangeError`. The calls that change something take an `idempotencyKey`, which makes them safe to retry:

```ts
const queued = await sous.invocations.async(
  "reconcile",
  { ref: { alias: "prod" }, event: { day: "2026-12-21" } },
  { idempotencyKey: "reconcile-2026-12-21" },
);
```

The SDK sends no key of its own in these calls, and an empty key counts as none. `newIdempotencyKey()` makes a random one. Make it once for each operation, before its first attempt, and keep it to repeat the operation yourself: a new key runs the operation again.

```ts
import { newIdempotencyKey } from "@osvaldoandrade/sous";

const idempotencyKey = newIdempotencyKey();
await sous.invocations.sync("charge", { ref: { alias: "prod" }, event: { order: 42 } }, { idempotencyKey });
```

It takes its randomness from Web Crypto and throws a `SousError` without it. Scripts on Node 18 have no global `crypto`: set it first, with `import { webcrypto } from "node:crypto"` and `globalThis.crypto ??= webcrypto`.

`signingKeys.rotate` is never retried and takes no Idempotency-Key, which the server ignores for a rotation: each call makes a new signing key.

## Lists

Each list has two methods. `list` walks every item, page after page, and asks for the next page only when the loop needs it. `listPage` reads one page, `{ items, next_cursor }`, where `next_cursor` is empty after the last page.

```ts
for await (const activation of sous.activations.list({ function: "hello", status: "error" })) {
  console.log(activation.activation_id, activation.error?.message);
}

const page = await sous.functions.listPage({ limit: 50 });
const next = await sous.functions.listPage({ limit: 50, cursor: page.next_cursor });
```

## Invocations

`sync` runs a function and waits for it. `async` queues the run and answers at once with the id of its activation; `wait` reads the activation until it is final, asking the server to hold each read for up to a minute. `activations.get` takes such a `wait` for one read: a duration such as `"30s"`, or a number of seconds, of which one that is not whole goes in milliseconds, `0.5` as `500ms`, as the Rust SDK sends it, since the server reads whole seconds or a duration.

```ts
const { activation_id } = await sous.invocations.async("resize", { ref: { version: 12 }, event: { key: "a.png" } });
const done = await sous.invocations.wait(activation_id, { signal: AbortSignal.timeout(10 * 60_000) });
```

`http` sends a request to a function through the gateway, with any method, the rest of the path, a query, headers and a body. It returns the `Response` of the function, whatever its status; an error of the gateway itself, such as a refused token or a function that is not there, is a `SousApiError`.

```ts
const response = await sous.invocations.http("api", "prod", {
  method: "POST",
  path: "users/42",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ name: "Ada" }),
});
console.log(response.status, await response.json());
```

## Logs

The log of an activation pages by line offsets. `logs.listPage` returns one page as the operation answers it, `ActivationLogs`: `chunks`, `next_cursor`, empty after the last page, and `truncated`. `logs.list` and `logs.follow` read the NDJSON form of the log and yield `LogEntry` items, each with its `offset` and `line`, as they arrive; a line of another kind, which a later server may add, is skipped. `list` ends at the end of the log there is now. `follow` also waits while the activation runs, each read held by the server until there is a line, and reads the log to its end: the server stores a log whole once the function returned, and the lines of a function whose log is live (`"logs": "live"`) as they are written. Once the activation ended, `follow` reads a log that is not whole yet three more times at most, 100, 200 and 400 ms apart, as the Go and Rust SDKs do, and ends.

```ts
for await (const entry of sous.logs.follow(activation_id)) {
  console.log(entry.offset, entry.line);
}
```

## Drafts and versions

`functions.uploadDraft` takes the files of a bundle, sent as JSON with each file in base64, or an archive, sent as it is:

```ts
await sous.functions.uploadDraft("hello", { files: { "manifest.json": manifestText, "function.js": code } });
await sous.functions.uploadDraft("hello", { archive: tarGzBytes });
await sous.functions.uploadDraft("hello", { archive: tarBytes, format: "tar" });
```

`versions.sbom` returns the CycloneDX document of a version as text, or with `{ as: "bytes" }` as the bytes stored.

## Deploy

`deploy` of `@osvaldoandrade/sous/node` publishes the function in a directory, as `cs fn deploy` does:
1. It reads `manifest.json`: its runtime, limits, capabilities and imports. It refuses a runtime other than `cs-js`, `cs-python` and `cs-wasm`, and, as the Go and Rust SDKs do, a member it reads that is of another type than its own, such as a runtime that is not a string or a limit that is not a whole number; a member that is null is as absent. `parseManifest` refuses such a manifest too.
2. It creates the function when it is missing, which the code `CS_NOT_FOUND` of the answer tells, and not the status 404 alone: a 404 with another code, such as that of a server without the route, ends the deploy with its error. It refuses a function that exists on another runtime than the manifest's, before it uploads anything.
3. It uploads a draft of `manifest.json`, the entry file of the runtime (`function.js`, `function.py` or `module.wasm`) and the files that the manifest's imports name by `path`. None may be outside the directory, nor be read through a symbolic link that leads out of it, or whose target is an absolute path, wherever it leads, as in the Go SDK: a link whose relative target stays inside the directory is followed. A `path` is a clean relative one, such as `lib/zod.js`: `./lib/zod.js`, a `..` segment and an absolute path are refused before anything is sent, since the server takes no file under such a name.
4. It publishes the draft, and names in the publish the alias of the options, when they name one, as the Go SDK does: the server points it at the new version in the write of the version, so that a deploy publishes and moves the alias, or does neither. The `alias` of the result is that alias, with the version and the time of the publish.

The creation and the publish each carry a random Idempotency-Key, so they are retried as the other steps are. The keys last for one `deploy`: calling it again makes new ones.

```ts
import { deploy } from "@osvaldoandrade/sous/node";

const result = await deploy(sous, "./hello", {
  alias: "prod",
  config: { authz: { invoke_http_roles: ["role:app"] } },
});
console.log(result.created, result.version.version);
```

The function is the one the `name` option names, or else the `name` of the manifest, or else the one named as the directory, by the base name of its absolute path. An empty `name` option and a blank `name` of the manifest count as none. Without `invoke_http_roles`, nobody may invoke the version through the API or the gateway.

The publish sends the whole configuration the version is stored with, every field explicit: `config`, with the defaults the control plane fills in from the manifest. A `timeout_ms`, `memory_mb` or `max_concurrency` left out or at 0 takes the manifest's limit, a `durability`, `logs` or a `sampling` policy left out takes the manifest's (its `durability` and `logs` as written, as in the Go and Rust SDKs: the control plane refuses a value it does not know, with `400 CS_VALIDATION_FAILED`; its `sampling` in camelCase becomes `{"mode", "head_per_minute", "tail_on_error", "tail_on_slow_ms", "probability"}`), and capabilities left out take the manifest's, as `{"kv": {"prefixes", "ops"}, "codeq": {"publish_topics"}, "http": {"allow_hosts", "timeout_ms"}}`. The server refuses other capabilities with `400 CS_VALIDATION_FAILED` for `config.capabilities`: the runtimes apply the manifest's and no others, so leave them out.

`sous.functions.deploy({ files })` does the same with files already read, on any runtime. It has no directory to take a name from: it needs the `name` option or the `name` of the manifest, and throws a `TypeError` before it sends anything without both.

## Signing

An installation that requires signatures refuses a publish without a valid `X-CS-Signature`. The signature covers the bundle, the function and the configuration the version is stored with: see [the signed payload](../../wiki/Managing-Functions-Signing-and-SBOM.md#the-signed-payload).

`signingKeys.rotate` returns the tenant's new key, its `kid` and its `private_key`, once. `ed25519Signer` of `@osvaldoandrade/sous/node` signs deploys with it; it takes that 64-byte key, or its 32-byte seed, as bytes or base64:

```ts
import { deploy, ed25519Signer } from "@osvaldoandrade/sous/node";

const key = await sous.signingKeys.rotate(); // keep key.private_key: the server does not
await deploy(sous, "./hello", {
  alias: "prod",
  config: { authz: { invoke_http_roles: ["role:app"] } },
  sign: ed25519Signer(key.kid, key.private_key),
});
```

The `sign` option is called after the upload with a `SignRequest`: the tenant, the namespace, the function, the draft, and exactly the configuration the publish sends. It returns the header. A signer of your own, such as one that keeps the key in a KMS, builds the bytes to sign with `signingPayload(kid, request)` of the core, which writes the canonical form of the configuration (RFC 8785), hashes it with SHA-256 and lays out the payload, and the header with `signatureHeader(kid, signature)`. `versions.publish` takes the header as its `signature` option.

A deploy refuses to sign a function whose manifest declares imports, before it sends anything: the publish adds the imports to the bundle, so the sha256 the signature covers is not the draft's, and no client can know it before the publish. Such a function is published unsigned, on an installation that does not require signatures.

## Deno and Bun

The client uses web standard APIs only, so it runs as it is on Deno and Bun:

```ts
import { SousClient } from "npm:@osvaldoandrade/sous";
```

```bash
bun add @osvaldoandrade/sous
```

The `fetch` of Deno sends a request again on its own when a connection it had used before closes without an answer, although the server may have done the work. So on Deno the client sends a call it must not repeat, such as a `POST` without an `idempotencyKey`, with its body as a stream, which Deno does not send again.

The helpers of `@osvaldoandrade/sous/node` read files with `node:fs/promises`, which Deno and Bun provide too. Or read the files yourself and call `sous.functions.deploy({ files })`.

## Development

```bash
npm ci
npm run generate          # src/generated/openapi.ts from api/openapi/openapi.yaml
npm run check:generated   # fails when the committed types differ from the document
npm run build             # dist/, after checking that the core builds without the types of Node
npm test                  # the tests, against a local HTTP server
```

The tests use the test runner of Node and need no network.

## Conformance

`npm run conformance` runs the scenarios of the [conformance suite](../conformance/README.md) with this SDK, against a Sous on the local stack, one after the other. It reads `SOUS_CONFORMANCE_BASE_URL`, `SOUS_CONFORMANCE_GATEWAY_URL` and the `SOUS_STACK_*` variables that `hack/stack/stack.sh env` gives, and fails when one is missing. Three more are optional:
- `SOUS_CONFORMANCE_RUN`: a regular expression. Only the scenarios whose names it matches run.
- `SOUS_CONFORMANCE_SUITE`: the absolute path of `scenarios.json`. Without it, `sdk/conformance/scenarios.json` of the repository.
- `SOUS_CONFORMANCE_FIXTURES`: the absolute path of the directory of the fixtures. Without it, `sdk/conformance/fixtures` of the repository.

An empty value counts as unset.

```bash
npm --prefix sdk/typescript ci
npm --prefix sdk/typescript run conformance
```

It writes `PASS <name>` or `FAIL <name>: <reason>` for each scenario, and exits with a status other than 0 when one fails. The runner is in `conformance/`, and is not part of the package.
