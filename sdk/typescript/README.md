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
| `tenant` | the tenant of every call | required |
| `namespace` | the namespace of the calls that have one | `default` |
| `tokenSource` | where the bearer token comes from | none: calls go without a token |
| `fetch` | the fetch of every call | the global `fetch`, as it is when the client is made |
| `retry` | `{ maxAttempts, initialBackoffMs, maxBackoffMs }` | 3 attempts, from 200 ms to 5 s |
| `userAgent` | a product name put before `sous-ts/<version>` | none |

A client is immutable. `withNamespace(ns)` and `withTenant(t)` return a copy that differs in that field only and shares the fetch, the token source and the retry policy:

```ts
const billing = sous.withNamespace("billing");
```

Every method takes a last argument of options with a `signal`, an `AbortSignal` that ends the call, its retries and its waits:

```ts
const fn = await sous.functions.get("hello", { signal: AbortSignal.timeout(5_000) });
```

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

The token is cached and replaced shortly before it expires: a minute before, or a fifth of its lifetime for a short-lived token. Calls go on with the token while its replacement is fetched, and calls that wait for a token share one exchange. A key that Tikti refuses is a `TokenExchangeError` whose `refused` is true.

A call answered with 401 asks the source for a new token once, and is sent once more with it. A source of your own implements one method:

```ts
import type { TokenRequest, TokenSource } from "@osvaldoandrade/sous";

const tokenSource: TokenSource = {
  async token({ refused }: TokenRequest = {}) {
    // refused is the token the server just answered with 401: give another one.
    return refused === undefined ? currentToken() : await freshToken();
  },
};
```

`health`, `info.get` and `auth.provider` need no token and never ask the source.

## Errors

Every answer outside 2xx is a `SousApiError`. Its fields come from the error envelope `{"error":{code,message,request_id,details}}`:

| Field | Meaning |
|---|---|
| `status` | the HTTP status |
| `code` | the `CS_*` code, such as `CS_NOT_FOUND` |
| `message` | the message of the envelope |
| `requestId` | the request id, to report with an incident |
| `retryAfter` | the wait that `Retry-After` asks for, in milliseconds |
| `details` | the fields at fault of an invalid request |
| `violations` | the call sites of a workflow that is not deterministic |

An answer that is not an envelope, such as the HTML page of a proxy, is a `SousApiError` too, with the code `CS_INTERNAL` and the start of the body as the message.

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
- `SousNetworkError`: no answer at all, with the error of the runtime as its `cause`.
- `TokenExchangeError`: Tikti did not give a token.
- `SousError`: the base class of all of them, also thrown for a 2xx answer whose body is not the JSON the call reads.
- A call ended by its signal rejects with the signal's reason, an `AbortError` or a `TimeoutError`, as `fetch` does.

A function that ran and failed is not an error. `invocations.sync` returns the run, and its `status` and `error` tell what happened. A function that ran out of time is `CS_RUNTIME_TIMEOUT`, status 504.

## Retries

A call is retried only when repeating it cannot do the work twice: a `GET`, `PUT` or `DELETE`, or a `POST` that carries an Idempotency-Key. It is retried after a network failure before any answer, and after 429 and 503, waiting for `Retry-After` when the answer has one and otherwise for an exponential backoff with jitter. It is never retried after 500 or 504.

The default policy is 3 attempts in all; `{ maxAttempts: 1 }` turns retries off. The calls that change something take an `idempotencyKey`, which makes a `POST` safe to retry:

```ts
const queued = await sous.invocations.async(
  "reconcile",
  { ref: { alias: "prod" }, event: { day: "2026-12-21" } },
  { idempotencyKey: "reconcile-2026-12-21" },
);
```

`signingKeys.rotate` takes no Idempotency-Key and is never retried: each call makes a new signing key.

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

`sync` runs a function and waits for it. `async` queues the run and answers at once with the id of its activation; `wait` reads the activation until it is final, asking the server to hold each read for up to a minute.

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

`logs.list` and `logs.listPage` read the log of an activation as it is now, each line with its offset. `logs.follow` streams the log as NDJSON and reads each page as it arrives. While the activation runs it waits for it, then reads the log to its end: the server stores a log whole once the function returned.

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

`deploy` of `@osvaldoandrade/sous/node` publishes the function in a directory, as `cs fn create`, `cs fn draft upload`, `cs fn publish` and `cs fn alias set` do one after the other. It reads `manifest.json` and the entry file of its runtime (`function.js`, `function.py` or `module.wasm`), creates the function when it is missing, uploads the draft, publishes it with the limits the manifest sets, and points the alias at the new version.

```ts
import { deploy } from "@osvaldoandrade/sous/node";

const result = await deploy(sous, "./hello", {
  alias: "prod",
  config: { authz: { invoke_http_roles: ["role:app"] } },
});
console.log(result.created, result.version.version);
```

The name of the function is the `name` of the manifest, or the `name` option. A limit that `config` sets wins over the manifest's. Without `invoke_http_roles`, nobody may invoke the version through the API or the gateway.

`sous.functions.deploy({ files })` does the same with files already read, on any runtime.

## Deno and Bun

The client uses web standard APIs only, so it runs as it is on Deno and Bun:

```ts
import { SousClient } from "npm:@osvaldoandrade/sous";
```

```bash
bun add @osvaldoandrade/sous
```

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
