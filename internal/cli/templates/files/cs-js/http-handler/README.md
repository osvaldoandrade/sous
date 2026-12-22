HTTP handler. Try it with `cs fn test . --event event.json`, invoke a
published version with `cs invoke <name>@<alias> --event event.json`, or
call it through the HTTP gateway:

```bash
curl -X POST -H "Authorization: Bearer $(cs auth token)" -d '{"id":"o_1"}' \
  http://localhost:8081/v1/web/<tenant>/<namespace>/<name>/<alias>
```

## Event shape

With `cs invoke` or `cs fn test`, `event` is the JSON you pass with
`--event`. Through the gateway, it is the HTTP request: `rawPath`,
`rawQueryString`, `headers`, `requestContext.http.method`, and `body`, which
is always base64 encoded (`isBase64Encoded: true`). See
https://github.com/osvaldoandrade/sous/wiki/Event-Sources-HTTP.

## Context

`ctx` exposes `activation_id`, `deadline_ms`, `tenant`, `namespace`,
`function`, `ref`, `trigger`, and `principal`. See `https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-JavaScript`.

## Capabilities

- `kv.prefixes` — keys under `ctr:` available via `cs.kv.{get,set,del}`.
- `codeq.publishTopics` — topics `jobs.*` available via `cs.codeq.publish`.
- `http.allowHosts` — outbound calls limited to `api.example.com` with a
  1500ms timeout via `cs.http.fetch`.

## Response

Return an object with `statusCode`, `headers`, `body` and optional
`isBase64Encoded`. The gateway forwards it verbatim.

## Failures and helpers

`throw new CsError(code, message, { retryable })` fails the invocation with a
code of the function's own; a host call that fails throws a `CsError` with
the code of the platform, so `catch (e) { if (e.code === "...") ... }` tells
failures apart. `atob`, `btoa`, `TextEncoder`, `TextDecoder`,
`Uint8Array.fromBase64` and `toBase64` handle base64 and UTF-8, and what
`cs.http.fetch` answers reads as `text()`, `json()` or `bytes()`. `cs.log.*`
takes several values, and writes an `Error` with its stack. See
https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-JavaScript.

## Types

`cs.d.ts`, next to `function.js`, declares what the runtime gives the
function: the event of each trigger, `ctx`, `CsError`, the helpers and
`cs`. The npm package `@osvaldoandrade/sous-function` ships the same
declarations: `npm install --save-dev @osvaldoandrade/sous-function`, then
`/// <reference types="@osvaldoandrade/sous-function" />` in place of the
reference to `cs.d.ts`, or the package in the `types` of a `jsconfig.json`.
