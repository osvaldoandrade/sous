HTTP handler. Try it with `cs fn test --path . --event event.json`, invoke a
published version with `cs fn invoke <name>@<alias> --event event.json`, or
call it through the HTTP gateway:

```bash
curl -X POST -H "Authorization: Bearer $(cs auth token)" -d '{"id":"o_1"}' \
  http://localhost:8081/v1/web/<tenant>/<namespace>/<name>/<alias>
```

## Event shape

With `cs fn invoke` or `cs fn test`, `event` is the JSON you pass with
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
