codeQ consumer that processes subscribed messages with idempotent state.

## Subscribe

Publish the function, then subscribe it to a topic of your tenant. The tenant
needs two codeQ credentials in its secrets: in `codeq/worker` the account with
which the subscription consumes, as `address:password`, and in
`codeq/credential` the API key with which the function publishes.

```
curl -X POST "$API/v1/tenants/$TENANT/namespaces/default/subscriptions" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"{{.Name}}","topic":"orders.created","ref":{"function":"{{.Name}}","alias":"prod"},"mode":"ordered"}'
```

## Event shape

`event` is the codeQ message payload. The template uses `event.id` as the
idempotency key, falling back to `ctx.activation_id` when absent.

## Capabilities

- `kv.prefixes` — `idem:` is the typical anchor for idempotent consumers via
  `cs.kv.{get,set,del}`.
- `codeq.publishTopics` — `consumer.*` for downstream fan-out.
- `http.allowHosts` — empty by default.

## Response

A message is done once its invocation is queued, whatever the function
returns. Handle failures inside the function.

## Types

`cs.d.ts`, next to `function.js`, declares what the runtime gives the
function: the event of each trigger, `ctx`, `CsError`, the helpers and
`cs`. The npm package `@osvaldoandrade/sous-function` ships the same
declarations: `npm install --save-dev @osvaldoandrade/sous-function`, then
`/// <reference types="@osvaldoandrade/sous-function" />` in place of the
reference to `cs.d.ts`, or the package in the `types` of a `jsconfig.json`.
