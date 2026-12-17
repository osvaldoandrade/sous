codeQ consumer that processes subscribed messages with idempotent state.

## Subscribe

Publish the function, then subscribe it to a topic of your tenant. The tenant
needs a codeQ credential in its secret `codeq/credential`.

```
curl -X POST "$API/v1/tenants/$TENANT/namespaces/default/subscriptions" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"{{.Name}}","topic":"orders.created","function_ref":{"function":"{{.Name}}","alias":"prod"},"mode":"ordered"}'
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
