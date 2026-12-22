Cadence activity handler dispatched by the Cadence poller (`cs-server --roles cadence`).

## Trigger

Bind the function to an activity via a WorkerBinding (see
`https://github.com/osvaldoandrade/sous/wiki/Event-Sources-Cadence-Activities`):

```
cs worker create {{.Name}}-worker \
  --domain payments --tasklist payments-activities \
  --worker-id cs-payments-01 \
  --activity SousInvokeActivity={{.Name}}@prod
```

## Event shape (activity payload contract)

```json
{
  "type": "cadence.activity",
  "cadence": {
    "domain": "payments",
    "tasklist": "payments-activities",
    "workflowId": "wf_...",
    "runId": "run_...",
    "activityId": "0",
    "activityType": "SousInvokeActivity",
    "workflowType": "...",
    "attempt": 0
  },
  "input": { "raw_base64": "eyJvcmRlcklkIjoiby00MiJ9", "codec": "json", "content_type": "application/json" }
}
```

The input is not decoded: the template reads it with
`new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64))`.

`ctx.trigger.type` is `"cadence"` in production. `cs.cadence.heartbeat()` is
only allowed under that trigger; the template guards the call so `cs fn test`
remains usable.

## Capabilities

- `kv.prefixes` — `act:` for activity-scoped state.
- `codeq.publishTopics` — `cadence.activity.*` for side effects.
- `http.allowHosts` — outbound calls limited to `api.example.com` with a
  5000ms timeout.

## Response

Return a JSON envelope. Non-success statuses are reported back to Cadence as
an activity failure with retry semantics governed by the workflow.

## Types

`cs.d.ts`, next to `function.js`, declares what the runtime gives the
function: the event of each trigger, `ctx`, `CsError`, the helpers and
`cs`. The npm package `@osvaldoandrade/sous-function` ships the same
declarations: `npm install --save-dev @osvaldoandrade/sous-function`, then
`/// <reference types="@osvaldoandrade/sous-function" />` in place of the
reference to `cs.d.ts`, or the package in the `types` of a `jsconfig.json`.
