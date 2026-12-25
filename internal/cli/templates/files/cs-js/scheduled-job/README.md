Scheduled job that a schedule invokes on a fixed interval.

## Trigger

Bind the function to a schedule:

```
cs schedule create {{.Name}}_30s --every 30 --function {{.Name}}@prod
```

`cs.timer` ticks deliver the schedule payload to the handler. `ctx.trigger.type`
is `"schedule"`; `cs fn test . --trigger schedule` runs it so locally, up to
its first call to `cs.kv`, which an offline run does not have. With
`--stack <file> --tenant <tenant>` the run has the storage and the queue of a
stack, and the handler runs whole.

## Event shape

`event` is the JSON payload configured on the schedule (or `{}` if none).
`ctx.deadline_ms` carries the timer fire deadline.

## Capabilities

- `kv.prefixes` — `job:` for idempotency anchors via `cs.kv.{get,set,del}`.
- `codeq.publishTopics` — fan-out under `jobs.scheduled.*` via
  `cs.codeq.publish`.
- `http.allowHosts` — empty by default; widen when the job needs outbound
  HTTP.

## Response

Return a JSON envelope; only `statusCode` is required for non-HTTP triggers.

## Types

`cs.d.ts`, next to `function.js`, declares what the runtime gives the
function: the event of each trigger, `ctx`, `CsError`, the helpers and
`cs`. The npm package `@osvaldoandrade/sous-function` ships the same
declarations: `npm install --save-dev @osvaldoandrade/sous-function`, then
`/// <reference types="@osvaldoandrade/sous-function" />` in place of the
reference to `cs.d.ts`, or the package in the `types` of a `jsconfig.json`.
