# Sample App: Scheduled Job

This sample builds a reconciliation job that runs every five minutes,
compares an external state retrieved over HTTPS against a desired state
stored in KV, and emits a structured log entry that downstream observability
can scrape. The example is intentionally minimal: a single JavaScript
module, a single manifest, a single schedule registration, and the metrics
and logs that show the resulting activations. It runs under `cs-js`, whose
`cs.http.fetch` and `cs.kv` host functions are the only pieces of outside
surface the bundle needs.

The scaffold for this template lives under
`internal/cli/templates/files/cs-js/scheduled-job/` and is written with
`cs fn init reconcile --template scheduled-job`. This walk-through replaces
its handler and tightens the manifest so the only capabilities granted are
HTTP egress to the upstream API and KV under one prefix. The sample cannot
be written for `cs-python` today: that runtime gives the function no
`cs.http`, `cs.kv` or `cs.codeq`, and its audit hook refuses socket
connections. See [Creating Functions: JavaScript](Creating-Functions-JavaScript)
for the `cs-js` host surface and
[Creating Functions: Python](Creating-Functions-Python) for what
`cs-python` offers.

## Handler

The handler is a single `function.js` whose default export receives the
event and the activation context, performs the reconciliation, and returns
a FunctionResponse envelope. The handler keeps its side-effects narrow: one
outbound `GET` to the upstream API, one `cs.kv.get` for the desired state,
and one log line that names every field a dashboard would want to group on.

```javascript
// function.js
const B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

// cs.http.fetch returns the body in base64, and goja has no atob.
function decodeBase64(text) {
  let bits = 0, value = 0, bytes = ""
  for (const c of text.replace(/=+$/, "")) {
    value = (value << 6) | B64.indexOf(c)
    bits += 6
    if (bits >= 8) {
      bits -= 8
      bytes += String.fromCharCode((value >> bits) & 0xff)
    }
  }
  return decodeURIComponent(escape(bytes)) // UTF-8 bytes to text
}

export default async function handle(event, ctx) {
  const resp = cs.http.fetch("https://api.example.com/internal/state", {
    method: "GET",
    headers: { accept: "application/json" },
  })
  if (resp.status !== 200) {
    cs.log.warn({ event: "reconcile.upstream", status: resp.status })
    return { statusCode: 502, body: JSON.stringify({ upstream_status: resp.status }) }
  }
  const external = JSON.parse(decodeBase64(resp.body))

  const stored = cs.kv.get("reconcile:desired") || {}
  const drift = {}
  for (const k of new Set([...Object.keys(stored), ...Object.keys(external)])) {
    if (JSON.stringify(stored[k]) !== JSON.stringify(external[k])) {
      drift[k] = { desired: stored[k], external: external[k] }
    }
  }

  cs.log.info({
    event: "reconcile.tick",
    activation_id: ctx.activation_id,
    tenant: ctx.tenant,
    trigger: ctx.trigger.type,
    schedule: ctx.trigger.source.schedule_name,
    tick_id: ctx.trigger.source.tick_id,
    drift_count: Object.keys(drift).length,
  })

  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ drift_count: Object.keys(drift).length, drift }),
  }
}
```

Four details deserve a closer look. First, `cs.http.fetch` is synchronous
and returns `{ status, headers, body, isBase64Encoded: true }`: the body is
always base64, so that binary responses survive, and the runtime has no
`atob` or `Buffer`, hence the small decoder at the top. The manifest gate
runs before the request leaves: a host outside `http.allowHosts` throws
`CS_RUNTIME_CAPABILITY_DENIED`. Second, `cs.kv` keys are scoped to the
tenant by the platform, and the manifest's `kv.prefixes` narrow them
further; `cs.kv.get` returns `null` for a key that is not set. Third,
`ctx.trigger.source` says which schedule started the invocation and for
which tick: `schedule_name` is the name the schedule was created with, and
`tick_id` identifies the tick. There is no tick counter. Fourth, the handler
does no retries of its own: if the upstream API returns a non-200, the
reconciliation loop simply records the failure and tries again on the next
tick. Retrying inside the handler would defeat the schedule's overlap
policy. The platform can repeat a failed tick instead when the
installation's retry policy allows it; see
[Retries and dead letters](Managing-Functions-Retries).

`cs fn test --path .` runs the handler on the developer's machine. There the
trigger is `api`, `ctx.trigger.source` is empty, `cs.kv` starts empty and
lasts only as long as the command, and the fetch really goes to the host, so
it fails unless `api.example.com` answers.

## Manifest

The manifest binds the runtime, the entry file, and the capability surface.
The `http.allowHosts` array is the only entry that is not boilerplate: it
must contain the exact host the handler will reach, with no wildcards or
schemes. The `kv.prefixes` allowlist is tight so a typo in the handler
cannot reach keys the function has no business with; other tenants' keys
are out of reach in any case.

```json
{
  "name": "reconcile",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 60000, "memoryMb": 128, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": ["reconcile:"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 5000 }
  }
}
```

The `maxConcurrency: 1` value complements the schedule's overlap policy.
With `overlap_policy: skip` (the default), a tick that the invoker takes
while the previous tick of the schedule is still running is answered as
skipped, and the function does not run for it. `maxConcurrency: 1`
additionally keeps a second copy of the function from running at the same
time, whatever asked for it: such an invocation waits in line for the first
to finish. The two guards together keep the reconciliation from overlapping
itself under the common failure modes: a slow upstream API blocks at most
one tick, never two.

## Publish and register the schedule

The publish step is the same shape as any other function: create the
function once, upload a draft, publish a version, point an alias at it. The
schedule itself is a separate control-plane object, created either through
the CLI or directly through the REST endpoint. The CLI form below uses
`./bin/cs schedule create` (see `cmd/cs-cli/main.go` for the wiring); the
REST form posts the same body to
`/v1/tenants/{tenant}/namespaces/{namespace}/schedules`.

```bash
./bin/cs fn create reconcile
./bin/cs fn draft upload reconcile --path .
./bin/cs fn publish reconcile \
  --draft <draft_id> \
  --timeout-ms 60000 \
  --memory-mb 128 \
  --invoke-schedule-roles role:worker
./bin/cs fn alias set reconcile prod --version 1

./bin/cs schedule create reconcile_5m \
  --every 300 \
  --fn reconcile@prod
```

The equivalent REST call:

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $(cs auth token)" \
  -H "Content-Type: application/json" \
  -d '{
        "name": "reconcile_5m",
        "every_seconds": 300,
        "overlap_policy": "skip",
        "ref": { "function": "reconcile", "alias": "prod" }
      }' \
  https://control.example.com/v1/tenants/t_abc123/namespaces/default/schedules
```

Creating the schedule registers its rule on codeQ, here `@every 300s`, and
then stores the schedule. From then on codeQ produces one tick at every slot
of the rule, and an invoker takes each tick from the queue and runs the
function. The first tick comes at the first slot of the rule, not at
creation. The `--invoke-schedule-roles role:worker` allowlist is what binds
the schedule's service principal (`sp:cs-scheduler`, with the roles
`role:worker` and `sp:cs-scheduler`) to the function; without it the
invoker answers every tick as skipped and the function never runs, even
though the control plane accepted the schedule.

## Observe activations

Every tick that runs produces an activation, with an id that the invoker
derives from the schedule and the codeQ task of the tick. Sous has no
listing of activations, and no command that shows the ticks of a schedule.
Two things show them.

The metrics of `cs-server` (`GET /metrics`) count every tick by what
became of it, `cs_schedule_ticks_total{outcome="ran"|"skipped"|"retry"|"failed"}`,
and every run by its outcome,
`cs_invocations_total{function="reconcile",trigger="schedule",status=...}`.
A schedule whose ticks are all `skipped` is usually missing the
`--invoke-schedule-roles` allowlist.

The logs of one activation, the `cs.log` lines of the handler, are printed
by `cs fn logs` once its id is known. A run started by hand gives one,
which is the quickest way to see the handler's log line from the cluster:

```bash
./bin/cs fn invoke reconcile@prod
./bin/cs fn logs --activation <activation_id> --format compact
```

The invocation by hand runs with the trigger `api`, so `schedule` and
`tick_id` are absent from its log line, and it needs a role of the caller
in the version's `--invoke-http-roles`. A reconciliation that finds no
drift surfaces as a single `"event":"reconcile.tick"` line with
`"drift_count":0`; the drift itself is in the result of the activation.
See [Observability](Operators-Observability) for the metrics and
[ledgerDB Audit](Enabled-Services-ledgerDB-Audit) for the audit events of
the schedule's creation.

## End-to-end flow

The sequence diagram below shows one tick. Sous has no scheduler process:
codeQ's cron reaches a slot of the schedule's rule and puts a tick on the
topic `cs.schedule`. An invoker takes the tick, reads the schedule, marks
it as running (which is what `overlap_policy: skip` checks), and runs the
function in the function's own process. The function performs the
outbound HTTP call through `cs.http.fetch`. The invoker then records the
activation, clears the mark so the next tick can run, and answers the
codeQ task with the outcome. The schedule itself is the only trigger;
nothing outside the cluster needs to call the function for a tick to fire.
A tick produced while Sous is down waits on the queue and runs when Sous is
back.

```mermaid
sequenceDiagram
  participant Q as codeQ
  participant I as Invoker
  participant K as CefasDB
  participant P as Function process
  participant E as External API

  Q->>Q: Slot of the rule "@every 300s"
  Q->>I: Deliver the tick (topic cs.schedule)
  I->>K: Read the schedule, mark it as running
  I->>P: Run function.js
  P->>E: GET /internal/state (cs.http.fetch)
  E-->>P: 200 + JSON
  P-->>I: FunctionResponse
  I->>K: Record the activation, clear the mark
  I->>Q: Answer the task (InvocationResult)
```

The reconciliation pattern shown here is the canonical case for a
schedule: a short, idempotent function that converges external state
against an internal anchor. For longer-running orchestration that must
survive worker restarts and remember decisions across activations, use a
Cadence workflow that calls Sous functions as activities (see
[Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow)).
For the full schedule model, see
[Event Sources: Schedule](Event-Sources-Schedule).
