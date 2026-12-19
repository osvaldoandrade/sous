# Sample App: Cadence Activity

This sample builds an Activity worker for a Cadence workflow defined
elsewhere. A Go workflow client (running outside SOUS, registered with the
same Cadence domain) schedules a `ShippingLabelActivity` task on a known
tasklist; SOUS picks the task up through the Cadence poller (the `cadence`
role of `cs-server`), runs a `cs-js`
handler that calls an outbound HTTP endpoint to a shipping API, and returns
the generated label to Cadence. The workflow author never knows that the
activity is implemented by SOUS — to Cadence, SOUS is just another activity
worker that serves the tasklist.

The poller does not use a Cadence client library: it speaks a small
JSON-over-HTTP protocol (`POST /v1/poll-activity-task`,
`/v1/respond-activity-completed`, `/v1/respond-activity-failed`) to the
address in `cs_cadence_poller.cadence.addr`, defined in
`internal/cadence/client.go`. SOUS does not ship a service that serves
these paths; one must sit in front of the Cadence cluster.

The scaffold for this template lives under
`internal/cli/templates/files/cadence-activity/`. The poller-side contract
is described in [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities)
and the WorkerBinding shape is `WorkerBinding` in `internal/api/types.go`.

## Handler

The handler runs with `ctx.trigger.type === "cadence"`. The poller builds
its `event` as `{ type: "cadence.activity", cadence: { domain, tasklist,
workflowId, runId, activityId, activityType, attempt }, input }`, where
`input` is `{ raw_base64, codec, content_type }`: the bytes the workflow
scheduled the activity with, encoded in base64 and not decoded. The handler
decodes them, calls the shipping API through `cs.http.fetch`, parses the
response, and returns the label URL plus tracking number. The cs-js
runtime has no `atob`, and `cs.http.fetch` returns the response body in
base64 too, so the handler carries a small decoder.

```javascript
// function.js

// cs-js has no atob: this turns base64 into a string.
function fromBase64(s) {
  const abc = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
  let bits = 0, n = 0, out = ""
  for (const ch of s) {
    const v = abc.indexOf(ch)
    if (v < 0) continue
    bits = ((bits << 6) | v) & 0xffff
    n += 6
    if (n >= 8) {
      n -= 8
      out += "%" + ((bits >> n) & 0xff).toString(16).padStart(2, "0")
    }
  }
  return decodeURIComponent(out)
}

export default async function handle(event, ctx) {
  const order = JSON.parse(fromBase64(event.input.raw_base64))
  cs.log.info({
    activation_id: ctx.activation_id,
    activity_type: event.cadence.activityType,
    order_id:      order.order_id,
  })

  const res = await cs.http.fetch("https://api.shipping.example.com/v1/labels", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-cs-activation-id": ctx.activation_id,
    },
    body: JSON.stringify({
      order_id:    order.order_id,
      from:        order.from,
      to:          order.to,
      weight_oz:   order.weight_oz,
    }),
  })

  if (res.status !== 200) {
    // A thrown error fails the activity; a returned error status would not.
    throw new Error(`shipping_api_failed: upstream status ${res.status}`)
  }

  const label = JSON.parse(fromBase64(res.body))
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      order_id:        order.order_id,
      label_url:       label.url,
      tracking_number: label.tracking_number,
    }),
    isBase64Encoded: false,
  }
}
```

Three things are worth highlighting. First, the handler returns a
FunctionResponse envelope rather than a bare value, because the cs-js
runner keeps only `statusCode`, `headers`, `body` and `isBase64Encoded` of
a returned object, and the poller sends that envelope, as JSON, to Cadence
as the activity's result. The poller does not look at `statusCode`: an
invocation that succeeded completes the activity whatever its status code,
and only a thrown exception, a timeout, or an invocation that could not run
fails it. That is why the handler throws when the shipping API fails; the
mapping lives in `internal/roles/poller/`. Second, the handler does not
call `cs.cadence.heartbeat`, which the `cadence-activity` template does:
in cs-js the call only checks that the trigger is `cadence` and sends
nothing to Cadence, so it cannot keep a slow activity alive, and the
activity's timeout in the workflow must cover the whole upstream call.
Third, the `x-cs-activation-id` header makes
the SOUS activation visible inside the shipping API's logs, which is the
single highest-value piece of correlation glue when an end-to-end trace
spans three systems (Cadence workflow → SOUS activation → external API).

## Manifest

The manifest declares `cadence.kind: "activity"` so the publish-time
determinism linter (E8.03) does not check this bundle as a workflow. The
`http.allowHosts` array is the only outbound the activity needs; the
`kv.prefixes` is empty because the handler is fully stateless between
invocations. Cadence itself owns the durable state.

```json
{
  "name": "shipping-label",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 30000, "memoryMb": 128, "maxConcurrency": 4 },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": ["api.shipping.example.com"], "timeoutMs": 10000 }
  },
  "cadence": { "kind": "activity" }
}
```

The limit that applies is the version's `max_concurrency`: how many
executions of the version one invoker process runs at a time. The
manifest's `maxConcurrency: 4` becomes that value only when the publish
request leaves `max_concurrency` out, as a direct `POST .../versions` may;
`cs fn publish` always sends `1`, and likewise sends its own
`--timeout-ms` (default 3000) and `--memory-mb` (default 64) rather than
the manifest's limits, which is why the publish below passes both. Polling
is set apart from that, by the WorkerBinding: `pollers.activity` is how
many long-poll loops the poller runs for the binding, and
`limits.max_inflight_tasks` how many of its tasks may run at once. An
activity that finds every place of its version taken waits in line until
the deadline of its invocation. If it gets no place by then, the invocation
is refused, the poller reports the activity to Cadence as failed, and
Cadence applies the activity's own retry policy.

## WorkerBinding

The WorkerBinding is the tenant-owned record that tells the Cadence poller
which tasklist to poll, how many goroutines to dedicate to it, and which
function each `ActivityType` maps to. The binding does not live inside the
manifest; it is registered against the control plane after the function is
published so the same function can serve multiple bindings if needed.

```json
{
  "name":     "shipping-activities",
  "domain":   "fulfillment",
  "tasklist": "fulfillment-activities",
  "worker_id": "cs-shipping-01",
  "pollers":  { "activity": 8 },
  "limits":   { "max_inflight_tasks": 256 },
  "activity_map": {
    "ShippingLabelActivity": { "function": "shipping-label", "alias": "prod" }
  }
}
```

A binding has no codec setting that takes effect. The request accepts
`input_codec` and `output_codec`, but the control plane does not store
them, so the poller always hands the input to the handler as the base64
envelope with `codec` `"json"`, and always sends the result to Cadence as
JSON. Nor does a binding have a `kind` that can be set: every binding the
control plane stores polls activity tasks.

## Register the binding

The binding is registered through the CLI or directly through the REST
endpoint. The CLI form below uses `./bin/cs cadence worker create` (see
`cmd/cs-cli/main.go`); the REST form posts the same body to
`/v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers`.

```bash
./bin/cs fn create shipping-label
./bin/cs fn draft upload shipping-label --path .
./bin/cs fn publish shipping-label \
  --draft <draft_id> \
  --timeout-ms 30000 \
  --memory-mb 128 \
  --invoke-cadence-roles role:cadence
./bin/cs fn alias set shipping-label prod --version 1

./bin/cs cadence worker create shipping-activities \
  --domain fulfillment \
  --tasklist fulfillment-activities \
  --worker-id cs-shipping-01 \
  --activity ShippingLabelActivity=shipping-label@prod
```

The REST equivalent:

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "Content-Type: application/json" \
  -d @binding.json \
  https://control.example.com/v1/tenants/t_abc123/namespaces/default/cadence/workers
```

where `binding.json` is the WorkerBinding document above. Once the binding
lands in the control plane, the poller picks it up on its next refresh,
starts the configured number of long-poll goroutines, and begins delivering
tasks to the invoker.

## End-to-end flow

The sequence diagram below traces one activity execution. The workflow
client (anywhere in the Cadence cluster) schedules
`ShippingLabelActivity`; Cadence routes the task to the
`fulfillment-activities` tasklist; the SOUS poller, which has been
long-polling that tasklist, picks the task up, maps it to a function
reference through the WorkerBinding, and hands an `InvocationRequest`
straight to an invoker: a function call when the poller and the invoker
share a process, `POST /internal/v1/invoke` on the invoker's listener
otherwise. No queue is involved, because Cadence waits for the answer. The
invoker runs the handler, the handler calls the shipping API, the invoker
returns the result to the poller, and the poller responds to Cadence with
`RespondActivityTaskCompleted`.

```mermaid
sequenceDiagram
  participant W as Workflow Client
  participant C as Cadence
  participant P as Cadence poller
  participant I as Invoker
  participant API as Shipping API

  W->>C: ScheduleActivityTask(ShippingLabelActivity)
  P->>C: poll-activity-task(fulfillment-activities)
  C-->>P: ActivityTask + input
  P->>I: Invoke(InvocationRequest), no queue
  I->>API: POST /v1/labels
  API-->>I: 200 + label JSON
  I-->>P: InvocationResult
  P->>C: respond-activity-completed(taskToken, payload)
  C-->>W: ActivityTaskCompleted event
```

The activity model is the right fit when the work is a single, side-effecting
step that the workflow author wants to be retried under a Cadence retry
policy. Sous never retries an activity itself: a failed or refused
invocation is reported to Cadence as a failed activity, and Cadence decides
whether to schedule it again. Orchestration — several activities,
conditional branches — belongs to a Cadence workflow, which today runs in a
Cadence worker outside SOUS while SOUS runs its activities (see
[Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow)). For the full
WorkerBinding contract and the heartbeat / completion mapping, see
[Cadence Integration](Event-Sources-Cadence-Activities) and
[Event Sources: Cadence Activities](Event-Sources-Cadence-Activities).
