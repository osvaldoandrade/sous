# Sample App: Cadence Activity

This sample is a long-running Cadence activity written in cs-js. The activity `ExportReport` writes the pages of a report to an export service, one request per page. After each page it sends a heartbeat with its progress, so that Cadence knows it is alive and shows how far it got. When the workflow requests its cancellation, the next heartbeat says so; the function removes what it wrote and ends, and the poller answers the activity as canceled.

The workflow that schedules the activity can be a Sous workflow or one written with any Cadence client library. [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities) describes the contract this sample relies on.

## Handler

```javascript
// export-report/function.js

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

// cs fn test runs a function with the trigger "api", where a heartbeat throws.
function heartbeat(ctx, details) {
  if (ctx.trigger.type === "cadence") cs.cadence.heartbeat(details)
}

const API = "https://reports.example.com/v1"

export default async function handle(event, ctx) {
  const { reportId, pages } = JSON.parse(fromBase64(event.input.raw_base64))
  // The same for every attempt of this activity, so a retry overwrites the
  // pages an earlier attempt wrote.
  const exportId = `${event.cadence.workflowId}-${event.cadence.activityId}`
  let done = 0
  try {
    for (let page = 1; page <= pages; page++) {
      const res = await cs.http.fetch(`${API}/exports/${exportId}/pages/${page}`, {
        method: "PUT",
        headers: { "content-type": "application/json", "x-cs-activation-id": ctx.activation_id },
        body: JSON.stringify({ reportId, page }),
      })
      if (res.status !== 200) {
        throw new Error(`export_failed: page ${page} answered ${res.status}`)
      }
      done = page
      // Throws CS_CADENCE_CANCELED once the workflow requested the
      // cancellation of this activity.
      heartbeat(ctx, { exportId, done, pages })
    }
  } catch (e) {
    cs.log.warn({ exportId, done, attempt: event.cadence.attempt, error: e.message })
    await cs.http.fetch(`${API}/exports/${exportId}`, { method: "DELETE" })
    throw e
  }

  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ exportId, pages: done }),
  }
}
```

What the handler relies on:

- **The input.** `event.input.raw_base64` holds the activity's input as Cadence holds it, in base64. A Sous workflow sends its `scheduleActivity` input as JSON, so the handler decodes the base64 and parses the JSON.
- **Heartbeats.** `cs.cadence.heartbeat(details)` records `details` in Cadence as the activity's progress. The invoker sends at most `cs_cadence_poller.heartbeat.max_per_second` heartbeats of one activity a second (two in `config.example.yaml`); a call that comes sooner returns at once. The workflow's `heartbeatTimeoutSeconds` must be longer than the slowest page.
- **Cancellation.** Once the workflow requested the cancellation, the heartbeat throws an error with the code `CS_CADENCE_CANCELED`. The `catch` removes the partial export and throws the error again, so the function ends canceled and the poller answers `RespondActivityTaskCanceled`. A function that caught it and returned would complete the activity instead.
- **Failure.** Any other error, a page that the service refuses for example, goes through the same `catch` and fails the activity with the reason `error` and the error as details. Cadence retries it by the workflow's retry policy; `event.cadence.attempt` counts the attempts from `0`.
- **The result.** cs-js keeps only `statusCode`, `headers`, `body` and `isBase64Encoded` of the returned object, and the poller sends that response, as JSON, as the activity's result. The data goes in `body`.

The `x-cs-activation-id` header lets the export service's logs be tied to the Sous activation, and through its `trigger.source` to the workflow run.

## Manifest

```json
{
  "name": "export-report",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 300000, "memoryMb": 128, "maxConcurrency": 4 },
  "capabilities": {
    "kv":    { "prefixes": [], "ops": [] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": ["reports.example.com"], "timeoutMs": 10000 }
  },
  "cadence": { "kind": "activity" }
}
```

`cadence.kind` `activity` is the default; it keeps the determinism linter off. The function's timeout, five minutes, bounds one attempt on the Sous side; a function that passes it fails its activity with the reason `timeout`.

## Publish and bind

```bash
./bin/cs fn create export-report
./bin/cs fn draft upload export-report --path export-report
./bin/cs fn publish export-report --draft <draft-id> --alias prod \
  --invoke-cadence-roles role:cadence
```

The poller runs functions as `sp:cs-cadence-poller`, with the role `role:cadence`; a version that does not name it in its cadence roles fails every task with `role_missing`.

The binding maps the activity type of the task list `reports` to the function. `sous-test` is the domain that `make cadence-up` registers on the local Cadence:

```json
{
  "name": "reports-activities",
  "domain": "sous-test",
  "tasklist": "reports",
  "worker_id": "sous-reports",
  "activity_map": {
    "ExportReport": { "function": "export-report", "alias": "prod" }
  },
  "pollers": { "activity": 4 },
  "limits": { "max_inflight_tasks": 16 }
}
```

```bash
./bin/cs http invoke /v1/tenants/acme-dev/namespaces/default/cadence/workers -d @binding.json
```

For a binding with a single activity type, the CLI is enough; it sets `pollers.activity` to 8 and `limits.max_inflight_tasks` to 256:

```bash
./bin/cs cadence worker create reports-activities \
  --domain sous-test --tasklist reports --worker-id sous-reports \
  --activity ExportReport=export-report@prod
```

The poller picks the binding up at its next refresh, `cs_cadence_poller.refresh_seconds`.

## Schedule it

From a Sous workflow, with a heartbeat timeout and a retry policy:

```javascript
const exported = await cs.workflow.scheduleActivity("ExportReport", { reportId: input.reportId, pages: 40 }, {
  taskList: "reports",
  startToCloseTimeoutSeconds: 300,
  heartbeatTimeoutSeconds: 20,
  retryPolicy: { initialIntervalSeconds: 5, backoffCoefficient: 2, maximumAttempts: 3 },
})
const result = JSON.parse(exported.body)  // { exportId, pages }
```

A Sous workflow cannot request the cancellation of an activity. A workflow written with a Cadence client library can, for example in the Go client by cancelling the context the activity was scheduled with; that is how the cancellation path above is reached.

While the activity runs, Cadence shows its last heartbeat among the pending activities of the run, for example with the Cadence CLI (an example; check the flags of your CLI version):

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow describe --workflow_id <workflow-id>
```

## End-to-end flow

```mermaid
sequenceDiagram
  participant W as Workflow
  participant C as Cadence
  participant P as Cadence poller
  participant I as Invoker
  participant S as Export service

  W->>C: ScheduleActivityTask ExportReport (heartbeat timeout 20 s)
  P->>C: PollForActivityTask(reports)
  C-->>P: activity task
  P->>I: InvocationRequest (trigger cadence)
  loop each page
    I->>S: PUT page
    I->>C: RecordActivityTaskHeartbeat {done, pages}
  end
  alt completed
    I-->>P: response
    P->>C: RespondActivityTaskCompleted
  else the workflow requested the cancellation
    C-->>I: heartbeat answer: cancel requested
    I->>S: DELETE export
    I-->>P: error ActivityCanceled
    P->>C: RespondActivityTaskCanceled
  end
```

For a workflow that orchestrates several activities, see [Sample App: Cadence Workflow](Sample-Apps-Cadence-Workflow). The activity contract, the codecs and the error answers are in [Event Sources: Cadence Activities](Event-Sources-Cadence-Activities).
