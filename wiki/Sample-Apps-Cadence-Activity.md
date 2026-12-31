# Sample App: Cadence Activity

A long-running Cadence activity that reports its progress and can be canceled. `ExportReport` writes a report to an export service, one request per page. After each page it sends a **heartbeat**, a message that tells Cadence it is alive and how far it got. If the workflow cancels the activity, the function deletes what it wrote and stops.

The workflow that schedules the activity can be a Sous workflow or one written with any Cadence client library.

## Before you start

- Start Cadence and a server with the `cadence` role, and log in: steps 1 and 2 of [Building a Workflow](Tutorial-Building-a-Workflow).
- `reports.example.com` stands for your export service. Replace it, in the function and in the manifest, with a host that accepts these requests.
- Run every command from the root of the repository.

Create the directory `export-report/` with `./bin/cs fn init export-report --template cadence-activity`, and replace `function.js` and `manifest.json` with the files below.

## The function

```javascript
// export-report/function.js

// The text of base64, as UTF-8.
function fromBase64(s) {
  return new TextDecoder().decode(Uint8Array.fromBase64(s))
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

How it works:

- **The input.** `event.input.raw_base64` holds the activity's input in base64. A Sous workflow sends JSON, so the function decodes the base64 and parses the JSON.
- **Safe retries.** `exportId` comes from the workflow ID and the activity ID, so it is the same on every attempt. A retry overwrites the pages of the attempt before it.
- **Heartbeats.** `cs.cadence.heartbeat(details)` stores `details` in Cadence as the activity's progress. Cadence receives at most `cs_cadence_poller.heartbeat.max_per_second` per activity, 2 in `config.example.yaml`. A call that comes sooner returns at once and is not sent.
- **Cancellation.** Once the workflow asks to cancel the activity, the heartbeat throws an error with the code `CS_CADENCE_CANCELED`. The `catch` deletes the export and throws the error again, and Cadence records the activity as canceled. If the function caught the error and returned, the activity would complete instead.
- **Failure.** Any other error, such as a page that the service refuses, takes the same `catch`. The activity fails with the reason `error`, and the error as details. Cadence retries it if the workflow gave it a retry policy. `event.cadence.attempt` is `0` on the first attempt.
- **The result.** The workflow receives the whole response as JSON: `statusCode`, `headers` and `body`. Put the data in `body`.

The header `x-cs-activation-id` lets you match a request in the export service's log with the Sous activation. The activation's `trigger.source` names the workflow run.

## The manifest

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

- `limits.timeoutMs` bounds one attempt to five minutes. An attempt that takes longer fails the activity with the reason `timeout`.
- `cadence.kind` is `activity`, which is also the default. The [determinism check](Development-Tools-Determinism-Linter) applies to workflows only.

## Publish it

```bash
./bin/cs fn create export-report
./bin/cs publish export-report export-report --alias prod \
  --invoke-cadence-roles role:cadence
```

`--invoke-cadence-roles role:cadence` lets the Cadence poller run the version. The poller acts as `sp:cs-cadence-poller`, which has the role `role:cadence`. Without the flag, every task fails with the reason `role_missing`.

## Connect it to Cadence

A **worker binding** tells the poller which task list to poll and which function runs each activity type:

```bash
./bin/cs worker create reports-activities \
  --domain sous-test --tasklist reports --worker-id sous-reports \
  --activity ExportReport=export-report@prod --pollers 4 --max-inflight 16
```

The command prints the binding. As JSON, it is:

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

`sous-test` is the domain that `make cadence-up` creates, and that the local configuration gives the tenant `acme-dev` in `cs_cadence_poller.tenant_domains`. A binding of a domain that your tenant does not have fails with `403 CS_AUTHZ_DENIED`.

The poller starts to poll at its next refresh, within `cs_cadence_poller.refresh_seconds`.

## Schedule it from a workflow

```javascript
const exported = await cs.workflow.scheduleActivity("ExportReport", { reportId: input.reportId, pages: 40 }, {
  taskList: "reports",
  startToCloseTimeoutSeconds: 300,
  heartbeatTimeoutSeconds: 20,
  retryPolicy: { initialIntervalSeconds: 5, backoffCoefficient: 2, maximumAttempts: 3 },
})
const result = JSON.parse(exported.body)  // { exportId, pages }
```

`heartbeatTimeoutSeconds` must be longer than the slowest page takes. If no heartbeat arrives in that time, Cadence times the attempt out.

To cancel the activity, call `cancel()` on the promise that `scheduleActivity` returned. See [Canceling an activity](Programming-Model-Workflows#canceling-an-activity). With a Cadence client library, use its own way to cancel. In the Go client, for example, you cancel the context of the activity.

While the activity runs, Cadence shows its last heartbeat among the run's pending activities:

```bash
cadence --address 127.0.0.1:7833 --transport grpc --domain sous-test \
  workflow describe --workflow_id <workflow-id>
```

> **Note:** The flags differ between versions of the Cadence CLI. Check yours with `--help`.

## What happens during a run

```mermaid
sequenceDiagram
  participant W as Workflow
  participant C as Cadence
  participant P as Cadence poller
  participant I as Invoker
  participant S as Export service

  W->>C: schedule ExportReport
  P->>C: poll the task list reports
  C-->>P: activity task
  P->>I: run the function
  loop each page
    I->>S: PUT page
    I->>C: heartbeat {exportId, done, pages}
  end
  alt completed
    I-->>P: response
    P->>C: activity completed
  else the workflow asked to cancel
    C-->>I: heartbeat answer: cancel requested
    I->>S: DELETE export
    I-->>P: error ActivityCanceled
    P->>C: activity canceled
  end
```

## Next steps

- [Cadence Activities](Event-Sources-Cadence-Activities): the event, the codecs, heartbeats and every failure reason.
- [Sample: Cadence Workflow](Sample-Apps-Cadence-Workflow): a workflow that runs several activities.
- [Programming Model: Workflows](Programming-Model-Workflows): the options of `scheduleActivity`.
