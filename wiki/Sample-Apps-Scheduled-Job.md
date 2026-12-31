# Sample App: Scheduled Job

A job that runs every five minutes. It reads the current state of an external system over HTTPS, compares it with the desired state in the key-value store, and logs how many fields differ.

Use this sample to see how to write a function for a schedule, publish it so that schedules may call it, and find its runs.

## Before you start

- Run the local stack and log in, as in [Getting Started](Developers-Getting-Started).
- Run every command from the root of the repository.
- `api.example.com` stands for your external system. Replace it, in the function and in the manifest, with a host that answers `GET` with a JSON object. Otherwise every run fails at the request.

Create the directory from the template for schedules:

```bash
./bin/cs fn init reconcile --template scheduled-job
```

> **Warning:** `cs fn init` overwrites files that already exist. If you have a function named `reconcile` from the [tutorial](Tutorial-Local-Dev-to-Publish), use another name here, such as `reconcile_job`, for the directory and in every command.

Then replace `function.js` and `manifest.json` with the files below.

## The function

```javascript
// function.js
export default async function handle(event, ctx) {
  const resp = cs.http.fetch("https://api.example.com/internal/state", {
    method: "GET",
    headers: { accept: "application/json" },
  })
  if (resp.status !== 200) {
    cs.log.warn({ event: "reconcile.upstream", status: resp.status })
    return { statusCode: 502, body: JSON.stringify({ upstream_status: resp.status }) }
  }
  const external = resp.json()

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

How it works:

- **The request.** `cs.http.fetch` returns when the response has arrived. The response has `status`, `ok`, `headers` and `body`. `body` is always in base64, and `resp.json()` reads it as JSON.
- **The desired state.** `cs.kv.get` returns `null` for a key that is not set. This function only reads `reconcile:desired`. Until something stores an object there, every field of the external state counts as drift.
- **The trigger.** `ctx.trigger.source` says which schedule started the run (`schedule_name`) and for which tick (`tick_id`). There is no tick counter.
- **Failures.** When the external system does not return `200`, the function logs a warning, returns `502` and waits for the next tick.

For Sous, a run that returns `502` succeeded, so Sous does not retry it. To let Sous retry a tick, throw an error instead, and have the installation's retry policy allow it. By default it does not. See [Retries](Managing-Functions-Retries#what-counts-as-a-failure).

A Python function can do the same with the module `cs`. See [Host calls](Creating-Functions-Python#host-calls-the-module-cs).

## The manifest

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

- `http.allowHosts` holds exact host names, without wildcards or `https://`. A request to any other host fails with `CS_RUNTIME_CAPABILITY_DENIED`.
- `kv.prefixes` limits the function to keys that start with `reconcile:`. Keys of other tenants are out of reach in any case.
- `maxConcurrency: 1` keeps two runs of this version from overlapping, whatever starts them.

## Test it on your machine

```bash
./bin/cs fn test reconcile --trigger schedule \
  --stack .stack/run/sous.yaml --tenant acme-dev
```

`--trigger schedule` gives the function the trigger of a tick, with the schedule name `local`. `--stack` gives it the key-value store of the local stack and lets it make real requests. The result has the status code `200` and the drift in its body.

Without `--stack`, the run fails at `cs.http.fetch`, because an offline run has no services.

## Publish it

```bash
./bin/cs fn create reconcile
./bin/cs publish reconcile reconcile \
  --timeout-ms 60000 \
  --memory-mb 128 \
  --invoke-schedule-roles role:worker \
  --invoke-http-roles cs:function:invoke:http
./bin/cs alias set reconcile prod 1
```

- `--invoke-schedule-roles role:worker` lets schedules run the version. A schedule acts as the principal `sp:cs-scheduler`, which has the roles `role:worker` and `sp:cs-scheduler`. Without this flag you can still create the schedule, but every tick is skipped.
- `--invoke-http-roles` lets you run the function by hand with `cs invoke`. The schedule does not need it.

## Create the schedule

```bash
./bin/cs schedule create reconcile_5m \
  --every 5m \
  --function reconcile@prod
```

The command prints the schedule. The first run comes at the first slot of the interval, not at once.

The same through the [REST API](Developers-REST-API):

```bash
curl -sS -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "Content-Type: application/json" \
  -d '{
        "name": "reconcile_5m",
        "every_seconds": 300,
        "overlap_policy": "skip",
        "ref": { "function": "reconcile", "alias": "prod" }
      }' \
  http://localhost:8080/v1/tenants/acme-dev/namespaces/default/schedules
```

`skip` is the default overlap policy: when a tick arrives while the previous one still runs, Sous skips it. A slow external system therefore delays the job, and runs do not pile up. [`cs schedule create`](Reference-CLI#cs-schedule-create) lists the other options, such as cron rules and time zones.

## Watch it run

After the first slot, list the runs:

```bash
./bin/cs activation list --function reconcile
```

Each tick that ran has an **activation**, the record of the run, with the trigger `schedule`. Skipped ticks have none. With an ID from the list:

```bash
./bin/cs activation get <activation_id> -o json
./bin/cs logs <activation_id>
```

The record holds the drift, in the result's body. The log has one line with `"event":"reconcile.tick"` and the `drift_count`, which is `0` when nothing differs.

To run the job without waiting for a tick:

```bash
./bin/cs invoke reconcile@prod
```

This run has the trigger `api`, so its log line has no `schedule` or `tick_id`.

The server's `/metrics` count the ticks and the runs:

| Metric | Counts |
|---|---|
| `cs_schedule_ticks_total{outcome="ran"\|"skipped"\|"retry"\|"failed"}` | Every tick, by what happened to it |
| `cs_invocations_total{trigger="schedule",status=...}` | Every run, by its outcome. With `server.metrics.function_labels: true`, also by function |

See [Observability](Operators-Observability) for the other metrics.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Every tick is counted as `skipped` | The version was published without `--invoke-schedule-roles role:worker` | Publish it again with the flag, and move the alias |
| Some ticks are `skipped` | The previous run was still going | Make the job faster, or the interval longer |
| Runs end with `CS_HTTP_FETCH_FAILED` | The external system did not respond | Check the host name and that it answers |
| `cs invoke` returns `403 CS_AUTHZ_ROLE_MISSING` | The version has no `--invoke-http-roles` that matches your token | Publish it again with the flag |

## What happens at each tick

```mermaid
sequenceDiagram
  participant Q as codeQ
  participant I as Invoker
  participant K as CefasDB
  participant P as Function process
  participant E as External system

  Q->>Q: slot of the rule "@every 300s"
  Q->>I: tick (topic cs.schedule)
  I->>K: read the schedule, mark it as running
  I->>P: run function.js
  P->>E: GET /internal/state
  E-->>P: 200 and JSON
  P-->>I: response
  I->>K: record the activation, clear the mark
  I->>Q: outcome of the tick
```

Sous has no scheduler process. Creating the schedule registers a rule on codeQ, which produces one tick at every slot. The mark on the schedule is how `skip` knows that a run is still going.

Ticks produced while Sous is down wait on the queue and run when it is back.

## Clean up

```bash
./bin/cs schedule delete reconcile_5m
```

## Next steps

- [Schedule](Event-Sources-Schedule): cron rules, overlap policies and missed ticks.
- [Retries](Managing-Functions-Retries): what Sous does when a tick fails.
- [Sample: Cadence Workflow](Sample-Apps-Cadence-Workflow): for work with several steps that must survive restarts.
