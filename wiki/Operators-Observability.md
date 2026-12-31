# Operators: Observability

Sous reports what it does through logs, metrics, traces and the records of each run. This page lists every signal, what it means and how to collect it.

| Signal | Answers | Where it is |
| --- | --- | --- |
| [Service logs](#structured-logs) | What did the server do, and what went wrong? | JSON lines on each process's standard output |
| [Metrics](#metrics) | How much, how fast, how many failures? | `/metrics` on each listener, for Prometheus |
| [Traces](#tracing) | Where did the time of one request go? | An OpenTelemetry receiver. Off by default |
| Activations | What did one run of a function do? | The [REST API](Developers-REST-API#18-activations) and `cs activation` |
| [Activation trees](#activation-trees) | Which function called which? | The REST API |
| Audit events | Who changed what? | The [audit sink](Enabled-Services-ledgerDB-Audit) |

An **activation** is the record of one run of a function: its status, result and log.

Two identifiers connect the signals:

- **`request_id`** names one external request. The control plane and the gateway use the caller's `X-Request-Id` header or create an ID, and return it in the same header. Log lines, audit events, activations and traces carry it.
- **`activation_id`** names one run of a function. Activations and traces carry it.

## Structured logs

Every process writes one JSON object per line to standard output:

```json
{
  "ts_ms": 1737302400123,
  "level": "warn",
  "service": "cs-invoker",
  "message": "tenant inflight rejection tenant=acme trigger=http",
  "request_id": "req_7906ea9f-5975-42c8-8e14-1fe902f6c673"
}
```

| Field | Meaning |
| --- | --- |
| `ts_ms` | Unix time in milliseconds |
| `level` | `info`, `warn` or `error` |
| `service` | The part of the server that wrote the line: `cs-control`, `cs-http-gateway`, `cs-invoker`, `cs-cadence-poller`, or the drivers `codeq` and `cefasdb` |
| `message` | What happened. The tenant and the activation, when known, are in this text |
| `request_id` | The request being served. Absent when there is none, for example at start |

A process with several roles writes lines of several services to the same output.

Sous has two other kinds of log, which are not service logs:

- **Activation logs** hold what functions write. They go to CefasDB, not to standard output. Tenants read them with `cs logs` or `GET /v1/tenants/{tenant}/activations/{id}/logs?cursor=…&format=ndjson|sse`. For a synchronous call, the invoker normally writes the log and the activation together before it responds. A log is cut at `cs_invoker_pool.limits.max_log_bytes` (1 MiB by default) and then ends with `{"truncated": true, "reason": "log_limit_exceeded", "limit_bytes": N}`.
- **Audit events** record changes made through the control plane. `plugins.audit.sink` says where they go. The default, `stdout`, puts them on the same output as the service logs of the `control` role. See [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

Sous has no log aggregator. Collect standard output with the tool you already use, such as Fluent Bit, Vector or the Loki agent.

## Metrics

Every listener serves Prometheus metrics at `/metrics`:

| Role | Address |
| --- | --- |
| `control` | `cs_control.http.addr` |
| `gateway` | `cs_http_gateway.http.addr` |
| `invoker` | `cs_invoker_pool.http.addr` |
| `cadence` | `cs_cadence_poller.http.addr`, by default `:8084` |

> **Warning:** `/metrics` needs no authentication and shows tenant names. The gateway's port, which is public, serves it too. Move it to a port of its own, and let only Prometheus reach that port.

### Serve the metrics on a port of their own

```yaml
server:
  metrics:
    addr: ":9090"
```

Each process then serves `/metrics` on that port only, whatever its roles, and the ports in the table answer `404`. Scrape port 9090 in the examples below.

### Scrape each process once

A process keeps one set of metrics and serves the same set on every port. Scrape each process on one port only; two ports of one process count everything twice.

For an installation in one process, `cs-server` with its default roles:

```yaml
scrape_configs:
  - job_name: sous
    metrics_path: /metrics
    static_configs:
      - targets: ['sous:8080']
```

With the roles in separate processes, use one job per kind of process:

```yaml
scrape_configs:
  - job_name: sous-api        # cs-server --roles control,gateway
    metrics_path: /metrics
    static_configs:
      - targets: ['sous-api:8080']
  - job_name: sous-invoker    # cs-server --roles invoker
    metrics_path: /metrics
    static_configs:
      - targets: ['sous-invoker:8082']
```

Request metrics come from processes with the `control` or `gateway` role. Invocation metrics come from processes with the `invoker` role. A counter with labels appears only after its first event.

New releases may add metrics. Removing one is a breaking change, listed in [Migrations](Operators-Migrations).

### What to watch

Start with these. The sections below describe every metric.

| Watch | It means |
| --- | --- |
| `cs_invoker_refused_total` rises | The invoker is rejecting callers for lack of room |
| `cs_invoker_queue_lag_seconds` keeps growing | Queued work arrives faster than it runs |
| `cs_invoker_inflight` nears `max_inflight` | The invoker is almost full |
| `cs_invoke_dlq_total` rises | Queued work is failing permanently |
| `cs_invoker_activation_write_failures_total` is above `0` | Activations were lost |
| `cs_cadence_bindings_unowned` is above `0` | Some Cadence bindings are not polled |
| `min(cs_python_isolation_available) == 0` | cs-python interpreters are not isolated. Alert on this if you run cs-python with namespaces |

### Durations

Every duration is a histogram in seconds, with `_bucket`, `_sum` and `_count` series. All use the same buckets:

```text
0.00025 0.0005 0.00075 0.001 0.0015 0.002 0.003 0.004 0.005 0.0075
0.01 0.015 0.02 0.025 0.05 0.1 0.25 0.5 1 3 10 30 60 300 900
```

They are dense up to 25 ms, where a warm invocation falls, and end at 900 s, the longest a function may run. `3` is the bound of the [latency objective](#data_plane_latency_http).

`histogram_quantile` is only as exact as the bucket: it can tell you that a quantile is between 1 and 1.5 ms, but not its exact value.

### Requests

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `cs_api_requests_total` | counter | `service`, `route`, `method`, `status` | HTTP requests that the control plane and the gateway served |
| `cs_api_request_duration_seconds` | histogram | `service`, `route` | How long those requests took |

- `service` is `control` or `gateway`.
- `route` is the pattern the request matched, such as `/v1/web/{tenant}/{namespace}/{function}/{ref}`, or `unmatched`. It never contains tenant or function names.
- `status` is the HTTP status code.

### Invocations

**Runs of functions**

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `cs_invocations_total` | counter | `tenant`, `trigger`, `runtime`, `status` | Runs that reached an outcome. Each attempt of retried work counts as a run |
| `cs_invocation_duration_seconds` | histogram | `tenant`, `trigger` | How long runs took in their runtime |
| `cs_invoker_cold_starts_total` | counter | `runtime` | Runs that first had to read the bundle from storage |

- `trigger` is `http`, `api`, `schedule`, `subscription`, `cadence` or `invoke` (a call from another function).
- `status` is `success`, `error` or `timeout`.
- `runtime` is `unknown` only when the bundle's manifest cannot be read.
- `server.metrics.function_labels: true` adds `namespace` and `function` to the first two. See [Cardinality](#cardinality).

**Load and refusals**

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `cs_invoker_inflight` | gauge | `tenant` | Invocations that hold a place now. Compare with `cs_invoker_pool.workers.max_inflight` and with the tenant's share, 64 by default |
| `cs_invoker_refused_total` | counter | `reason` | Synchronous calls refused for lack of room. Each is a `429` to a caller |
| `cs_invoker_queue_lag_seconds` | gauge | `topic` | How long the last message taken from `cs.invoke` had waited, measured at its first delivery |

| `reason` of a refusal | Cause |
| --- | --- |
| `invoker` | The process is at `max_inflight` |
| `tenant` | The tenant is at its share |
| `function` | The caller's deadline passed while it waited for the function's `max_concurrency` |

**Bundle cache**

| Metric | Type | Meaning |
| --- | --- | --- |
| `cs_invoker_cache_items` | gauge | Bundles in the cache |
| `cs_invoker_cache_bytes` | gauge | Bytes of those bundles. Compare with `cs_invoker_pool.cache.bytes_max` |

[Caches](#caches) has the hit ratios.

**Function processes** (only with `isolation.mode: process`)

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `cs_invoker_function_processes_total` | counter | `start` | Invocations, by how they got their process |
| `cs_invoker_functions_stopped_total` | counter | `reason` | Invocations whose process ended without a response |

| `start` | The process |
| --- | --- |
| `kept` | Ran the same version before |
| `spare` | Was fresh and ready |
| `on_demand` | Had to start while the invocation waited. A growing share means too few spare processes: see `cs_invoker_pool.isolation.spare` |

| `reason` of a stop | Cause |
| --- | --- |
| `timeout` | No response after the deadline |
| `canceled` | No response 500 ms after the caller disconnected |
| `memory` | The process passed the function's memory limit, or the system refused it memory |
| `cpu` | It used up its processor time |
| `stack` | Its stack was full |
| `crash` | Anything else. The invoker logs `the process of a function ended unexpectedly`, with what the process printed |

A limit that the runtime itself reports is not counted here. Examples are a cs-wasm module that is refused memory and a Python `MemoryError`. Look for those in the activation's error type. See [Limits of a running function](Operators-Capacity-and-Limits#limits-of-a-running-function), and [Runbooks](Operators-Runbooks) for queries.

**Retries of queued work** (no labels)

| Metric | Type | Meaning |
| --- | --- | --- |
| `cs_invoke_retry_total` | counter | Failed attempts that will be retried |
| `cs_invoke_retry_success_total` | counter | Work that succeeded after a failed attempt |
| `cs_invoke_dlq_total` | counter | Work that failed permanently and was dead-lettered |

See [Retries and dead letters](Managing-Functions-Retries).

**Activations written after the response** (functions with `durability: async`)

The invoker responds first and writes these activations in batches afterwards. It holds at most 1024 of them, and at most 32 MiB. See [Durability of activations](Programming-Model-Functions#durability-of-activations).

| Metric | Type | Meaning |
| --- | --- | --- |
| `cs_invoker_activation_queue_depth` | gauge | Activations held and not yet written |
| `cs_invoker_activation_lag_seconds` | gauge | How long the oldest activation of the last batch had waited. For that long, a read may not find it. A few milliseconds is normal; steady growth means storage is slower than the invoker |
| `cs_invoker_activation_batches_total` | counter | Batches written |
| `cs_invoker_activation_batch_records_total` | counter | Activations in those batches. Divided by the batches, it gives the batch size: 1 under light load, up to 64 |
| `cs_invoker_activation_sync_fallbacks_total{reason}` | counter | Activations written before the response after all, because the queue was full (`full`) or the invoker was stopping (`closed`). A steady rate of `full` means writing is behind and callers wait for it |
| `cs_invoker_activation_write_failures_total` | counter | Activations lost after the caller got its response. Should stay at `0` |

An activation counts as lost in two cases. Either all its write attempts failed: three for the batch, then one for each activation, unless storage was unavailable. Or the invoker stopped and could not write it within 5 seconds. The log names the tenant and the activation ID of each.

**Live logs** (functions with `logs: live`)

| Metric | Type | Meaning |
| --- | --- | --- |
| `cs_invoker_live_log_writes_total` | counter | Parts of logs written while functions ran |
| `cs_invoker_live_log_lines_total` | counter | Lines in those parts. Divided by the writes, it gives the size of a part: up to 64, or more when a function logs faster than storage writes |
| `cs_invoker_live_log_write_failures_total` | counter | Writes that failed. The function is not affected: the lines go out with the next part, and the whole log is stored with the activation. A steady rate means that readers see lines late |

See [Live logs](Programming-Model-Functions#live-logs).

**Isolation of cs-python**

| Metric | Type | Meaning |
| --- | --- | --- |
| `cs_python_isolation_available` | gauge | `1` when cs-python interpreters run in their own Linux namespaces, as the invoker tested at start. Otherwise `0` |

It is `0` when the system refuses the namespaces, the image has no `python3`, `cs_invoker_pool.isolation.python` is `none`, or the system is not Linux. The invoker's log and the last line of its `/readyz` say which. See [cs-python and its namespaces](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces).

### Stages of an invocation

`cs_invocation_stage_seconds{stage}` is a histogram that shows where an invocation's time goes. The stages do not overlap, so together they add up to about the time the invoker spent. An invocation counts once in each stage it reached, with all the time it spent there.

| `stage` | What it covers |
| --- | --- |
| `admission` | Waiting for a place: in the invoker, in the tenant's share and in the function's `max_concurrency` |
| `resolve` | Finding the function, the version behind an alias and the version's record, in the caches or CefasDB. For work that may have run before (a retry, a call with an idempotency key, queued work), also reading its activation |
| `code` | Getting the bundle from the cache or CefasDB, and checking its digest and signature |
| `prepare` | Writing the first record of queued work, placing the activation in its call tree, and getting the secrets and the egress policy |
| `handover` | Only with `isolation.mode: process`: getting a process, passing it the invocation and the bundle, and receiving the outcome. The start of an `on_demand` process shows here |
| `compile` | Only for cs-js and cs-wasm: compiling the code, or finding it compiled |
| `execute` | Running the function. A process that ended without a response counts all its time here |
| `record` | Writing the activation, or passing it to the background writer with `durability: async` |

The mean time of each stage:

```promql
sum by (stage) (rate(cs_invocation_stage_seconds_sum[5m]))
/
sum by (stage) (rate(cs_invocation_stage_seconds_count[5m]))
```

For comparison, these are approximate times of a warm synchronous call of a small cs-js function, with storage that responds at once:

| Stage | Time |
| --- | --- |
| `admission` | 1–2 µs |
| `resolve` | 0.5 µs |
| `code` | 1–1.5 µs |
| `prepare` | 0.5 µs |
| `handover`, to a kept process | 35–45 µs |
| `compile` | 0.2–0.3 µs |
| `execute` | 30 µs |
| `record` | 1.2–1.5 µs |

With a real CefasDB, `record` is a durable write of about 6 ms, unless the function has `durability: async`. `BenchmarkWarmCallStages` in `internal/roles/invoker` measures these stages on your machine.

### Caches

| Metric | Type | Meaning |
| --- | --- | --- |
| `cs_cache_hits_total{cache}` | counter | Lookups that found what they needed |
| `cs_cache_misses_total{cache}` | counter | Lookups that had to read from CefasDB, or compile |

| `cache` | What it keeps | Where | Setting |
| --- | --- | --- | --- |
| `function` | That a function exists | Every role that resolves invocations | `server.invocation_reads` |
| `alias` | The version an alias points at | Same | Same |
| `version` | The record of a version | Same | Same |
| `signature` | A verified signature | Same | Same |
| `egress` | A tenant's egress policy | Same | Same |
| `bundle` | A version's bundle, by digest | The invoker | `cs_invoker_pool.cache` |
| `code` | Compiled cs-js or cs-wasm code | The invoker, including its function processes | `cs_invoker_pool.cache.code_bytes_max` |

The hit ratio of each cache:

```promql
rate(cs_cache_hits_total[5m])
/
(rate(cs_cache_hits_total[5m]) + rate(cs_cache_misses_total[5m]))
```

What is normal:

- `function` and `alias` miss once per `cache_ttl_ms` for each function in use.
- `version`, `bundle` and `code` miss once for each version. More misses mean the cache is too small.
- A cs-js function counts one `code` lookup for `function.js` and one for each module it imports.
- With `server.invocation_reads.cache_entries: 0`, the first five caches count nothing.

### Schedules

`cs_schedule_ticks_total{outcome}` counts the schedule ticks that the invoker takes from the queue:

| `outcome` | Meaning |
| --- | --- |
| `ran` | The function ran and the tick is done |
| `retry` | The tick went back to the queue, for a retry or for its jitter |
| `failed` | The function failed permanently, or the tick could not be used |
| `skipped` | The schedule was deleted or disabled, the previous tick was still running under `overlap_policy: skip`, or the version does not let schedules call it |

### Cadence poller

`cs_cadence_bindings_unowned` is a gauge of the enabled worker bindings that the poller skips because their tenant does not own their domain (`cs_cadence_poller.tenant_domains`). It is updated at each refresh and should be `0`. The poller logs each such binding when it first skips it. A process without the `cadence` role reports `0`. See [Domains](Event-Sources-Cadence-Activities#domains).

Activities that the poller passes to an invoker are counted there, in `cs_invocations_total{trigger="cadence"}`.

### Cardinality

Each combination of label values is a separate series, and a histogram has one series per bucket as well. Two labels grow with what your tenants do: the tenant, always, and the function, if you ask for it.

| `server.metrics.function_labels` | `cs_invocations_total` | `cs_invocation_duration_seconds` | Series grow with |
| --- | --- | --- | --- |
| `false`, the default | `tenant`, `trigger`, `runtime`, `status` | `tenant`, `trigger` | Tenants |
| `true` | adds `namespace`, `function` | adds `namespace`, `function` | Functions, without limit |

Turn it on if you have few functions, or a Prometheus sized for them. Each function then adds one counter per outcome, and 28 histogram series per trigger. You need it for the "Top-N functions" panel and for the per-function queries in the runbooks. The objectives, the alerts and all other panels work without it.

With it off, find a function's failures through its activations: `GET /v1/tenants/{tenant}/activations?function=&status=error`.

If you have many tenants, keep it off. You can also drop or aggregate the tenant label at scrape time with `metric_relabel_configs`.

## Service Level Objectives

`deploy/observability/slo.yaml` defines three objectives over 30 days. `deploy/observability/alerts.rules.yaml` holds the Prometheus alerts for them. The two files are kept in step by hand: if you change an objective in one, change the other.

| Objective | Target | A good event |
| --- | --- | --- |
| [`control_plane_availability`](#control_plane_availability) | 99.9% | A request without a 5xx response |
| [`data_plane_availability`](#data_plane_availability) | 99.9% | A run that ended with `success` |
| [`data_plane_latency_http`](#data_plane_latency_http) | 99.0% | An HTTP run shorter than 3 seconds |

> **Note:** `slo.yaml` names exclusions, such as planned maintenance and failures caused by a function's own code. The alert rules do not subtract them. To exclude them, change the queries or add recording rules.

### control_plane_availability

Tier `control-plane`, owner `cs-control`.

```promql
sum(rate(cs_api_requests_total{status!~"5.."}[5m]))
/
sum(rate(cs_api_requests_total[5m]))
```

4xx responses, `429` included, count as good: they are client errors. The query covers the requests of both the control plane and the gateway. Add `service="control"` to measure only the control plane.

Listed exclusions: `planned_maintenance` and `tenant_throttled_429`.

### data_plane_availability

Tier `data-plane`, owner `cs-invoker-pool`, the invoker.

```promql
sum(rate(cs_invocations_total{status="success"}[5m]))
/
sum(rate(cs_invocations_total[5m]))
```

It covers every trigger. An exception in a function's own code counts against it.

Listed exclusions: `planned_maintenance` and `user_function_runtime_errors`.

### data_plane_latency_http

Tier `data-plane`, owner `cs-http-gateway`.

```promql
sum(rate(cs_invocation_duration_seconds_bucket{trigger="http",le="3"}[5m]))
/
sum(rate(cs_invocation_duration_seconds_bucket{trigger="http",le="+Inf"}[5m]))
```

The bound of 3000 ms is the timeout in the manifest of the `http-handler` template. If your functions have longer timeouts, choose a higher bound from the [buckets](#durations).

This measures the function's run in the invoker, not the whole request. For the whole request, use `cs_api_request_duration_seconds{service="gateway"}`.

Listed exclusion: `planned_maintenance`.

### Burn-rate alerts

A burn rate says how fast you use up the error budget. At `1x`, the budget lasts exactly the 30-day window. At `14.4x`, it lasts about two days. An alert at `Nx` fires when the share of failures is above `N * (1 - objective)`.

Each objective has four alerts:

| Action | `severity` | Long window | Burn rate | Short window | Must hold for |
| --- | --- | --- | --- | --- | --- |
| PAGE | `critical` | 1h | 14.4x | 5m | 2 min |
| PAGE | `critical` | 6h | 6x | 30m | 15 min |
| TICKET | `warning` | 24h | 3x | 2h | 1 h |
| TICKET | `warning` | 3d | 1x | 6h | 3 h |

Both windows must be above the rate. The short one keeps an alert from firing for a problem that is already over. This follows the Google SRE Workbook.

Every alert carries the labels `severity`, `slo`, `service`, `tier` and `runbook`, so Alertmanager can route it. The `runbook` label and the `runbook_url` annotation hold placeholders (`https://runbooks.example/<slug>`). Replace them with your own links.

### Validating the rules

```bash
make slo-validate
```

This parses both YAML files, and runs `promtool check rules` if `promtool` is on your `PATH`. It needs `python3` with the PyYAML module.

## Reference dashboards

`deploy/observability/` has two dashboards for Grafana 10 or newer (`schemaVersion: 38`):

| File | Title | UID | Version | Shows |
| --- | --- | --- | --- | --- |
| `control-plane.json` | code-sous / Control plane | `cs-control-plane` | 2.0.0 | API request rate, latency (p50, p95, p99) and 5xx ratio; 30-day error-budget burn; publish latency; alias changes; function creation; version growth; draft uploads; schedule ticks by outcome, and those that failed |
| `execution.json` | code-sous / Execution plane | `cs-execution-plane` | 3.0.0 | Invocations by trigger and by status; latency by trigger (p50, p95, p99); error rate; `429` rate; invoker inflight; queue lag; cold starts; bundle cache; top-N functions; function processes by start; functions stopped by reason; mean time of each stage; hit ratio of each cache |

- **Version.** Each file carries its version in `cs_dashboard_version`, so you can tell whether Grafana has an old copy.
- **Variables.** Both have `$datasource` and `$tenant`. `$tenant` accepts several values and filters the per-tenant panels of the execution dashboard. The control-plane panels have no tenant label, so it changes nothing there.
- **Import.** `deploy/observability/README.md` explains how to import them through the Grafana UI, the HTTP API or a Kubernetes ConfigMap.

To check the JSON after an edit:

```bash
make dashboards-validate
```

## Activation sampling

A busy function writes many activations and logs to CefasDB. Sampling reduces what it stores. It is off by default: without a policy, every activation is stored in full.

Sampling never changes what a caller receives.

### Choose a mode

| Mode | What it stores | Use it when |
| --- | --- | --- |
| `always` (default) | Everything: record, result and log | You need every run |
| `head` | The first `head_per_minute` activations of each minute, in full. Nothing of the others | A flood of similar calls would fill storage |
| `tail` | A short record of every run, and the full record of failed or slow ones | You want all the failures and little of the successes |
| `probabilistic` | A share of the activations, in full. Nothing of the others | You want an even sample |

- **`head`** counts per function (tenant, namespace and name), in each clock minute and in each invoker process. With several invokers, the installation can store more than `head_per_minute`.
- **`tail`** always keeps the identity, status, times and duration of a run. It adds the result, the error and the log when a rule matches: `tail_on_error` for any status but `success`, `tail_on_slow_ms` for a duration of at least that many milliseconds.
- **`probabilistic`** decides from a hash of the activation ID, so every process makes the same choice for the same activation.

Reading an activation that was not stored returns `404 CS_NOT_FOUND`.

### Set the policy

Put it in the function's manifest, in camelCase:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "sampling": { "mode": "tail", "tailOnError": true, "tailOnSlowMs": 250 }
}
```

Or send it when you publish, with `POST .../functions/{name}/versions`, in snake_case. It replaces the manifest's policy:

```json
{
  "draft_id": "drf_01h7c...",
  "config": {
    "sampling": { "mode": "head", "head_per_minute": 50 }
  }
}
```

| `config.sampling` | Manifest | Rule |
| --- | --- | --- |
| `mode` | `mode` | `always`, `head`, `tail` or `probabilistic`, in lowercase. Empty means `always` |
| `head_per_minute` | `headPerMinute` | Above `0`. Required with `head` |
| `tail_on_error` | `tailOnError` | With `tail`, set this to `true`, or `tail_on_slow_ms`, or both |
| `tail_on_slow_ms` | `tailOnSlowMs` | Above `0` to take effect |
| `probability` | `probability` | From `0` to `1`. `0`, the default, stores nothing |

A policy that breaks a rule fails the publish: `400 CS_VALIDATION_MANIFEST_INVALID` for the manifest, `400 CS_VALIDATION_FAILED` naming `config.sampling` for the request.

A version keeps the policy it was published with. `cs fn versions` shows it, and a [signature](Managing-Functions-Signing-and-SBOM) covers it. Each stored activation says which mode kept it, in `sampling_decision`: `always`, `head`, `tail` or `probabilistic`.

The invoker also accepts a policy on a trigger, which takes precedence over the version's, but no API sets one today. If such a policy is not valid, the invoker stores everything.

### What is always stored in full

Some records are read back as the outcome of the work, so sampling does not apply to them:

- a call with an `Idempotency-Key`, because a repeat returns the first outcome;
- a Cadence activity, because Cadence may deliver it again;
- an asynchronous API call, because its caller reads the outcome from the activation;
- queued work that may run more than once under its retry policy, because the records count the attempts.

With `logs: live`, lines are written before sampling knows the outcome. The log is therefore kept whenever the activation is stored, even as a short `tail` record. An activation that is not stored writes no live lines. See [Live logs](Programming-Model-Functions#live-logs).

## Tracing

Sous can trace requests and invocations with OpenTelemetry. It is off until `server.tracing.endpoint` names an OTLP/gRPC receiver, usually an OpenTelemetry Collector. While it is off, a process exports nothing and neither reads nor sends the W3C trace context.

### Setup

```yaml
server:
  tracing:
    endpoint: otel-collector.observability:4317   # host:port, no scheme
    insecure: true                                 # no TLS, for example to a collector nearby
    sample_ratio: 0.1                              # of the traces that begin in Sous
```

- **Set it for every process.** A trace stops at the first process that does not trace.
- **Sampling.** `sample_ratio` applies to traces that begin in Sous, and defaults to `1`. When a request carries a `traceparent`, Sous follows the caller's choice to keep or drop the trace.
- **If the receiver is down**, the server still starts and serves requests. Spans it cannot send are dropped. A stopping process has 5 seconds to send its last spans.

Every span carries these attributes of its process:

| Attribute | Value |
| --- | --- |
| `service.name` | `cs-server` |
| `service.version` | The version of `cs-server` |
| `deployment.environment.name` | `environment` in the configuration |
| `cs.cluster` | `cluster_name` in the configuration |
| `cs.roles` | The roles of the process |

[Configuration Reference](Operators-Configuration-Reference) lists the settings.

### What a trace holds

| Span | What it is |
| --- | --- |
| `<METHOD> <route>`, such as `POST /v1/web/{tenant}/{namespace}/{function}/{ref}` | A request to the control plane, the gateway or an invoker's internal endpoint. It continues the trace of the request's `traceparent` |
| `cs.invocation` | One invocation, a child of the request or message that asked for it |
| `cs.admission`, `cs.resolve`, `cs.code`, `cs.prepare`, `cs.handover`, `cs.compile`, `cs.execute`, `cs.record` | The [stages](#stages-of-an-invocation) of the invocation, as its children |
| `cs.read.function`, `cs.read.alias`, `cs.read.version`, `cs.read.bundle`, `cs.read.signature`, `cs.read.activation` | Reads from CefasDB, as children of a stage. `cs.read.signature` reads the signing key. A cache hit has no span |

- `cs.invocation` has the attributes `cs.tenant`, `cs.namespace`, `cs.function`, `cs.ref`, `cs.activation_id`, `cs.request_id` and `cs.trigger`. Once the function ran, it also has `cs.runtime` and `cs.status`.
- When the function runs in its own process, `cs.compile` and `cs.execute` are children of `cs.handover`.
- The runtime reports how long it compiled, but not when. `cs.compile` is therefore drawn at the start of the run, before `cs.execute`.

### Where the trace context goes

Sous sends the W3C trace context (`traceparent`, `tracestate`) only within the installation:

- **To an invoker in another process** (`cs_invoker_pool.url`), on the internal request.
- **Into a function's process** (`isolation.mode: process`), with the invocation.
- **Onto the installation's own codeQ messages**, in the envelope's `trace` field: asynchronous API calls and dead letters. The invocation and each of its retries continue the trace of the call that queued it.
- **To the installation's own gateway**, when a function calls it with `cs.http.fetch`. The gateway's hosts are those in `cs_invoker_pool.parent_activation_hosts`. The platform's trace context replaces one that the function set.

Sous adds no trace context to requests to any other host, even after a redirect from the gateway. A `traceparent` that the function sets itself for another host stays as it is.

Messages on a tenant's own topics carry none by default, and subscription invocations begin their own traces. The next section shows how to connect them.

Even with tracing off, the gateway stores a request's `traceparent` header in the activation. The function sees it as `ctx.trigger.source.traceparent`.

### Topics of tenants

By default, a trace ends where a function publishes to its tenant's topic. `server.tracing.tenant_topics: true` connects the two sides with a span link:

- A message published with `cs.codeq.publish` carries the invocation's `traceparent` in the envelope's `trace` field. It carries no `tracestate` and no baggage.
- The `cs.invocation` of the subscription links to that span. The link has the attribute `cs.link.source=tenant_topic`.
- The subscription's invocation stays in its own trace, which `sample_ratio` keeps or drops on its own. Each retry has the link. Functions that it calls do not.

Before you turn it on:

- **Every consumer of the topic sees the trace and span IDs**, inside or outside Sous. The IDs hold no data, but they show which messages belong together. The trace may have begun with an outside caller or with another tenant's function.
- **Any producer can write a `traceparent`.** A forged one creates a false link and nothing else. It does not change the invocation's trace, sampling, identity or delivery.
- **A link may lead nowhere**, if the other span was not sampled or has expired. Some tracing backends do not show links.
- **Restart the invokers.** They read the setting at start, and the Helm chart does not restart pods when its configuration changes.

### Activation trees

When one function calls another, Sous links the two activations as parent and child. This works without tracing. Read the tree from any activation:

```text
GET /v1/tenants/{tenant}/activations/{id}/tree
```

The response goes at most 10 levels deep and holds at most 1000 activations.

| How the child started | How it is linked |
| --- | --- |
| `cs.invoke` | Always |
| `cs.http.fetch` to the installation's gateway | Only if the gateway's host is in `cs_invoker_pool.parent_activation_hosts`. The request then carries `X-CS-Parent-Activation: <activation_id>`. Requests to other hosts never carry it |
| A retry of queued work | Each attempt after the first is a child of the first |

Each activation stores `parent_activation_id` and `root_activation_id`. For `cs.invoke`, the child's trigger also names the root and the depth. The child's record therefore has the right root even before the caller's record is written.

## Next steps

- [Runbooks](Operators-Runbooks): what to do when an alert fires.
- [Configuration Reference](Operators-Configuration-Reference): the settings behind these signals.
- [Capacity and Limits](Operators-Capacity-and-Limits): how refusals, queue lag and inflight relate to throughput.
- [ledgerDB Audit](Enabled-Services-ledgerDB-Audit): the audit events and their schema.

In the repository, `deploy/observability/` holds the objectives, alerts and dashboards, and `internal/observability/` the code of the signals.
