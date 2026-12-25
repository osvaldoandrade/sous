# Operators: Observability

Sous exposes four operational signals: structured JSON logs that every process writes to stdout, Prometheus metrics scraped from the `/metrics` endpoint of each process, the links between activations that call each other, and, when `server.tracing` names a receiver, OpenTelemetry traces of the requests and invocations, whose W3C trace context goes from process to process of the installation. Together they form the observability contract operators rely on to keep the platform inside its SLOs and to investigate incidents.

The signals share two cross-cutting identifiers that operators chase from end to end: `request_id` correlates every record produced for a single external request, and `activation_id` correlates every record produced for a single function execution. The gateway stamps `request_id` on entry; the invoker stamps `activation_id` when it allocates an activation record. Both identifiers ride along through log entries and audit events.

## Structured logs

Every process writes JSON to stdout, one line per record, produced by `internal/observability.Logger`. The record shape is fixed:

```json
{
  "ts_ms": 1737302400123,
  "level": "info",
  "service": "cs-invoker",
  "message": "activation completed",
  "request_id": "req_2f9c…",
  "tenant": "t_acme",
  "namespace": "payments",
  "function": "charge",
  "activation_id": "act_8e1a…"
}
```

`ts_ms` is the millisecond Unix timestamp, `level` is one of `info`, `warn`, `error`, and `service` names the part of the server that produced the record: `cs-control`, `cs-http-gateway`, `cs-invoker`, `cs-cadence-poller`, or the drivers `codeq` and `cefasdb`. One process with several roles writes lines of several of these names to the same stdout. The correlation fields are omitted when absent (e.g. the boot record carries no `request_id`) and never logged with empty strings.

Three streams flow through the log pipeline:

- **Service logs** — operator-facing records that describe lifecycle, configuration, and unexpected conditions. Written to stdout by every process.
- **Activation logs** — user-facing records captured from the function runtime. The invoker writes the captured lines to CefasDB when the function has returned; for a caller that waits, they are written together with the final state of the activation, in one write, before the caller is answered. Operators do not read activation logs from stdout; tenants read them through the [REST API](Developers-REST-API) at `GET /v1/tenants/{tenant}/activations/{id}/logs?cursor=…&format=ndjson|sse`. The persistence layer caps cumulative bytes at `cs_invoker_pool.limits.max_log_bytes` (default 1 MiB). A log that exceeds the cap is cut, and its last line is `{"truncated": true, "reason": "log_limit_exceeded", "limit_bytes": N}`.
- **Audit events** — control-plane mutation logs covered separately in [ledgerDB Audit](Enabled-Services-ledgerDB-Audit). The audit sink is `plugins.audit.sink` and is configured independently from the service-log stream.

Production deployments scrape stdout through a node-level collector (fluent-bit, Vector, the Loki agent) and route records to whatever long-term store the operator already runs. Sous does not bundle a log aggregator.

## Metrics

Every listener of the server serves a Prometheus endpoint at `/metrics`: `cs_control.http.addr`, `cs_http_gateway.http.addr`, `cs_invoker_pool.http.addr`, and `cs_cadence_poller.http.addr` (`:8084` when left out) for the Cadence poller. The endpoint is unauthenticated; operators put it behind a NetworkPolicy or a service mesh allowlist. The measurements are in `internal/observability/metrics.go`.

### Scrape each process once

A process keeps one set of measurements and serves the same set on every port it listens on, whatever roles it has. Scrape each process once, on one port. Scraping two ports of one process counts everything twice.

For an installation in one process (`cs-server` with its default roles):

```yaml
scrape_configs:
  - job_name: sous
    metrics_path: /metrics
    static_configs:
      - targets: ['sous:8080']
```

With the roles in separate processes, one job per kind of process:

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

A series appears on the process whose role produces it: the request-level series on the processes with the `control` or `gateway` role, the invocation-level series on the processes with the `invoker` role. A counter with labels appears once its first event was counted.

The metric inventory below is the contract honoured by the dashboards and alert rules in `deploy/observability/`; a test keeps the two in line. Adding a metric is additive; removing one is a breaking change tracked through [Operators Migrations](Operators-Migrations).

### Durations

Every duration is a Prometheus histogram in seconds (`_bucket`, `_sum`, `_count`), with the same buckets: dense from a quarter of a millisecond to 25 ms, where a warm invocation and the stages of one fall, then a tail to 900 s, the longest a function may run:

```
0.00025 0.0005 0.00075 0.001 0.0015 0.002 0.003 0.004 0.005 0.0075
0.01 0.015 0.02 0.025 0.05 0.1 0.25 0.5 1 3 10 30 60 300 900
```

`3` is the bound of the latency objective. A quantile that `histogram_quantile` reads from these buckets is exact to the bucket: between 1 and 1.5 ms, say, and not to the microsecond.

### Requests

The control plane and the HTTP gateway count the requests they answer:

- `cs_api_requests_total{service,route,method,status}` — counter of HTTP requests. `service` is `control` or `gateway`; `route` is the route pattern the request matched, such as `/v1/web/{tenant}/{namespace}/{function}/{ref}`, or `unmatched` for a request that matched no route, so that tenants and function names do not multiply the series; `status` is the integer status code. Drives the control-plane availability SLO.
- `cs_api_request_duration_seconds{service,route}` — histogram of request latency in seconds (`_bucket`, `_sum`, `_count`), in the buckets of [Durations](#durations). Drives the control-plane latency panels on the Grafana dashboard.

### Invocations

The invoker counts the function runs and its own state:

- `cs_invocations_total{tenant,trigger,runtime,status}` — counter of function runs that reached an outcome. With `server.metrics.function_labels: true` it also carries `namespace` and `function` (see [Cardinality](#cardinality)). `trigger` is the trigger type (`http`, `api`, `schedule`, `subscription`, `cadence`), `runtime` the runtime that ran the function, and `status` one of `success`, `error`, `timeout`. For a function whose process ended without an answer, the invoker reads the runtime from the manifest of the bundle; `runtime="unknown"` appears only for a bundle whose manifest cannot be read. Every attempt of retried work counts as a run of its own. Drives the data-plane availability SLO.
- `cs_invocation_duration_seconds{tenant,trigger}` — histogram of how long function runs took in their runtime, in seconds, in the buckets of [Durations](#durations); with `server.metrics.function_labels: true`, `{tenant,namespace,function,trigger}`. Drives the data-plane latency SLO and the per-trigger latency panels.
- `cs_invoker_inflight{tenant}` — gauge of the invocations the invoker holds a place for right now. Watch this against `cs_invoker_pool.workers.max_inflight` and the tenant's share (64 by default).
- `cs_invoker_refused_total{reason}` — counter of invocations with a caller waiting that the invoker refused for lack of room. `reason` is `invoker` (the process is at `max_inflight`), `tenant` (the tenant is at its share) or `function` (the caller's deadline came while it waited for the function's `max_concurrency`). Each is a `429` to a caller. A non-zero rate indicates load-shedding.
- `cs_invoker_queue_lag_seconds{topic}` — gauge of how long the message last taken from a queue had waited there, in seconds. It is reported for the invoke topic (`cs.invoke`), at the first delivery of a message. Sustained growth means that queued work arrives faster than it is run.
- `cs_invoker_activation_queue_depth` — gauge of the activations of functions with `durability: async` whose callers were answered and that the invoker holds, not yet written. It holds at most 1024 of them, and 32 MiB.
- `cs_invoker_activation_lag_seconds` — gauge of how long the oldest activation of the last such write had waited since its caller was answered, in seconds: how long a read of an activation may not find it. A few milliseconds is normal, one write of the storage; sustained growth means the storage writes slower than the invoker answers.
- `cs_invoker_activation_batches_total` and `cs_invoker_activation_batch_records_total` — counters of those writes and of the activations they wrote. Their ratio is the size of a batch: 1 under light load, up to 64 as the load grows.
- `cs_invoker_activation_sync_fallbacks_total{reason}` — counter of activations of functions with `durability: async` that were written before their callers were answered, because the queue was full (`full`) or the invoker was stopping (`closed`). A steady rate of `full` means the writer is behind; the callers then wait for their write, as with `sync`.
- `cs_invoker_activation_write_failures_total` — counter of activations whose callers were answered that were not written after their attempts (three for a batch, then one for each activation of it, unless the storage was unavailable), or that were still held when the invoker stopped and could not be written within 5 seconds. Each is also in the log, by tenant and activation ID. It should stay at zero; see [Durability of activations](Programming-Model-Functions#durability-of-activations).
- `cs_invoker_live_log_writes_total` and `cs_invoker_live_log_lines_total` — counters of the parts of live logs written while their functions ran (`logs: live`) and of the lines they held. Their ratio is the size of a part: up to 64, more for a function that logs faster than the storage writes.
- `cs_invoker_live_log_write_failures_total` — counter of writes of parts of live logs that failed. The function is not affected: the lines go out again with the next part, and the whole log is stored with the activation. A steady rate means readers that follow a log see its lines late, at the end; see [Live logs](Programming-Model-Functions#live-logs).
- `cs_invoker_cache_items` — gauge of bundles the invoker keeps in its cache.
- `cs_invoker_cache_bytes` — gauge of the bytes of those bundles. Watch against `cs_invoker_pool.cache.bytes_max`.
- `cs_invoker_cold_starts_total{runtime}` — counter of runs that had to read the function's bundle from storage first because it was not in the cache.
- `cs_invoker_function_processes_total{start}` — counter of invocations by how they came by their function process: `kept` (a process that ran the same version before), `spare` (a fresh process that was ready) or `on_demand` (no process was ready, and the invocation waited for one to start). A growing share of `on_demand` means too few spare processes for the bursts of functions that have no kept process; see `cs_invoker_pool.isolation.spare`. Only with `isolation.mode: process`.
- `cs_invoker_functions_stopped_total{reason}` — counter of invocations whose function process ended without an answer. `reason` is `timeout` (no answer after the deadline), `canceled` (no answer 500 ms after the caller went away), `memory` (the process passed the memory limit of the function, or the system refused it memory), `cpu` (it used up its processor time), `stack` (its stack was full) or `crash` (any other end; the invoker logs `the process of a function ended unexpectedly` with what the process printed). A limit that the runtime reports itself, such as a cs-wasm module refused memory or a Python `MemoryError`, ends the invocation with an answer and is not counted here; it shows in the activation's error type. Only with `isolation.mode: process`.
- `cs_invoke_retry_total` — counter of failed attempts of queued work that will be repeated.
- `cs_invoke_retry_success_total` — counter of queued work that succeeded after a failed attempt. Pair with `cs_invoke_retry_total` to compute retry effectiveness.
- `cs_invoke_dlq_total` — counter of queued work that failed for good and was dead-lettered.
- `cs_python_isolation_available` — gauge, 1 when the invoker's cs-python interpreters run in Linux namespaces of their own, as the invoker found by trying one as it started, and 0 when they do not: the system refused the namespaces, the image has no `python3`, `cs_invoker_pool.isolation.python` is `none`, or the system is not Linux. The invoker's start log and the last line of its `/readyz` say which (see [cs-python and its namespaces](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces)). An installation that runs cs-python functions with the namespaces alerts on `min(cs_python_isolation_available) == 0`.

The three retry counters have no labels. [Retries and dead letters](Managing-Functions-Retries) describes what they count.

The bundled dashboards do not chart the two counters of function processes yet. [Runbooks](Operators-Runbooks) has the queries for them, and [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) describes the limits behind `cs_invoker_functions_stopped_total`.

### Stages of an invocation

The invoker times where the time of each invocation goes, in stages that do not overlap, so that their times add up to about the time the invoker spent on it:

- `cs_invocation_stage_seconds{stage}` — histogram of how long each stage of an invocation took, in the buckets of [Durations](#durations). An invocation counts once in each stage it reached, with all the time it spent there: a stage entered twice, as `admission`, counts once.

| `stage` | What it covers |
| --- | --- |
| `admission` | Waiting for a place in the invoker, in the tenant's share of it, and among the copies of the function (`max_concurrency`). |
| `resolve` | Finding what the invocation runs: the function, the version an alias names and its record, from the caches or CefasDB; for an invocation that may have run before (a retry, a keyed call, queued work), the read of its activation. |
| `code` | The bundle, from the cache or CefasDB, checked against its digest and its signature. |
| `prepare` | The record that queued work starts, the place of the activation in its tree of calls, the secrets and the egress policy. |
| `handover` | Only with `isolation.mode: process`: taking a process for the function, handing it the invocation and the bundle, and taking its outcome back, that is the time of the run that its runtime did not spend. A process that has to start (`cs_invoker_function_processes_total{start="on_demand"}`) shows here. |
| `compile` | Only for runtimes that compile (cs-js, cs-wasm): compiling the code, or finding it compiled (`cs_cache_hits_total{cache="code"}`). |
| `execute` | The rest of the time of the runtime: running the function. A process that was ended without an answer counts all its time here. |
| `record` | Making the outcome durable: writing the activation (`durability: sync`, queued work), or handing it to the writer of the activations (`durability: async`). |

The mean of a stage is `rate(cs_invocation_stage_seconds_sum[5m]) / rate(cs_invocation_stage_seconds_count[5m])`. On a warm synchronous call of a small cs-js function, with a store that answers at once, the stages take about 1–2 µs (`admission`), 0.5 µs (`resolve`), 1–1.5 µs (`code`), 0.5 µs (`prepare`), 0.2–0.3 µs (`compile`), 30 µs (`execute`) and 1.2–1.5 µs (`record`) each, and about 45 µs of `handover` in a process kept for the function, less a quarter since the invoker serves the process on the goroutine of the invocation (`BenchmarkWarmCallStages` in `internal/roles/invoker`). `code` took 7.5–8 µs while the configuration of a signed version went through JSON to be canonicalized at every invocation. On the real stack, `record` is the durable write of CefasDB, about 6 ms, unless the function has `durability: async`.

### Caches

Each process counts the lookups of the caches it keeps for the invocations, by the name of the cache:

- `cs_cache_hits_total{cache}` — counter of the lookups that found what they looked for.
- `cs_cache_misses_total{cache}` — counter of the lookups that had to read it from CefasDB, or compile it.

`cache` is one of a fixed set:

| `cache` | What it keeps | Where |
| --- | --- | --- |
| `function` | That a function is live | Every role that resolves invocations (`server.invocation_reads`) |
| `alias` | The version an alias points at | Same |
| `version` | The record of a version | Same |
| `signature` | A signature that verified | Same |
| `egress` | The egress policy of a tenant | Same |
| `bundle` | The bundle of a version, by digest (`cs_invoker_pool.cache`) | The invoker |
| `code` | The code of a function compiled by cs-js or cs-wasm (`cs_invoker_pool.cache.code_bytes_max`) | The invoker, as the runtimes report it, also from the processes of functions |

The hit ratio of a cache is `rate(cs_cache_hits_total[5m]) / (rate(cs_cache_hits_total[5m]) + rate(cs_cache_misses_total[5m]))`. With `server.invocation_reads.cache_entries: 0` the first five keep nothing and count nothing. A miss of `function` or `alias` is expected once per `cache_ttl_ms` for each function in use; a miss of `version`, `bundle` or `code` once for each version, unless the cache is too small for the versions in use. A cs-js function counts one lookup of `code` for `function.js` and one for each module it imports.

### Schedules

The invoker counts the ticks of schedules it takes from the queue:

- `cs_schedule_ticks_total{outcome}` — counter of ticks by what became of them: `ran` (the function ran and the tick was answered), `retry` (the tick was returned to the queue, for a retry of the function or for its jitter), `failed` (the function failed for good, or the tick could not be used) and `skipped` (the schedule was deleted or disabled, the previous tick was still running under `overlap_policy: skip`, or the version does not let schedules invoke it).

The metrics of the former scheduler process are gone, because Sous has no scheduler any more; [Migrations](Operators-Migrations#one-server-binary-direct-invocation-and-schedules-on-codeq) names them. The control-plane dashboard reads `cs_schedule_ticks_total` instead.

### Cadence poller

The Cadence poller has one series of its own:

- `cs_cadence_bindings_unowned` — gauge of the enabled worker bindings that the poller does not poll because their tenant does not own their domain (`cs_cadence_poller.tenant_domains`), as of its last refresh. It should be `0`; the poller logs each such binding when it first leaves it out (see [Domains](Event-Sources-Cadence-Activities#domains)). A process without the `cadence` role serves it at `0`.

A process with the `cadence` role serves the same set as any other; the activities it hands to the invoker are counted there, in `cs_invocations_total{trigger="cadence"}`.

### Cardinality

Every label of a series multiplies its series by the values the label takes, and a histogram has a series per bucket on top. The labels of Sous are bounded by the installation's configuration, with two exceptions that grow with what tenants do: the tenant, and, when asked for, the function.

- **By default** `cs_invocations_total` is by `tenant`, `trigger`, `runtime` and `status`, and `cs_invocation_duration_seconds` by `tenant` and `trigger`. The series grow with the tenants, not with their functions: a tenant that publishes a thousand functions adds no series. The availability and latency objectives, their alerts, and every panel of the dashboards but one read these labels.
- **`server.metrics.function_labels: true`** adds `namespace` and `function` to both: one counter per function and outcome, and 26 series of the histogram per function and trigger. An installation with few functions, or a Prometheus sized for them, turns it on to see the errors and the latency of each function; the "Top-N functions" panel of the execution dashboard and the per-function queries of the runbooks need it. Without it, the failures of a function are found through its activations: `GET /v1/tenants/{tenant}/activations?function=&status=error`.

An installation with many tenants keeps `function_labels` off and may still drop or aggregate the tenant at scrape time with a Prometheus `metric_relabel_configs` rule. The request series omit the tenant: a request is named by the route pattern it matched, not by its path.

## Service Level Objectives

The platform pins three SLOs in `deploy/observability/slo.yaml`. The file is declarative and is the source of truth — every dashboard, alert, and capacity decision flows from it.

### control_plane_availability

Tier `control-plane`, objective `99.9%`, window `30d`, owner `cs-control` (the name `slo.yaml` gives the control plane). The SLI is the fraction of API requests that do not return a 5xx response:

```
sum(rate(cs_api_requests_total{status!~"5.."}[5m]))
/
sum(rate(cs_api_requests_total[5m]))
```

4xx responses are treated as client errors and do not burn the budget. The SLO carves out `planned_maintenance` and the by-design `tenant_throttled_429` exclusion at the recording-rule layer.

### data_plane_availability

Tier `data-plane`, objective `99.9%`, window `30d`, owner `cs-invoker-pool` (the invoker). The SLI is the fraction of invocations that complete with `status="success"`:

```
sum(rate(cs_invocations_total{status="success"}[5m]))
/
sum(rate(cs_invocations_total[5m]))
```

Every trigger type (HTTP, codeQ, schedule, Cadence) shares the same series because they share the same execution engine. The `user_function_runtime_errors` exclusion partitions user-code faults from platform faults; the runbook describes the canonical query that performs the split.

### data_plane_latency_http

Tier `data-plane`, objective `99.0%`, window `30d`, owner `cs-http-gateway` (the gateway). The SLI is the fraction of HTTP invocations whose function ran in less than 3000 ms, the timeout in the manifest of the `http-handler` template:

```
sum(rate(cs_invocation_duration_seconds_bucket{trigger="http",le="3"}[5m]))
/
sum(rate(cs_invocation_duration_seconds_bucket{trigger="http",le="+Inf"}[5m]))
```

The histogram measures the run of the function in the invoker, not the whole request as the client sees it; `cs_api_request_duration_seconds{service="gateway"}` measures the request. Operators whose functions have longer timeouts adjust the latency threshold to match; `3` (seconds) is one of the histogram's bucket bounds.

### Multi-window multi-burn-rate alerts

Each SLO produces four alerts, two PAGE and two TICKET, that follow the Google SRE Workbook pattern in `deploy/observability/alerts.rules.yaml`. Pairing a long-window burn rate with a short confirmation window suppresses stale spikes that have already recovered:

| Action | Long window | Burn rate | Short window | Time-to-detect at full burn |
| --- | --- | --- | --- | --- |
| PAGE | 1h | 14.4x | 5m | ~2 min |
| PAGE | 6h | 6x | 30m | ~15 min |
| TICKET | 24h | 3x | 2h | ~1 h |
| TICKET | 3d | 1x | 6h | ~3 h |

A burn rate of `Nx` means the running failure ratio exceeds `N * (1 - objective)`. At 14.4x against a 99.9% SLO, the monthly error budget would be exhausted in roughly two days; at 1x it is exhausted exactly at the window end.

Every alert carries `severity`, `slo`, `service`, `tier`, and `runbook` labels so Alertmanager can route into the right escalation path. The bundled `runbook_url` annotations point at placeholder URLs (`https://runbooks.example/<slug>`); operators rewrite these to their internal links after copying the rule file.

### Validating the rules

The repository ships a Make target that parses the SLO and alert YAML and, when `promtool` is on the PATH, runs the canonical Prometheus rule check:

```bash
make slo-validate
```

The target degrades to a pure YAML parse in minimal CI containers so it always runs.

## Reference dashboards

Sous bundles two Grafana dashboards under `deploy/observability/`. Both target Grafana 10+ (`schemaVersion: 38`) and carry a top-level `cs_dashboard_version` field so operators can detect drift after re-import.

| File | Title | UID | Focus |
|------|-------|-----|-------|
| `control-plane.json` | code-sous / Control plane | `cs-control-plane` | API request rate, p50/p95/p99 latency, publish latency, alias-swap rate, function-create rate, version growth, draft uploads, control-plane error rate, 30-day error-budget burn, schedule ticks by outcome and the ticks that failed (`cs_schedule_ticks_total`). Dashboard version 2.0.0, which reads the durations in seconds. |
| `execution.json` | code-sous / Execution plane | `cs-execution-plane` | Per-tenant invocations/s by trigger, success vs error split, p50/p95/p99 invocation latency by trigger, error rate by status, rate of `429` answers, invoker inflight, queue lag, cold-start rate, bundle cache occupancy, top-N functions, the mean time of each stage of an invocation, the hit ratio of each cache. Dashboard version 3.0.0, which reads the durations and the queue lag in seconds. |

Both dashboards expose `$datasource` and `$tenant` template variables. `$tenant` is multi-select and derived from `label_values(cs_invocations_total, tenant)`; choosing `All` keeps every tenant in view, while picking a subset filters every per-tenant panel without manual editing.

Import procedures (UI, HTTP API, Kubernetes sidecar ConfigMap) and the expected Prometheus scrape configuration live in `deploy/observability/README.md`. Validate updates with:

```bash
make dashboards-validate
```

which JSON-parses every `.json` under `deploy/observability/`.

## Activation sampling

Busy clusters write many activation records, logs, and results to CefasDB. Sampling caps the volume per function. Sampling is opt-in: a version without a sampling policy records every activation in full.

A function declares its policy in its manifest, as `sampling` in camelCase, and a publish may give another as `config.sampling`, in snake case, which wins; the version keeps the policy it was published with, and `cs fn versions` shows it. The invoker reads the policy of the trigger of an invocation, when the trigger carries one, and otherwise the version's (`invocation.SamplingPolicyOf`), and dispatches the activation through the matching `Decider` defined in `internal/observability/sampling.go`. No API sets the policy of a trigger today.

The record of an invocation that is read back as its outcome is kept in full whatever the policies say:

- a call with an `Idempotency-Key`, whose repeat is answered with the outcome of the first run;
- a Cadence activity, which Cadence may deliver again;
- an asynchronous API call, whose caller reads its outcome from the activation, which the control plane records as `queued` when it accepts the call;
- queued work whose retry policy allows more than one attempt: the attempts are counted by their records.

Four modes are supported. A caller that waits gets its answer whatever the mode keeps: the invoker hands it the outcome directly.

### always

Default when the policy is unset. Records every activation in full — metadata row, logs, result blob.

### head

Records the first `head_per_minute` activations per (tenant, function-ref) per rolling minute. Once the cap fires, subsequent activations in that window are dropped entirely: no metadata row and no logs. `GET /v1/tenants/{tenant}/activations/{id}` answers `404 CS_NOT_FOUND` for dropped activations. Use head sampling when a flood of identical activations would otherwise dominate retention.

### tail

Keeps a skeleton record (`id`, `status`, `started_at`, `duration_ms`) and promotes it to a full record, with result, error and logs, only when the outcome matches one of the configured rules:

- `tail_on_error: true` — promote whenever the terminal status is not `success`.
- `tail_on_slow_ms: N` — promote whenever the activation duration is at least `N` milliseconds.

Tail sampling keeps a complete audit trail of failures and slow calls while dropping logs and result blobs from the well-behaved successes that dominate steady-state traffic.

### probabilistic

Hashes the activation id with FNV-1a and keeps the activation if and only if `hash < probability * MaxUint64`. The decision is deterministic across replicas, so every replica picks the same activations to retain — useful for end-to-end tracing and reproducible cost models.

### Configuration

The policy lives in the manifest of the function:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "sampling": { "mode": "tail", "tailOnError": true, "tailOnSlowMs": 250 }
}
```

or in the configuration of a publish, `POST .../functions/{name}/versions`:

```json
{
  "draft_id": "drf_01h7c...",
  "config": {
    "sampling": { "mode": "head", "head_per_minute": 50 }
  }
}
```

The fields are `mode` (`always`, the default, `head`, `tail` or `probabilistic`), `head_per_minute` (`headPerMinute` in the manifest), `tail_on_error` (`tailOnError`), `tail_on_slow_ms` (`tailOnSlowMs`) and `probability`. The publish checks the policy with `domain.SamplingPolicy.Check`:

- `mode` is empty or one of the four modes, in lowercase.
- `mode: head` requires `head_per_minute > 0`.
- `mode: tail` requires `tail_on_error: true` or `tail_on_slow_ms > 0`.
- `mode: probabilistic` requires `probability ∈ [0, 1]`.

A policy that breaks a rule fails the publish: `400 CS_VALIDATION_MANIFEST_INVALID` in the manifest, `400 CS_VALIDATION_FAILED` naming `config.sampling` in the configuration. A policy that reaches the invoker and does not normalize, as a trigger's could, falls back to `always`, so that a broken policy never silently drops production traffic. A signature covers the policy of a version when it has one ([Signing and SBOM](Managing-Functions-Signing-and-SBOM)).

Every persisted activation record carries the `sampling_decision` field (`always`, `head`, `tail`, `probabilistic`, `skipped`) so operators can audit the choice through the activation read API.

A function whose log is live (`logs: live`) has its lines written while it runs, before the sampling knows the outcome. Its log is kept whenever its activation is recorded, a skeleton of tail sampling included, whatever the sampling says of the log: lines a reader may have read are not taken back. An activation that the sampling does not record, as a head sampler past its cap drops it, writes nothing live. See [Live logs](Programming-Model-Functions#live-logs).

## Tracing

Sous traces requests and invocations with OpenTelemetry when `server.tracing.endpoint` names an OTLP/gRPC receiver, an OpenTelemetry Collector as a rule, and exports the spans there in batches. Tracing is off by default: without an endpoint a process exports nothing, and neither reads nor sends the W3C trace context.

### Setup

```yaml
server:
  tracing:
    endpoint: otel-collector.observability:4317   # host:port, no scheme
    insecure: true                                 # plaintext, to a collector beside the process
    sample_ratio: 0.1                              # of the traces that begin in Sous
```

- `sample_ratio` is the share of the traces that begin in a process that are kept, from 0 to 1 (default 1). A trace that began with a caller, whose request carries a `traceparent`, is kept when the caller kept it and dropped when it did not, whatever the ratio.
- Every process of the installation reads its own configuration: give the same block to the processes of every role, or the trace stops at the first process that does not trace.
- The spans name the process as `service.name=cs-server`, with `service.version`, `deployment.environment.name` (the configuration's `environment`), `cs.cluster` (`cluster_name`) and `cs.roles` (the roles of the process).
- A receiver that is down does not keep the server from starting or answering: the spans it could not take are dropped. As a process stops, it has 5 seconds to send the spans it still holds.

### What a trace holds

- **A request** to the control plane, the gateway or the internal endpoint of an invoker is a span of kind server, named by its method and the route it matched (`POST /v1/web/{tenant}/{namespace}/{function}/{ref}`), not by its path. It continues the trace of the request's `traceparent` header when there is one.
- **An invocation** is a span `cs.invocation`, a child of the request or of the message that asked for it, with the attributes `cs.tenant`, `cs.namespace`, `cs.function`, `cs.ref`, `cs.activation_id`, `cs.request_id`, `cs.trigger`, and, once the function ran, `cs.runtime` and `cs.status`.
- **Its stages** are its children, one span each, named `cs.admission`, `cs.resolve`, `cs.code`, `cs.prepare`, `cs.handover`, `cs.compile`, `cs.execute` and `cs.record`, as in [Stages of an invocation](#stages-of-an-invocation). In a process of its own, `cs.compile` and `cs.execute` are children of `cs.handover`. The runtime does not say when it compiled: the span of `cs.compile` is drawn where the runtime began, before `cs.execute`.
- **The reads of CefasDB** that resolving it took are children of its stages: `cs.read.function`, `cs.read.alias`, `cs.read.version`, `cs.read.bundle`, `cs.read.signature` (the signing key) and `cs.read.activation`. What a cache answered is no read and no span.

### Where the trace context goes

The W3C trace context (`traceparent`, `tracestate`) goes only to the processes of the installation:

- from a process with the `control` or `gateway` role to an invoker in another process (`cs_invoker_pool.url`), on the internal request;
- into the process of a function (`isolation.mode: process`), with the invocation;
- onto the messages the platform queues for itself on codeQ, in the `trace` field of the envelope: the asynchronous calls of the API on `cs.invoke`, so that the invocation continues the trace of the call that queued it, with each of its retries, and the dead letters. The messages of a tenant's own topics, which others may read, carry none unless the installation asks for it ([Topics of tenants](#topics-of-tenants)), and the invocations of a subscription begin traces of their own;
- from `cs.http.fetch` of a function to the installation's own gateway, the hosts named in `cs_invoker_pool.parent_activation_hosts`, beside `X-CS-Parent-Activation`, in place of what the function set. No other host gets it from the platform, also when the gateway redirects the request elsewhere; a `traceparent` the function sets itself for another host is left as it set it.

The gateway also keeps the request's `traceparent` header in `InvocationRequest.trigger.source.traceparent`, which the activation record keeps and the function sees as `ctx.trigger.source.traceparent`, whether the process traces or not.

### Topics of tenants

By default a trace ends where a function publishes to a topic of its tenant. `server.tracing.tenant_topics: true` joins the two sides by a span link:

- A message that a function publishes with `cs.codeq.publish` carries the `traceparent` of its invocation in the `trace` field of the envelope. It carries no `tracestate` and no baggage.
- The `cs.invocation` of a subscription links to the span its message names, with the attribute `cs.link.source=tenant_topic` on the link. It stays in a trace of its own, which `sample_ratio` keeps or drops whatever the message says. Each retry has the link, and the functions it calls do not.

Know before setting it:

- Every consumer of the topic, inside or outside Sous, sees the trace and span IDs. They hold no data, but tell which messages belong together, and the trace ID may be one that a caller outside, or a function of another tenant, began.
- Any producer of the topic can write a `traceparent`. A forged one makes a false link and nothing more: it changes neither the trace of the invocation, nor its sampling, identity or delivery.
- A link may lead to a span that was not sampled or that the backend no longer keeps, and not every backend shows links.
- The invokers read the setting as they start. The Helm chart does not restart the pods when its configuration changes: restart the invoker's Deployment.

### Activation trees

The runtime egress shim (`cs.http.fetch`) adds `X-CS-Parent-Activation: <current_activation_id>` to the calls that go to the installation's own gateway, the hosts named in `cs_invoker_pool.parent_activation_hosts`, so a downstream Sous function automatically becomes a child node. No other host gets the header, and with no hosts set no call carries it. A function that another called with `cs.invoke` is a child of the caller's activation as well: the invoker links it when it starts, and its trigger, `invoke`, names its parent, the root of the chain and its depth, so its record has the root of the tree even while the caller's record is not written yet. The invoker stamps `parent_activation_id` and `root_activation_id` onto every `ActivationRecord`; `GET /v1/tenants/{tenant}/activations/{id}/tree` returns a bounded BFS of the call graph rooted at `id`, capped at `max_depth = 10` levels and `max_nodes = 1000` nodes. Operators reconstructing an agent's decision tree from an incident bookmark this endpoint. The same tree lists the retries of queued work: each attempt after the first is an activation of its own and a child of the first attempt.


## Cross-references

- [Operators Runbooks](Operators-Runbooks) — the alert-to-action wiring that consumes the signals on this page.
- [Operators Configuration Reference](Operators-Configuration-Reference) — YAML knobs that shape the signals (`server.metrics`, `server.tracing`, `cs_invoker_pool.limits.max_log_bytes`, sampling cap defaults, port bindings).
- [Operators Capacity and Limits](Operators-Capacity-and-Limits) — how the refusal, queue-lag and inflight metrics relate to the throughput model.
- [ledgerDB Audit](Enabled-Services-ledgerDB-Audit) — the audit stream that complements service logs.
- `deploy/observability/slo.yaml` — declarative source of truth for the SLOs.
- `deploy/observability/alerts.rules.yaml` — Prometheus rule file.
- `deploy/observability/control-plane.json`, `deploy/observability/execution.json` — Grafana dashboards.
- `deploy/observability/README.md` — import procedures and scrape configuration.
- `internal/observability/` — metric, stage, tracing, log, and sampling implementations; `internal/observability/otlp` builds the exporter of the spans.
