# Operators: Capacity and Limits

Sous enforces two families of limits. **Hard limits** are byte caps, time caps, and concurrency caps that the platform rejects at the edge — a request that exceeds a hard limit fails with a typed error and an HTTP status code. **Soft limits** are advisory throughput knobs that bound steady-state behaviour through rate limiting, refusal and queue backpressure. The first half of this page enumerates both families; the second half walks through the throughput and queueing models operators use to size a deployment.

Every numeric limit below is centralised in the `internal/limits` package, loaded through `limits.FromConfig`. Every enforcement site consults that package so the contract is uniform across the roles of the server: the control plane, the HTTP gateway, the invoker and the Cadence poller. Operators who change a limit through the YAML do not need to grep for every call site — the load path picks up the new value once `cs-server` restarts.

## Hard limits per function

| Surface | Limit | Default | Enforced at | On violation |
|---|---:|---:|---|---|
| Published bundle | bytes | 16,777,216 (16 MiB) | control plane, `PUT .../draft` | `413 CS_BUNDLE_TOO_LARGE` |
| Draft TTL | seconds | 86,400 (24 h) | control plane, draft write | draft becomes unresolvable; publish rejected |
| Activation TTL | seconds | 604,800 (7 d) | invoker, activation write | read returns `410 CS_ACTIVATION_TTL_EXPIRED` for three more lifetimes, then not found |
| HTTP request body | bytes | 6,291,456 (6 MiB) | gateway, invoke | `413 CS_BODY_TOO_LARGE` |
| HTTP header bytes | bytes | 65,536 (64 KiB) | gateway, invoke | `400 CS_VALIDATION_FAILED` |
| HTTP query bytes | bytes | 16,384 (16 KiB) | gateway, invoke | `400 CS_VALIDATION_FAILED` |
| Function result | bytes | 262,144 (256 KiB) | invoker, runtime | truncated, `X-CS-Truncated: response` |
| Function error | bytes | 65,536 (64 KiB) | invoker, runtime | truncated, `X-CS-Truncated: error` |
| Activation logs | bytes | 1,048,576 (1 MiB) | invoker, runtime | truncated + sentinel `CS_LOG_LIMIT_EXCEEDED`, `X-CS-Truncated: logs` |
| Function timeout | ms | the version's `timeout_ms` | invoker, runtime | the function is interrupted; the activation ends with status `timeout`, error type `Timeout` |
| Function timeout max | ms | 900,000 | control plane, publish validation | `400 CS_VALIDATION_FAILED` |
| Function concurrency | runs at once | the version's `max_concurrency`, 1 to 100 | invoker, per process | callers that wait stand in line until the deadline of their invocation, then `429 CS_CONCURRENCY_LIMIT`; queued work waits |
| Schedule interval min | seconds | 1 | control plane, schedule validation | `400 CS_VALIDATION_FAILED` |
| Schedule interval max | seconds | 86,400 (24 h) | control plane, schedule validation | `400 CS_VALIDATION_FAILED` |

A version has one timeout. For a caller that waits, the gateway or the control plane sets the deadline of the invocation when it accepts the call, to now plus that timeout; the time a call stands in line for `max_concurrency` counts against it. Queued work gets its whole timeout from the moment it starts, however long it waited on the queue. There is no separate timeout for the wait itself and no `CS_CODEQ_CORRELATION_TIMEOUT` on the path of a call: nothing waits for a result on a queue.

The bundle and timeout caps map to `cs_control.limits.max_bundle_bytes`, `cs_control.limits.draft_ttl_seconds`, and `cs_control.limits.activation_ttl_seconds` in `config.example.yaml`. The HTTP request caps map to `cs_http_gateway.limits.*`. The function-output caps map to `cs_invoker_pool.limits.*`. The storage limits two of them: the server does not start with `max_result_bytes` above 512 KiB or `max_log_bytes` above 3 MiB. A value that a function stores with `cs.kv` can have up to 3.5 MiB. The platform reserves the right to lower the function-timeout max in a future release; operators that depend on long-running activities migrate them to Cadence workflows.

## Hard limits per tenant

| Surface | Limit | Default | Enforced at | On violation |
|---|---:|---:|---|---|
| Tenant RPS (gateway) | rps | 200 | gateway token bucket | `429 CS_RATE_LIMITED` + `Retry-After` |
| Function RPS (gateway) | rps | 20 | not enforced yet | — |
| Tenant inflight (invoker) | activations | 64 per invoker process | invoker semaphore | a caller that waits: `429 CS_TENANT_INFLIGHT_LIMIT` + `Retry-After: 1`, at once; queued work: waits for a slot |
| Global inflight (invoker) | activations | 2,048 per invoker process | invoker semaphore | a caller that waits: `429 CS_CONCURRENCY_LIMIT` + `Retry-After: 1`, at once; queued work: waits for a slot |
| Cadence binding inflight | tasks | 256 | Cadence poller semaphore | binding stops polling until a slot frees |

The gateway rate-limit knobs map to `cs_http_gateway.rate_limits.tenant_rps`; `function_rps` is parsed but not enforced yet. The invoker inflight caps map to `cs_invoker_pool.workers.max_inflight` (global) and `internal/limits.DefaultTenantMaxInflight` (per tenant; overridable through `CS_INVOKER_TENANT_INFLIGHT`). The Cadence inflight cap maps to `cs_cadence_poller.limits.max_inflight_tasks_default`.

The per-tenant gateway limiter uses a token bucket whose capacity equals `tenant_rps`, giving a 1-second burst. Requests at or below the steady-state rate always pass; up to `tenant_rps` requests can arrive in the same instant and all pass; the next request is rejected with `429 CS_RATE_LIMITED` and a `Retry-After` header derived from the time until the next token. The map of buckets is keyed by tenant; entries idle for more than 10 minutes are opportunistically evicted on the next call to keep the map bounded. The scope is in-process per replica; cluster-wide rate limiting is tracked in the [Reference Roadmap](Reference-Roadmap).

The invoker's semaphores separate the calls whose callers wait from the work nobody waits for:

- A caller that waits — an HTTP request to the gateway, a synchronous `:invoke` call, a Cadence activity — is refused at once when the invoker or the tenant has no slot left: `429 CS_CONCURRENCY_LIMIT` for the invoker's own limit, `429 CS_TENANT_INFLIGHT_LIMIT` for the tenant's share. Both answers carry `Retry-After: 1`. Nothing ran, so the client may repeat the request. The invoker counts the refusals in `cs_invoker_refused_total{reason}` and logs the tenant of a refusal at the tenant's share. A Cadence activity that is refused is failed, and Cadence retries it by the activity's own policy.
- Queued work (asynchronous API calls, ticks of schedules, messages of subscriptions) waits inside the consumer, which keeps the lease on the message, until a slot frees; no message is dropped.
- The function's own `max_concurrency` does not refuse. Callers wait in line for the function until the deadline of their invocation; a caller whose deadline comes while it waits gets `429 CS_CONCURRENCY_LIMIT`, and the function did not run for it.

When no invoker can be reached at all — the role runs in another process and that process is down — a caller that waits gets `503 CS_INVOKER_UNAVAILABLE` at once.

All of these caps are per invoker process: each replica has its own `max_inflight`, its own share per tenant and its own line per function version. A single tenant cannot exhaust a process for other tenants as long as the per-tenant cap is smaller than `max_inflight`.

## Throughput model

The throughput of one invoker process follows from how many invocations it runs at once and how long each takes. The two kinds of work are bounded differently.

**Calls whose callers wait** do not pass through a queue or a worker pool. The number that run at once in one process is bounded by `workers.max_inflight`, for one tenant by the tenant's share, and for one function version by its `max_concurrency`; below those bounds it is whatever the CPUs of the process sustain. With `N` invocations running at once and an average duration of `D_seconds`:

```
max_rps_per_process = N / D_seconds
```

A call above the bounds is not queued. It is refused with `429`, or, for `max_concurrency`, it waits in line until its deadline.

**Queued work** runs as fast as its consumers take it. One process has `T` consumers of `cs.invoke` (`cs_invoker_pool.workers.threads`), each handling one message at a time, up to four consumers of `cs.schedule`, and for each subscription one consumer (`ordered`) or as many as its `max_concurrency` (`unordered`). For the asynchronous API calls on `cs.invoke`, across `R` invoker replicas:

```
max_async_rps = R * T / D_seconds
```

Queued work also needs a slot under `max_inflight` and the tenant's share, and waits for one.

**Worked example.** A deployment runs 5 invoker replicas (`R = 5`), each with `threads: 32` (`T = 32`). Average duration is 250 ms (`D_seconds = 0.25`):

```
max_async_rps = 5 * 32 / 0.25 = 640 per second
```

The deployment takes 640 asynchronous invocations per second off `cs.invoke` at steady state. A burst above that waits on codeQ. Synchronous calls above the tenant's or the invoker's inflight cap are refused at once.

The model excludes downstream limits. The write capacity of CefasDB (an invocation whose caller waits makes one write that waits for its disk, a queued one three), codeQ throughput, and the upstream rate limits at the gateway can each pull the effective ceiling below these figures. Operators sizing a deployment confirm the model against the dashboards under load.

## Latency of a synchronous call

A synchronous call goes from the gateway straight to an invoker and is answered after the activation was written, in one durable write. Measured on one development machine (Apple M1 Max, macOS, CefasDB with `-fsync`), a web call through the gateway with one caller at a time took about 9 ms at the median and about 15 ms at the 95th percentile. Before invocations were direct, the same call went through the queue and took 62 ms at the median and 160 to 210 ms at the 95th percentile. Most of what is left is the one durable write, about 7 ms on that machine's disk.

These are measurements of one machine, not guarantees. `make bench-sync` repeats them against a running local stack (`make stack-up`), in one process and with the invoker in a process of its own, and prints p50, p95 and p99; the variable `SOUS_BENCH_MAX_P95_MS` makes it fail above a limit.

## Queueing model

The relationship between arrival rate `lambda`, service rate `mu` from the throughput model, and queue depth follows Little's Law:

```
queue_depth = throughput * queue_time
```

Only the work nobody waits for queues. The platform exposes its queue time through `cs_invoker_queue_lag_ms{topic="cs.invoke"}`, which reports how long the message last taken from the invoke topic had waited there. As `lambda` approaches `mu`, the queue depth grows; once `lambda >= mu`, `cs_invoker_queue_lag_ms` grows without bound and the queued work falls behind.

The two kinds of work surface saturation differently:

- **Calls whose callers wait**: there is no queue to grow. When the invoker or the tenant has no slot left, the caller gets `429` with `Retry-After: 1` at once. When the gateway's per-tenant rate limit is exceeded, the gateway returns `429 CS_RATE_LIMITED`.
- **Queued work**: messages wait on codeQ. A failed attempt that the retry policy repeats goes back to the queue for the wait the policy sets; work that fails for good is answered as failed and leaves a dead-letter envelope on `cs.dlq.invoke` (see [Retries and dead letters](Managing-Functions-Retries)). A message whose handling fails for a reason that is not the function's, such as storage that does not answer, goes back to the queue with a pause that grows (1 s, 4 s, 16 s, up to 5 minutes), and codeQ dead-letters it after 20 deliveries.

Operators decide whether to scale out or shed load by reading the dashboards:

- `cs_invoker_refused_total{reason="invoker"}` rising → the invoker processes are full; add invoker replicas, or raise `workers.max_inflight` if they have CPU and memory to spare.
- `cs_invoker_refused_total{reason="tenant"}` rising → a tenant is at its share and the per-tenant semaphore is doing its job; the invoker's log names the tenant. Tighten that tenant's gateway rate limit, or raise the share.
- `cs_invoker_refused_total{reason="function"}` rising → callers gave up waiting for a function's `max_concurrency`; raise it in the next version, or make the function faster.
- `cs_invoker_queue_lag_ms` rising with stable `cs_invocations_total` → the queued work is behind; add invoker replicas or raise `workers.threads`.
- `cs_invocations_total{status="error"}` rising → investigate a tenant regression rather than scale.

## Sizing recommendations

The defaults in `config.example.yaml` size a development installation — one process with every role, modest concurrency. The recommendations below are for installations that run the roles in separate processes, as the Helm chart does with one Deployment per role (`cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-cadence-poller`). Schedules need no process of their own. Production deployments scale linearly along the dimensions below.

**Small deployment** — a few tenants, predictable workload, <100 rps aggregate.

- `cs-control`: 2 replicas (a pair for redundancy).
- `cs-http-gateway`: 2 replicas behind a Service.
- `cs-invoker-pool`: 2 replicas, `workers.threads = 32`, `workers.max_inflight = 2048`, `cache.bytes_max = 536870912` (512 MiB).
- `cs-cadence-poller`: 2 replicas, `limits.max_inflight_tasks_default = 256`.
- CefasDB: one node with a persistent volume. A single node is the only supported topology, in every size.
- codeQ: one instance with a persistent volume, or a replicated group of three where an outage of one node must not stop invocations.

**Medium deployment** — tens of tenants, 100–1,000 rps aggregate.

- `cs-control`: 3 replicas.
- `cs-http-gateway`: 4 replicas; consider raising `rate_limits.tenant_rps` per tenant on a case-by-case basis.
- `cs-invoker-pool`: 6 replicas, `workers.threads = 64`, `workers.max_inflight = 4096`, `cache.bytes_max = 1073741824` (1 GiB).
- `cs-cadence-poller`: 4 replicas.
- CefasDB: one node with a dedicated NVMe disk.
- codeQ: a replicated group of three; size the volume for 24 hours of finished tasks.

**Large deployment** — hundreds of tenants, >1,000 rps aggregate.

- `cs-control`: 5 replicas behind a horizontal autoscaler keyed off API request latency.
- `cs-http-gateway`: 10+ replicas; enable cluster-wide rate limiting once the [Reference Roadmap](Reference-Roadmap) item lands.
- `cs-invoker-pool`: 20+ replicas with horizontal autoscaling keyed off CPU, `cs_invoker_refused_total` and `cs_invoker_queue_lag_ms`. Raise `workers.max_inflight` per replica to 8192; raise `cache.bytes_max` to 2 GiB on nodes with sufficient memory.
- `cs-cadence-poller`: 8+ replicas; pin `limits.max_inflight_tasks_default` per binding through the control plane rather than the YAML.
- CefasDB: one node with a dedicated disk with fast syncs. It cannot be spread over several nodes, so measure the write rate the disk sustains before committing to this size. Where one node is not enough, run separate Sous installations.
- codeQ: dedicated nodes with fast disks; size the volume from the measured task rate and payload size; finished tasks stay for 24 hours.

Every recommendation above is a starting point. The dashboards in `deploy/observability/` show whether a deployment is under-provisioned (`cs_invoker_refused_total` rising, `cs_invoker_queue_lag_ms` climbing) or over-provisioned (low `cs_invoker_inflight`, idle replicas). Operators iterate against the dashboards rather than against the recommendations.

## Cross-references

- [Operators Configuration Reference](Operators-Configuration-Reference) — the YAML knobs that drive every limit on this page.
- [Operators Observability](Operators-Observability) — the metrics that surface saturation.
- [Operators Runbooks](Operators-Runbooks) — how to respond when a limit fires.
- [Deployment Kubernetes](Operators-Deployment-Kubernetes) — Helm values that compose into the recommendations above.
- `internal/limits/` — the centralised limit constants.
- `config.example.yaml` — the default values quoted in the tables above.
