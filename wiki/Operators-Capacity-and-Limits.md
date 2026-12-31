# Operators: Capacity and Limits

This page lists the limits Sous enforces, what happens when a request passes one, and how to size an installation. Use the first half to look up a limit, and the second half to choose replicas, concurrency and memory.

Unless a row says otherwise, limits of concurrency and rate apply **to each process**. Two invoker replicas each have their own.

A server reads its limits when it starts. After you change one in the configuration, restart `cs-server`.

## Limits per function

### Size and time to live

| What | Default | Setting | When it is passed |
|---|---:|---|---|
| Published bundle | 16,777,216 bytes (16 MiB) | `cs_control.limits.max_bundle_bytes` | `413 CS_BUNDLE_TOO_LARGE` |
| JSON body sent to the control plane | 33,554,432 bytes (32 MiB) | Fixed | `413 CS_BODY_TOO_LARGE` |
| HTTP request body, at the gateway | 6,291,456 bytes (6 MiB) | `cs_http_gateway.limits.max_body_bytes` | `413 CS_BODY_TOO_LARGE` |
| HTTP headers, at the gateway | 65,536 bytes (64 KiB) | `cs_http_gateway.limits.max_header_bytes` | `400 CS_VALIDATION_FAILED` |
| HTTP query, at the gateway | 16,384 bytes (16 KiB) | `cs_http_gateway.limits.max_query_bytes` | `400 CS_VALIDATION_FAILED` |
| Function result | 262,144 bytes (256 KiB) | `cs_invoker_pool.limits.max_result_bytes`, at most 512 KiB | The end of the body is cut |
| Function error | 65,536 bytes (64 KiB) | `cs_invoker_pool.limits.max_error_bytes` | The message is cut |
| Activation log | 1,048,576 bytes (1 MiB) | `cs_invoker_pool.limits.max_log_bytes`, at most 3 MiB | The log is cut |
| Value stored with `cs.kv` | 3.5 MiB | Fixed | The write fails |
| Draft lifetime | 86,400 s (24 h) | `cs_control.limits.draft_ttl_seconds` | The draft can no longer be published |
| Activation lifetime | 604,800 s (7 d) | `cs_control.limits.activation_ttl_seconds` | A read returns `410 CS_ACTIVATION_TTL_EXPIRED` for three more lifetimes, then not found |

The server does not start with `max_result_bytes` or `max_log_bytes` above its maximum.

**How you see that something was cut.** One flag covers the result, the error and the log:

| Where | Sign |
|---|---|
| The function's HTTP response | `X-CS-Truncated: response` |
| `GET .../activations/{id}` | `X-CS-Truncated: result` |
| `GET .../activations/{id}/logs` | `X-CS-Truncated: logs`, and the log ends with `CS_LOG_LIMIT_EXCEEDED` |

### Running

| What | Value | When it is passed |
|---|---|---|
| Timeout | The version's `timeout_ms`, 1 to 900,000 ms | Status `timeout`, error type `Timeout`. The gateway and a synchronous `:invoke` return `504 CS_RUNTIME_TIMEOUT` |
| Memory | The version's `memory_mb`, 16 to 4,096 MB | Status `error`, error type `MemoryLimitExceeded`. The gateway returns `500 CS_RUNTIME_MEMORY_LIMIT` |
| Processor time | Derived from the timeout | Status `error`, error type `CPULimitExceeded` |
| Call depth, `cs-js` | 10,000 nested calls | Status `error`, error type `StackOverflow` |
| Scratch directory, `cs-python` | 64 MB besides the bundle's files (`cs_invoker_pool.limits.python_scratch_mb`) | The write fails in the function with `OSError`: `ENOSPC`, or `EFBIG` for one file |
| Concurrency | The version's `max_concurrency`, 1 to 100, in each invoker process | See [When there is no room](#when-there-is-no-room) |
| Schedule interval | 1 to 86,400 s (24 h) | `400 CS_VALIDATION_FAILED` when you create the schedule |

A publish with a timeout, memory or concurrency out of range fails. The error is `400 CS_VALIDATION_FAILED` when the value is in the request, and `CS_VALIDATION_MANIFEST_INVALID` when it is in the manifest.

**When the timeout starts.** A version has one timeout:

- **Synchronous call:** when the gateway or the control plane accepts the call. Time spent waiting for `max_concurrency` counts.
- **Queued work:** when the function starts, however long the work was queued.

Use a Cadence workflow for work that needs longer than the maximum timeout. A later release may lower that maximum.

## Limits of a running function

By default the invoker runs each function in its own process (`cs_invoker_pool.isolation.mode: process`). The process runs one version of one function, one invocation at a time. With `mode: none`, functions run inside the invoker. On Windows the default is `none`. See [Configuration Reference](Operators-Configuration-Reference#cs_invoker_pool).

### Memory

You set the limit when you publish: `config.memory_mb` in the request, or else the manifest's `limits.memoryMb`. `cs publish` uses the manifest's value unless you pass `--memory-mb`.

| Runtime | `mode: process` | `mode: none` |
|---|---|---|
| `cs-js` | A guard in the process checks every 2 ms how much memory the process holds beyond what it held when the invocation began. Over the limit, it collects garbage and checks again; if still over, it ends the process. Over twice the limit, it ends the process at once | Not limited |
| `cs-wasm` | The module's linear memory cannot grow beyond the limit: `memory.grow` returns -1. The guard also holds the whole process to the limit plus 256 MB, for the runtime | The linear memory is limited in the same way |
| `cs-python` | On Linux, the interpreter's data (`RLIMIT_DATA`) can grow by the limit from what it holds before the function's code runs. An allocation beyond that raises `MemoryError`. On other systems, such as macOS, not limited | The same |

What to expect:

- **`cs-js`: garbage does not count, memory in use does.** A spike shorter than 2 ms can pass unnoticed.
- **`cs-js`: a function can be ended slightly early.** In a kept process, garbage from earlier invocations can count against the next one, up to 1/32 of the limit and at most 8 MB.
- **`cs-wasm` and `cs-python`: the function can handle the refusal** and go on. If it fails because of it, the activation fails with the memory error.
- **`cs-wasm`: initial memory counts.** A module that declares more than the limit fails in the same way.

The error message is `the function used more memory than its limit of N MB`. Sous creates no cgroup for a function: the process and the runtime keep the limit.

### Processor time

The timeout normally ends a function first. Behind it, the operating system limits processor time (`RLIMIT_CPU`). For each invocation, with the time left until its deadline rounded up to whole seconds:

| What | May use |
|---|---|
| Function process (`mode: process`) | Twice the time left, plus 2 seconds |
| `cs-python` interpreter, in both modes, on Linux and macOS | The time left, plus 1 second |

A Python function that keeps several threads busy can reach this limit before its timeout. A [kept interpreter](Creating-Functions-Python#kept-interpreters) has the same allowance for each invocation, and is ended at most one second of processor time past it.

The error message is `the function used more than N seconds of processor time`. With `mode: none`, `cs-js` and `cs-wasm` functions have only the timeout.

### Scratch directory of `cs-python`

A Python function's working directory is a scratch directory, which holds the bundle's files and what the function writes. When a process keeps its interpreter, it keeps the directory too. The quota, `cs_invoker_pool.limits.python_scratch_mb`, is the same for every function and does not count the bundle's files.

How the quota is kept depends on how the interpreter is isolated:

| | In Linux namespaces (the default) | As the server's user (`isolation.python: none`, or not Linux) |
|---|---|---|
| Where the directory is | In memory (a tmpfs), also seen as `/tmp` | On the host's disk |
| Limit during an invocation | The quota, and one file or directory for every 16 KiB of it: 4,096 by default | None. The function can also write wherever the server's user can |
| When the limit is reached | The write fails with `OSError` (`ENOSPC`, "No space left on device") | |
| Between invocations | Files stay and add up until the interpreter is replaced | An interpreter that left more than the quota is ended, and its directory is removed |

In both cases one file can grow only to the quota, or to `memory_mb` when that is less (`RLIMIT_FSIZE`). A write beyond it fails with `OSError` (`EFBIG`, "File too large"). A function that does not handle an `OSError` fails with the error type `Exception`.

Without namespaces, Sous measures the directory after each answer. In a Linux container on an Apple M1 Max this took about 10 µs for a bundle of a few files, and 7 ms for 3,000 files in 300 directories.

### Call depth

A `cs-js` function can nest 10,000 calls, in both modes. Beyond that it fails with the error type `StackOverflow` and the message `the function nested more than 10000 calls`. A `try`/`catch` in the function does not catch it.

If the process's stack fills up in another way, the type is the same and the message is `the function nested calls until the stack of its process was full`.

### When a process ends without an answer

| Cause | Error type |
|---|---|
| A limit on this page | The type of that limit |
| No answer 1 second after the deadline | `Timeout` |
| No answer 500 ms after the caller went away | `Canceled` |
| Anything else, such as a crash | `RuntimeCrashed`. What the process printed is in the invoker's log |

Only that invocation fails. `cs_invoker_functions_stopped_total{reason}` counts these cases; see [Observability](Operators-Observability#invocations).

## Limits per tenant and per process

| What | Default | Setting |
|---|---:|---|
| Requests per second of a tenant | 200 | `cs_http_gateway.rate_limits.tenant_rps` |
| Requests per second of one function | Off (`0`) | `cs_http_gateway.rate_limits.function_rps` |
| Running invocations of a tenant, in one invoker | 64 | The environment variable `CS_INVOKER_TENANT_INFLIGHT` |
| Running invocations in one invoker | 2,048 | `cs_invoker_pool.workers.max_inflight` |
| Running activities of a Cadence worker binding | 256 | `cs_cadence_poller.limits.max_inflight_tasks_default`, or `limits.max_inflight_tasks` of the binding. At the limit the binding stops polling until a place is free |

Keep the tenant's limit below `max_inflight`, so that one tenant cannot fill an invoker.

### Request rate

The gateway applies the rates to its invoke routes, and the control plane to `POST .../functions/{name}:invoke`. Each process counts on its own. There is no rate limit across replicas; see the [Roadmap](Reference-Roadmap).

- **Tenant.** Each tenant has a token bucket that holds `tenant_rps` tokens, so a tenant can send one second's worth of requests at once.
- **Function.** With `function_rps` above `0`, each function has its own bucket too, whatever alias or version is called. A request that this bucket refuses does not use up the tenant's rate. With `0`, one function can use the tenant's whole rate.
- **Over the rate.** The response is `429 CS_RATE_LIMITED` with a `Retry-After` header. The message is `tenant rate limit exceeded` or `function rate limit exceeded`.

### When there is no room

What happens at a concurrency limit depends on who waits:

| | Invoker full (`max_inflight`) | Tenant at its limit | Function at `max_concurrency` |
|---|---|---|---|
| **Synchronous call:** HTTP, synchronous `:invoke`, Cadence activity | `429 CS_CONCURRENCY_LIMIT` at once | `429 CS_TENANT_INFLIGHT_LIMIT` at once | Waits in line until its deadline, then `429 CS_CONCURRENCY_LIMIT` |
| **Queued work:** asynchronous call, schedule tick, subscription message | Goes back to its queue | Goes back to its queue | Goes back to its queue |
| **Call from another function** with `cs.invoke` | `CS_CONCURRENCY_LIMIT` at once | `CS_TENANT_INFLIGHT_LIMIT` at once | `CS_CONCURRENCY_LIMIT` at once |

- **Synchronous calls.** The function did not run, so the client can repeat the request. The refusal carries `Retry-After: 1`. `cs_invoker_refused_total{reason}` counts refusals. Cadence retries a refused activity by the activity's own policy.
- **Queued work** loses nothing. It waits on the queue about a second at first, then twice as long each time, up to five minutes. This uses neither an attempt of its retry policy nor a delivery of the queue, and work can wait this way for days. Meanwhile the queued work of other tenants goes on, and later messages of a subscription's topic can pass the one that went back.
- **Calls between functions** do not wait, because functions that call each other could otherwise block one another until their deadlines. The calling function can catch the error. A chain holds one place for each function in it, at most `cs_invoker_pool.limits.invoke_depth` + 1 (`invoke_depth` is 8 by default).

> **Note:** While synchronous calls keep an invoker full, its queued work can be delayed. A place that becomes free goes to whoever asks next, and queued work asks again only after its wait of up to five minutes.

When no invoker can be reached, because it runs in another process that is down, a synchronous call gets `503 CS_INVOKER_UNAVAILABLE` at once.

## Sizing with a process per running function

With `mode: process`, each running invocation holds a process, so an invoker has at most `workers.max_inflight` running function processes. Two settings add processes that wait:

| Setting | Default | What it keeps |
|---|---|---|
| `isolation.spare` | 4, at most 256 | The most fresh processes kept ready. The invoker keeps as many as it needed in the busiest second of the last minute |
| `isolation.spare_min` | 1 | The fewest fresh processes kept ready, even when the invoker is idle |
| `isolation.keep` | 32, at most 4,096 | Processes that ran a function, kept for the next invocation of the same version. With `0`, every invocation gets a new process |

When no process is ready, the invocation starts one, which takes a few milliseconds more. `cs_invoker_function_processes_total{start="on_demand"}` counts these.

A kept process waits up to one minute and runs at most 1,000 invocations. When there are more than `keep`, the one that waited longest is ended. After one idle second a process returns the memory of its last invocation to the system. A process is not kept when its invocation timed out, was canceled or hit a failure of the runtime itself (`RuntimePanic`).

### Estimate the memory of an invoker

```text
the invoker itself + cache.bytes_max
  + (spare + keep) * idle_process
  + sum over the running functions of (idle_process + memory_mb)
  + sum over the cs-python interpreters, running or kept, of (python_scratch_mb + the files of its bundle)
```

- **`idle_process` is about 6 MB.** In the Compose stack on Linux, a server container with 7 idle function processes used 69 MiB in all.
- **Running functions** take at most `max_inflight * (idle_process + largest memory_mb)`. A `cs-wasm` function can take up to 256 MB more for its runtime. A `cs-python` function adds its interpreter, which a kept process keeps.
- **A kept process also keeps compiled code:** about eight times the source size for `cs-js` and four times the module size for `cs-wasm`, at most `cache.code_bytes_max` (128 MiB by default).
- **A kept process also keeps its bundle** and the files unpacked from it, about twice the bundle's size, at most 64 MiB. A larger bundle is unpacked for every invocation.

Set `workers.max_inflight`, `spare` and `keep` so that the part of this bound your workload reaches fits the machine or the container's memory limit. Function processes count against the invoker's container.

If the container runs out of memory, the kernel should end a function process before the invoker, because function processes set `oom_score_adj` to 500 on Linux. This does not work when the invoker itself runs with a value above 500: the kernel then chooses by memory alone. See [Deployment: Kubernetes](Operators-Deployment-Kubernetes#cs-invoker-pool).

### Memory of `cs-python` scratch directories

In Linux namespaces, a scratch directory is memory of the container, and `memory_mb` does not include it. One function can therefore hold `memory_mb + python_scratch_mb` and its bundle.

- **At most,** all of them take `(max_inflight + keep) * (python_scratch_mb + largest bundle)`. A function that writes nothing holds only its bundle there.
- **Each file or directory** takes about a kilobyte more of kernel memory, up to 4 MB with the default quota.
- **The kernel counts this memory in the container, not in the process that wrote it.** A container that runs out because of it may lose another function's process first.

To reduce it, lower `limits.python_scratch_mb`, `max_inflight` or `keep`. Without namespaces the directories are on the host's disk, under its temporary directory.

`cs-python` needs `python3` on the invoker's `PATH`. The shipped server image has none, so there these functions fail with the error type `RuntimeUnavailable` and need no memory.

### With `mode: none`

There are no function processes, and `spare` and `keep` have no effect. The invoker holds:

- the bundle cache, up to `cache.bytes_max`;
- the compiled code of all functions, up to `cache.code_bytes_max` in all;
- the files unpacked from the last 64 bundles it ran, up to 64 MiB together with the bundles. With the bundle cache off, it reads the bundle from CefasDB for every invocation and keeps none unpacked.

A `cs-python` interpreter and its scratch directory last only as long as the function runs.

## Throughput model

**Synchronous calls** do not go through a queue. With `N` invocations running at once and an average duration of `D_seconds`:

```text
max_rps_per_process = N / D_seconds
```

`N` is bounded by `workers.max_inflight`, by the tenant's limit, by the version's `max_concurrency` and by the machine's processors. With `mode: process`, each running function uses up to two processors.

**Queued work** is bounded by its consumers. Each invoker process has:

| Queue | Handled at once |
|---|---|
| `cs.invoke` (asynchronous calls) | `cs_invoker_pool.workers.threads` |
| `cs.schedule` (schedule ticks) | Up to 4 |
| Each subscription | 1 when `ordered`, or its `max_concurrency` when `unordered` |

For asynchronous calls, with `R` invoker replicas and `T` threads:

```text
max_async_rps = R * T / D_seconds
```

**Example.** Five replicas with `threads: 32` and an average duration of 250 ms:

```text
max_async_rps = 5 * 32 / 0.25 = 640 per second
```

A burst above 640 per second waits on codeQ.

The model leaves out the services behind Sous, which can lower the real maximum. CefasDB's write rate is one: a synchronous call makes one write that waits for the disk, and a queued one makes three. codeQ's throughput and the gateway's rate limits also apply. Confirm the numbers on your dashboards under load.

## Latency of a synchronous call

The invoker writes the activation to CefasDB before it answers, and most of a small call is that write. These numbers are 400 web calls to a small function through the gateway, on one development machine (Apple M1 Max, macOS, CefasDB with `-fsync`):

| Layout | 1 caller, p50 | 1 caller, p95 | 8 callers, p50 | 8 callers, p95 |
|---|---:|---:|---:|---:|
| Function in a process (`mode: process`, the default) | 7.2 ms | 8.7 ms | 9.4 ms | 19.0 ms |
| Function inside the invoker (`mode: none`) | 7.5 ms | 9.3 ms | 10.6 ms | 26.4 ms |

In the same run, one durable write took 7.2 ms at the median and 10.7 ms at the 95th percentile. The difference between the two layouts is smaller than the variation between runs.

With `keep: 0`, which starts a process for every invocation, an earlier run measured 8.8 ms at the median and 19.5 ms at the 95th percentile with one caller, and 25.8 ms at the median with eight.

**To answer before the write,** publish the version with `durability: async`. Calls without an `Idempotency-Key` are then answered as soon as the function returns, and the activation is written afterwards. A read right after the answer may not find it yet. See [Durability of activations](Programming-Model-Functions#durability-of-activations).

**To measure your own machine,** start the local stack with `make stack-up`, then run:

```bash
make bench-sync
```

It prints p50, p95 and p99 for functions in processes, functions inside the invoker, an invoker in its own process, and a function with `durability: async`.

| Variable or command | Effect |
|---|---|
| `SOUS_BENCH_MAX_P95_MS` | Fails the run when the p95 of one caller, with functions in processes, is above this |
| `SOUS_BENCH_MAX_ASYNC_P95_MS` | The same for the function with `durability: async` |
| `make bench-sync-record` | Writes the numbers to `test/stack/results/sync.json`, those of `durability: async` under `durability_async` |

## Queueing model

Only asynchronous work queues. The depth of a queue follows Little's Law:

```text
queue_depth = throughput * queue_time
```

`cs_invoker_queue_lag_seconds{topic="cs.invoke"}` shows how long the message last taken from the queue had waited. When work arrives as fast as `max_async_rps` or faster, this lag grows without bound.

What happens to queued work that does not succeed:

| Case | What Sous does |
|---|---|
| The function fails, and the retry policy allows another attempt | Goes back to the queue for the policy's wait |
| The function fails permanently | Marked as failed, with an envelope on the dead-letter topic `cs.dlq.invoke`. See [Retries](Managing-Functions-Retries) |
| Something other than the function fails, such as CefasDB not answering | Goes back with a growing pause: 1 s, 4 s, 16 s, up to 5 minutes. codeQ dead-letters work of `cs.invoke` and `cs.schedule` after 20 deliveries. The topic of a tenant follows codeQ's own setting |
| There is no room | Goes back without using an attempt or a delivery. See [When there is no room](#when-there-is-no-room) |

### Read the signals

| Signal that rises | Meaning | What to do |
|---|---|---|
| `cs_invoker_refused_total{reason="invoker"}` | The invoker processes are full | Add invoker replicas. Or raise `workers.max_inflight`, if there is processor and memory to spare |
| `cs_invoker_refused_total{reason="tenant"}` | A tenant is at its limit. The invoker's log names it | Raise `CS_INVOKER_TENANT_INFLIGHT`, or lower the request rate |
| `cs_invoker_refused_total{reason="function"}` | Callers gave up waiting for a function's `max_concurrency` | Raise it in the next version, or make the function faster |
| `cs_invoker_queue_lag_seconds`, with stable `cs_invocations_total` | Queued work falls behind | Add invoker replicas, or raise `workers.threads` |
| `cs_invoker_function_processes_total{start="on_demand"}` | No spare process is ready | Raise `isolation.spare` |
| `cs_invoker_functions_stopped_total{reason}` | Function processes end without an answer | See [Runbooks](Operators-Runbooks) |
| `cs_invocations_total{status="error"}` | Functions fail | Look for a change in a tenant's function. Do not scale |

## Sizing recommendations

These are starting points for an installation with one Deployment per role, as the Helm chart creates. The defaults in `config.example.yaml` are for development, with every role in one process.

> **Note:** `max_inflight` counts places, not memory. With `mode: process` each place in use is a process. Check every value below against [the memory of an invoker](#estimate-the-memory-of-an-invoker), and lower it where it does not fit.

| | Small | Medium | Large |
|---|---|---|---|
| Tenants | A few | Tens | Hundreds |
| Total load | Under 100 rps | 100 to 1,000 rps | Over 1,000 rps |
| `cs-control` | 2 replicas | 3 replicas | 5 replicas, autoscaled on API latency |
| `cs-http-gateway` | 2 replicas | 4 replicas | 10 or more replicas |
| `cs-invoker-pool` | 2 replicas | 6 replicas | 20 or more, autoscaled on CPU, `cs_invoker_refused_total` and `cs_invoker_queue_lag_seconds` |
| `workers.threads` | 32 | 64 | As medium. Raise it if `cs_invoker_queue_lag_seconds` grows |
| `workers.max_inflight` | 2048 | 4096 | 8192 |
| `cache.bytes_max` | 536870912 (512 MiB) | 1073741824 (1 GiB) | 2 GiB, where the node has the memory |
| `cs-cadence-poller` | 2 replicas, `limits.max_inflight_tasks_default` 256 | 4 replicas | 8 or more, with `limits.max_inflight_tasks` set on each binding |
| CefasDB | One node with a persistent volume | One node with a dedicated NVMe disk | One node with a dedicated disk with fast syncs |
| codeQ | One instance with a persistent volume, or a group of three | A replicated group of three | Dedicated nodes with fast disks |

- **CefasDB runs on a single node in every size.** You cannot spread it over several. Before you commit to a large installation, measure the write rate its disk sustains. If one node is not enough, run separate Sous installations.
- **codeQ:** use a replicated group of three when the loss of one node must not stop queued work. Size the volume from the task rate and the payload size: finished tasks stay for 24 hours.
- **Request rate:** consider raising `rate_limits.tenant_rps`. It applies to every tenant alike.
- **Schedules** need no process of their own.

Then adjust to what the dashboards in `deploy/observability/` show. An installation is too small when `cs_invoker_refused_total` or `cs_invoker_queue_lag_seconds` rises, and too large when `cs_invoker_inflight` stays low and replicas are idle.

## Next steps

- [Configuration Reference](Operators-Configuration-Reference): every setting this page names.
- [Observability](Operators-Observability): the metrics that show saturation.
- [Runbooks](Operators-Runbooks): what to do when a limit is reached.
- [Deployment: Kubernetes](Operators-Deployment-Kubernetes): the Helm values for replicas and memory.
