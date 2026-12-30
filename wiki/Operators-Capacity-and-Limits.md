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
| JSON body of the control plane | bytes | 33,554,432 (32 MiB) | control plane | `413 CS_BODY_TOO_LARGE`; the body is refused, not read in part |
| HTTP header bytes | bytes | 65,536 (64 KiB) | gateway, invoke | `400 CS_VALIDATION_FAILED` |
| HTTP query bytes | bytes | 16,384 (16 KiB) | gateway, invoke | `400 CS_VALIDATION_FAILED` |
| Function result | bytes | 262,144 (256 KiB) | invoker, runtime | truncated, `X-CS-Truncated: response` |
| Function error | bytes | 65,536 (64 KiB) | invoker, runtime | truncated, `X-CS-Truncated: error` |
| Activation logs | bytes | 1,048,576 (1 MiB) | invoker, runtime | truncated + sentinel `CS_LOG_LIMIT_EXCEEDED`, `X-CS-Truncated: logs` |
| Function timeout | ms | the version's `timeout_ms` | invoker, runtime | the function is interrupted; the activation ends with status `timeout`, error type `Timeout`; the gateway and a synchronous `:invoke` answer `504 CS_RUNTIME_TIMEOUT` |
| Function timeout max | ms | 900,000 | control plane, publish validation | `400 CS_VALIDATION_FAILED` |
| Function memory | MB | the version's `memory_mb`, 16 to 4,096 | the function's process or its runtime; see [Limits of a running function](#limits-of-a-running-function) | the activation ends with status `error`, error type `MemoryLimitExceeded`; the gateway answers `500 CS_RUNTIME_MEMORY_LIMIT` |
| Function processor time | seconds | derived from the timeout | operating system | the activation ends with status `error`, error type `CPULimitExceeded` |
| Scratch directory of a cs-python function | MB | 64, besides the files of the bundle | operating system, or the function's process; see [Limits of a running function](#limits-of-a-running-function) | the write fails in the function with `OSError` (`ENOSPC`, or `EFBIG` for one file) |
| Call depth of a cs-js function | nested calls | 10,000 | runtime | the activation ends with status `error`, error type `StackOverflow` |
| Function concurrency | runs at once | the version's `max_concurrency`, 1 to 100 | invoker, per process | callers that wait stand in line until the deadline of their invocation, then `429 CS_CONCURRENCY_LIMIT`; queued work waits |
| Schedule interval min | seconds | 1 | control plane, schedule validation | `400 CS_VALIDATION_FAILED` |
| Schedule interval max | seconds | 86,400 (24 h) | control plane, schedule validation | `400 CS_VALIDATION_FAILED` |

A version has one timeout. For a caller that waits, the gateway or the control plane sets the deadline of the invocation when it accepts the call, to now plus that timeout; the time a call stands in line for `max_concurrency` counts against it. Queued work gets its whole timeout from the moment it starts, however long it waited on the queue. There is no separate timeout for the wait itself and no `CS_CODEQ_CORRELATION_TIMEOUT` on the path of a call: nothing waits for a result on a queue.

The bundle and timeout caps map to `cs_control.limits.max_bundle_bytes`, `cs_control.limits.draft_ttl_seconds`, and `cs_control.limits.activation_ttl_seconds` in `config.example.yaml`. The HTTP request caps map to `cs_http_gateway.limits.*`. The function-output caps and the scratch directory of cs-python map to `cs_invoker_pool.limits.*`. The storage limits two of them: the server does not start with `max_result_bytes` above 512 KiB or `max_log_bytes` above 3 MiB. A value that a function stores with `cs.kv` can have up to 3.5 MiB. The platform reserves the right to lower the function-timeout max in a future release; operators that depend on long-running activities migrate them to Cadence workflows.

## Limits of a running function

By default the invoker runs every function in a process of its own (`cs_invoker_pool.isolation.mode: process`; see [Configuration Reference](Operators-Configuration-Reference#cs_invoker_pool)). A function process runs one version of one function of one tenant, one invocation at a time. With `mode: none` functions run inside the invoker process. Process isolation needs a Unix system; on Windows the default is `none`. Which limits apply depends on the runtime and on the mode.

**Memory.** The limit is the version's `memory_mb`, between 16 and 4,096. It is set when the version is published: `config.memory_mb` of the publish request, or the manifest's `limits.memoryMb` when the request leaves it out. `cs publish` sends the manifest's unless `--memory-mb` is given.

| Runtime | `mode: process` | `mode: none` |
|---|---|---|
| cs-js | A guard in the function's process looks every 2 ms at the memory the process holds beyond what it held when the invocation began, the request included; in a process that ran the function before, what the earlier invocations left does not count in its favor: the process collects its garbage after an answer once what it allocated since its last collection passes 1/32 of the limit (at most 8 MB), and an invocation that starts before then is charged with what was allocated since, so that it may be ended up to that much below its limit, never above it. Over the limit, it has the process collect its garbage and looks again; still over, it ends the process. Over twice the limit, it ends the process at once. | Not limited. |
| cs-wasm | The module's linear memory cannot grow beyond the limit: `memory.grow` answers -1. The guard also holds the whole process to the limit plus 256 MB, which is for the runtime that compiles and runs the module. | The module's linear memory is limited in the same way. |
| cs-python | On Linux, the interpreter limits the size of its own data (`RLIMIT_DATA`) to what it holds before the function's code runs plus the limit; an allocation beyond it fails, which Python raises as `MemoryError`. On other systems, such as macOS, not limited. | The same as with `mode: process`. |

Garbage is not held against a cs-js function; memory it holds is. A spike shorter than the 2 ms between two looks of the guard can pass unnoticed. A cs-wasm module or a cs-python function that handles the refusal goes on and is not failed; one that fails after it fails with the memory error. A cs-wasm module that declares more initial memory than the limit fails the same way. The failure is an activation with status `error`, error type `MemoryLimitExceeded` and the message `the function used more memory than its limit of N MB`. The HTTP gateway answers it `500 CS_RUNTIME_MEMORY_LIMIT`.

The limit is kept by the function's process and by the runtimes. Sous sets up no cgroup for a function.

**Processor time.** The timeout ends a function in every ordinary case, and two limits of the operating system (`RLIMIT_CPU`) stand behind it. A function process may use, for each invocation, twice the time left until the deadline of the invocation, rounded up to whole seconds, plus 2 seconds, of processor time; at the limit it ends itself. The Python interpreter of a cs-python function may use the time left until the deadline, rounded up to whole seconds, plus 1 second, in both modes, on Linux and macOS; a function that keeps several threads busy reaches that before its timeout. An interpreter a function process keeps for the next invocation of the same version is held to the same allowance in each invocation, and ended at most one second of processor time past it (see [Kept interpreters](Creating-Functions-Python#kept-interpreters)). The activation ends with status `error`, error type `CPULimitExceeded` and the message `the function used more than N seconds of processor time`. With `mode: none`, cs-js and cs-wasm functions have no limit of processor time besides the timeout.

**Scratch directory of cs-python.** The interpreter of a cs-python function has a scratch directory, which is its working directory and its `/tmp`. It holds the files of the bundle and what the function writes, and a function process that keeps the interpreter keeps the directory with it for the next invocation of the same version. What the function writes is held to `cs_invoker_pool.limits.python_scratch_mb`, 64 MB by default: a setting of the invoker, the same for every function, counted besides the files of the bundle.

- **In namespaces of its own** (Linux with `isolation.python: namespaces`, the default) the directory is a tmpfs of the interpreter: as large as the files of the bundle plus the quota, with room for one file or directory for every 16 KiB of the quota, 4,096 with the default. The write that would pass either fails with `OSError` (`ENOSPC`, "No space left on device"). A function that handles it goes on; one that does not fails as with any exception of its own, with error type `Exception`. A kept interpreter has the one directory and the one quota for its whole life, so what a function leaves there with every invocation adds up until the interpreter is replaced. What is written there is memory, not disk: see [Sizing with a process per running function](#sizing-with-a-process-per-running-function).
- **As the user of the server** (`isolation.python: none`, and every system other than Linux) the directory is on the disk of the host, and nothing holds an invocation to the quota while it runs. A function process measures the directory after each answer, each file rounded up to whole pages of memory and the files and directories counted as above, and does not keep an interpreter that left more than the quota there: the interpreter ends, its directory is removed, and the next invocation starts a new one. So nothing beyond the quota is carried from one invocation to the next; what a single invocation writes is not bounded, nor what a thread it left running writes before the next answer, and such a function also writes wherever the user of the server may. The measure looks at every file of the directory: about 10 µs for a bundle of a few files, and 7 ms for one of 3,000 files in 300 directories, in a Linux container on an Apple M1 Max (`BenchmarkTheMeasureOfAScratchDirectory`).
- **One file,** in both cases, grows to the quota at the most, or to the version's `memory_mb` when that is less (`RLIMIT_FSIZE`): the write that would pass it fails with `OSError` (`EFBIG`, "File too large").

**Call depth.** A cs-js function may nest 10,000 calls, in both modes. Beyond that it fails with error type `StackOverflow` and the message `the function nested more than 10000 calls`; a `try`/`catch` in the function does not catch it. A function process whose stack fills up in another way also ends with `StackOverflow`, with the message `the function nested calls until the stack of its process was full`.

**A process that ends.** When the process of a function ends without an answer, for a reason that is none of these limits, the activation ends with status `error` and error type `RuntimeCrashed`. Only that invocation fails; what the process printed goes to the invoker's log. The invoker also ends a process that has not answered 1 second after the deadline of its invocation (`Timeout`), or 500 ms after it was told that the caller went away (`Canceled`). Every invocation whose process ended without an answer is counted in `cs_invoker_functions_stopped_total{reason}`; see [Observability](Operators-Observability#invocations).

## Sizing with a process per running function

With `mode: process`, every invocation holds a process for as long as its function runs, so one invoker has at most `workers.max_inflight` function processes running. Two settings add processes that wait:

- `isolation.spare` (default 4, at most 256) and `isolation.spare_min` (default 1): fresh processes kept ready. An invocation whose function has no kept process takes one, and the invoker starts another in its place. The invoker keeps as many ready as invocations took fresh processes in the busiest second of the last minute, never fewer than `spare_min` nor more than `spare`: an idle invoker holds `spare_min` of them, one under bursts of such functions up to `spare`. When none is ready, the invocation starts its own, which takes a few milliseconds more and is counted in `cs_invoker_function_processes_total{start="on_demand"}`.
- `isolation.keep` (default 32, at most 4,096): processes that ran a function and answered, kept for the next invocation of the same version of that function. A process whose invocation timed out, was canceled or met a failure of the runtime itself (`RuntimePanic`) is ended instead. A kept process waits up to one minute and runs at most 1,000 invocations; when there are more than `keep`, the one that waited longest is ended. After one second without work a kept process gives the memory of its last invocation back to the system. With `keep: 0` every invocation runs in a process that nothing ran in before.

A function process is the server's own program, started again by the invoker. It runs on at most two processors (`GOMAXPROCS=2`). Measured on Linux in the Compose stack, with the server image, the container of the server with 7 idle function processes (4 spare, 3 kept) used 69 MiB in all, about 6 MB for each idle function process. A process that runs a function adds what the function holds, up to the version's `memory_mb`; a cs-wasm function adds up to 256 MB more for its runtime, and a cs-python function adds its Python interpreter, which is a process of its own, and which a kept process keeps, with what its module holds, for the next invocation. cs-python functions run only on an invoker whose image has `python3` on its `PATH`; the shipped server image has none, so there they fail with error type `RuntimeUnavailable` and need no memory. The memory of one invoker is therefore bounded by

```
the invoker itself + cache.bytes_max
  + (spare + keep) * idle_process
  + sum over the running functions of (idle_process + memory_mb)
  + sum over the cs-python interpreters, running or kept, of (python_scratch_mb + the files of its bundle)
```

The spare term is at its largest under bursts; an idle invoker holds `spare_min` spare processes instead of `spare`. The term of the running functions is at most `max_inflight * (idle_process + largest memory_mb)`. A kept process also keeps the code of its function compiled for its next invocation: about eight times the size of the source of a cs-js function, four times the size of a cs-wasm module, at most `cache.code_bytes_max` (128 MiB by default). And it keeps the bundle it was sent with the files unpacked from it, about twice the size of the bundle, at most 64 MiB; a bundle that takes more is unpacked for every invocation. Set `workers.max_inflight`, `spare` and `keep` so that the bound, or the part of it the workload reaches, fits the memory of the machine or the memory limit of the container. The function processes are children of the invoker and count against the same container. On Linux a function process sets its `oom_score_adj` to 500, so that a kernel that runs out of memory chooses it before the invoker. The kernel does not let a process without privileges lower that value below what was set for its container; where the invoker runs with a value above 500, the function processes keep the invoker's value, and the kernel chooses between them by their memory alone (see [Deployment: Kubernetes](Operators-Deployment-Kubernetes#cs-invoker-pool)).

The last term is the scratch directories of the cs-python interpreters that run in namespaces of their own (see [Limits of a running function](#limits-of-a-running-function)). Each is a tmpfs, whose pages are memory of the container and not of its disk: the files of the bundle, which the interpreter starts with, and what the function wrote, up to `limits.python_scratch_mb`. That memory is not part of the function's `memory_mb`, which limits the data of the interpreter, so a cs-python function may hold `memory_mb + python_scratch_mb` and its bundle. There is one interpreter for each cs-python function that runs and one for each kept process that ran one, so the term is at most `(max_inflight + keep) * (python_scratch_mb + largest bundle)`, and nothing for an installation without cs-python functions; a function that writes nothing to its scratch directory holds only its bundle there. Each file or directory there takes about a kilobyte of the kernel's memory besides, 4 MB at the most with the default quota. The kernel counts these pages in the container and not in the process that wrote them: a container that runs out of memory because of them may lose the process of another function first. Lower `limits.python_scratch_mb`, `max_inflight` or `keep` until the part of the bound the workload reaches fits. With `isolation.python: none`, and on systems other than Linux, the scratch directories are on the disk of the host instead, under its temporary directory, and this term is disk.

With `mode: none` there are no function processes, and `spare` and `keep` are not used. The invoker then keeps the compiled code of all the functions it runs, up to `cache.code_bytes_max` in all, on top of `cache.bytes_max`, and the files unpacked from the 64 bundles it ran last, up to 64 MiB with the bundles themselves. The bundles are those of its bundle cache while that keeps them. With the bundle cache off, every invocation reads its bundle from the database into bytes of its own, and the invoker keeps none unpacked. A cs-python interpreter has its scratch directory there as well, for as long as its function runs: no interpreter is kept.

## Hard limits per tenant

| Surface | Limit | Default | Enforced at | On violation |
|---|---:|---:|---|---|
| Tenant RPS (gateway, control plane `:invoke`) | rps | 200 | token bucket per tenant, in each process | `429 CS_RATE_LIMITED` + `Retry-After` |
| Function RPS (gateway, control plane `:invoke`) | rps | off (`0`) | token bucket per function of a tenant, in each process, on top of the tenant's | `429 CS_RATE_LIMITED` + `Retry-After` |
| Tenant inflight (invoker) | activations | 64 per invoker process | invoker semaphore | a caller that waits: `429 CS_TENANT_INFLIGHT_LIMIT` + `Retry-After: 1`, at once; queued work: waits for a slot |
| Global inflight (invoker) | activations | 2,048 per invoker process | invoker semaphore | a caller that waits: `429 CS_CONCURRENCY_LIMIT` + `Retry-After: 1`, at once; queued work: waits for a slot |
| Cadence binding inflight | tasks | 256 | Cadence poller semaphore | binding stops polling until a slot frees |

The gateway rate-limit knobs map to `cs_http_gateway.rate_limits.tenant_rps` and `function_rps`. The invoker inflight caps map to `cs_invoker_pool.workers.max_inflight` (global) and `internal/limits.DefaultTenantMaxInflight` (per tenant; overridable through `CS_INVOKER_TENANT_INFLIGHT`). The Cadence inflight cap maps to `cs_cadence_poller.limits.max_inflight_tasks_default`.

The per-tenant limiter (`internal/ratelimit`) uses a token bucket whose capacity equals `tenant_rps`, giving a 1-second burst. The gateway applies it to its invoke routes and the control plane to `POST .../functions/{name}:invoke`, each with buckets of its own. Requests at or below the steady-state rate always pass; up to `tenant_rps` requests can arrive in the same instant and all pass; the next request is rejected with `429 CS_RATE_LIMITED` and a `Retry-After` header derived from the time until the next token. The buckets are keyed by tenant and share no lock: a request takes its token from its own tenant's bucket with an atomic compare-and-swap, so requests of different tenants never wait for each other. A bucket that has been full for 10 minutes, because its tenant made no request, is forgotten by a sweep that a request starts in the background every 5 minutes; the sweep retires one bucket at a time while requests go on, and the next request of that tenant starts with a full bucket, as it would have found it. The scope is in-process per replica; cluster-wide rate limiting is tracked in the [Reference Roadmap](Reference-Roadmap).

When `function_rps` is above `0`, each function of a tenant, named by its tenant, namespace and name whatever alias or version a call names, has a bucket of `function_rps` tokens of its own, in the same limiter. A request takes a token of its tenant first and then one of its function. A request that its function's bucket refuses is answered `429 CS_RATE_LIMITED` with the message `function rate limit exceeded` and a `Retry-After` from that bucket, and gives the tenant's token back: a function over its rate does not use up the rate of the other functions of its tenant. A request refused for the tenant's rate (`tenant rate limit exceeded`) makes no bucket for its function. The default, `0`, keeps no bucket per function, and a single function may take the whole rate of its tenant: what bounds it then is the `max_concurrency` of its version and the tenant's share of the invoker.

The invoker's semaphores separate the calls whose callers wait from the work nobody waits for:

- A caller that waits — an HTTP request to the gateway, a synchronous `:invoke` call, a Cadence activity — is refused at once when the invoker or the tenant has no slot left: `429 CS_CONCURRENCY_LIMIT` for the invoker's own limit, `429 CS_TENANT_INFLIGHT_LIMIT` for the tenant's share. Both answers carry `Retry-After: 1`. Nothing ran, so the client may repeat the request. The invoker counts the refusals in `cs_invoker_refused_total{reason}` and logs the tenant of a refusal at the tenant's share. A Cadence activity that is refused is failed, and Cadence retries it by the activity's own policy.
- Queued work (asynchronous API calls, ticks of schedules, messages of subscriptions) waits inside the consumer, which keeps the lease on the message, until a slot frees; no message is dropped.
- The function's own `max_concurrency` does not refuse. Callers wait in line for the function until the deadline of their invocation; a caller whose deadline comes while it waits gets `429 CS_CONCURRENCY_LIMIT`, and the function did not run for it.
- A function that another called with `cs.invoke` waits for nothing. Its caller holds a slot, and a line place of its own function, while it waits for the answer, so functions that call each other could take every slot and wait for one another until their deadlines. A call that finds no slot in the invoker, no slot in the tenant's share or no place in the line of the function's `max_concurrency` fails at once with `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT`, which the calling function sees and may catch. A chain of calls holds one slot per function in it, at most `cs_invoker_pool.limits.invoke_depth` + 1 of them.

When no invoker can be reached at all — the role runs in another process and that process is down — a caller that waits gets `503 CS_INVOKER_UNAVAILABLE` at once.

All of these caps are per invoker process: each replica has its own `max_inflight`, its own share per tenant and its own line per function version. A single tenant cannot exhaust a process for other tenants as long as the per-tenant cap is smaller than `max_inflight`.

## Throughput model

The throughput of one invoker process follows from how many invocations it runs at once and how long each takes. The two kinds of work are bounded differently.

**Calls whose callers wait** do not pass through a queue or a worker pool. The number that run at once in one process is bounded by `workers.max_inflight`, for one tenant by the tenant's share, and for one function version by its `max_concurrency`; below those bounds it is whatever the CPUs of the machine sustain; with `mode: process`, each running function is a process that uses up to two of them. With `N` invocations running at once and an average duration of `D_seconds`:

```
max_rps_per_process = N / D_seconds
```

A call above the bounds is not queued. It is refused with `429`, or, for `max_concurrency`, it waits in line until its deadline.

**Queued work** runs as fast as its consumers take it. One process has a consumer of `cs.invoke` with `T` handlers (`cs_invoker_pool.workers.threads`), each handling one message at a time, a consumer of `cs.schedule` with up to four, and for each subscription a consumer with one handler (`ordered`) or with as many as its `max_concurrency` (`unordered`). For the asynchronous API calls on `cs.invoke`, across `R` invoker replicas:

```
max_async_rps = R * T / D_seconds
```

Queued work also needs a slot under `max_inflight`. It waits for none, nor for the tenant's share or for a place under `max_concurrency`: without one, the work goes back to its queue for a wait that doubles from about a second up to five minutes, without using an attempt of its retry policy or a delivery of the queue. That holds for `cs.invoke`, for `cs.schedule` and for the topic of a subscription alike. A tenant at its share, or a backlog on a function with `max_concurrency: 1`, therefore does not hold up the queued work of other tenants, and a subscription's message that went back lets the later messages of its topic pass. At a full invoker all queued work goes back, and a place that comes free goes to whoever asks next: while callers that wait keep an invoker full, its queued work runs later, after waits of up to five minutes, where it used to wait in line for the next place. In this version these numbers are those of the consumers once codeQ lets them work: the codeQ that Sous needs refuses them ([codeQ](Enabled-Services-codeQ#the-consumers-are-refused)).

**Worked example.** A deployment runs 5 invoker replicas (`R = 5`), each with `threads: 32` (`T = 32`). Average duration is 250 ms (`D_seconds = 0.25`):

```
max_async_rps = 5 * 32 / 0.25 = 640 per second
```

The deployment takes 640 asynchronous invocations per second off `cs.invoke` at steady state. A burst above that waits on codeQ. Synchronous calls above the tenant's or the invoker's inflight cap are refused at once.

The model excludes downstream limits. The write capacity of CefasDB (an invocation whose caller waits makes one write that waits for its disk, a queued one three), codeQ throughput, and the upstream rate limits at the gateway can each pull the effective ceiling below these figures. Operators sizing a deployment confirm the model against the dashboards under load.

## Latency of a synchronous call

A synchronous call goes from the gateway straight to an invoker and is answered after the activation was written, in one durable write. With `mode: process` the invoker hands the invocation to the function's process over a pipe and reads the outcome back. Measured on one development machine (Apple M1 Max, macOS, CefasDB with `-fsync`) with `make bench-sync`, as 400 web calls through the gateway to a small function:

| Layout | 1 caller, p50 | 1 caller, p95 | 8 callers, p50 | 8 callers, p95 |
|---|---:|---:|---:|---:|
| Function in a process (`mode: process`, the default) | 7.2 ms | 8.7 ms | 9.4 ms | 19.0 ms |
| Function inside the invoker (`mode: none`) | 7.5 ms | 9.3 ms | 10.6 ms | 26.4 ms |

One durable write took 7.2 ms at the median and 10.7 ms at the 95th percentile in the same run, so most of a call is that write. From one run to the next the figures moved by more than the difference between the two layouts: with a process kept for the function, the hand-over to it costs less than the variation of the write. With `keep: 0`, which starts a process for every invocation, an earlier run measured 8.8 ms at the median and 19.5 ms at the 95th percentile with one caller, and 25.8 ms at the median with eight. Before invocations were direct, the same call went through the queue and took 62 ms at the median and 160 to 210 ms at the 95th percentile.

A function whose version says `durability: async` takes that write out of the answer: its calls without an `Idempotency-Key` are answered as soon as the function returned, and the invoker writes their activations afterwards, many in one write (see [Durability of activations](Programming-Model-Functions#durability-of-activations)). A read of such an activation right after the answer may not find it yet.

These are measurements of one machine, not guarantees. `make bench-sync` repeats them against a running local stack (`make stack-up`): with functions in processes of their own, with functions inside the invoker, with the invoker in a process apart from the gateway, and with a function whose durability is `async`. It prints p50, p95 and p99; the variable `SOUS_BENCH_MAX_P95_MS` makes it fail when the p95 of one caller at a time, in the first of these layouts, is above a limit, and `SOUS_BENCH_MAX_ASYNC_P95_MS` the same for the function whose durability is `async`. `make bench-sync-record` writes the numbers of that function under `durability_async` in `test/stack/results/sync.json`.

## Queueing model

The relationship between arrival rate `lambda`, service rate `mu` from the throughput model, and queue depth follows Little's Law:

```
queue_depth = throughput * queue_time
```

Only the work nobody waits for queues. The platform exposes its queue time through `cs_invoker_queue_lag_seconds{topic="cs.invoke"}`, which reports how long the message last taken from the invoke topic had waited there. As `lambda` approaches `mu`, the queue depth grows; once `lambda >= mu`, `cs_invoker_queue_lag_seconds` grows without bound and the queued work falls behind.

The two kinds of work surface saturation differently:

- **Calls whose callers wait**: there is no queue to grow. When the invoker or the tenant has no slot left, the caller gets `429` with `Retry-After: 1` at once. When the gateway's per-tenant rate limit is exceeded, the gateway returns `429 CS_RATE_LIMITED`.
- **Queued work**: messages wait on codeQ. A failed attempt that the retry policy repeats goes back to the queue for the wait the policy sets; work that fails for good is answered as failed and leaves a dead-letter envelope on `cs.dlq.invoke` (see [Retries and dead letters](Managing-Functions-Retries)). A message whose handling fails for a reason that is not the function's, such as storage that does not answer, goes back to the queue with a pause that grows (1 s, 4 s, 16 s, up to 5 minutes), and codeQ dead-letters it after 20 deliveries. Work whose tenant runs its share, or whose function runs `max_concurrency` times, goes back to the queue too, for a wait that doubles from about a second up to five minutes, so that the consumers keep serving the other tenants. It uses neither an attempt nor a delivery, and may wait for room this way for days.

Operators decide whether to scale out or shed load by reading the dashboards:

- `cs_invoker_refused_total{reason="invoker"}` rising → the invoker processes are full; add invoker replicas, or raise `workers.max_inflight` if they have CPU and memory to spare. With `mode: process`, every place in use is a function process.
- `cs_invoker_refused_total{reason="tenant"}` rising → a tenant is at its share and the per-tenant semaphore is doing its job; the invoker's log names the tenant. Tighten that tenant's gateway rate limit, or raise the share.
- `cs_invoker_refused_total{reason="function"}` rising → callers gave up waiting for a function's `max_concurrency`; raise it in the next version, or make the function faster.
- `cs_invoker_queue_lag_seconds` rising with stable `cs_invocations_total` → the queued work is behind; add invoker replicas or raise `workers.threads`.
- `cs_invoker_function_processes_total{start="on_demand"}` rising → invocations wait for a process to start because no spare one is ready; raise `isolation.spare`.
- `cs_invoker_functions_stopped_total{reason}` rising → function processes end without an answer; see [Runbooks](Operators-Runbooks).
- `cs_invocations_total{status="error"}` rising → investigate a tenant regression rather than scale.

## Sizing recommendations

The defaults in `config.example.yaml` size a development installation — one process with every role, modest concurrency. The recommendations below are for installations that run the roles in separate processes, as the Helm chart does with one Deployment per role (`cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-cadence-poller`). Schedules need no process of their own. Production deployments scale linearly along the dimensions below.

The `workers.max_inflight` values below are numbers of places, not amounts of memory. With `mode: process` a place in use is a function process, so check each value against [Sizing with a process per running function](#sizing-with-a-process-per-running-function) and the memory of the replica, and lower it where the bound does not fit.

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
- `cs-invoker-pool`: 20+ replicas with horizontal autoscaling keyed off CPU, `cs_invoker_refused_total` and `cs_invoker_queue_lag_seconds`. Raise `workers.max_inflight` per replica to 8192; raise `cache.bytes_max` to 2 GiB on nodes with sufficient memory.
- `cs-cadence-poller`: 8+ replicas; set `limits.max_inflight_tasks` per binding through the control plane rather than relying on the YAML default `limits.max_inflight_tasks_default`.
- CefasDB: one node with a dedicated disk with fast syncs. It cannot be spread over several nodes, so measure the write rate the disk sustains before committing to this size. Where one node is not enough, run separate Sous installations.
- codeQ: dedicated nodes with fast disks; size the volume from the measured task rate and payload size; finished tasks stay for 24 hours.

Every recommendation above is a starting point. The dashboards in `deploy/observability/` show whether a deployment is under-provisioned (`cs_invoker_refused_total` rising, `cs_invoker_queue_lag_seconds` climbing) or over-provisioned (low `cs_invoker_inflight`, idle replicas). Operators iterate against the dashboards rather than against the recommendations.

## Cross-references

- [Operators Configuration Reference](Operators-Configuration-Reference) — the YAML knobs that drive every limit on this page.
- [Operators Observability](Operators-Observability) — the metrics that surface saturation.
- [Operators Runbooks](Operators-Runbooks) — how to respond when a limit fires.
- [Deployment Kubernetes](Operators-Deployment-Kubernetes) — Helm values that compose into the recommendations above.
- `internal/limits/` — the centralised limit constants.
- `config.example.yaml` — the default values quoted in the tables above.
