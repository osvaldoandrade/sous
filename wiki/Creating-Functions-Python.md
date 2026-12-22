# Creating Functions: Python

The `cs-python` runtime is the Python execution adapter for Sous. It exists so an agent that prefers Python — for its richer standard library, its data-handling idioms, or its enormous corpus of third-party packages — can author a function with the same canonical manifest, the same capability declaration (which v0.1 does not enforce for Python; see [Capability enforcement](#capability-enforcement)), and the same wire response shape that [Runtime cs-js](Creating-Functions-JavaScript) describes. The runtime contract is identical at the seams: a function is a bundle of UTF-8 source plus `manifest.json`, the invoker takes the bundle from its cache or loads it from CefasDB, executes it under a wall-time deadline, and returns a `FunctionResponse`-shaped result to the caller. Only the implementation body is different.

In v0.1 the adapter is implemented as a **subprocess MVP**. For every activation, the process that runs the function — by default a function process of its own that the invoker (the `invoker` role of `cs-server`) started, with `cs_invoker_pool.isolation.mode: none` the invoker itself — spawns a fresh `python3` child process, hands it the request payload as a JSON document on standard input, reads the response back as a JSON document on standard output, and captures stderr line-by-line as activation logs. When the wall-time deadline fires, the runner cancels its `context.Context` and `exec.CommandContext` sends SIGKILL to the child. The runner body lives in `internal/runtime/python/runner.go` and the bootstrap that installs the audit hook lives in `internal/runtime/python/host.go`. The child is the host's own CPython, run as a separate interpreter process with resource limits (rlimits) and an audit hook. On Linux it runs, by default, in namespaces of its own: it sees its scratch directory and what `python3` needs to start, read-only, and nothing else of the host's files; it sees no other process and has no network; and it runs as an unprivileged user (see [Process isolation](#process-isolation)). Other systems have no such namespaces, and there the child runs as the operating-system user of the process that started it, with that user's view of the host. This subprocess design (rather than embedding CPython through cgo) keeps resource accounting per process and makes the Python interpreter easy to upgrade — at the cost of a higher cold start than cs-js on goja.

A future adapter will embed CPython directly so the platform can keep a warm pool of pre-initialised interpreters, replace the stdout pipe with an in-process host bridge, and move capability checks behind an FFI boundary that user code cannot inspect or rebind. The migration path is intentionally narrow: the manifest contract, the registry wiring, the wire payload, and every test fixture stay the same; only the implementation of `internal/runtime/python.Runner.Execute` is replaced. The remainder of this page documents the subprocess adapter exactly as it ships today, and flags the deferred features so an agent writing Python today understands what works in v0.1 and what is staged for the embedded follow-up.

The high-level activation flow looks like this:

```mermaid
sequenceDiagram
    autonumber
    participant Caller as Caller / HTTP-Invoke
    participant Pool as invoker
    participant Runner as python.Runner
    participant Py as python3 child
    participant FS as scratch tempdir

    Caller->>Pool: InvocationRequest
    Pool->>Runner: Execute(ctx, bundle, request)
    Runner->>FS: MkdirTemp("cs-py-*")
    Runner->>FS: write function.py + __cs_audit.py
    Runner->>Py: spawn python3 -I -S -c bootstrap
    Runner->>Py: stdin = {"event":..., "ctx":...}
    Py-->>Py: install sys.addaudithook
    Py-->>Py: exec(function.py)
    Py->>Runner: stdout = FunctionResponse JSON
    Py->>Runner: stderr = log lines
    Runner-->>Pool: ExecutionOutput{Status, Result, Logs}
    Pool-->>Caller: FunctionResponse
    Runner->>FS: RemoveAll(scratch)
```

The diagram is the activation lifecycle as a single picture: a request arrives at the invoker, the invoker dispatches into the cs-python `Runner`, the runner allocates a scratch dir and spawns the subprocess, the subprocess installs the audit hook and runs `function.py`, stdout and stderr come back over pipes, and the scratch dir is removed on the way out. Every step beyond "spawn python3" is local to the runner — there is no daemon or RPC channel involved.

## Handler contract

A Python function bundle ships two UTF-8 files at the root of the canonical tar: `manifest.json` and `function.py`. The entry file name is fixed by `entryFile = "function.py"` in `internal/runtime/python/runner.go`. The control plane only checks that the manifest's `entry` field is present and well formed; it does not compare it with the runtime, and the adapter loads `function.py` whatever `entry` says. `cs fn create <name> --runtime cs-python` writes `function.py` as the entry. The runtime does not load `function.py` as an importable module in v0.1 — there is no `import handler` and no `handle(event, ctx)` symbol to call. Instead, the bootstrap re-executes `function.py` directly as `__main__` with the request JSON wired up on `sys.stdin`. The handler reads stdin, writes its response to stdout, and exits.

A minimal cs-python handler looks like this:

```python
import json, sys

req = json.load(sys.stdin)
event = req["event"]
ctx   = req["ctx"]

print(json.dumps({
    "statusCode": 200,
    "headers": {"x-cs-runtime": "cs-python"},
    "body": "hello " + event["name"],
}))
```

What the function prints becomes the response by the rule every runtime keeps (`runtime.ResponseOf`, the `response` of the [host contract](Reference-Host-Contract#response)). An object whose `statusCode` is a number is a `FunctionResponse` envelope — `statusCode`, `headers`, `body`, and an optional `isBase64Encoded` boolean. Any other JSON value (an object without a numeric `statusCode`, an array, a scalar) answers `200` with the value as JSON in the body and `content-type: application/json`, so a function that simply prints a dict still answers. An empty stdout, or `null`, answers `200` with no body. Only the **last non-empty line** of stdout is parsed, so a handler that prints progress messages earlier in the run and emits the envelope on the final line still produces a valid response. The parser lives in `parseResponse` at `internal/runtime/python/outcome.go`.

The handler signature documented in some earlier drafts — `def handle(event, ctx) -> dict | str | bytes` — is **not** what the subprocess adapter calls. There is no Python-side dispatch into a named function. The embedded-CPython follow-up may introduce that convention so warm pools can short-circuit interpreter init and call straight into a cached handler symbol, but in v0.1 the contract is the simpler stdin/stdout protocol shown above. Functions that already have a `handle(event, ctx)` helper can call it themselves from the top-level script and feed its return value to `print(json.dumps(...))`; the runtime is indifferent to internal organisation.

A more idiomatic Python author may prefer to keep handler logic inside a function and reserve the top-level body for the stdin/stdout dance:

```python
import json, sys

def handle(event, ctx):
    """Application-level handler. Returns whatever the publisher wants
    serialised back to the caller — a dict (becomes the body), a full
    FunctionResponse envelope, or a bare string."""
    return {"statusCode": 200, "body": f"hello {event['name']}"}

def _main():
    req      = json.load(sys.stdin)
    response = handle(req["event"], req["ctx"])
    print(json.dumps(response))

if __name__ == "__main__":
    _main()
```

This wraps the contract in a `handle(event, ctx)` shape that survives the eventual move to the embedded adapter (where `_main()` becomes the bootstrap-supplied dispatcher), without forcing the v0.1 runner to know anything about the internal layout of `function.py`. The runtime cares only that the **last non-empty line on stdout** parses as JSON; everything else — module structure, helper functions, classes, even an `argparse` call against `sys.argv[1:]` — is internal to the bundle and invisible to the host.

The last line of stdout is read by the same rule as the answer of a cs-js or cs-wasm function:

| Last line of stdout | Treated as |
| --- | --- |
| `{"statusCode": <number>, "headers": {...}, "body": "..."}` | Full envelope. `headers` defaults to `{}` if absent; `isBase64Encoded` defaults to `false`; other fields are dropped. `statusCode` must be an integer from 100 to 599, `headers` an object of strings and `body` a string, or the invocation fails with `ValidationError`. |
| Any other JSON value (object without a numeric `statusCode`, array, scalar) | `{"statusCode": 200, "headers": {"content-type": "application/json"}, "body": "<json>"}`. |
| `null`, or empty / whitespace only | `{"statusCode": 200, "headers": {}, "body": ""}`. |
| Not JSON | The invocation fails with `ResponseDecodeError`. |

A `statusCode` that is not a number, such as `"200"`, does not make an envelope: `{"statusCode": "200", "body": "x"}` answers itself as JSON. A `statusCode` of `0` is a number out of range and fails with `ValidationError`: the runtime never returns a `0` status to the caller.

## The ctx shim

The `ctx` object the Python child receives is a JSON dictionary produced by `marshalRequest` in `internal/runtime/python/runner.go`. Its shape is intentionally a stable subset of the cs-js ctx, so a function ported between runtimes finds the same fields under the same keys:

```json
{
  "activation_id": "uuid",
  "deadline_ms":   1730000003000,
  "tenant":        "t_abc123",
  "namespace":     "payments",
  "function":      "reconcile",
  "ref":           { "alias": "prod", "version": 17 },
  "trigger":       { "type": "http", "source": { "path": "/v1/web/t_abc123/payments/reconcile/prod", "traceparent": "" } },
  "principal":     { "sub": "user:123", "roles": ["role:app"] }
}
```

`trigger.type` is one of `http`, `api`, `schedule`, `subscription` or `cadence`. `trigger.source` is an object that says where the invocation came from; every runtime passes the same one. For example, a scheduled invocation carries `schedule_name` and `tick_id`, a message of a subscription carries `binding`, `topic`, `envelope_id` and `delivery`, and queued work that may be retried carries `attempt` (and `retry_of` from the second attempt on). The keys per trigger are listed in [Creating Functions: JavaScript](Creating-Functions-JavaScript#the-ctx-object).

Beyond those identity fields, the v0.1 ctx exposes a single side-effect helper: `cs_log(level, message)`. The audit bootstrap in `internal/runtime/python/host.go` installs this helper into `builtins` so user code can call `cs_log("info", "starting up")` without an explicit import. Internally `cs_log` writes a structured `[level] message` line to stderr; the Go side captures every stderr line as a log entry on `ExecutionOutput.Logs`. Plain `print(..., file=sys.stderr)` and direct `sys.stderr.write(...)` work the same way — the runtime makes no distinction between log lines emitted through the helper and log lines written directly.

The richer `cs.*` host surface present in cs-js — `cs.kv.get`, `cs.kv.set`, `cs.kv.del`, `cs.codeq.publish`, `cs.http.fetch`, `cs.env.get`, `cs.env.list` — is **not** wired into the subprocess adapter in v0.1. The package doc on `internal/runtime/python/runner.go` is explicit about this: "the full capability model (cs.kv.*, cs.codeq.publish, cs.http.fetch, egress allowlist, private-IP block) is intentionally deferred to the embedded-CPython adapter, where in-process host bridges replace the stdout pipe." The `NewRunner` constructor still accepts `rt.KVProvider` and `rt.CodeQProvider` arguments for parity with the cs-js and cs-wasm constructors, but in v0.1 those providers are not threaded into the child. A function that needs key-value access, codeQ publish or the network in this release should use cs-js until the embedded adapter lands: the audit hook refuses every socket the child tries to create, so a cs-python function cannot make an outbound call either (see [Capability enforcement](#capability-enforcement)).

The JSON-over-stdin protocol the shim uses is deliberately one-shot: the child reads exactly one JSON document from stdin (the wrapped `{"event": ..., "ctx": {...}}` payload), processes it, writes exactly one JSON document to stdout, and exits. There is no multiplexed RPC channel and no sidecar file descriptor in v0.1. The embedded-CPython adapter will introduce a real host bridge (most likely over an inherited Unix socketpair so capability calls can interleave with handler execution), but the subprocess design uses a single request/response payload because the child has no way to call back into the host once it has started; the audit hook can only deny.

The full wire format on the wire is:

```json
{
  "event": <any JSON value the caller sent>,
  "ctx": {
    "activation_id": "uuid",
    "deadline_ms":   1730000003000,
    "tenant":        "t_abc123",
    "namespace":     "payments",
    "function":      "reconcile",
    "ref":           { "alias": "prod", "version": 17 },
    "trigger":       { "type": "http", "source": { "path": "...", "traceparent": "" } },
    "principal":     { "sub": "user:123", "roles": ["role:app"] }
  }
}
```

This shape is what `marshalRequest` in `internal/runtime/python/runner.go` produces; the user-visible event payload sits under the `"event"` key so handler code that wants both the caller's payload and the platform metadata can split them with a single dictionary access:

```python
req     = json.load(sys.stdin)
event   = req["event"]   # caller's payload
ctx     = req["ctx"]     # platform metadata
tenant  = ctx["tenant"]
ddl_ms  = ctx["deadline_ms"]
```

The `ctx["deadline_ms"]` field is a Unix-millis absolute timestamp set before the child starts: by the role that took the call when a caller waits for the answer, by the invoker when the work came from a queue. It is the deadline `context.WithTimeout` was given on the Go side, so a Python handler that wants to budget its remaining time can compute `remaining_ms = ctx["deadline_ms"] - int(time.time() * 1000)` and use it to cap its own internal timeouts.

## Manifest extensions

The Python runtime is selected by the `runtime` field in `manifest.json`. The shared manifest schema is described in `spec/cs.function.script.v1.json`, and the control plane checks a manifest with `Manifest.Validate` in `internal/domain/manifest.go`; the `runtime` field must name a known runtime, and the server runs `cs-python` functions because `cmd/cs-server/runtimes.go` wires the adapter (`python.New`) into the registry of runtimes that the invoker and the function processes build. A minimal cs-python manifest looks like this:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-python",
  "entry": "function.py",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": ["recon:"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["jobs.recon.*"] },
    "http":  { "allowHosts": ["api.example.com"], "timeoutMs": 1500 }
  }
}
```

The `entry` field should be `function.py`; nothing enforces it, but the adapter looks for that filename in the extracted bundle and returns `BundleError: bundle missing function.py` if it is absent. The `handler` field is `"default"` for parity with cs-js; it is recorded in the manifest for forward compatibility with the embedded adapter (which will use it to pick the dispatch symbol) but is not consulted at execution time in v0.1.

The `limits` block carries the same three fields as every other runtime — `timeoutMs`, `memoryMb`, `maxConcurrency`. The Python adapter enforces `timeoutMs` directly through `context.WithTimeout`; `memoryMb` (as the version's `memory_mb`) is a limit on the size of the interpreter's data on Linux and is not enforced on other systems (see [Process isolation](#process-isolation)); and `maxConcurrency` is enforced by the invoker the same way it is for cs-js: invocations beyond the limit wait in line. See [Capacity and Limits](Operators-Capacity-and-Limits) for the full table.

The `capabilities` block is recorded in the manifest and validated at publish time, but in v0.1 the gates it documents are **not** enforced by the cs-python adapter — there is no in-process host bridge yet to consult them. Setting `capabilities.kv.prefixes = ["recon:"]` declares the intended access policy for the function, but in v0.1 the function has no `cs.kv.get` to call in the first place. The capability block is preserved across the runtime swap so that publishing a manifest today with the correct capability shape means the same bundle continues to work, with stronger enforcement, once the embedded adapter ships. See [Concepts Capabilities and Isolation](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

A side-by-side comparison of manifest fields between cs-js and cs-python clarifies what changes and what stays the same:

| Field | cs-js value | cs-python value | Notes |
| --- | --- | --- | --- |
| `schema` | `"cs.function.script.v1"` | `"cs.function.script.v1"` | Same schema document. |
| `runtime` | `"cs-js"` | `"cs-python"` | Selects the registered adapter. |
| `entry` | `"function.js"` | `"function.py"` | Filename pinned per runtime. |
| `handler` | `"default"` | `"default"` | Reserved; not consulted in v0.1 cs-python. |
| `limits.timeoutMs` | enforced | enforced | Same enforcement (SIGKILL on deadline). |
| `limits.memoryMb` | enforced in a function process | enforced on Linux (`RLIMIT_DATA`) | cs-js has no limit with `isolation.mode: none`; cs-python has none outside Linux. |
| `limits.maxConcurrency` | enforced | enforced | A semaphore in the invoker, runtime-independent. |
| `capabilities.kv` | enforced in-process | declared, not enforced | Gate lands with embedded adapter. |
| `capabilities.codeq` | enforced in-process | declared, not enforced | Gate lands with embedded adapter. |
| `capabilities.http` | enforced in-process | declared, not enforced | The audit hook refuses every socket, `urllib` included: no outbound network at all. |

The pattern is consistent across the table: every cs-python value is identical to its cs-js counterpart at the schema layer; the only differences are in which runtime enforces which gate in v0.1. Publishing the same manifest shape under both runtimes is supported and recommended — it keeps the published artifact comparable across runtimes and ready for the embedded adapter swap.

## Process isolation

Every activation gets its own `python3` process and its own temporary directory. The runner calls `os.MkdirTemp("", "cs-py-")` to allocate a directory rooted at `os.TempDir()`, extracts the bundle's files into the scratch dir there, writes the audit bootstrap (`__cs_audit.py`) next to them, and removes the directory when `Execute` returns. Two concurrent activations cannot see each other's bytes — they live in separate directories and separate processes, and on Linux in separate namespaces.

On Linux, with `cs_invoker_pool.isolation.python: namespaces` (the default), the interpreter runs in namespaces of its own. Go starts a process in new namespaces but runs no code of the caller in it before the program it starts, so the runner starts the server's own program again in new user, mount, PID, network, IPC and UTS namespaces, with `SOUS_PYTHON_SANDBOX` in its environment; `cs-server` calls `python.RunIfSandbox` first thing in `main`, and such a process builds the interpreter's view of the system and then becomes the interpreter (`sandbox_linux.go` and `sandbox_setup_linux.go`). In that view:

- the root holds, read-only, `/usr`, `/bin`, `/sbin`, the `/lib` directories, the cache of the dynamic linker, the time zone and, for an interpreter installed outside them, its installation; the devices `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/random` and `/dev/urandom`; and the scratch dir, at `/work` and at `/tmp`, where nothing can be run as a program or loaded as a library;
- the interpreter is the first process of its PID namespace and sees no other; its `/proc` is that of its namespace, or, where the container's `/proc` hides some of its files and the kernel refuses a new one, a `/proc` with only its own `/proc/self/statm`, which its memory limit is computed from;
- its network namespace has only a loopback of its own, which is down;
- it is user and group 1000, without any capability, and cannot gain one; outside its namespaces it is the server's user, or `nobody` when the server runs as root;
- its host name is `cs-python`.

Where the kernel or the container's policy refuses the namespaces, the function fails with error type `IsolationUnavailable` and its code does not run; with `cs_invoker_pool.isolation.python: none`, or on a system other than Linux, the interpreter runs as the user of the process that started it, with its view of the host. [Security](Operators-Security#the-runtimes) says what the namespaces need and what `none` gives up. Process state never persists across invocations: a global initialised in one activation is gone when the next activation starts, because the second activation runs in a brand-new Python interpreter. That holds also when the invoker keeps the function's process for the next invocation of the same version: the function process is kept, the interpreter is not.

The subprocess is spawned with the `-I` and `-S` interpreter flags. `-I` turns on "isolated mode," which tells CPython to ignore every `PYTHON*` environment variable and to skip the user site-packages directory; `-S` suppresses the implicit `import site`, which would otherwise pull in arbitrary path hooks from the system's `sitecustomize.py`. Together these flags ensure that the child only loads modules from the bundle's scratch dir and from CPython's frozen standard library — operator-installed site-packages are invisible to the child even if `python3` was installed with a noisy site config.

The process environment is scrubbed. The `childEnv` helper in `internal/runtime/python/interpreter.go` builds an explicit whitelist: `PATH` (so the dynamic linker can resolve libpython and libc), `TMPDIR` (pointed at the activation scratch dir so the child's own temp files do not leak), `LANG=C.UTF-8`, `LC_ALL=C.UTF-8` (deterministic text encoding), `PYTHONDONTWRITEBYTECODE=1` (no `.pyc` writes — there is nowhere to persist them anyway), `PYTHONUNBUFFERED=1` (so stderr log lines arrive in real time and a SIGKILL does not lose the last few prints), and `CS_RUNTIME=cs-python` (a sentinel so user code can tell which runtime it is executing under; cs-js has no counterpart). Nothing else is forwarded: the invoker's secret env from E6.01 is **never** exposed via process env in v0.1, because surfacing the operator's secret map through `os.environ` would defeat the point of having a secret store at all.

Wall-time enforcement uses Go's `context.WithTimeout`. The runner computes the deadline from `request.DeadlineMS` (or falls back to `manifest.Limits.TimeoutMS` if no deadline is set), wraps the parent context in `context.WithTimeout`, and hands the wrapped context to `exec.CommandContext`. When the deadline fires, the context is cancelled, and `exec.CommandContext` sends SIGKILL to the child. The runner detects this branch by checking `errors.Is(runCtx.Err(), context.DeadlineExceeded)` and returns `Status: "timeout"` with `ResolvedCode: CS_RUNTIME_TIMEOUT`. SIGKILL is unblockable — a runaway `time.sleep(5)` or a `while True: pass` loop dies immediately rather than waiting on a cooperative signal.

Before the audit hook and before any code of the function, the interpreter puts limits on its own process (`limitsSource` in `internal/runtime/python/host.go`), which the operating system enforces from then on, in both isolation modes:

- **Processor time.** `RLIMIT_CPU` is the time left until the deadline, rounded up to whole seconds, plus 1 second. Wall time ends an ordinary function first. A function that keeps several threads busy, with code that releases the interpreter lock such as `hashlib`, can use processor time faster than wall time and reaches the limit before its timeout; the system then ends the interpreter, and the activation fails with error type `CPULimitExceeded` and the message `the function used more than N seconds of processor time`. This works on Linux and macOS.
- **Memory, on Linux.** `RLIMIT_DATA` is what the interpreter holds at that point plus the version's `memory_mb`. An allocation beyond it fails, which Python raises as `MemoryError`. A function that does not handle it fails with error type `MemoryLimitExceeded` and the message `the function used more memory than its limit of N MB`, and the HTTP gateway answers `500 CS_RUNTIME_MEMORY_LIMIT`; a function that handles it goes on. Other systems, macOS among them, have no such limit for a process to put on itself, and there the memory of a cs-python function is not limited.
- **File size.** `RLIMIT_FSIZE` is the version's `memory_mb`: no file the function writes grows beyond it. A file in a filesystem kept in memory, such as `/dev/shm`, would otherwise hold memory that `RLIMIT_DATA` does not count. A write beyond the limit fails with `OSError` (`EFBIG`).
- **No core files.** `RLIMIT_CORE` is 0, so a crashing interpreter writes none of the function's data to disk.

The limits are hard limits, which a process without privileges cannot raise again, and the audit hook refuses `resource.setrlimit` and `resource.prlimit` with `CS_RUNTIME_CAPABILITY_DENIED`. If a limit cannot be set, the interpreter stops before any code of the function runs.

The interpreter is a process apart from the function process that started it, so the memory guard of that process does not count the interpreter's memory: on Linux `RLIMIT_DATA` is the only memory limit of a cs-python function. On Linux the interpreter also ends when the process that started it ends, however that happens.

A function that runs out of memory is recognized by the end of what Python printed: a traceback whose last line is `MemoryError`, or, when there was no memory left to print one, the line Python prints in its place. Only on Linux; elsewhere a `MemoryError` comes from the machine and is reported as error type `Exception`.

The same mechanism stops a function whose caller went away. When the client of a synchronous invocation disconnects, the parent context is cancelled and `exec.CommandContext` kills the child at once, without waiting for the deadline. Because the context did not reach its deadline, the runner does not report a timeout: the activation is recorded as an ordinary failure, `Status: "error"` with `Error.Type: "Exception"`. The error type `Canceled` that cs-js records for this case is not produced by the cs-python adapter. A request to the HTTP gateway that carries an `Idempotency-Key` is the exception: it runs to its end even when its client disconnects.

The `TestRunnerTimeoutEnforced` test in `internal/runtime/python/runner_test.go` pins the wall-time behaviour: a handler that sleeps 5 seconds under a 250 ms manifest budget returns `Status: "timeout"` with `ResolvedCode: CS_RUNTIME_TIMEOUT`, and the total wall clock for the call sits well under three seconds — long before the sleep would naturally complete. Operators reading activation records should treat a `"timeout"` status as the platform working exactly as documented: a budget was set, the budget elapsed, the kernel killed the process, and the operator sees a clean record with no resource leak.

Filesystem isolation comes from the mount namespace. `os.system`, `subprocess.Popen`, and friends are denied, so the function cannot shell out to a separate writer, and the child has no `HOME`, no `XDG_*` paths, and no `TMPDIR` that points outside the scratch dir. A function that wants to spill intermediate state to disk during its run can use `tempfile.NamedTemporaryFile()` and trust that the bytes will be cleaned up when the activation returns. The audit hook does not watch `open()`; on Linux the interpreter's root is what limits what it opens: the scratch dir, writable, and the system files `python3` starts from, read-only. The scratch dirs of other activations, the server's configuration and the rest of the host are not in it. With `cs_invoker_pool.isolation.python: none`, or on a system other than Linux, there is no such root: the child can read and write every file that the operating-system user running the invoker can, the scratch dirs of other activations among them.

## Error propagation

Failures surface on `ExecutionOutput.Error` with a typed message and on `ExecutionOutput.ResolvedCode` with a stable error code from `internal/errors`. The runner classifies every outcome in `Execute` at `internal/runtime/python/runner.go`:

- A successful activation that emits a parseable `FunctionResponse` produces `Status: "success"`, `Error: nil`, `ResolvedCode: ""`.
- A wall-time deadline produces `Status: "timeout"`, `Error.Type: "Timeout"`, `ResolvedCode: CS_RUNTIME_TIMEOUT`.
- A caller that stopped waiting kills the child before the deadline and falls into the non-zero-exit branch below: `Status: "error"`, `Error.Type: "Exception"`.
- A non-zero exit (any unhandled Python exception, including `SystemExit(non-zero)`, or a kill by the kernel's out-of-memory killer) produces `Status: "error"`, `Error.Type: "Exception"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`. The `Error.Message` is the **tail** of stderr, capped at `maxErrorBytes` (default 64 KiB). For an unhandled exception the tail contains the Python traceback, so operators see the file, line, and exception class without having to fetch the full activation log separately.
- A `MemoryError` that the function does not handle — on Linux, an allocation beyond the memory limit — produces `Status: "error"`, `Error.Type: "MemoryLimitExceeded"`, `ResolvedCode: CS_RUNTIME_MEMORY_LIMIT`, and the message `the function used more memory than its limit of N MB`. The classifier looks for `MemoryError` in the last 4 KiB of stderr, because an interpreter without memory cannot always print a whole traceback.
- An interpreter that the system ended at its limit of processor time produces `Status: "error"`, `Error.Type: "CPULimitExceeded"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, and the message `the function used more than N seconds of processor time`.
- An audit-hook denial that ends the function produces `Status: "error"`, `Error.Type: "CapabilityDenied"`, `ResolvedCode: CS_RUNTIME_CAPABILITY_DENIED`. The hook raises `cs.CapabilityDenied`, a `PermissionError`; when one reaches the bootstrap unhandled, the bootstrap prints the traceback and ends the interpreter with exit code 77, which is how the runner knows (`runSource` in `runner.go`). What the function writes to stderr does not count, nor does a denial it caught before it failed for another reason. A function that exits with 77 itself is classified the same way. See [Error Codes](Reference-Error-Codes).
- An interpreter that is to run in namespaces of its own on a system whose kernel or container policy refuses them produces `Status: "error"`, `Error.Type: "IsolationUnavailable"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, and a message that says what was refused. The function's code does not run.
- A missing `python3` binary on the host produces `Status: "error"`, `Error.Type: "RuntimeUnavailable"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`. The runner checks `exec.LookPath(python3)` before spawning anything, so the failure is fast and the operator gets a clear "python3 not on PATH" message rather than a cryptic exec error.
- A bundle that does not contain `function.py` produces `Status: "error"`, `Error.Type: "BundleError"`, `ResolvedCode: CS_VALIDATION_MANIFEST_INVALID`. A bundle with a malformed `manifest.json` produces the same `ResolvedCode` with `Error.Type: "ManifestError"`.
- A last line of stdout that is not JSON produces `Status: "error"`, `Error.Type: "ResponseDecodeError"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`. This is the branch the operator sees when the child crashed before printing anything coherent — for example, a `SyntaxError` at import time.
- JSON that breaks the response rule (a status out of range, a `body` that is not a string, a header that is not a string) produces `Status: "error"`, `Error.Type: "ValidationError"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`.

Truncation is independent of error classification. The runner reads up to four times `maxResultBytes` (default 256 KiB) of stdout. When the response it parses there takes more than `maxResultBytes` encoded as JSON, the end of its body is cut until it fits, as in every runtime (`runtime.CapResult`), the runner sets `ExecutionOutput.Truncated = true`, and the invoker stamps `X-CS-Truncated: response` on the result's headers. The cap is on the encoding, so a body that fits on stdout but grows when it is encoded, such as one full of `<`, is cut too. A stdout longer than four times the cap cannot be read whole, and the invocation usually fails with `ResponseDecodeError`. When stderr exceeds `maxLogBytes` (default 1 MiB) the logs are dropped at the tail and `Truncated` is set; the activation still completes successfully.

The full error table for cs-python in v0.1 is:

| Outcome | `Status` | `Error.Type` | `ResolvedCode` |
| --- | --- | --- | --- |
| Successful response | `success` | (none) | `""` |
| Wall-time deadline fired | `timeout` | `Timeout` | `CS_RUNTIME_TIMEOUT` |
| Caller stopped waiting | `error` | `Exception` | `CS_RUNTIME_EXCEPTION` |
| `python3` not on PATH | `error` | `RuntimeUnavailable` | `CS_RUNTIME_EXCEPTION` |
| Namespaces refused (Linux, `isolation.python: namespaces`) | `error` | `IsolationUnavailable` | `CS_RUNTIME_EXCEPTION` |
| Bundle missing `function.py` | `error` | `BundleError` | `CS_VALIDATION_MANIFEST_INVALID` |
| Manifest malformed | `error` | `ManifestError` | `CS_VALIDATION_MANIFEST_INVALID` |
| Bundle path traversal | `error` | `TempDirError` | `CS_RUNTIME_EXCEPTION` |
| Audit hook denial | `error` | `CapabilityDenied` | `CS_RUNTIME_CAPABILITY_DENIED` |
| Unhandled `MemoryError` (memory limit, Linux) | `error` | `MemoryLimitExceeded` | `CS_RUNTIME_MEMORY_LIMIT` |
| Processor-time limit of the interpreter | `error` | `CPULimitExceeded` | `CS_RUNTIME_EXCEPTION` |
| Any other non-zero exit | `error` | `Exception` | `CS_RUNTIME_EXCEPTION` |
| stdout not JSON | `error` | `ResponseDecodeError` | `CS_RUNTIME_EXCEPTION` |
| stdout fails shape validation | `error` | `ValidationError` | `CS_RUNTIME_EXCEPTION` |
| Function process ended without an answer | `error`, or `timeout` for `Timeout` | `RuntimeCrashed`, `CPULimitExceeded`, `Canceled` or `Timeout` | `CS_RUNTIME_EXCEPTION`, or `CS_RUNTIME_TIMEOUT` for `Timeout` |

The last row comes from the invoker, not from the adapter: it applies when the function process around the interpreter ends without an answer (see [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function)). The HTTP gateway answers a failure with `504 CS_RUNTIME_TIMEOUT` for status `timeout`, `500 CS_RUNTIME_MEMORY_LIMIT` for `MemoryLimitExceeded`, and `500 CS_RUNTIME_EXCEPTION` for the rest. The values of the version's secrets are replaced by `[redacted]` in the log and the error before the activation is recorded, if the function printed them.

The classifier in `Execute` is intentionally narrow — it picks `CapabilityDenied` only when the interpreter ended with the exit code of an unhandled denial, `MemoryLimitExceeded` when the tail contains `MemoryError`, `CPULimitExceeded` when the interpreter used up its processor time, and falls through to the generic `Exception` for everything else. A handler that catches its own exceptions and prints a normal envelope produces `success` even if it logged the exception text to stderr; only an actual non-zero exit code triggers the error path.

## Performance characteristics

The dominant cost of a cs-python activation is the CPython interpreter cold start. Every invocation forks a new `python3` process, the kernel loads `libpython3.so`, CPython runs its startup sequence (parser init, builtins, codec registry), and only then does the bootstrap install the audit hook and `exec()` the user bundle. It is paid by every activation, and it is larger on a cold node or under memory pressure. There is **no warm pool** in v0.1: the runner never reuses a child across activations, and there is no shared scratch dir or daemon process to amortise the cost. The runtime is intentionally simple in this release so the implementation surface stays small while the rest of the platform stabilises.

Steady-state throughput, by contrast, is excellent. Once the interpreter is up, CPython itself is fast, every activation runs in a process of its own, and the kernel handles fanout naturally — N concurrent activations are N independent processes that the operating system distributes across cores without any GIL contention between them. For workloads where each activation does a meaningful amount of computation (a JSON parse plus a transform over a sizeable event), the per-activation overhead disappears into the noise.

When choosing between runtimes for a new function, the rule of thumb is:

- **cs-js** when the function is small, latency-sensitive, and can be expressed in JavaScript. cs-js runs on goja, a JavaScript interpreter written in Go; it has the lowest cold start of the three runtimes, the richest in-process host surface (`cs.kv`, `cs.codeq`, `cs.http`, `cs.env`), and enforces the manifest's capabilities on every host call.
- **cs-python** when the function relies on Python idioms or libraries that have no JavaScript equivalent — pandas-style data shaping, scientific code, or porting an existing Python codebase verbatim. Cold start is higher than cs-js, there is no host surface beyond logging in v0.1, and the capabilities are not enforced, but ergonomic fit can outweigh those costs for data-heavy or analytical workloads whose code the operator trusts.
- **cs-wasm** when the function is performance-critical, the publisher controls the toolchain, or the supply chain matters enough to want a deterministic binary. cs-wasm runs on wazero; a module reaches the host only through the `env` imports the runtime registers (WASI is not registered), and the runtime caps its linear memory. See [Runtime cs-js](Creating-Functions-JavaScript) and [Runtime cs-wasm](Creating-Functions-WebAssembly) for the comparable contracts.

The decision is not binary: a workload that starts in cs-python because the publisher needed a particular library can migrate to cs-js once the library dependency is gone, without changing the manifest's `capabilities`, `limits`, or trigger configuration. Likewise, a workload that prototypes in cs-js can move to cs-wasm when the publisher is ready to commit to a toolchain. The runtime is one field on the manifest; everything else — naming, versioning, alias promotion, capability declaration, trigger binding — is runtime-independent. This is by design: the platform exists so that the choice of language is not also a choice of operational model.

A second consideration is **observability parity**. The activation record shape is the same across runtimes: `Status`, `Result`, `Error`, `Logs`, `DurationMS`, `Truncated`. The same dashboards, alerting rules, and trace correlation IDs work for a cs-python activation as for a cs-js or cs-wasm activation. Operators do not need a separate "Python pipeline" — the runtime is invisible at the [Observability](Operators-Observability) layer.

## Python version and dependencies

The cs-python adapter does not pin a specific Python minor version. It resolves `python3` from the invoker host's `PATH` at every invocation via `exec.LookPath`, which gives the operator the option to swap the binary on a running pod without restarting the invoker. In practice the runtime requires CPython 3.8 or newer: the audit hook relies on `sys.addaudithook`, which landed in 3.8, and the bootstrap source in `internal/runtime/python/host.go` uses 3.x-only syntax (set literals with frozenset, f-strings would also work if the bootstrap chose to use them). Operators deploying the invoker should treat `python3` on the container image the same way they treat any other runtime dependency: pin it, audit it, and rebuild when the upstream interpreter ships a security release.

Third-party dependencies in v0.1 are stdlib-only by default. The `-I -S` flags scrub `PYTHONPATH` and skip the user site-packages, so a `pip install requests` on the host **does not** make `requests` importable inside the activation. If the function needs more than the standard library, the publisher must vendor the dependency into the bundle: `function.py` plus any pure-Python modules it imports, all shipped under the canonical tar at publish time. `cs publish` sends `manifest.json`, `function.py` and the files that the manifest's `imports` name by path, so a draft with vendored modules that no import names is uploaded through the [REST API](Developers-REST-API), whose `files` map takes any file of the bundle, and `cs fn test` does not see the `vendor/` directory either. The control plane treats the bundle as opaque bytes; whatever Python imports the bundle resolves come exclusively from the extracted scratch dir, plus CPython's frozen stdlib.

Native-extension dependencies (anything that ships a `.so`) are not supported in v0.1. The audit hook denies `ctypes.dlopen` and `ctypes.LoadLibrary`, and even without that gate the scratch dir is removed between activations so a wheel containing a compiled extension would re-fault its loader on every invocation. Pure-Python wheels are the supported path; the embedded-CPython adapter will revisit the dependency story (likely with a per-tenant cached venv) when it lands. See [Managing Functions Packages](Managing-Functions-Packages) for the bundle layout conventions and the recommended vendoring approach.

A typical vendored bundle layout looks like this:

```
function.py
manifest.json
vendor/
  isodate/
    __init__.py
    isodates.py
    ...
  pyjwt/
    __init__.py
    algorithms.py
    ...
```

The publisher prepends `vendor/` to `sys.path` from inside `function.py` before importing the bundled dependencies:

```python
import sys, os
sys.path.insert(0, os.path.join(os.getcwd(), "vendor"))

import isodate, jwt   # noqa: E402
```

The runtime sets the child's working directory to the scratch dir (`/work` in its namespaces on Linux), so `os.getcwd()` reliably points at the extracted bundle root. This pattern avoids any reliance on `PYTHONPATH` — which the `-I` flag scrubs from the environment — and keeps the import surface explicit and auditable.

## Capability enforcement

The capability model on the manifest is identical to cs-js: an allowlist of KV prefixes and operations, an allowlist of codeQ publish topics, an allowlist of HTTP egress hosts with a per-call timeout cap. The control plane validates this block at publish time (`Manifest.Validate` in `internal/domain/manifest.go`). The shape of the enforcement differs from cs-js, however, because v0.1 does not yet have a Python-side host bridge.

In v0.1 the cs-python adapter enforces a **best-effort denylist** through a `sys.addaudithook` installed by the bootstrap in `internal/runtime/python/host.go`. The hook fires for every audit event CPython emits and raises `cs.CapabilityDenied("CS_RUNTIME_CAPABILITY_DENIED: cs-python blocks event %r")`, a subclass of `PermissionError`, when the event name appears in a small frozenset of dangerous gadgets:

- Process spawn and exec: `os.system`, `subprocess.Popen`, `os.exec*`, `os.fork`, `os.forkpty`, `os.posix_spawn`, `os.posix_spawnp`.
- Raw sockets: `socket.__new__` (covers `socket.socket()` constructors), `socket.bind`, `socket.connect`.
- Dynamic native loading: `ctypes.dlopen`, `ctypes.LoadLibrary`, `ctypes.cdll.LoadLibrary`.
- Arbitrary memory access: `ctypes.addressof`.
- Lifting the limits of the process: `resource.setrlimit`, `resource.prlimit`.
- Signals to any process, the server and other functions among them: `os.kill`, `os.killpg`, `signal.pthread_kill`.
- Shared memory, which the memory limit does not count: `mmap.__new__`.

A denial that ends the function maps to `ResolvedCode: CS_RUNTIME_CAPABILITY_DENIED`. The hook is **defence in depth, not a hermetic sandbox** — the package doc on `runner.go` is explicit: a determined adversary inside the Python interpreter can usually defeat an in-process audit hook through native-module loading or by rebinding `sys.audit`. On Linux the namespaces of the interpreter, not the hook, are what keeps a function from the host's files, its processes and its network (see [Process isolation](#process-isolation)). Operators who need more can add a seccomp profile that denies the same syscalls the audit hook denies in-process, and per-activation containers (gVisor, Firecracker, or a similar boundary) for high-risk tenants. The full capability model — `cs.kv.*` prefix and op enforcement, `cs.codeq.publish` topic enforcement, `cs.http.fetch` host allowlist with private-IP block — ships with the embedded-CPython adapter, where capability checks happen on the Go side of an FFI boundary that user code cannot inspect or rebind. See [Security](Operators-Security) for the platform threat model.

The socket rule reaches further than raw sockets. CPython raises the `socket.__new__` audit event whenever any code creates a socket, and `urllib`, `http.client` and every other network library create theirs through `socket.socket`. So `urllib.request.urlopen("https://api.example.com/...")` fails too, with `URLError: <urlopen error CS_RUNTIME_CAPABILITY_DENIED: cs-python blocks event 'socket.__new__'>`: a cs-python function has no network access at all in v0.1, whatever `capabilities.http.allowHosts` says. The manifest's `capabilities.http` block documents the intended policy and will become the gate when the embedded adapter ships `cs.http.fetch`. On Linux the interpreter's network namespace has nothing to reach in any case. What the hook does not stop, the filesystem, the mount namespace does (see [Process isolation](#process-isolation)).

A short audit-hook walkthrough makes the gate easier to reason about:

```python
# Allowed: import os, json, time, base64, hashlib, ... (stdlib)
import os, sys, json, hashlib
print(os.getcwd(), file=sys.stderr)               # OK
digest = hashlib.sha256(b"abc").hexdigest()       # OK

# Denied: urllib creates a socket, which triggers sys.audit("socket.__new__", ...).
import urllib.request
urllib.request.urlopen("https://api.example.com/health", timeout=2)  # raises URLError(... CS_RUNTIME_CAPABILITY_DENIED ...)

# Denied: subprocess.Popen triggers sys.audit("subprocess.Popen", ...).
import subprocess
subprocess.Popen(["/bin/echo", "hi"])             # raises cs.CapabilityDenied("CS_RUNTIME_CAPABILITY_DENIED ...")

# Denied: raw socket() triggers sys.audit("socket.__new__", ...).
import socket
s = socket.socket()                               # raises PermissionError(...)

# Denied: ctypes.CDLL triggers sys.audit("ctypes.dlopen", ...).
import ctypes
ctypes.CDLL("libc.so.6")                          # raises PermissionError(...)
```

The audit-hook source is small enough to read in one sitting (`internal/runtime/python/host.go`), and `TestRunnerBannedSubprocessDenied` in `runner_test.go` pins the denial behaviour on every CI run. Operators auditing what cs-python can and cannot do can rely on the test as a living specification: any change that loosens the denylist must update the test, and any change that tightens it must update this page.

## Worked example

The example below shows the shape a real reconciliation handler would take if the embedded adapter were already wired up — read state, call an external service, write state back, return a summary. In v0.1 there is nothing to replace the `cs.kv` and `cs.http` calls with, because the audit hook refuses the network too; a version that runs today follows it.

```python
import json, sys

req   = json.load(sys.stdin)
event = req["event"]
ctx   = req["ctx"]

# In v0.1 the cs.* host surface is not wired in; this block illustrates
# the shape a function will take once the embedded-CPython adapter
# lands. The bridge functions below are placeholders that document the
# intended capability calls.

def reconcile(account_id):
    cs_log("info", f"reconcile start account={account_id}")

    # Read the last-known balance from KV (capabilities.kv.prefixes
    # must include "recon:" in the manifest).
    last_raw = cs_kv_get(f"recon:{account_id}:last_balance")
    last     = json.loads(last_raw) if last_raw else {"balance": 0, "version": 0}

    # Call the bank statements API (capabilities.http.allowHosts must
    # include "api.example.com" in the manifest).
    res = cs_http_fetch(
        f"https://api.example.com/accounts/{account_id}/statements/latest",
        method="GET",
        headers={"x-cs-parent-activation": ctx["activation_id"]},
        timeoutMs=1500,
    )
    if res["status"] != 200:
        cs_log("warn", f"statement fetch non-200 status={res['status']}")
        return {"statusCode": 502, "body": "upstream unavailable"}

    statement = json.loads(res["body"])
    delta     = statement["closing_balance"] - last["balance"]

    # Write the new balance back to KV (capabilities.kv.ops must
    # include "set").
    cs_kv_set(
        f"recon:{account_id}:last_balance",
        json.dumps({"balance": statement["closing_balance"], "version": last["version"] + 1}),
        ttlSeconds=86400,
    )
    cs_log("info", f"reconcile done account={account_id} delta={delta}")

    return {
        "account_id":  account_id,
        "delta":       delta,
        "new_balance": statement["closing_balance"],
        "version":     last["version"] + 1,
    }

summary = reconcile(event["account_id"])
print(json.dumps({"statusCode": 200, "body": json.dumps(summary)}))
```

The handler reads its event payload, calls a helper that walks the reconciliation flow, and prints a `FunctionResponse` envelope on its final line. The `cs_log` calls produce one log entry each in the activation record; the `cs_kv_*` and `cs_http_fetch` calls would be gated by the manifest capability block once the embedded adapter wires them in; the return value carries the activation summary back to the caller. Neither `cs_kv_get`, `cs_kv_set` nor `cs_http_fetch` exists in v0.1 (only `cs_log` does), and the audit hook refuses every socket, `urllib` included, so this handler cannot run today: a v0.1 cs-python function can neither keep state nor call another service.

What fits v0.1 is the computation in the middle. The rewrite below takes everything it needs in its event — the last known state and the closing balance, which the caller fetched — and returns the new state for the caller to store:

```python
import json, sys


def reconcile(account_id, last, closing_balance):
    cs_log("info", "reconcile start account=%s" % account_id)
    delta = closing_balance - last["balance"]
    new_state = {"balance": closing_balance, "version": last["version"] + 1}
    cs_log("info", "reconcile done account=%s delta=%d" % (account_id, delta))
    return {
        "account_id": account_id,
        "delta":      delta,
        "state":      new_state,
    }


def _main():
    event = json.load(sys.stdin)["event"]
    last = event.get("last_state") or {"balance": 0, "version": 0}
    summary = reconcile(event["account_id"], last, event["closing_balance"])
    print(json.dumps({"statusCode": 200, "body": json.dumps(summary)}))


if __name__ == "__main__":
    _main()
```

With the event `{"account_id":"acc_1","closing_balance":1500,"last_state":{"balance":1000,"version":3}}`, `cs fn test --event` prints status `success`, the body `{"account_id": "acc_1", "delta": 500, "state": {"balance": 1500, "version": 4}}` and two log lines. The side effects — reading the statement, storing the state — stay with the caller, which can be a cs-js function that has `cs.kv` and `cs.http.fetch`. The function fits comfortably in the default 256 KiB result cap and the 1 MiB log cap, and the audit hook lets every line of it through because its only side effect is writing to stderr.

## Limitations and roadmap

The cs-python adapter ships intentionally narrow in v0.1. The known limitations and the work staged to address them are:

- **Cold start.** Forking a fresh CPython on every activation is the dominant cost. The embedded-CPython adapter will keep a warm pool of pre-initialised interpreters and reuse them across activations, bringing cs-python latency closer to cs-js for short handlers. The current adapter exists because shipping the embedded path required a build-time dependency on `libpython` that would block CI for every Go-only contributor; the trade-off keeps the runtime working everywhere `python3` is on PATH today.
- **In-process capability gates.** The `sys.addaudithook` denylist in `internal/runtime/python/host.go` is best-effort. The embedded adapter replaces it with FFI-boundary enforcement where capability decisions live on the Go side and the guest cannot inspect or rebind them.
- **No `cs.*` host surface in Python.** The cs-js host APIs (`cs.kv`, `cs.codeq`, `cs.http`, `cs.env`, `cs.invoke`) are not exposed to Python activations in v0.1, and the audit hook refuses every socket, so there is no network either. The [host contract](Reference-Host-Contract#host-calls) lists every host call and marks the ones `cs-python@1` does not offer yet: all but `cs_log`. Functions that need state, codeQ publish or outbound calls should pick cs-js for now, or leave those side effects to a cs-js caller. The bridge will adapt the same host the other runtimes adapt (`runtime.Host`), behind the same allowlists.
- **No native extensions.** Pure-Python wheels can be vendored into the bundle; C extensions and any `.so`-loading dependency are denied by the audit hook, on Linux the scratch dir is mounted so that nothing in it can be loaded as a library, and they would not survive the activation-scoped scratch dir anyway. The embedded adapter will revisit per-tenant venvs and cached extension loading.
- **Memory cap on Linux only.** On Linux the interpreter limits its data to the version's `memory_mb` (`RLIMIT_DATA`, see [Process isolation](#process-isolation)). Other systems have no such limit for a process to put on itself, and there a cs-python function's memory is not limited.
- **No workflow handlers.** Python is **not** a supported runtime for workflow / DecisionTask handlers in v0.1; the workflow scheduler (E8.01, see commit `c068027`) routes only to cs-js workers today. Workflow support across runtimes is staged but not committed for the cs-python embedded follow-up — the workflow contract requires a different host surface (activity scheduling, history replay) that is independent of the script-runtime work tracked here.
- **No warm pool.** Every activation is a fresh process, full stop. Pooling waits for the embedded adapter.

When the embedded adapter lands, the manifest contract, the registry wiring, the bundle layout, every published function bundle, and every test fixture continue to work without modification; only the implementation of `Runner.Execute` is replaced. The intent of the v0.1 surface is to be a stable contract that lets agents start writing Python today while the production runtime is built underneath them.

The follow-up sequence is staged so that each step is independently shippable:

1. **Embedded interpreter wiring.** Build a CPython-embed adapter under a build tag so contributors without `libpython` headers continue to build. Add a registry entry that prefers the embedded adapter when available and falls back to the subprocess body when the build tag is off.
2. **In-process host bridge.** Replace the stdout pipe with a Go-side bridge object the embedded interpreter calls into. The bridge enforces capability gates on the Go side; the Python guest sees only the helper surface.
3. **`cs.kv` and `cs.codeq` helpers.** Bind the bridge methods into a `cs` module installed in the interpreter's `__builtins__` so user code calls `cs.kv.get("recon:123")` rather than `_http_get(...)`. The manifest's `capabilities.kv.prefixes` and `capabilities.kv.ops` become hard gates at this step.
4. **`cs.http.fetch` helper.** Bind a host bridge that enforces `capabilities.http.allowHosts`, the private-IP block, and the per-call timeout cap. Inject `x-cs-parent-activation` automatically.
5. **`cs.env` helper.** Surface the invoker's secret env (E6.01) to user code through a typed accessor that never routes the secret material through process env.
6. **Warm pool.** Keep a small pool of pre-initialised interpreters per invoker process. Reset interpreter state between activations rather than tearing the interpreter down.
7. **Per-activation memory cap.** Shipped for Linux: the interpreter limits its data (`RLIMIT_DATA`) to the version's `memory_mb` before the handler runs.

Each step is small enough to ship behind a feature flag and big enough to be observable as a separate performance and security improvement on the activation record. The order matters: in-process gates have to land before `cs.*` helpers can be exposed safely, and the warm pool only makes sense once the gates are FFI-side rather than interpreter-side. None of these steps requires a manifest change; the cs-python contract documented above is stable from v0.1 onwards.

## Local development parity

The cs-python adapter is the same code path in its tests and in the cluster: `internal/runtime/python.Runner` is what the Go test suite drives and what the invoker uses to execute a published activation. The runner discovers `python3` from PATH (`exec.LookPath` at every invocation), installs the `__cs_audit.py` bootstrap, scrubs the environment, and applies the wall-time deadline in both places.

The `cs` CLI covers Python bundles as it does the other runtimes. `cs fn init <dir> --runtime python` writes a function with `function.py` and `cs_python.pyi`, and `cs fn create <name> --runtime python` creates it with `function.py` as its entry. `cs fn test <dir>` and `cs publish <name> <dir>` read `manifest.json` and, because the manifest says `cs-python`, `function.py` from the directory; only those files go into the bundle, so a `vendor/` directory next to them is not uploaded (see [Python version and dependencies](#python-version-and-dependencies)). `cs fn test` runs the bundle through the same `python.Runner`, with the same isolation flags, audit hook, scrubbed environment and resource limits, but without the namespaces of an invoker: it runs the developer's own code, as the developer, under the deadline of the manifest's `limits.timeoutMs` (3 seconds without one), as tenant `local` and namespace `local`. The runner hands the KV and codeQ providers to nobody in v0.1, so the CLI's in-memory `cs.kv` and silent `cs.codeq.publish` make no difference to a Python function. The CLI needs `python3` on the `PATH` of the machine it runs on.

Because the handler contract is "one JSON document on stdin, one on stdout", a handler can also be exercised on a workstation without the CLI by feeding it the request document directly:

```bash
echo '{"event":{"account_id":"123"},"ctx":{"activation_id":"local","deadline_ms":0,"tenant":"t_local","namespace":"local","function":"recon","ref":{"alias":"","version":1},"trigger":{"type":"api","source":{}},"principal":{"sub":"cli","roles":["role:app"]}}}' \
  | python3 function.py
```

This runs the script with the same input the child process gets, but without what the runner adds around it: the isolation flags, the audit hook, the scrubbed environment and the deadline. The `cs_log` helper is installed by the runner's bootstrap, so a handler that calls it needs a stand-in when it is run this way. `cs fn test` and the Go tests in the next section exercise the full path. See [Local Dev to Publish](Tutorial-Local-Dev-to-Publish) for the publish workflow, which is the same for every runtime.

## Testing the runtime itself

The cs-python adapter is covered by a Go test suite in `internal/runtime/python/runner_test.go`. The suite gates every test that needs a real Python interpreter behind a `skipIfNoPython3` helper so CI machines that do not ship `python3` continue to pass, and pins the behavioural contract documented on this page:

- `TestRunnerEchoFunction` — happy-path round trip; stdin → handler → stdout envelope.
- `TestRunnerTimeoutEnforced` — runaway `time.sleep(5)` under a 250 ms budget returns `timeout` in under three seconds wall clock.
- `TestRunnerNonZeroExitSurfacesError` — `raise RuntimeError("kaboom")` produces `CS_RUNTIME_EXCEPTION` with the traceback in `Error.Message`.
- `TestRunnerBannedSubprocessDenied` — `subprocess.Popen` trips the audit hook and produces `CS_RUNTIME_CAPABILITY_DENIED`.
- `TestRunnerStderrCapturedAsLogs` — two `cs_log` calls surface as two entries on `ExecutionOutput.Logs`.
- `TestRunnerBundleMissingFunctionPy` — a hand-rolled tar without `function.py` produces `BundleError`.
- `TestRunnerName` — adapter advertises `cs-python` as its `Name()`.
- `TestRunnerRegisteredInARegistry` — the runner takes the place of the cs-python slot in a registry built on `rt.Placeholders()`.
- `TestRunnerLooksUpPython3FromPath` — pointing `python3Path` at a non-existent binary produces `RuntimeUnavailable` without panicking.
- `TestParseResponseAcceptsBareValue` — a handler that prints a raw JSON object (no `statusCode`) is wrapped as a 200.

The limits are pinned in `internal/runtime/python/limits_test.go`: `TestAFunctionCannotTakeMoreMemoryThanItMay` (Linux), `TestTheLimitsOfTheInterpreterCannotBeLifted` and `TestAFunctionIsEndedAtItsProcessorTime`.

On Linux the tests run every interpreter in namespaces of its own where the system allows it, and the namespaces are pinned in `internal/runtime/python/isolation_test.go` and `sandbox_linux_test.go`: `TestAnInterpreterIsClosedOffFromTheOthersAndTheServer` starts two interpreters and shows that the second cannot list the first, read its input through `/proc/<pid>/fd/0`, its code through `/proc/<pid>/cwd` or its environment, open a file of the server's user outside its scratch dir, or see the host's network interfaces; `TestAnIsolatedInterpreterHasNoNetwork`, `TestAnIsolatedInterpreterHoldsNoPrivilege`, `TestAnIsolatedInterpreterEndsWithTheProcessThatStartedIt`, `TestASandboxThatCannotBeBuiltSaysWhy` and `TestAFunctionFailsWhereItCannotBeIsolated` pin the rest. Where the kernel or the container refuses the namespaces, these tests skip and say why; with `SOUS_REQUIRE_PYTHON_ISOLATION` set, as the Linux job of the CI sets it, they fail instead.

Operators who change anything in `runner.go` or `host.go` should keep this suite green; the parity harness under `internal/runtime/parity` covers cross-runtime behavioural invariants, but every fixture in `test/parity/fixtures/` has cs-js guest code only, so its cs-python cells are skipped until fixtures carry cs-python code (see [Parity Harness](Development-Tools-Parity-Harness)).

## Observability for cs-python activations

A cs-python activation surfaces the same observability fields as any other runtime, with two cs-python-specific notes worth flagging:

- **Stderr is the log channel.** The cs-python runner promotes every stderr line to a log entry on `ExecutionOutput.Logs`; the entry's text is the line itself with no level field. A function that wants structured logging should emit `cs_log("info", "...")` (which produces `[info] ...`) or print its own JSON lines and rely on a downstream log pipeline to parse them. The 1 MiB cap on `maxLogBytes` applies to the combined stderr stream, not to individual lines.
- **Cold-start latency dominates short activations.** A handler that does nothing useful still takes the time `python3` needs to load. Operators alerting on the duration of cs-python activations should set wider thresholds than for cs-js, from measurements of their own installation. The metrics are the same for every runtime: `cs_invocations_total` carries a `runtime` label, so cs-python runs can be told apart; `cs_invocation_duration_ms` is labelled by `tenant` and `trigger` only.

See [Observability](Operators-Observability) and [Capacity and Limits](Operators-Capacity-and-Limits) for the dashboards, the suggested SLO bands, and the rationale behind the truncation caps.

## Operational considerations

A few platform-side concerns are worth flagging for operators standing up an invoker that runs cs-python functions:

- **Namespaces.** On Linux the invoker runs each interpreter in user, mount, PID, network, IPC and UTS namespaces of its own, which the kernel and the container's seccomp and AppArmor profiles must let it create and mount in. A cs-python function that fails with `IsolationUnavailable` says they do not; [Security](Operators-Security#the-runtimes) has the details and what `cs_invoker_pool.isolation.python: none` gives up.
- **Image size.** A `python3` install plus the standard library adds roughly 25–40 MiB to the container image, depending on whether the operator also installs `python3-dev` and `pip`. The runner does not need `pip` at runtime — bundles are vendored — so the image can omit it.
- **CPython security patches.** Operators are responsible for keeping `python3` patched. The cs-python adapter shells out to whatever `python3` is on PATH, so a CVE in CPython is mitigated by rebuilding the container with the patched interpreter; no code change to Sous is required.
- **Audit-hook coverage.** The denylist in `host.go` covers the most common capability-escape gadgets but is not exhaustive. Operators concerned about a specific gadget should add a seccomp profile at the node level that denies the matching syscall; the audit hook and the seccomp profile compose. The list of audit events CPython emits is documented at [docs.python.org](https://docs.python.org/3/library/audit_events.html); the cs-python denylist is a subset, and operators can extend it locally by patching `auditHookSource`.
- **stdout discipline.** A handler that writes verbose progress on stdout still works because only the last non-empty line is parsed as the envelope, but operators monitoring child output may see large stdout streams briefly buffered in the `boundedBuffer`. Four times the result cap (1 MiB with the default `maxResultBytes`) bounds memory pressure per activation; concurrent activations multiply that bound by the per-replica concurrency limit.
- **stderr flushing.** The bootstrap sets `PYTHONUNBUFFERED=1` so a SIGKILL on timeout does not lose the last few `print()` calls. Operators debugging a timing-sensitive issue can rely on every stderr line being flushed by the time the kill arrives.

These notes are not blockers — the adapter ships and runs without operator intervention — but they form the short list of things to verify when a new cluster comes online and the cs-python runtime is enabled for tenants for the first time.

## See also

- [Runtime cs-js](Creating-Functions-JavaScript) — the reference runtime contract this page mirrors.
- [Concepts Capabilities and Isolation](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) — the platform-wide capability model and how runtimes enforce it.
- [Error Codes](Reference-Error-Codes) — the full table of `CS_*` codes and how each runtime maps failures into them.
- [Capacity and Limits](Operators-Capacity-and-Limits) — `timeoutMs`, `memoryMb`, `maxConcurrency`, and truncation defaults.
- [Security](Operators-Security) — the threat model and the network egress / private-IP rules every runtime must satisfy.
- [Managing Functions Packages](Managing-Functions-Packages) — bundle layout, vendoring conventions, and the canonical tar contract.
