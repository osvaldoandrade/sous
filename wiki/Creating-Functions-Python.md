# Creating Functions: Python

The `cs-python` runtime is the Python execution adapter for Sous. It exists so an agent that prefers Python — for its richer standard library, its data-handling idioms, or its enormous corpus of third-party packages — can author a function with the same canonical manifest, the same capability declaration and the same response rule that [Runtime cs-js](Creating-Functions-JavaScript) describes, and the same host calls: the module `cs` gives a Python function the key-value store, codeQ, HTTP, the secrets of its version, Cadence heartbeats and the log, served by the same host the other runtimes use and checked against the same manifest. A function is a bundle of UTF-8 source plus `manifest.json`; the invoker takes the bundle from its cache or loads it from CefasDB, executes it under a wall-time deadline, and returns a `FunctionResponse`-shaped result to the caller. Only the implementation body is different.

The adapter runs every activation in a **subprocess**. The process that runs the function — by default a function process of its own that the invoker (the `invoker` role of `cs-server`) started, with `cs_invoker_pool.isolation.mode: none` the invoker itself — spawns a `python3` child process, or, in a function process, takes the one it [kept](#kept-interpreters) from the last activation of the same version, and talks to it over a [bridge](#the-bridge): two pipes the child inherits, which carry the request to the child, the host calls of the function and the lines it logs from the child, their answers to the child, and the value the handler returned back to the runner. What the child writes on its standard output and standard error becomes log lines, never the answer. When the wall-time deadline fires, the runner sends SIGKILL to the child. The runner lives in `internal/runtime/python/runner.go`, the bridge in `bridge.go`, `frame.go`, `protocol.go` and `dispatch.go`, the Python side of it in `cs_runtime.py`, the module `cs` in `cs_module.py`, and the audit hook in `host.go`. The child is the host's own CPython, run as a separate interpreter process with resource limits (rlimits) and an audit hook. On Linux it runs, by default, in namespaces of its own: it sees its scratch directory and what `python3` needs to start, read-only, and nothing else of the host's files; it sees no other process and has no network; and it runs as an unprivileged user (see [Process isolation](#process-isolation)). Other systems have no such namespaces, and there the child runs as the operating-system user of the process that started it, with that user's view of the host. This subprocess design (rather than embedding CPython through cgo) keeps resource accounting per process and makes the Python interpreter easy to upgrade — at the cost of a higher cold start than cs-js on goja.

A function process keeps the interpreter of an activation that answered for the next activation of the same version of the same function, with the same secrets: the bridge numbers its requests, and the next one goes to the interpreter that has `function.py` loaded already. The module keeps its globals from one activation to the next, as on other FaaS platforms; [Kept interpreters](#kept-interpreters) says what stays, what is put back and when an interpreter is replaced. `cs fn test`, and an invoker with `isolation.mode: none`, start an interpreter for every activation.

The high-level activation flow looks like this:

```mermaid
sequenceDiagram
    autonumber
    participant Caller as Caller / HTTP-Invoke
    participant Pool as invoker
    participant Runner as python.Runner
    participant Host as runtime.Host
    participant Py as python3 child

    Caller->>Pool: InvocationRequest
    Pool->>Runner: Execute(ctx, bundle, request)
    Runner->>Py: spawn python3 -I -S -c bootstrap, bridge on fds 3 and 4
    Py-->>Py: limits, audit hook, module cs, load function.py
    Py->>Runner: ready
    Runner->>Py: invoke {event, ctx}
    Py-->>Py: handler(event, ctx)
    Py->>Runner: call kv.get
    Runner->>Host: KVGet (manifest, tenant)
    Host-->>Runner: value or typed error
    Runner->>Py: answer
    Py->>Runner: log lines (cs.log, print, stderr)
    Py->>Runner: result: what handler returned
    Runner->>Py: close the bridge
    Runner-->>Pool: ExecutionOutput{Status, Result, Logs}
    Pool-->>Caller: FunctionResponse
```

The diagram is the activation lifecycle as a single picture: a request arrives at the invoker, the invoker dispatches into the cs-python `Runner`, the runner allocates a scratch dir and spawns the subprocess, the subprocess takes on its limits, installs the audit hook and the module `cs`, loads `function.py` and says it is ready; the runner sends it the request, serves the host calls of the handler with the invocation's `runtime.Host`, and takes the value the handler returned as the answer. Closing the bridge ends the interpreter, and the scratch dir is removed on the way out; a function process instead keeps the interpreter and sends it the next request of the same version.

## Handler contract

A Python function bundle ships two UTF-8 files at the root of the canonical tar: `manifest.json` and `function.py`. The entry file name is fixed by `entryFile = "function.py"` in `internal/runtime/python/runner.go`. The control plane only checks that the manifest's `entry` field is present and well formed; it does not compare it with the runtime, and the adapter loads `function.py` whatever `entry` says. `cs fn create <name> --runtime cs-python` writes `function.py` as the entry.

The handler is `handler(event, ctx)`, a function at the top level of `function.py`, or the function `@cs.handler` marks. The runtime loads `function.py` once, as the module `function`, and calls the handler with the event and the [ctx](#the-ctx) of the request; what it returns is the answer:

```python
import cs


def handler(event, ctx):
    cs.log.info("greeting", event["name"])
    return {
        "statusCode": 200,
        "headers": {"x-cs-runtime": "cs-python"},
        "body": "hello " + event["name"],
    }
```

The manifest's `handler` is `"default"`, and for cs-python that is the function named `handler`, as for cs-js it is the default export. A handler of another name is marked with the decorator `cs.handler`, which returns the function as it is:

```python
import cs


@cs.handler
def respond(event, ctx):
    return {"statusCode": 200, "body": "hello " + event["name"]}
```

The function `@cs.handler` marks is the handler, whatever its name, also when `function.py` has a function named `handler` besides. `function.py` marks one function at most: one that marks two, or has neither a marked function nor one named `handler`, fails to load with an `Exception` whose message starts with `INVALID_HANDLER` and says which. The handler is an ordinary function: `async def handler` fails with an `Exception` that says so, because the runtime runs no event loop. Code at the top level of `function.py` runs when it loads, before the request comes; it may make host calls and print. `__name__` is `"function"` there, so a block under `if __name__ == "__main__":` does not run, which lets a file call its handler itself when it is run by hand.

What the handler returns becomes the response by the rule every runtime keeps (`runtime.ResponseOf`, the `response` of the [host contract](Reference-Host-Contract#response)). The value goes to the runner as JSON over the bridge, so nothing the function prints changes it:

| The handler returns | The response |
| --- | --- |
| `{"statusCode": <number>, "headers": {...}, "body": "..."}` | That response. `headers` defaults to `{}` if absent; `isBase64Encoded` defaults to `False`; other fields are dropped. `statusCode` must be an integer from 100 to 599, `headers` a dict of strings and `body` a string, or the invocation fails with `ValidationError`. |
| Any other JSON value: a dict without a numeric `statusCode`, a list, a string, a number, a bool | `{"statusCode": 200, "headers": {"content-type": "application/json"}, "body": "<json>"}`. |
| `None`, or nothing | `{"statusCode": 200, "headers": {}, "body": ""}`. |
| A value `json.dumps` cannot encode: `bytes`, a `set`, `NaN`, an object | The invocation fails with `ValidationError`: `the answer cannot be encoded as JSON`. |

A `statusCode` that is not a number, such as `"200"`, does not make an envelope: `{"statusCode": "200", "body": "x"}` answers itself as JSON. A `statusCode` of `0` is a number out of range and fails with `ValidationError`: the runtime never returns a `0` status to the caller. A body of bytes goes as base64 with `"isBase64Encoded": True`.

What the function prints is its log: a line written to `sys.stdout`, by `print` or otherwise, is a line at `info`, and one written to `sys.stderr` a line at `error`, in the order it wrote them and in order with the lines of `cs.log`. Each thread of the function writes lines of its own. A line goes out when it ends, and what is left without a newline goes out when the handler returns.

Earlier releases called a function a script: `function.py` read `{"event", "ctx"}` from standard input and printed its response on the last line of standard output, and a print left at the end could break the response. That style no longer runs. A script without a handler fails with `Exception` and the message `function.py defines no handler`, and one that reads standard input fails at the read with a message that says the request is the arguments of the handler. To move one, put its body in `def handler(event, ctx):`, take the event and the ctx from the arguments instead of `json.load(sys.stdin)`, and return the dict it printed instead of printing it; the log builtin of earlier releases is gone, and `cs.log.info`, `cs.log.warn` and `cs.log.error` write lines at each level. [Migrations](Operators-Migrations#cs-python-functions-are-handlers) has the change.

## The ctx

The second argument of the handler is the same document every runtime gives a function (`runtime.ContextDoc`), as a dict:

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

`trigger.type` is one of `http`, `api`, `schedule`, `subscription` or `cadence`. `trigger.source` is an object that says where the invocation came from; every runtime passes the same one. For example, a scheduled invocation carries `schedule_name` and `tick_id`, a message of a subscription carries `binding`, `topic`, `envelope_id` and `delivery`, and queued work that may be retried carries `attempt` (and `retry_of` from the second attempt on). The keys per trigger are listed in [Creating Functions: JavaScript](Creating-Functions-JavaScript#the-ctx-object). `cs.Context` names the type of the dict for annotations.

The `ctx["deadline_ms"]` field is a Unix-millis absolute timestamp set before the child starts: by the role that took the call when a caller waits for the answer, by the invoker when the work came from a queue. It is the deadline `context.WithTimeout` was given on the Go side, so a Python handler that wants to budget its remaining time can compute `remaining_ms = ctx["deadline_ms"] - int(time.time() * 1000)` and use it to cap its own internal timeouts.

## The bridge

The runner and the interpreter talk over two pipes the interpreter inherits as descriptors 3, which it reads the runner's frames on, and 4, which it writes its own on. Before anything else the interpreter closes every other descriptor it inherited above its standard streams, so that one the server was started with never reaches a function. A frame is the length of a JSON document, four bytes in network order, then the document (`frame.go`). The messages (`protocol.go`) are:

| From | Message | What it says |
| --- | --- | --- |
| interpreter | `ready` | `function.py` loaded and has a handler. |
| runner | `invoke` | A request, numbered from 1: `{"event", "ctx"}`. |
| interpreter | `call` | A host call, numbered by the interpreter: its op, such as `kv.get`, and its arguments. |
| runner | `answer` | The answer of a call, with its number: the value, or the typed error. |
| interpreter | `log` | A line of the log, at a level. |
| interpreter | `result` | What the handler returned for a request, as JSON, with the processor time the interpreter says it has used and what of it went to the request, which the runner ignores on Linux (see [Kept interpreters](#kept-interpreters)). |
| interpreter | `error` | How the request failed: a `cs.CsError`, the `cs.HostError` of a call the function let through, or anything else it raised, with the processor time as for `result`; numbered 0, why `function.py` could not be loaded. |

Once the request is answered, the runner closes its side, and the interpreter ends; a function process sends a [kept](#kept-interpreters) interpreter the next request instead, numbered 2, 3 and so on. The runner serves the calls of one invocation one at a time, under the invocation's context: the threads of a function may call at once, and each gets its own answer. A frame the interpreter sends may hold at most 8 MiB (`maxFrameBytes`); the module `cs` refuses to send a larger one with a `ValueError`.

The bridge is the boundary of the function. The module `cs` is ordinary Python code in the interpreter, and the function can write on descriptor 4 itself; the runner checks every call it receives as it checks those of `cs`, with the host of the invocation, so nothing written there reaches more than `cs` reaches. A frame that is not a message of the protocol — larger than the limit, not JSON, of a type the interpreter does not send, or an answer before the request — ends the interpreter at once, and the invocation fails with `ResponseDecodeError`.

What the interpreter writes on its descriptors 1 and 2 directly, below `sys.stdout` and `sys.stderr`, such as what Python prints when it fails, is read by the runner too and becomes log lines, at `info` and `error`. Standard input is empty.

## Host calls: the module cs

`import cs` gives the function the host calls of the [host contract](Reference-Host-Contract#host-calls). The runtime installs the module before `function.py` loads, in `sys.modules`, so a file of the bundle named `cs.py` does not take its place. Each call goes over the bridge to the invocation's `runtime.Host`, the host cs-js and cs-wasm use, which checks it against the capabilities of the manifest, confines it to the tenant of the invocation, and fails it with a typed error.

| Call | What it does |
| --- | --- |
| `cs.log.info(*values)`, `cs.log.warn`, `cs.log.error` | Writes a line of the log: the values joined by spaces, each a string as it is and anything else as JSON. |
| `cs.kv.get(key)` | The value of a key, decoded from JSON, or `None`. A value stored as text that is not JSON, as a cs-wasm module may store, is a `str`. |
| `cs.kv.set(key, value, ttl_seconds=0)` | Stores any JSON value, for `ttl_seconds` or until it is deleted. |
| `cs.kv.delete(key)` | Removes a key: `kv.del` of the contract, under a name Python allows. |
| `cs.kv.incr(key, by=1, ttl_seconds=0)` | Adds a whole number to the integer under a key and returns the sum, atomically. |
| `cs.kv.set_if(key, value, if_absent=True, ttl_seconds=...)`, `cs.kv.set_if(key, value, equals=expected)` | Stores the value only where the key has none, or only where it holds a value equal to `expected`, atomically, and returns whether it did. |
| `cs.codeq.publish(topic, payload)` | Publishes a JSON value on a codeQ topic the manifest lists. |
| `cs.http.fetch(url, method="GET", headers=None, body=None, json=..., timeout_ms=0)` | Makes an HTTP request: `body` is a `str` or `bytes`, `json=` sends a value as JSON with `content-type: application/json`. It returns a `cs.FetchResponse`: `status`, `headers` by their names in lower case, `body` as `bytes`, `text()` and `json()`. |
| `cs.env.get(name)`, `cs.env.list()` | A secret of the version, or `None`; the names of the secrets. |
| `cs.cadence.heartbeat(details=None)` | Records the progress of the Cadence activity the invocation runs. |
| `cs.cadence.start_workflow(domain, workflow_id, workflow_type, task_list, input=None, *, execution_start_to_close_timeout_seconds, ...)` | Starts a run of a workflow of a domain of `capabilities.cadence.domains`, and returns `{"workflowId", "runId"}`. |
| `cs.cadence.signal_workflow(domain, workflow_id, signal_name, input=None, *, run_id=None)`, `cs.cadence.signal_with_start_workflow(...)` | Sends a signal to a run; with a start, starts the run first when the workflow ID has no open run. |
| `cs.cadence.query_workflow(domain, workflow_id, query_type, args=None, *, run_id=None)` | Asks a run a query, and returns what the workflow answered, decoded from JSON. |
| `cs.cadence.cancel_workflow(domain, workflow_id, *, run_id=None, cause=None)`, `cs.cadence.terminate_workflow(domain, workflow_id, *, run_id=None, reason=None, details=None)` | Asks a run to cancel itself; ends a run at once. |
| `cs.cadence.describe_workflow(domain, workflow_id, *, run_id=None)` | What Cadence knows of a run, as a dict: its status, how it closed, its times, its memo and its search attributes. |
| `cs.cadence.workflow_result(domain, workflow_id, *, run_id=None, timeout_ms=0)` | Waits for a run to close and returns what it completed with, decoded from JSON. |
| `cs.invoke(ref, event=None, timeout_ms=0)` | Calls another function of the tenant that the manifest lists, and returns what it answered as a `cs.InvokeResponse`. |

Values are JSON both ways. The runner stores and compares a value as every runtime does: compact, with the keys of its objects in order and its numbers as they were written, so a value written by cs-python reads the same in cs-js, and `cs.kv.set_if(..., equals=...)` compares as JSON. An argument `json.dumps` cannot encode raises `TypeError` or `ValueError` in the function before anything is sent.

A call that fails raises `cs.HostError`, a `cs.CsError`: `e.code` is the code of the platform, such as `CS_RUNTIME_CAPABILITY_DENIED` or `CS_STORAGE_READ_FAILED`, `e.message` what happened, `e.retryable` whether making the call again may succeed, as the contract lists for each code, and `str(e)` is `CODE: what happened`. An error without a code of the platform has `CS_INTERNAL`, as in cs-js. A function may catch it and go on. One that does not, or raises it again, fails as the error would, as in cs-js: an `Exception` for most, `EgressDenied` for a request the tenant's egress policy refused, `ActivityCanceled` for a heartbeat that reported the cancellation of the activity. The message of the failure is the traceback.

A function fails on purpose with `raise cs.CsError(code, message, retryable=...)`: a code of its own, such as `CARD_DECLINED` (a letter and up to 63 letters, digits, `_`, `.` or `-`, not starting with `CS_`), what it says, and whether running the work again may succeed. The invocation fails as an `Exception` whose error carries the code and `retryable`, and queued work honours `retryable=False` by not running again (see [Retries](Managing-Functions-Retries#what-counts-as-a-failure)). A code the function may not choose fails the invocation as an `Exception` without it.

The calls of `cs.cadence` that start and talk to workflows work under any trigger, on the domains the manifest lists in `capabilities.cadence.domains` that are the tenant's, as [Workflow Clients](Programming-Model-Workflow-Clients) describes for every runtime.

`cs.invoke(ref, event=None, timeout_ms=0)` calls another function of the tenant, one of `capabilities.invoke.functions` of the manifest, and waits for its answer, as [Calling another function](Reference-Host-Contract#calling-another-function) describes for every runtime. It returns a `cs.InvokeResponse`, a `dict` with the fields of the answer — `activationId`, `statusCode`, `headers`, `body`, `isBase64Encoded` — and two methods, as in cs-js: `text()`, the body as text, decoded from base64 when it is, and `json()`, the body decoded from JSON, or `None` when there is none. Being the response itself, it can be returned as the function's own. A called function that failed raises `cs.HostError` with the code `CS_INVOKE_FAILED`; when it failed on purpose, `e.function_error` is the `cs.CsError` it chose, and a caller that lets the error through fails with that code and that word on retrying.

### Types for an editor

`internal/runtime/types/cs_python.pyi` declares the module for an editor or a type checker; `cs fn init --runtime python` writes it next to `function.py` as `cs.pyi`. It also declares `cs.Context` and `cs.Response`, the documents the handler gets and returns, which exist at run time too, so that annotations such as `def handler(event, ctx: cs.Context) -> cs.Response:` work.

The distribution [`sous-function`](https://github.com/osvaldoandrade/sous/tree/main/sdk/function/python) on PyPI ships the same stubs. It is stub-only ([PEP 561](https://peps.python.org/pep-0561/)): it installs `cs-stubs`, which mypy, pyright and editors read for `import cs`, and no module `cs`, since only the runtime has one. Install it in the environment of the editor, not in the bundle, and `cs.pyi` may go:

```sh
pip install sous-function
mypy function.py
```

Tests keep the stubs true. `internal/runtime/types` fails when the module the runtime installs has a class, a function or a field of `ctx` that the stubs do not declare, or the other way round. It also fails when the distribution's copy differs from `cs_python.pyi`, or its `pyproject.toml` does not ship the stubs and `py.typed`.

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

The `entry` field should be `function.py`; nothing enforces it, but the adapter looks for that filename in the extracted bundle and returns `BundleError: bundle missing function.py` if it is absent. The `handler` field is `"default"`, as for every runtime: for cs-python it names the function `handler` of `function.py`, or the function `@cs.handler` marks.

The `limits` block carries the same three fields as every other runtime — `timeoutMs`, `memoryMb`, `maxConcurrency`. The Python adapter enforces `timeoutMs` directly through `context.WithTimeout`; `memoryMb` (as the version's `memory_mb`) is a limit on the size of the interpreter's data on Linux and is not enforced on other systems (see [Process isolation](#process-isolation)); and `maxConcurrency` is enforced by the invoker the same way it is for cs-js: invocations beyond the limit wait in line. See [Capacity and Limits](Operators-Capacity-and-Limits) for the full table.

The `capabilities` block is enforced on every host call, on the Go side of the bridge, as for cs-js: `cs.kv.get("recon:1")` needs a prefix `recon:` and the op `get`, `cs.codeq.publish` a topic the list matches, and `cs.http.fetch` a host of `allowHosts` that the tenant's egress policy allows and that is not a private address. See [Concepts Capabilities and Isolation](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

| Field | cs-js value | cs-python value | Notes |
| --- | --- | --- | --- |
| `schema` | `"cs.function.script.v1"` | `"cs.function.script.v1"` | Same schema document. |
| `runtime` | `"cs-js"` | `"cs-python"` | Selects the registered adapter. |
| `entry` | `"function.js"` | `"function.py"` | Filename pinned per runtime. |
| `handler` | `"default"` | `"default"` | The default export; the function `handler`, or the one `@cs.handler` marks. |
| `limits.timeoutMs` | enforced | enforced | Same enforcement (SIGKILL on deadline). |
| `limits.memoryMb` | enforced in a function process | enforced on Linux (`RLIMIT_DATA`) | cs-js has no limit with `isolation.mode: none`; cs-python has none outside Linux. |
| `limits.maxConcurrency` | enforced | enforced | A semaphore in the invoker, runtime-independent. |
| `capabilities.kv` | enforced on every call | enforced on every call | The same host checks both. |
| `capabilities.codeq` | enforced on every call | enforced on every call | The same host checks both. |
| `capabilities.http` | enforced on every call | enforced on every call | `cs.http.fetch` only: the audit hook refuses every socket the interpreter opens itself. |

Publishing the same manifest shape under both runtimes is supported and recommended: it keeps the published artifact comparable across runtimes.

## Process isolation

Every interpreter gets its own `python3` process and its own temporary directory, which an activation has to itself unless the interpreter is [kept](#kept-interpreters) for the next activation of the same version. The runner calls `os.MkdirTemp("", "cs-py-")` to allocate a directory rooted at `os.TempDir()`, extracts the bundle's files into the scratch dir there, writes the audit bootstrap (`__cs_audit.py`) the runtime of the interpreter (`__cs_runtime.py`) and the module `cs` (`__cs_module.py`) next to them, after the bundle's files so that none of them takes their place, and removes the directory when the interpreter ends. For an interpreter in namespaces, the program that builds them copies those files into the interpreter's scratch dir, a tmpfs of its own: what the function writes stays there and never reaches a directory of the host (see [The scratch dir and its quota](#the-scratch-dir-and-its-quota)). Two concurrent activations cannot see each other's bytes — they live in separate directories and separate processes, and on Linux in separate namespaces.

On Linux, with `cs_invoker_pool.isolation.python: namespaces` (the default), the interpreter runs in namespaces of its own. Go starts a process in new namespaces but runs no code of the caller in it before the program it starts, so the runner starts the server's own program again in new user, mount, PID, network, IPC and UTS namespaces, with `SOUS_PYTHON_SANDBOX` in its environment; `cs-server` calls `python.RunIfSandbox` first thing in `main`, and such a process builds the interpreter's view of the system and then becomes the interpreter (`sandbox_linux.go` and `sandbox_setup_linux.go`). In that view:

- the root holds, read-only, `/usr`, `/bin`, `/sbin`, the `/lib` directories, the cache of the dynamic linker, the time zone and, for an interpreter installed outside them, its installation; the devices `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/random` and `/dev/urandom`; and the scratch dir, at `/work` and at `/tmp`: a tmpfs of the interpreter's own, held to a [quota](#the-scratch-dir-and-its-quota), where nothing can be run as a program or loaded as a library;
- the interpreter is the first process of its PID namespace and sees no other; its `/proc` is that of its namespace, or, where the container's `/proc` hides some of its files and the kernel refuses a new one, a `/proc` with only its own `/proc/self/statm`, which its memory limit is computed from;
- its network namespace has only a loopback of its own, which is down;
- it is user and group 1000, without any capability, and cannot gain one; outside its namespaces it is the server's user, or `nobody` when the server runs as root;
- its host name is `cs-python`.

Where the kernel or the container's policy refuses the namespaces, the function fails with error type `IsolationUnavailable` and its code does not run; with `cs_invoker_pool.isolation.python: none`, or on a system other than Linux, the interpreter runs as the user of the process that started it, with its view of the host. [Security](Operators-Security#the-runtimes) says what the namespaces need and what `none` gives up. The two descriptors of the [bridge](#the-bridge) are the first the interpreter inherits, so they keep their numbers, 3 and 4, through the program that builds its namespaces. A global initialised in one activation is there for the next activation of the same version that a function process sends to the same interpreter, and gone in a new interpreter (see [Kept interpreters](#kept-interpreters)).

The subprocess is spawned with the `-I` and `-S` interpreter flags. `-I` turns on "isolated mode," which tells CPython to ignore every `PYTHON*` environment variable and to skip the user site-packages directory; `-S` suppresses the implicit `import site`, which would otherwise pull in arbitrary path hooks from the system's `sitecustomize.py`. Together these flags ensure that the child only loads modules from the bundle's scratch dir and from CPython's frozen standard library — operator-installed site-packages are invisible to the child even if `python3` was installed with a noisy site config.

The process environment is scrubbed. The `childEnv` helper in `internal/runtime/python/interpreter.go` builds an explicit whitelist: `PATH` (so the dynamic linker can resolve libpython and libc), `TMPDIR` (pointed at the activation scratch dir so the child's own temp files do not leak), `LANG=C.UTF-8`, `LC_ALL=C.UTF-8` (deterministic text encoding), and `CS_RUNTIME=cs-python` (a sentinel so user code can tell which runtime it is executing under; cs-js has no counterpart). It also sets `PYTHONDONTWRITEBYTECODE=1` and `PYTHONUNBUFFERED=1`, which `-I` makes the interpreter ignore: the runtime turns bytecode files off itself (`sys.dont_write_bytecode`), and a line the function prints goes over the bridge as soon as it ends. Nothing else is forwarded: the secrets of the version reach the function through `cs.env`, over the bridge, and never through `os.environ`, because surfacing the operator's secret map through the environment of the process would defeat the point of having a secret store at all. Standard input is empty.

Wall-time enforcement uses Go's `context.WithTimeout`. The runner computes the deadline from `request.DeadlineMS` (or falls back to `manifest.Limits.TimeoutMS` if no deadline is set) and wraps the parent context in `context.WithTimeout`. When the deadline fires, the context is cancelled, and the runner sends SIGKILL to the child, kept or not; a host call in progress is abandoned, since it runs under the same context. The runner detects this branch by checking `errors.Is(runCtx.Err(), context.DeadlineExceeded)` and returns `Status: "timeout"` with `ResolvedCode: CS_RUNTIME_TIMEOUT`. SIGKILL is unblockable — a runaway `time.sleep(5)` or a `while True: pass` loop dies immediately rather than waiting on a cooperative signal.

Before the audit hook and before any code of the function, the interpreter puts limits on its own process (`limitsSource` in `internal/runtime/python/host.go`), which the operating system enforces from then on, in both isolation modes:

- **Processor time.** `RLIMIT_CPU` is the time left until the deadline, rounded up to whole seconds, plus 1 second: the activation's allowance; for a [kept](#kept-interpreters) interpreter, the allowance of the activation that started it plus 1 second, which the runner accounts for each activation. Wall time ends an ordinary function first. A function that keeps several threads busy, with code that releases the interpreter lock such as `hashlib`, can use processor time faster than wall time and reaches the limit before its timeout; the system then ends the interpreter, and the activation fails with error type `CPULimitExceeded` and the message `the function used more than N seconds of processor time`. This works on Linux and macOS.
- **Memory, on Linux.** `RLIMIT_DATA` is what the interpreter holds at that point plus the version's `memory_mb`. An allocation beyond it fails, which Python raises as `MemoryError`. A function that does not handle it fails with error type `MemoryLimitExceeded` and the message `the function used more memory than its limit of N MB`, and the HTTP gateway answers `500 CS_RUNTIME_MEMORY_LIMIT`; a function that handles it goes on. The stack of each thread the function starts counts too, 8 MiB by default: with the default 64 MB, starting the eighth thread fails with `RuntimeError: can't start new thread`, and a function that needs many threads asks for more memory or lowers the stack with `threading.stack_size`. Other systems, macOS among them, have no such limit for a process to put on itself, and there the memory of a cs-python function is not limited.
- **File size.** `RLIMIT_FSIZE` is the version's `memory_mb`, or the quota of the scratch dir when that is less: no file the function writes grows beyond it. A file in a filesystem kept in memory, such as `/dev/shm`, would otherwise hold memory that `RLIMIT_DATA` does not count, and one file alone would pass the quota of the scratch dir. A write beyond the limit fails with `OSError` (`EFBIG`).
- **No core files.** `RLIMIT_CORE` is 0, so a crashing interpreter writes none of the function's data to disk.

The limits are hard limits, which a process without privileges cannot raise again, and the audit hook refuses `resource.setrlimit` and `resource.prlimit` with `CS_RUNTIME_CAPABILITY_DENIED`. If a limit cannot be set, the interpreter stops before any code of the function runs.

The interpreter is a process apart from the function process that started it, so the memory guard of that process does not count the interpreter's memory: on Linux `RLIMIT_DATA` is the only memory limit of a cs-python function.

The interpreter ends when the process that started it ends, however that happens, also when it left the process group or the session of that process: the invoker ends a function process by killing its group. On Linux the system ends the interpreter. On other systems, macOS among them, the interpreter ends itself: before the audit hook and any code of the function it starts a thread that waits for the end of the process that started it (`parentWatchSource` in `internal/runtime/python/parent_other.go`), on a kqueue where the system has one, and by looking at its parent twice a second where it has none or once the function closed the descriptor of the kqueue, and ends the interpreter at once with `os._exit`, which runs no handler of the function. That ends a function that is busy in a loop of Python and never comes back to the runtime, and a [kept](#kept-interpreters) interpreter between activations; an interpreter that starts once that process is gone ends before it runs anything. A function finds little of it: the thread is not one of the module `threading`, so a function that counts its threads, or waits for them all, finds its own; it takes no signal, so a signal the function waits for interrupts the function as before; and besides the thread the interpreter holds one more descriptor, that of the kqueue, and has the module `select` loaded. If the thread cannot be started, the interpreter stops before any code of the function runs.

This watch is a gate inside the interpreter, like the audit hook, and best effort in the same way: on those systems the interpreter is not isolated, and a function that sets out to defeat the thread can. A function that finds the thread and changes it, that has the interpreter switch threads no more (`sys.setswitchinterval`), or that holds the interpreter in one call of native code — a pattern match that backtracks without end does so with no intent — runs on after the process that started it, until that call returns or the limit of processor time ends it. A function that stops its own process uses no processor time, and stays.

A function that runs out of memory is recognized by the end of what Python printed: a traceback whose last line is `MemoryError`, or, when there was no memory left to print one, the line Python prints in its place. Only on Linux; elsewhere a `MemoryError` comes from the machine and is reported as error type `Exception`.

The same mechanism stops a function whose caller went away. When the client of a synchronous invocation disconnects, the parent context is cancelled and the runner kills the child at once, without waiting for the deadline, in the middle of a host call or not. Because the context did not reach its deadline, the runner does not report a timeout: the activation fails with `Status: "error"` and `Error.Type: "Canceled"`, as in cs-js. A request to the HTTP gateway that carries an `Idempotency-Key` is the exception: it runs to its end even when its client disconnects.

The `TestRunnerTimeoutEnforced` test in `internal/runtime/python/runner_test.go` pins the wall-time behaviour, and `TestTheDeadlineEndsAFunctionInTheMiddleOfAHostCall` in `handler_test.go` the deadline of a function that waits on a request it made: a handler that sleeps 5 seconds under a 250 ms manifest budget returns `Status: "timeout"` with `ResolvedCode: CS_RUNTIME_TIMEOUT`, and the total wall clock for the call sits well under three seconds — long before the sleep would naturally complete. Operators reading activation records should treat a `"timeout"` status as the platform working exactly as documented: a budget was set, the budget elapsed, the kernel killed the process, and the operator sees a clean record with no resource leak.

Filesystem isolation comes from the mount namespace. `os.system`, `subprocess.Popen`, and friends are denied, so the function cannot shell out to a separate writer, and the child has no `HOME`, no `XDG_*` paths, and no `TMPDIR` that points outside the scratch dir. A function that wants to spill intermediate state to a file during its run can use `tempfile.NamedTemporaryFile()`, within the quota of its scratch dir, and trust that the bytes will be cleaned up when the interpreter ends; a kept interpreter keeps them for the next activation of its version. The audit hook does not watch `open()`; on Linux the interpreter's root is what limits what it opens: the scratch dir, writable, and the system files `python3` starts from, read-only. The scratch dirs of other activations, the server's configuration and the rest of the host are not in it. With `cs_invoker_pool.isolation.python: none`, or on a system other than Linux, there is no such root: the child can read and write every file that the operating-system user running the invoker can, the scratch dirs of other activations among them. On Linux such an interpreter makes itself not dumpable (`prctl(PR_SET_DUMPABLE, 0)`, through `_ctypes`) after its limits and before the audit hook, so that the other processes of that user, the other interpreters among them, cannot open its files under `/proc`: its bridge, its environment, its memory. An interpreter that cannot stops before any code of its function runs.

### The scratch dir and its quota

The scratch dir is the working directory of the function and its `/tmp` (`TMPDIR`). It holds the files of the bundle, the three files of the runtime next to them, and whatever the function writes there. What the function writes is held to a quota of the invoker, `cs_invoker_pool.limits.python_scratch_mb`: 64 MB by default, the same for every function, and counted besides the files the interpreter starts with, so a bundle larger than the quota runs. A runner that is given none, as that of `cs fn test`, has the default.

**In namespaces of its own** (Linux, the default) the scratch dir is a tmpfs, which the program that builds the namespaces mounts for the interpreter, `nosuid`, `nodev` and `noexec`, and fills with a copy of the files above (`mountScratch` in `sandbox_setup_linux.go`). It belongs to the interpreter's user. Its size is what those files take plus the quota, and it has room for them and for one more file or directory for every 16 KiB of the quota: 4,096 with the default. The kernel refuses the write that would pass either, for the whole life of the interpreter, with `OSError` and `errno.ENOSPC` ("No space left on device"), as a full disk does:

```python
import errno, os, tempfile


def handler(event, ctx):
    path = os.path.join(tempfile.gettempdir(), "report.csv")
    try:
        with open(path, "wb") as f:
            f.write(event["report"].encode())
    except OSError as e:
        if e.errno not in (errno.ENOSPC, errno.EFBIG):
            raise
        if os.path.exists(path):
            os.remove(path)  # give the room back
        return {"statusCode": 507, "body": "the report does not fit in the scratch dir"}
    return {"statusCode": 200, "body": path}
```

The failure is the function's own. A function that handles it may remove files and go on; one that lets it through fails with error type `Exception`, as with any exception, and its interpreter is replaced by one with an empty scratch dir. `os.statvfs` on the scratch dir says how much room is left. What is written there is memory and not disk: memory of the invoker's container, outside the function's `memory_mb`, which goes when the interpreter ends (see [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function)).

**As the user of the process that started it** (`isolation.python: none`, and every system other than Linux) the scratch dir is a directory of the host, under its temporary directory, and no mount holds it to a size. There the quota bounds what an interpreter carries from one activation to the next. After each answer, a runner that would keep the interpreter measures the directory (`measure` in `scratch.go`): each file rounded up to whole pages of memory, as a tmpfs counts it, and one entry for each file, directory and link. It does not keep an interpreter whose directory holds more than it started with plus the quota: that interpreter ends, its directory is removed, and the next activation starts a new one, with an empty scratch dir and a fresh import. The answer of the activation that wrote too much stands. The measure follows no symbolic link and opens nothing but directories, goes no deeper than 64 of them, and stops at the first entry past the quota; a directory it cannot measure counts as past it. A single activation is not bounded there, nor is a thread it leaves running: until the next answer is measured they may write what the disk takes, in the scratch dir or wherever the user of the server may write. `cs fn test` keeps no interpreter, so nothing is measured there.

**One file** grows no larger than the quota in either case, nor than the version's `memory_mb` (`RLIMIT_FSIZE`, above): the write that would pass it fails with `OSError` and `errno.EFBIG` ("File too large"). So a function in namespaces that fills its scratch dir with one file meets `EFBIG`, and one that fills it with several meets `ENOSPC`.

## Kept interpreters

In a function process (`cs_invoker_pool.isolation.mode: process`, the default), the interpreter of an activation that answered is kept, in its namespaces and under the limits it started with, for the next activation of the same version of the same function, which the runner sends it over the same bridge as the next request (`internal/runtime/python/kept.go`). That activation finds `function.py` loaded and its handler imported: it pays neither the start of `python3` and of its namespaces nor the import of the module. Nor does it unpack or hash the bundle again: the runner keeps the files, the manifest and the digest of a bundle for the activations that come with the same bytes (`runtime.OpenBundles`, see [Cold-start](Creating-Functions-JavaScript#cold-start)), and writes the scratch dir of every interpreter it starts for the bundle from those files. `cs fn test`, and an invoker with `isolation.mode: none`, which runs the functions of every tenant in one process, start an interpreter for every activation.

An interpreter is kept for what the invoker keeps the function process for — the tenant, the namespace, the function, the version and the digest of the bundle — and for what it was started with besides: the secrets of the version, its memory limit and the `python3` it runs. An activation that differs in any of them, such as the first after the version's secrets changed, gets an interpreter of its own, and the kept one is ended. An interpreter never serves another tenant, another function or another version.

What the module keeps from one activation to the next stays, as on other FaaS platforms: its globals, what it built when it loaded or in an earlier activation, such as a cache or a parsed configuration, and the files in its scratch dir, which is its `/tmp` and the same directory for the life of the interpreter. The scratch dir has one [quota](#the-scratch-dir-and-its-quota) for that life as well: what a function leaves there with each activation adds up, so a function that writes temporary files removes them when it is done with them. A function that needs a clean start in each activation keeps its state in the variables of the handler. What an activation changes of the process is put back before the next request, as `function.py` left it when it loaded: `os.environ`, the working directory, and `sys.stdout`, `sys.stderr` and `sys.stdin`. The secrets are never in `os.environ`; `cs.env` reads them from the host of the activation, and an activation with other secrets has an interpreter of its own, so nothing of one set of secrets reaches an activation with another. Each activation has its own event, its own `ctx`, its own deadline and its own log: what the handler prints goes to the log of the activation that printed it, and a line left without its end goes out when the handler returns. A thread the handler leaves running after it returned keeps running: what it logs after the answer, or writes on descriptors 1 and 2 directly, goes to the log of the next activation, and a host call it makes then waits for that activation and is checked with its host.

Each activation is held to the limits of the function:

- **Time.** The deadline of each activation ends the interpreter when it passes, as a caller that goes away does; the activation times out, and the next one gets an interpreter of its own.
- **Memory.** `RLIMIT_DATA` holds the interpreter's data to what it held when it started plus `memory_mb`, for its whole life, so what the module keeps counts against the activations that follow. A `MemoryError` the function does not handle ends the interpreter, as in any interpreter.
- **Processor time.** `RLIMIT_CPU` counts the processor time of the whole life of a process. The limit of a kept interpreter is the allowance of the activation that started it — the time left until its deadline, rounded up to whole seconds, plus 1 second — and 1 second more (`keptCPUSlack`). The runner sends it the next activation only while what it has left of its limit is at least that activation's allowance and at most 1 second more, so that the system does not end it before an activation used its allowance, and ends one that goes on past it at most a second of processor time later, with `CPULimitExceeded`. An activation that answers after using more than its allowance fails with `CPULimitExceeded` too. An interpreter whose activations use much processor time is replaced often; one whose activations use a millisecond serves a thousand. A thread left running between activations uses the time of the interpreter as well. Who measures that time depends on the system:
  - **On Linux** the runner reads it from outside the interpreter, from the system's clock of the process, all its threads included (`cpu_linux.go`): as a request goes out, as its answer comes, and again before the interpreter gets the next activation, so that what its threads used in between counts. What the interpreter says of its own time is ignored. The runner collects the ended process only once no read of its clock is in progress, so that a read never meets another process that got its number (`child.go`). When a read fails, the answer stands, since the system's limit held the activation, and the interpreter is replaced.
  - **On other systems, macOS among them,** the runner does not measure it, and goes by what the interpreter reports with each answer (`resource.getrusage`). This is a known limitation: the function runs in the same process and can change what is reported, and what its threads use after an answer is not seen before the interpreter gets the next activation, which the system may then end before it used its allowance. `RLIMIT_CPU` still bounds the interpreter as a whole, and interpreters are kept there as on Linux.
- **Scratch dir.** In namespaces the interpreter's tmpfs holds all its activations together to the quota: the write that would pass it fails in the activation that makes it, whichever one that is. Outside namespaces the runner measures the directory after each answer, and replaces an interpreter that left more there than the quota.

After an activation that timed out, was canceled or ended the interpreter (a crash, `os._exit`, `sys.exit`, an unhandled `MemoryError`, a refusal of the audit hook, a broken bridge, the limit of processor time), or let through an exception other than a `cs.CsError` it raised on purpose — a `ValueError`, or the `cs.HostError` of a host call — the interpreter is replaced, and the next activation starts from a fresh import, as the first did: what the module keeps may be half changed. An answer that breaks the response rule or cannot be encoded, and a `cs.CsError`, leave it to the next activation. On Linux an interpreter whose processor time the runner could not read is replaced too, whatever it answered, and so is, outside namespaces, one that left more in its scratch dir than its quota. An interpreter has no count of activations of its own: it ends with the function process that keeps it, which waits at most a minute for its next invocation and runs at most 1,000 (see [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function)), and the processor time above replaces it sooner for a function that computes.

## Error propagation

Failures surface on `ExecutionOutput.Error` with a typed message and on `ExecutionOutput.ResolvedCode` with a stable error code from `internal/errors`. The runner classifies every outcome in `settle` at `internal/runtime/python/outcome.go`, by what the interpreter sent over the bridge and how it ended, never by the text it printed:

- A handler that returns produces `Status: "success"` with the response of its value, `Error: nil`, `ResolvedCode: ""`.
- A handler that raises `cs.CsError` produces `Status: "error"`, `Error.Type: "Exception"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, and the `Error.Code` and `Error.Retryable` it chose; the message is what it said.
- A handler that lets the `cs.HostError` of a host call through fails as the error of the call does: `Exception`, `EgressDenied` (`CS_EGRESS_DENIED`) or `ActivityCanceled` (`CS_CADENCE_CANCELED`). The message is the traceback.
- A handler that raises anything else, a `function.py` that cannot be loaded (a `SyntaxError`, an `ImportError`), and one without a handler produce `Status: "error"`, `Error.Type: "Exception"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`. The `Error.Message` is the traceback, without the frames of the runtime, so operators see the file, line, and exception class without fetching the log.
- A write that the quota of the scratch dir refuses raises `OSError` in the function, with `errno.ENOSPC`, or `errno.EFBIG` for one file (see [The scratch dir and its quota](#the-scratch-dir-and-its-quota)). It is an exception like any other: a function that handles it goes on, and one that lets it through fails as above, with `Error.Type: "Exception"` and the traceback.
- A value the handler returns that `json.dumps` cannot encode, or that breaks the response rule (a status out of range, a `body` that is not a string, a header that is not a string), produces `Status: "error"`, `Error.Type: "ValidationError"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`.
- A wall-time deadline produces `Status: "timeout"`, `Error.Type: "Timeout"`, `ResolvedCode: CS_RUNTIME_TIMEOUT`, also in the middle of a host call.
- A caller that stopped waiting kills the child before the deadline: `Status: "error"`, `Error.Type: "Canceled"`.
- An interpreter that sends over its bridge what is not a frame of its protocol is ended at once: `Status: "error"`, `Error.Type: "ResponseDecodeError"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, and a message that says what was wrong.
- An interpreter that exits with an error before answering (`sys.exit(1)`, a crash, a kill by the kernel's out-of-memory killer) produces `Status: "error"`, `Error.Type: "Exception"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, with the tail of what it wrote on its descriptor 2, capped at `maxErrorBytes` (default 64 KiB), as the message. One that exits without an error and without answering (`os._exit(0)`) fails the same way with the message `the interpreter ended without an answer`.
- A `MemoryError` that the function does not handle — on Linux, an allocation beyond the memory limit — produces `Status: "error"`, `Error.Type: "MemoryLimitExceeded"`, `ResolvedCode: CS_RUNTIME_MEMORY_LIMIT`, and the message `the function used more memory than its limit of N MB`. The runtime lets the `MemoryError` end the interpreter, and the classifier looks for it in the last 4 KiB of what Python printed, because an interpreter without memory cannot always print a whole traceback.
- An interpreter that the system ended at its limit of processor time produces `Status: "error"`, `Error.Type: "CPULimitExceeded"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, and the message `the function used more than N seconds of processor time`.
- On a system other than Linux, an interpreter that ended itself as it does when the process that started it is gone (exit code 71, see [Process isolation](#process-isolation)) while the runner, which is that process, is there to read it produces `Status: "error"`, `Error.Type: "RuntimeCrashed"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, and the message `the interpreter ended itself as though the process that started it were gone`: whatever made it end so, the function did not fail. A function that exits with 71 itself is classified the same way.
- An audit-hook denial that ends the function produces `Status: "error"`, `Error.Type: "CapabilityDenied"`, `ResolvedCode: CS_RUNTIME_CAPABILITY_DENIED`. The hook raises `cs.CapabilityDenied`, a `PermissionError`; when one reaches the runtime unhandled, the bootstrap prints the traceback and ends the interpreter with exit code 77, which is how the runner knows (`runSource` in `interpreter.go`). What the function writes does not count, nor does a denial it caught before it failed for another reason. A function that exits with 77 itself is classified the same way. See [Error Codes](Reference-Error-Codes).
- An interpreter that is to run in namespaces of its own on a system whose kernel or container policy refuses them produces `Status: "error"`, `Error.Type: "IsolationUnavailable"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`, and a message that says what was refused. The function's code does not run.
- A missing `python3` binary on the host produces `Status: "error"`, `Error.Type: "RuntimeUnavailable"`, `ResolvedCode: CS_RUNTIME_EXCEPTION`. The runner checks `exec.LookPath(python3)` before spawning anything, so the failure is fast and the operator gets a clear "python3 not on PATH" message rather than a cryptic exec error.
- A bundle that does not contain `function.py` produces `Status: "error"`, `Error.Type: "BundleError"`, `ResolvedCode: CS_VALIDATION_MANIFEST_INVALID`. A bundle with a malformed `manifest.json` produces the same `ResolvedCode` with `Error.Type: "ManifestError"`.

Truncation is independent of error classification. When the response the handler returned takes more than `maxResultBytes` (default 256 KiB) encoded as JSON, the end of its body is cut until it fits, as in every runtime (`runtime.CapResult`), the runner sets `ExecutionOutput.Truncated = true`, and the invoker stamps `X-CS-Truncated: response` on the result's headers. The cap is on the encoding, so a body full of `<` is cut sooner than its length suggests. An answer larger than a frame, 8 MiB as JSON, fails with `ValidationError`. The log, of `cs.log`, of what the function prints and of what the interpreter writes on its descriptors, is cut at `maxLogBytes` (default 1 MiB), and `Truncated` is set; the activation still completes successfully.

The full error table for cs-python is:

| Outcome | `Status` | `Error.Type` | `ResolvedCode` |
| --- | --- | --- | --- |
| Successful response | `success` | (none) | `""` |
| `cs.CsError` | `error` | `Exception`, with `Error.Code` and `Error.Retryable` | `CS_RUNTIME_EXCEPTION` |
| `cs.HostError` let through | `error` | `Exception`, `EgressDenied` or `ActivityCanceled` | `CS_RUNTIME_EXCEPTION`, `CS_EGRESS_DENIED` or `CS_CADENCE_CANCELED` |
| Any other exception, `function.py` not loaded, no handler | `error` | `Exception` | `CS_RUNTIME_EXCEPTION` |
| Value not JSON, or breaks the response rule | `error` | `ValidationError` | `CS_RUNTIME_EXCEPTION` |
| Wall-time deadline fired | `timeout` | `Timeout` | `CS_RUNTIME_TIMEOUT` |
| Caller stopped waiting | `error` | `Canceled` | `CS_RUNTIME_EXCEPTION` |
| Bridge broken by the interpreter | `error` | `ResponseDecodeError` | `CS_RUNTIME_EXCEPTION` |
| `python3` not on PATH | `error` | `RuntimeUnavailable` | `CS_RUNTIME_EXCEPTION` |
| Namespaces refused (Linux, `isolation.python: namespaces`) | `error` | `IsolationUnavailable` | `CS_RUNTIME_EXCEPTION` |
| Bundle missing `function.py` | `error` | `BundleError` | `CS_VALIDATION_MANIFEST_INVALID` |
| Manifest malformed | `error` | `ManifestError` | `CS_VALIDATION_MANIFEST_INVALID` |
| Bundle path traversal | `error` | `TempDirError` | `CS_RUNTIME_EXCEPTION` |
| Audit hook denial | `error` | `CapabilityDenied` | `CS_RUNTIME_CAPABILITY_DENIED` |
| Unhandled `MemoryError` (memory limit, Linux) | `error` | `MemoryLimitExceeded` | `CS_RUNTIME_MEMORY_LIMIT` |
| Processor-time limit of the interpreter | `error` | `CPULimitExceeded` | `CS_RUNTIME_EXCEPTION` |
| Interpreter ended itself as though its parent were gone (systems other than Linux) | `error` | `RuntimeCrashed` | `CS_RUNTIME_EXCEPTION` |
| Any other end without an answer | `error` | `Exception` | `CS_RUNTIME_EXCEPTION` |
| Function process ended without an answer | `error`, or `timeout` for `Timeout` | `RuntimeCrashed`, `CPULimitExceeded`, `Canceled` or `Timeout` | `CS_RUNTIME_EXCEPTION`, or `CS_RUNTIME_TIMEOUT` for `Timeout` |

The last row comes from the invoker, not from the adapter: it applies when the function process around the interpreter ends without an answer (see [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function)). The HTTP gateway answers a failure with `504 CS_RUNTIME_TIMEOUT` for status `timeout`, `500 CS_RUNTIME_MEMORY_LIMIT` for `MemoryLimitExceeded`, and `500 CS_RUNTIME_EXCEPTION` for the rest. The values of the version's secrets are replaced by `[redacted]` in the log and the error, as in every runtime.

## Performance characteristics

The dominant cost of a cs-python activation that starts an interpreter is the CPython cold start. The runner forks a new `python3` process, on Linux in new namespaces, the kernel loads `libpython3.so`, CPython runs its startup sequence (parser init, builtins, codec registry), and only then does the bootstrap install the audit hook and the module `cs` and load the bundle. It is larger on a cold node or under memory pressure. A function process pays it for the first activation of a version, and after an activation that leaves the interpreter unfit; the next activations go to the [kept interpreter](#kept-interpreters), and cost a request and an answer over its bridge. On an Apple M1 Max, a whole invocation of a handler that answers at once took about 31 ms with a new interpreter (`BenchmarkAnInvocation`) and about 0.1 ms with a kept one (`BenchmarkAnInvocationOfAKeptInterpreter`); through a function process, as an invoker runs it, about 30 ms in a spare process and 0.2 ms in a kept one (`BenchmarkPoolExecutePython` in `internal/worker`). In a Linux container under Docker Desktop on the same Mac, with the interpreter in namespaces of its own, the same took about 19 ms with a new interpreter and 0.13 ms with a kept one, and through a function process 19 ms in a spare process and 0.25 ms in a kept one. For an interpreter kept outside namespaces, as on macOS, each answer is followed by the measure of its [scratch dir](#the-scratch-dir-and-its-quota): about 0.03 ms on that Mac and 0.01 ms in the Linux container for a bundle of a few files, and more with the directories and files of the bundle, 18 ms and 7 ms for 3,000 files in 300 directories (`BenchmarkTheMeasureOfAScratchDirectory`).

A host call goes over the bridge and back: the call is encoded as JSON in the interpreter, written to a pipe, decoded and served by the runner, and its answer comes back the same way. On the same machine a `cs.kv.get` over keys in memory took about 18 µs from the call in Python to its answer in Python, of which about 2.6 µs are the runner's (`BenchmarkAHostCallOverTheBridge`, `BenchmarkTheRunnersSideOfAHostCall` in `internal/runtime/python/bench_test.go`); the rest is the two processes waking each other up and Python's JSON. A line of `cs.log` or `print`, which has no answer, took 4 to 6 µs. Most of a call is the two processes waking each other up, and that depends on the machine: in a Linux container under Docker Desktop on the same Mac, where a bare round trip over a pipe between two processes takes about 39 µs (8 µs on macOS itself), a `cs.env.get` took 67 µs, and 78 µs from an interpreter in namespaces of its own. A call to the platform's services adds their own time.

Steady-state throughput, by contrast, is good. Once the interpreter is up, CPython itself is fast, every interpreter is a process of its own that serves one activation at a time, and the kernel handles fanout naturally — N concurrent activations are N independent processes that the operating system distributes across cores without any GIL contention between them.

When choosing between runtimes for a new function, the rule of thumb is:

- **cs-js** when the function is small, latency-sensitive, and can be expressed in JavaScript. cs-js runs on goja, a JavaScript interpreter written in Go; it has the lowest cold start of the three runtimes, and its host calls are calls of Go functions in the same process.
- **cs-python** when the function relies on Python idioms or libraries that have no JavaScript equivalent — pandas-style data shaping, scientific code, or porting an existing Python codebase. It has the same host calls as cs-js, checked the same way; cold start is higher, and a host call costs a round trip over the bridge.
- **cs-wasm** when the function is performance-critical, the publisher controls the toolchain, or the supply chain matters enough to want a deterministic binary. cs-wasm runs on wazero; a module reaches the host only through the `env` imports the runtime registers (WASI is not registered), and the runtime caps its linear memory. See [Runtime cs-js](Creating-Functions-JavaScript) and [Runtime cs-wasm](Creating-Functions-WebAssembly) for the comparable contracts.

The decision is not binary: a workload that starts in cs-python because the publisher needed a particular library can migrate to cs-js once the library dependency is gone, without changing the manifest's `capabilities`, `limits`, or trigger configuration. The runtime is one field on the manifest; everything else — naming, versioning, alias promotion, capability declaration, trigger binding — is runtime-independent.

A second consideration is **observability parity**. The activation record shape is the same across runtimes: `Status`, `Result`, `Error`, `Logs`, `DurationMS`, `Truncated`. The same dashboards, alerting rules, and trace correlation IDs work for a cs-python activation as for a cs-js or cs-wasm activation.

## Python version and dependencies

The cs-python adapter does not pin a specific Python minor version. It resolves `python3` from the invoker host's `PATH` at every invocation via `exec.LookPath`, which gives the operator the option to swap the binary on a running pod without restarting the invoker. In practice the runtime requires CPython 3.8 or newer: the audit hook relies on `sys.addaudithook`, which landed in 3.8. The tests run on CPython 3.13 and 3.14. Operators deploying the invoker should treat `python3` on the container image the same way they treat any other runtime dependency: pin it, audit it, and rebuild when the upstream interpreter ships a security release.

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

The capability model on the manifest is identical to cs-js: an allowlist of KV prefixes and operations, an allowlist of codeQ publish topics, an allowlist of HTTP egress hosts with a per-call timeout cap. The control plane validates this block at publish time (`Manifest.Validate` in `internal/domain/manifest.go`), and the runner enforces it on every host call, on the Go side of the bridge, with the same `runtime.Host` that serves cs-js: what runs in the interpreter cannot inspect or rebind the check. `cs.http.fetch` applies the manifest's `allowHosts`, the tenant's egress policy and the block of private addresses before the request, at every redirect and when the connection is dialed, exactly as for cs-js (see [Security](Operators-Security#egress-allowlists)).

Inside the interpreter, the bootstrap in `internal/runtime/python/host.go` installs a **best-effort denylist** through `sys.addaudithook` before any code of the function runs. The hook fires for every audit event CPython emits and raises `cs.CapabilityDenied("CS_RUNTIME_CAPABILITY_DENIED: cs-python blocks event %r")`, a subclass of `PermissionError`, when the event name appears in a small frozenset of dangerous gadgets:

- Process spawn and exec: `os.system`, `subprocess.Popen`, `os.exec*`, `os.fork`, `os.forkpty`, `os.posix_spawn`, `os.posix_spawnp`.
- Sockets: `socket.__new__` (covers `socket.socket()` constructors), `socket.bind`, `socket.connect`.
- Dynamic native loading: `ctypes.dlopen`, `ctypes.LoadLibrary`, `ctypes.cdll.LoadLibrary`, and finding a function of a library: `ctypes.dlsym`, `ctypes.dlsym/handle`; calls through `_ctypes.call_function`: `ctypes.call_function`.
- Arbitrary memory access: `ctypes.addressof`, `ctypes.cdata`, `ctypes.string_at`, `ctypes.wstring_at`, `ctypes.PyObj_FromPtr`.
- Lifting the limits of the process: `resource.setrlimit`, `resource.prlimit`.
- Signals to any process, the server and other functions among them: `os.kill`, `os.killpg`, `signal.pthread_kill`.
- Shared memory, which the memory limit does not count: `mmap.__new__`.

A denial that ends the function maps to `ResolvedCode: CS_RUNTIME_CAPABILITY_DENIED`. The hook is **defence in depth, not a hermetic sandbox** — a determined adversary inside the Python interpreter can usually defeat an in-process audit hook through native-module loading or by rebinding `sys.audit`. The host calls do not depend on it, since the runner checks them; on Linux the namespaces of the interpreter, not the hook, are what keeps a function from the host's files, its processes and its network (see [Process isolation](#process-isolation)). Operators who need more can add a seccomp profile that denies the same syscalls the audit hook denies in-process, and per-activation containers (gVisor, Firecracker, or a similar boundary) for high-risk tenants. See [Security](Operators-Security) for the platform threat model.

The socket rule reaches further than raw sockets. CPython raises the `socket.__new__` audit event whenever any code creates a socket, and `urllib`, `http.client` and every other network library create theirs through `socket.socket`. So `urllib.request.urlopen("https://api.example.com/...")` fails, with `URLError: <urlopen error CS_RUNTIME_CAPABILITY_DENIED: cs-python blocks event 'socket.__new__'>`: the network of a cs-python function is `cs.http.fetch`, which the runner makes for it, within the manifest's `capabilities.http` and the tenant's egress policy. On Linux the interpreter's network namespace has nothing to reach in any case.

A short audit-hook walkthrough makes the gate easier to reason about:

```python
import os, sys, json, hashlib
import cs


def handler(event, ctx):
    print(os.getcwd())                                # OK: a line of the log
    digest = hashlib.sha256(b"abc").hexdigest()       # OK
    res = cs.http.fetch("https://api.example.com/health", timeout_ms=2000)  # OK when the manifest allows the host

    # Denied: urllib creates a socket, which triggers sys.audit("socket.__new__", ...).
    import urllib.request
    urllib.request.urlopen("https://api.example.com/health", timeout=2)  # raises URLError(... CS_RUNTIME_CAPABILITY_DENIED ...)

    # Denied: subprocess.Popen triggers sys.audit("subprocess.Popen", ...).
    import subprocess
    subprocess.Popen(["/bin/echo", "hi"])             # raises cs.CapabilityDenied("CS_RUNTIME_CAPABILITY_DENIED ...")

    # Denied: ctypes.CDLL triggers sys.audit("ctypes.dlopen", ...).
    import ctypes
    ctypes.CDLL("libc.so.6")                          # raises PermissionError(...)
```

The audit-hook source is small enough to read in one sitting (`internal/runtime/python/host.go`), and `TestRunnerBannedSubprocessDenied` in `runner_test.go` pins the denial behaviour on every CI run. Any change that loosens the denylist must update the test, and any change that tightens it must update this page.

## Worked example

The example below is a reconciliation handler: it reads state, calls an external service, writes state back and returns a summary. Its manifest grants the prefix `recon:` with the ops `get` and `setIf`, and the host `api.example.com`.

```python
import cs


def handler(event, ctx):
    account_id = event["account_id"]
    cs.log.info("reconcile start", {"account": account_id})

    key = "recon:%s:last_balance" % account_id
    stored = cs.kv.get(key)
    last = stored or {"balance": 0, "version": 0}

    try:
        res = cs.http.fetch(
            "https://api.example.com/accounts/%s/statements/latest" % account_id,
            headers={"accept": "application/json"},
            timeout_ms=1500,
        )
    except cs.HostError as e:
        # The upstream could not be reached: let queued work try again.
        raise cs.CsError("UPSTREAM_UNREACHABLE", str(e), retryable=e.retryable)
    if res.status != 200:
        cs.log.warn("statement fetch", {"status": res.status})
        return {"statusCode": 502, "body": "upstream unavailable"}

    statement = res.json()
    delta = statement["closing_balance"] - last["balance"]
    state = {"balance": statement["closing_balance"], "version": last["version"] + 1}
    if stored is None:
        written = cs.kv.set_if(key, state, if_absent=True, ttl_seconds=86400)
    else:
        written = cs.kv.set_if(key, state, equals=stored, ttl_seconds=86400)
    if not written:
        raise cs.CsError("CONCURRENT_UPDATE", "the balance changed while it was reconciled", retryable=True)
    cs.log.info("reconcile done", {"account": account_id, "delta": delta})

    return {"account_id": account_id, "delta": delta, "new_balance": state["balance"], "version": state["version"]}
```

The handler returns a dict without a `statusCode`, so the caller gets `200` with the summary as JSON. Each `cs.log` call is one line of the activation's log. `cs.kv.set_if` writes the new state only if nobody changed it since it was read; a function that loses that race fails with a code of its own and `retryable=True`, and queued work runs it again. A request to a host the manifest does not list fails with `cs.HostError` and the code `CS_RUNTIME_CAPABILITY_DENIED` before anything is sent.

## Limitations and roadmap

The known limitations of the cs-python adapter, and the work staged to address them, are:

- **Cold start.** Starting CPython is the dominant cost of the first activation of a version in a function process, of every activation of `cs fn test` and of `isolation.mode: none`, and of the activation after one that leaves its interpreter unfit. Later activations go to the [kept interpreter](#kept-interpreters).
- **Host calls one at a time.** The runner serves the calls of one invocation one after another. Threads of a function may call at once, and wait their turn.
- **In-process gates.** The `sys.addaudithook` denylist in `internal/runtime/python/host.go` is best-effort, and so is, on systems other than Linux, the thread that ends an interpreter with the process that started it (see [Process isolation](#process-isolation)); the host calls are checked by the runner, and on Linux the namespaces keep the interpreter from the host and the system ends it with that process.
- **No native extensions.** Pure-Python wheels can be vendored into the bundle; C extensions and any `.so`-loading dependency are denied by the audit hook, on Linux the scratch dir is mounted so that nothing in it can be loaded as a library, and they would not survive the activation-scoped scratch dir anyway.
- **Memory cap on Linux only.** On Linux the interpreter limits its data to the version's `memory_mb` (`RLIMIT_DATA`, see [Process isolation](#process-isolation)). Other systems have no such limit for a process to put on itself, and there a cs-python function's memory is not limited.
- **A scratch dir with a quota, in memory on Linux.** A function has `cs_invoker_pool.limits.python_scratch_mb`, 64 MB by default, for what it writes to its working directory and `/tmp`, and in namespaces those bytes are memory of the invoker (see [The scratch dir and its quota](#the-scratch-dir-and-its-quota)). The quota is the invoker's: a version cannot ask for more. Outside namespaces only what is left from one activation to the next is held to it.
- **No workflow handlers.** Python is **not** a supported runtime for workflow / DecisionTask handlers; the workflow scheduler routes only to cs-js workers today. The workflow contract requires a different host surface (activity scheduling, history replay).

## Local development parity

The cs-python adapter is the same code path in its tests and in the cluster: `internal/runtime/python.Runner` is what the Go test suite drives and what the invoker uses to execute a published activation. The runner discovers `python3` from PATH (`exec.LookPath` at every invocation), installs the audit hook and the module `cs`, scrubs the environment, and applies the wall-time deadline in both places.

The `cs` CLI covers Python bundles as it does the other runtimes. `cs fn init <dir> --runtime python` writes a function with `function.py` and `cs.pyi` (or install [`sous-function`](#types-for-an-editor) for the same types), and `cs fn create <name> --runtime python` creates it with `function.py` as its entry. `cs fn test <dir>` and `cs publish <name> <dir>` read `manifest.json` and, because the manifest says `cs-python`, `function.py` from the directory; only those files go into the bundle, so a `vendor/` directory next to them is not uploaded (see [Python version and dependencies](#python-version-and-dependencies)). `cs fn test` runs the bundle through the same `python.Runner`, with the same isolation flags, audit hook, scrubbed environment, resource limits and checks of the manifest, but without the namespaces of an invoker: it runs the developer's own code, as the developer, under the deadline of the manifest's `limits.timeoutMs` (3 seconds without one), as tenant `local` and namespace `local`. Offline, `cs.kv`, `cs.codeq.publish` and `cs.http.fetch` fail with a `cs.HostError` that says so, as they do for cs-js; with `--stack <file> --tenant <tenant>` they reach the storage, the queue and the network of a stack as that tenant (see [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack)). `--env` gives `cs.env` its secrets. The CLI needs `python3` on the `PATH` of the machine it runs on.

A handler is an ordinary function, so a test of its own can import `function.py` and call `handler(event, ctx)` with a stand-in module `cs` in `sys.modules`. Only `cs fn test` and the Go tests run it with what the runner adds around it: the isolation flags, the audit hook, the scrubbed environment, the deadline and the real host calls. See [Local Dev to Publish](Tutorial-Local-Dev-to-Publish) for the publish workflow, which is the same for every runtime.

## Testing the runtime itself

The cs-python adapter is covered by a Go test suite in `internal/runtime/python`. Every test that needs a real Python interpreter skips when `python3` is not on the PATH, and the suite pins the behavioural contract documented on this page:

- `frame_test.go` — the codec of the bridge, fuzzed (`FuzzFrameReader`, `FuzzDecodeMessage`): it decodes bytes a function writes.
- `dispatch_test.go` — each host call dispatched to a `runtime.Host` over doubles, the typed error of a call, and that `retryable` is what the contract lists for each code.
- `handler_test.go` — end to end with a real interpreter: the handler and its answer, the event and the ctx, `print` that does not change the answer, every host call of the module `cs`, heartbeats, calls of another function with `cs.invoke`, the error model, a function that breaks or floods its bridge, the deadline and a caller that goes away in the middle of a host call, and threads that call at once.
- `runner_test.go` — the timeout, an exception, the audit hook's denial, the log, a missing `function.py`, a missing `python3`, and the registry.
- `response_rule_test.go` and `result_cap_test.go` — the response rule of the contract and the cap of a result.
- `bench_test.go` — what a host call over the bridge and a whole invocation cost.

The limits are pinned in `internal/runtime/python/limits_test.go`: `TestAFunctionCannotTakeMoreMemoryThanItMay` (Linux), `TestTheLimitsOfTheInterpreterCannotBeLifted` and `TestAFunctionIsEndedAtItsProcessorTime`.

That an interpreter ends with the process that started it is pinned, for the systems where the interpreter does it itself, in `parent_other_test.go`, which runs on macOS and not on Linux: `TestAnInterpreterEndsWithTheProcessThatStartedIt` kills the process that started the interpreter of a function that is busy, of one that left its group, of one that closed the descriptors it found open, and of one whose interpreter is kept, and finds the interpreter gone; the tests next to it hold an interpreter that starts without its parent, the outcome of one that took its parent for gone, and the threads a function finds.

Kept interpreters are pinned in `kept_test.go`: a module that counts its activations shows the interpreter serves the next activations of its version and no other (`TestAKeptInterpreterServesItsVersionOnly`, by tenant, namespace, function, version, bundle, secrets and memory), that each activation finds the process as the module left it and sees its own secrets, that it is replaced when it may be broken and before its processor time runs short, and that each activation is held to its deadline, its processor time, its memory and the cap of its result. The tests of the response rule, of the error model, of the descriptors the interpreter holds and of the namespaces run their functions through a kept interpreter as well, and `internal/worker` holds a function process to the interpreter it keeps.

How the processor time of an interpreter is measured is pinned in three files. `child_test.go` holds the order in which a process is read and collected, with a simulated table of processes that gives a number away as soon as it is free. `cpu_test.go` gives the runner a clock of the test, on Linux and macOS: what the interpreter says does not count, time used between activations does, and an interpreter that cannot be measured is not kept. `cpu_linux_test.go` holds the system's own clock and the end of real processes, and runs on Linux only: a run on macOS says nothing about them.

On Linux the tests run every interpreter in namespaces of its own where the system allows it, and the namespaces are pinned in `internal/runtime/python/isolation_test.go` and `sandbox_linux_test.go`: `TestAnInterpreterIsClosedOffFromTheOthersAndTheServer` starts two interpreters and shows that the second cannot list the first, open its bridge through `/proc/<pid>/fd`, read its code through `/proc/<pid>/cwd` or its environment, open a file of the server's user outside its scratch dir, or see the host's network interfaces; `TestAnIsolatedInterpreterHasNoNetwork`, `TestAnIsolatedInterpreterHoldsNoPrivilege`, `TestAnIsolatedInterpreterEndsWithTheProcessThatStartedIt`, `TestASandboxThatCannotBeBuiltSaysWhy` and `TestAFunctionFailsWhereItCannotBeIsolated` pin the rest. Where the kernel or the container refuses the namespaces, these tests skip and say why; with `SOUS_REQUIRE_PYTHON_ISOLATION` set, as the Linux job of the CI sets it, they fail instead. With isolation off, `proc_linux_test.go` shows that a second interpreter cannot open the bridge or the environment of the first under `/proc` (it skips when the tests run as root, who opens them all), and that the bootstrap leaves nothing of ctypes a function could call.

The quota of the scratch dir is pinned in three files. `scratch_isolated_test.go` holds an interpreter in namespaces to it: the room `os.statvfs` reports is the quota to the byte and to the entry, a write past it fails with `ENOSPC` and is the function's own failure, a kept interpreter reaches it over its activations, `/work` and `/tmp` share it, a bundle larger than it runs, and nothing in the scratch dir can be run (`TestNothingInTheScratchOfAnIsolatedInterpreterCanBeRun`). `scratch_test.go` runs on every system: a kept interpreter that left more than the quota is replaced and its directory removed, one within it is kept, a link out of the directory is not followed, and no file grows beyond the quota. `scratch_measure_test.go` holds the measure itself: what it counts, where it stops, and what it cannot measure.

`internal/runtime/types` holds `cs_python.pyi` to the module the runtime gives a function, and `spec/host_calls_test.go` holds the host calls the contract names for `cs-python@1` to those the stub declares. The parity harness under `internal/runtime/parity` covers cross-runtime behavioural invariants, but every fixture in `test/parity/fixtures/` has cs-js guest code only, so its cs-python cells are skipped until fixtures carry cs-python code (see [Parity Harness](Development-Tools-Parity-Harness)).

## Observability for cs-python activations

A cs-python activation surfaces the same observability fields as any other runtime, with two cs-python-specific notes worth flagging:

- **The log has levels.** A line of `cs.log.info`, `cs.log.warn` or `cs.log.error` is `[info] ...`, `[warn] ...` or `[error] ...`, as in cs-js; a line the function prints is `[info] ...`, and one it writes to standard error `[error] ...`. The 1 MiB cap on `maxLogBytes` applies to all of them together.
- **Cold-start latency dominates short activations that start an interpreter.** A handler that does nothing useful still takes the time `python3` needs to load, when its function process has no interpreter of its version kept. Operators alerting on the duration of cs-python activations should set wider thresholds than for cs-js, from measurements of their own installation. The metrics are the same for every runtime: `cs_invocations_total` carries a `runtime` label, so cs-python runs can be told apart; `cs_invocation_duration_seconds` is labelled by `tenant` and `trigger` only.

See [Observability](Operators-Observability) and [Capacity and Limits](Operators-Capacity-and-Limits) for the dashboards, the suggested SLO bands, and the rationale behind the truncation caps.

## Operational considerations

A few platform-side concerns are worth flagging for operators standing up an invoker that runs cs-python functions:

- **Namespaces.** On Linux the invoker runs each interpreter in user, mount, PID, network, IPC and UTS namespaces of its own, which the kernel and the container's seccomp and AppArmor profiles must let it create and mount in. A cs-python function that fails with `IsolationUnavailable` says they do not; [Security](Operators-Security#the-runtimes) has the details and what `cs_invoker_pool.isolation.python: none` gives up.
- **Image size.** A `python3` install plus the standard library adds roughly 25–40 MiB to the container image, depending on whether the operator also installs `python3-dev` and `pip`. The runner does not need `pip` at runtime — bundles are vendored — so the image can omit it.
- **CPython security patches.** Operators are responsible for keeping `python3` patched. The cs-python adapter shells out to whatever `python3` is on PATH, so a fix in CPython is applied by rebuilding the container with the patched interpreter; no code change to Sous is required.
- **Audit-hook coverage.** The denylist in `host.go` covers the most common capability-escape gadgets but is not exhaustive. Operators concerned about a specific gadget should add a seccomp profile at the node level that denies the matching syscall; the audit hook and the seccomp profile compose. The list of audit events CPython emits is documented at [docs.python.org](https://docs.python.org/3/library/audit_events.html); the cs-python denylist is a subset, and operators can extend it locally by patching `auditHookSource`.
- **Memory of the scratch dirs.** In namespaces the scratch dir of each interpreter is a tmpfs: the files of its bundle and what its function wrote, up to `cs_invoker_pool.limits.python_scratch_mb`, are memory of the invoker's container, besides the `memory_mb` of the function, for every cs-python function that runs and every one a kept process keeps. [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) has the sum.
- **Memory of the runner.** The runner holds at most one frame of an interpreter at a time, 8 MiB at most, besides the log of the invocation, cut at `maxLogBytes`; concurrent activations multiply that bound by the per-replica concurrency limit.

These notes are not blockers — the adapter ships and runs without operator intervention — but they form the short list of things to verify when a new cluster comes online and the cs-python runtime is enabled for tenants for the first time.

## See also

- [Runtime cs-js](Creating-Functions-JavaScript) — the reference runtime contract this page mirrors.
- [Concepts Capabilities and Isolation](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) — the platform-wide capability model and how runtimes enforce it.
- [Error Codes](Reference-Error-Codes) — the full table of `CS_*` codes and how each runtime maps failures into them.
- [Capacity and Limits](Operators-Capacity-and-Limits) — `timeoutMs`, `memoryMb`, `maxConcurrency`, and truncation defaults.
- [Security](Operators-Security) — the threat model and the network egress / private-IP rules every runtime must satisfy.
- [Managing Functions Packages](Managing-Functions-Packages) — bundle layout, vendoring conventions, and the canonical tar contract.
