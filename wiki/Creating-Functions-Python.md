# Creating Functions: Python

The `cs-python` runtime runs functions written in Python. You write a handler in `function.py` and describe the function in `manifest.json`, its **manifest**: the runtime, the limits and the capabilities. A **capability** is something the manifest lets the function reach, such as the key-value store or an outside host. The module `cs` gives the handler the same host calls as [JavaScript](Creating-Functions-JavaScript) and [WebAssembly](Creating-Functions-WebAssembly).

Your code runs on the host's own CPython, in a separate `python3` process. You have the standard library. To use other pure-Python packages, [ship them in the bundle](#python-version-and-dependencies).

> **Warning:** `cs-python` is not a sandbox and does not isolate tenants from each other by itself. The checks inside the interpreter are best effort. On Linux, namespaces keep the interpreter from the host's files, processes and network. On other systems, or with `cs_invoker_pool.isolation.python: none`, nothing does. See [Process isolation](#process-isolation) and [Security](Operators-Security#the-runtimes).

## Before you start

- Build or install the `cs` CLI: see [Prerequisites](Developers-Prerequisites).
- Put a `python3`, CPython 3.8 or newer, on the `PATH` of the machine that runs the function. `cs fn test` needs it on yours. `cs doctor` checks it.

## Write and test a function

1. Create a function from the Python template:

   ```bash
   cs fn init greeter --runtime python
   ```

   The directory `greeter` holds `function.py`, `manifest.json`, `cs.pyi` (types for your editor) and a `README.md`.

2. Replace the content of `greeter/function.py`:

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

3. Run it on your machine:

   ```bash
   cs fn test greeter --data '{"name":"Ada"}'
   ```

   ```text
   [info] greeting Ada
   activation 97deaa73-8434-471c-975f-d90e74c216a0: success in 40ms
   200
   x-cs-runtime: cs-python

   hello Ada
   ```

4. Publish it and point the alias `dev` at the new version:

   ```bash
   cs fn deploy greeter --alias dev --invoke-http-roles cs:function:invoke:http
   ```

[Getting Started](Developers-Getting-Started) shows how to log in and call the function. [Test on your machine](#test-on-your-machine) says how `cs fn test` differs from a server.

## Handler contract

The runtime loads `function.py` once and calls `handler(event, ctx)` for each **activation**, which is one run of the function. What the handler returns is the response.

### Choose the handler

The manifest's `handler` is always `"default"`. For Python it means the function named `handler` at the top level of `function.py`. To use another name, mark the function with `@cs.handler`:

```python
import cs


@cs.handler
def respond(event, ctx):
    return {"statusCode": 200, "body": "hello " + event["name"]}
```

Rules:

- **A marked function wins** over one named `handler`.
- **Mark one function at most.** A file that marks two, or has no handler, fails with an `Exception` whose message starts with `INVALID_HANDLER`.
- **Use `def`, not `async def`.** The runtime runs no event loop, and a coroutine handler fails with an `Exception`.
- **Top-level code runs when the file loads**, before the request arrives. It can make host calls and print.
- **`__name__` is `"function"`.** A block under `if __name__ == "__main__":` does not run, so you can use one to call the handler by hand.
- **Standard input is not available.** Reading `sys.stdin` fails: the request is in the arguments. To convert a function that read its request from standard input, see [Migrations](Operators-Migrations#cs-python-functions-are-handlers).

### Return a response

Every runtime applies the same [response rule](Reference-Host-Contract#response):

| The handler returns | The response |
| --- | --- |
| `{"statusCode": <number>, "headers": {...}, "body": "..."}` | That response. `headers` defaults to `{}`, `body` to `""` and `isBase64Encoded` to `False`. Other fields are dropped. |
| Any other JSON value: a dict without a numeric `statusCode`, a list, a string, a number, a bool | `200`, with the value as JSON in the body and `content-type: application/json`. |
| `None`, or nothing | `200` with no headers and an empty body. |
| A value `json.dumps` cannot encode: `bytes`, a `set`, `NaN`, an object | The activation fails with `ValidationError`: `the answer cannot be encoded as JSON`. |

In the first form, `statusCode` must be an integer from 100 to 599, `headers` a dict of strings and `body` a string. Anything else fails with `ValidationError`.

- **A `statusCode` that is not a number**, such as `"200"`, does not make a response of the first form. The whole dict becomes the JSON body.
- **To return bytes**, encode them in base64 and set `"isBase64Encoded": True`.

### Write to the log

| You write with | Level |
| --- | --- |
| `cs.log.info`, `cs.log.warn`, `cs.log.error` | The one you name |
| `print` or `sys.stdout` | `info` |
| `sys.stderr` | `error` |

Nothing you print changes the response. A line goes to the log when it ends, and text without a newline goes when the handler returns. Lines keep the order in which you wrote them, and each thread writes its own lines. Output written directly to descriptors 1 and 2, below `sys.stdout` and `sys.stderr`, is also logged, at `info` and `error`, but not in order with the other lines.

## The ctx

`ctx` is a dict with the same content in every runtime:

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

- **`trigger.type`** is `http`, `api`, `schedule`, `subscription`, `cadence` or `invoke` (another function called this one).
- **`trigger.source`** says where the call came from. A schedule gives `schedule_name` and `tick_id`; a subscription gives `binding`, `topic`, `envelope_id` and `delivery`. Queued work carries `attempt`, and `retry_of` from the second attempt on. [The ctx object](Creating-Functions-JavaScript#the-ctx-object) lists the keys of each trigger.
- **`deadline_ms`** is when the activation must end, in Unix milliseconds. To know how long you have left: `ctx["deadline_ms"] - int(time.time() * 1000)`.

## Host calls: the module cs

`import cs` gives the function everything it can reach outside its process. The runtime installs the module before `function.py` loads, so a file named `cs.py` in your bundle does not replace it.

The **runner**, the Go code that started the interpreter, makes each call for the function. It checks the call against the manifest and confines it to the function's tenant.

### Log, storage, messages and secrets

| Call | What it does | Capability it needs |
| --- | --- | --- |
| `cs.log.info(*values)`, `cs.log.warn(*values)`, `cs.log.error(*values)` | Writes one log line: the values joined by spaces, strings as they are and anything else as JSON. | None |
| `cs.kv.get(key)` | Returns the value, decoded from JSON, or `None`. Stored text that is not JSON, as a `cs-wasm` function may store, comes back as a `str`. | `kv`, op `get` |
| `cs.kv.set(key, value, ttl_seconds=0)` | Stores a JSON value for `ttl_seconds`, or until it is deleted when that is 0. | `kv`, op `set` |
| `cs.kv.delete(key)` | Removes a key. | `kv`, op `del` |
| `cs.kv.incr(key, by=1, ttl_seconds=0)` | Atomically adds an integer to the integer under the key, 0 when it has none, and returns the sum. The TTL applies only to a key the call creates. | `kv`, op `incr` |
| `cs.kv.set_if(key, value, if_absent=True, ttl_seconds=0)` | Atomically stores the value only if the key has none. Returns whether it did. | `kv`, op `setIf` |
| `cs.kv.set_if(key, value, equals=expected, ttl_seconds=0)` | Atomically stores the value only if the key holds a value equal to `expected`, compared as JSON. Returns whether it did. | `kv`, op `setIf` |
| `cs.codeq.publish(topic, payload)` | Publishes a JSON value on a codeQ topic. | `codeq.publishTopics` |
| `cs.env.get(name)` | Returns a secret of the version, or `None`. Secrets are never in `os.environ`. | None |
| `cs.env.list()` | Returns the names of the secrets. | None |

A value written by `cs-python` reads the same in the other runtimes. A value that `json.dumps` cannot encode raises `TypeError` or `ValueError` in your function, and nothing is sent.

### HTTP requests

```python
res = cs.http.fetch(
    "https://api.example.com/orders",
    method="POST",
    headers={"accept": "application/json"},
    json={"id": 7},
    timeout_ms=1500,
)
if res.status == 200:
    order = res.json()
```

- **Arguments.** Only the URL is positional. `method` defaults to `"GET"`. Pass either `body` (`str` or `bytes`) or `json`, not both. `json` sends the value as JSON and sets `content-type: application/json` unless you set that header.
- **Result.** A `cs.FetchResponse` with `status`, `headers` (names in lower case), `body` (`bytes`), `text()` and `json()`.
- **Where it can go.** The host must be in the manifest's `capabilities.http.allowHosts`, be allowed by the tenant's egress policy and not be a private address. The runner checks this before the request, at every redirect and when it connects. See [Security](Operators-Security#egress-allowlists).

This is the function's only way to the network: `urllib`, `http.client` and `socket` [do not work](#capability-enforcement).

### Call another function

```python
answer = cs.invoke("billing/charge@prod", {"amount": 7}, timeout_ms=2000)
receipt = answer.json()
```

`cs.invoke(ref, event=None, timeout_ms=0)` calls a function of the same tenant and waits for its result. The manifest must list the function in `capabilities.invoke.functions`.

- **Result.** A `cs.InvokeResponse`: a `dict` with `activationId`, `statusCode`, `headers`, `body` and `isBase64Encoded`. `text()` returns the body as text, decoded from base64 if needed. `json()` returns it decoded from JSON, or `None` when it is empty. You can return the dict as your own response.
- **Failure.** The call raises `cs.HostError` with the code `CS_INVOKE_FAILED`, or `CS_RUNTIME_TIMEOUT` when the called function ran out of time. If the called function failed with a `cs.CsError`, `e.function_error` holds that error. If you do not catch it, your function fails with the same code and `retryable`.

[Calling another function](Reference-Host-Contract#calling-another-function) covers refs, depth and deadlines.

### Cadence

`cs.cadence.heartbeat(details=None)` records the progress of the Cadence activity that the activation runs. It works only under the `cadence` trigger.

The other calls start and talk to workflows. They work under any trigger, on the tenant's domains that the manifest lists in `capabilities.cadence.domains`.

| Call | What it does |
| --- | --- |
| `cs.cadence.start_workflow(domain, workflow_id, workflow_type, task_list, input=None, *, execution_start_to_close_timeout_seconds, ...)` | Starts a run and returns `{"workflowId", "runId"}`. |
| `cs.cadence.signal_workflow(domain, workflow_id, signal_name, input=None, *, run_id=None)` | Sends a signal to a run. |
| `cs.cadence.signal_with_start_workflow(domain, workflow_id, workflow_type, task_list, signal_name, signal_input=None, *, input=None, execution_start_to_close_timeout_seconds, ...)` | Sends a signal, starting a run first when the workflow ID has no open one. Returns the run. |
| `cs.cadence.query_workflow(domain, workflow_id, query_type, args=None, *, run_id=None)` | Queries a run and returns its answer, decoded from JSON. |
| `cs.cadence.cancel_workflow(domain, workflow_id, *, run_id=None, cause=None)` | Asks a run to cancel itself. |
| `cs.cadence.terminate_workflow(domain, workflow_id, *, run_id=None, reason=None, details=None)` | Ends a run at once. |
| `cs.cadence.describe_workflow(domain, workflow_id, *, run_id=None)` | Returns a dict with the run's status, how it closed, its times, memo and search attributes. |
| `cs.cadence.workflow_result(domain, workflow_id, *, run_id=None, timeout_ms=0)` | Waits for a run to close and returns its result, decoded from JSON. |

`cs.pyi` lists the optional arguments. [Workflow Clients](Programming-Model-Workflow-Clients) explains the calls.

### Handle a failed call

A host call that fails raises `cs.HostError`, a subclass of `cs.CsError`:

| Attribute | Meaning |
| --- | --- |
| `e.code` | The platform's code, such as `CS_RUNTIME_CAPABILITY_DENIED` or `CS_STORAGE_READ_FAILED`. `CS_INTERNAL` when the error has no code. |
| `e.message` | What happened. |
| `e.retryable` | Whether making the call again may succeed. The [host contract](Reference-Host-Contract#errors) lists it for each code. |
| `e.function_error` | For `cs.invoke`, the `cs.CsError` the called function chose, or `None`. |

`str(e)` is `CODE: message`. You can catch the error and go on. If you do not, the function fails, as [Error propagation](#error-propagation) describes.

### Fail on purpose

Raise `cs.CsError` to fail with a code of your own:

```python
raise cs.CsError("CARD_DECLINED", "the card was declined", retryable=False)
```

- **The code** is a letter followed by up to 63 letters, digits, `_`, `.` or `-`. It must not start with `CS_`. With a code that breaks this rule, the function still fails, but the error carries no code.
- **`retryable`** says whether running the work again may succeed. Queued work that fails with `retryable=False` is not retried. See [Retries](Managing-Functions-Retries#what-counts-as-a-failure).

### Types for an editor

`cs fn init --runtime python` writes the type stubs of the module as `cs.pyi`, next to `function.py`. Editors and type checkers read them from there. The stubs are not uploaded with the function.

The stubs also declare the documents a handler receives and returns. The names exist at run time too, so you can annotate the handler:

```python
import cs


def handler(event, ctx: cs.Context) -> cs.Response:
    return {"statusCode": 200, "body": "hello " + event["name"]}
```

## Manifest extensions

Python uses the same manifest as the other runtimes. Only `runtime` and `entry` differ:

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

| Field | For `cs-python` |
| --- | --- |
| `runtime` | `"cs-python"`. |
| `entry` | Write `"function.py"`. The field is required, but its value is not compared with the runtime: the runtime always loads `function.py`. An upload without that file is rejected with `function.py is required`. |
| `handler` | Always `"default"`. |
| `limits.timeoutMs` | Enforced everywhere: the interpreter is killed at the deadline. |
| `limits.memoryMb` | Enforced on Linux only. On other systems the memory of a Python function is not limited. |
| `limits.maxConcurrency` | Enforced by the invoker, as for every runtime. Calls beyond it wait. |
| `capabilities` | Checked on every host call, as for `cs-js`. |

[Schemas](Reference-Schemas) has every field, and [Capacity and Limits](Operators-Capacity-and-Limits) the limits.

## Python version and dependencies

**Python version.** Sous does not choose one. It uses the `python3` on the `PATH` of the invoker (the `cs-server` role that runs functions), and looks for it each time it starts an interpreter. The runtime needs CPython 3.8 or newer. The operator installs and patches it.

**Packages installed on the host are not visible.** The interpreter starts with `-I -S`, which ignores the `PYTHON*` variables and site-packages. `pip install requests` on the host does not make `requests` importable. Ship the package in the bundle instead.

**Native extensions do not work.** A package that contains a `.so` cannot be used: the audit hook blocks `ctypes`, and on Linux nothing in the scratch directory can be loaded as a library. Use pure-Python packages.

### Vendor a package

1. Put the package next to `function.py`:

   ```text
   function.py
   manifest.json
   vendor/
     isodate/
       __init__.py
       isodates.py
       ...
   ```

2. Add the directory to `sys.path` before the import. The working directory is the root of the bundle:

   ```python
   import os
   import sys

   sys.path.insert(0, os.path.join(os.getcwd(), "vendor"))

   import isodate  # noqa: E402
   ```

3. Upload the bundle with the [REST API](Developers-REST-API), whose `files` map accepts any file.

> **Note:** `cs publish`, `cs fn deploy` and `cs fn test` read only `manifest.json`, `function.py` and the files that the manifest's `imports` name by path. They ignore the rest of `vendor/`, so an import of a vendored package fails there with `ModuleNotFoundError`.

[Packages](Managing-Functions-Packages) covers the bundle layout and its size limit.

## Capability enforcement

Two separate mechanisms limit what a Python function reaches.

**The runner checks every host call.** The check runs in Go, outside the interpreter, against the manifest. Python code cannot inspect or change it.

**An audit hook blocks the most obvious ways around it.** Before your code runs, the interpreter installs a hook with `sys.addaudithook`. It raises `cs.CapabilityDenied`, a subclass of `PermissionError`, for these events:

| Blocked | Audit events |
| --- | --- |
| Starting processes | `os.system`, `subprocess.Popen`, `os.exec*`, `os.fork`, `os.forkpty`, `os.posix_spawn`, `os.posix_spawnp` |
| Sockets | `socket.__new__`, `socket.bind`, `socket.connect` |
| Loading and calling native code | `ctypes.dlopen`, `ctypes.LoadLibrary`, `ctypes.cdll.LoadLibrary`, `ctypes.dlsym`, `ctypes.dlsym/handle`, `ctypes.call_function` |
| Access to arbitrary memory | `ctypes.addressof`, `ctypes.cdata`, `ctypes.string_at`, `ctypes.wstring_at`, `ctypes.PyObj_FromPtr` |
| Changing the process limits | `resource.setrlimit`, `resource.prlimit` |
| Sending signals | `os.kill`, `os.killpg`, `signal.pthread_kill` |
| Shared memory, which the memory limit does not count | `mmap.__new__` |

> **Warning:** The audit hook is defence in depth, not a sandbox. It runs in the same process as the function, and a determined attacker can usually defeat it. It does not watch `open()` or name resolution (`socket.getaddrinfo`). On Linux, the [namespaces](#process-isolation) are what keep a function from the host's files, processes and network.

What this means for your code:

```python
import hashlib

import cs


def handler(event, ctx):
    digest = hashlib.sha256(b"abc").hexdigest()  # works

    # Works when the manifest allows the host.
    cs.http.fetch("https://api.example.com/health", timeout_ms=2000)

    # Fails with URLError: urllib cannot open a socket.
    import urllib.request
    urllib.request.urlopen("https://api.example.com/health", timeout=2)

    # Raises cs.CapabilityDenied.
    import subprocess
    subprocess.Popen(["/bin/echo", "hi"])

    # Raises cs.CapabilityDenied: the import itself loads a library.
    import ctypes
```

A denial you do not catch ends the function with `CS_RUNTIME_CAPABILITY_DENIED`.

If you operate Sous and need more, add a seccomp profile that denies the same system calls, and run high-risk tenants behind a stronger boundary such as gVisor or Firecracker. [Security](Operators-Security) has the threat model.

## Process isolation

Each interpreter is a separate `python3` process with its own scratch directory. An activation has the interpreter to itself while it runs. A later activation of the same version [may reuse it](#kept-interpreters).

### What the interpreter can see

It depends on the system and on `cs_invoker_pool.isolation.python`:

| | Linux with `namespaces` (the default) | `none`, or any other system |
| --- | --- | --- |
| Files | Read-only: `/usr`, `/bin`, `/sbin`, the `/lib` directories, the dynamic linker's cache, the time zone and the Python installation. Writable: its scratch directory, at `/work` and `/tmp` | **Every file the server's user can read or write**, including other functions' scratch directories |
| Processes | Only itself | The host's processes |
| Network | None: a loopback that is down | The host's network. Only the audit hook blocks sockets |
| User | 1000, without capabilities. Outside, the server's user, or `nobody` when the server runs as root | The server's user |
| Host name | `cs-python` | The host's |

Under `namespaces` it also has the devices `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/random` and `/dev/urandom`.

If the kernel or the container's policy refuses the namespaces, the function fails with `IsolationUnavailable` and its code does not run.

With `none` on Linux, the interpreter closes its `/proc` entries (its bridge, environment and memory) to other processes of the same user before your code runs. If it cannot, it stops. This does not hold against root. [Security](Operators-Security#the-runtimes) says what the namespaces need and what `none` gives up.

### The environment

The process receives only these variables: `PATH`, `TMPDIR` (the scratch directory), `LANG=C.UTF-8`, `LC_ALL=C.UTF-8`, `CS_RUNTIME=cs-python`, `PYTHONDONTWRITEBYTECODE=1` and `PYTHONUNBUFFERED=1`. There is no `HOME`. Read secrets with `cs.env`.

### Limits on the process

The operating system enforces these limits, in both isolation modes. The interpreter sets them before any of your code runs, and does not start if it cannot. They are hard limits, which a process without privileges cannot raise again.

| Limit | Value | When the function passes it |
| --- | --- | --- |
| Wall time | Until the deadline of the request, or `timeoutMs` when it has none | The interpreter is killed (`SIGKILL`), even in the middle of a host call: status `timeout`, `CS_RUNTIME_TIMEOUT` |
| Processor time (`RLIMIT_CPU`) | The time left until the deadline, rounded up to whole seconds, plus 1 second. [Kept interpreters](#kept-interpreters) differ | Fails with `CPULimitExceeded` |
| Memory (`RLIMIT_DATA`), Linux only | What the interpreter holds at start plus the version's `memory_mb` | Python raises `MemoryError`. If you do not handle it, the function fails with `MemoryLimitExceeded` |
| Size of one file (`RLIMIT_FSIZE`) | The smaller of `memory_mb` and the [scratch quota](#the-scratch-dir-and-its-quota) | The write fails with `OSError`, `errno.EFBIG` |
| Core files (`RLIMIT_CORE`) | 0 | No core file is written |

- **Several busy threads can use up processor time before the timeout.** This happens with code that releases the interpreter lock, such as `hashlib`.
- **On Linux, each thread's stack counts as memory**, 8 MiB by default. With 64 MB, starting the eighth thread fails with `RuntimeError: can't start new thread`. Ask for more memory or lower the stack with `threading.stack_size`.
- **On Linux, `RLIMIT_DATA` is the only memory limit of a Python function.** The memory guard of the function process does not count the interpreter.

### When the caller or the invoker goes away

- **The caller of a synchronous call disconnects.** The interpreter is killed at once and the activation fails with `Canceled`. The exception is a gateway request with an `Idempotency-Key`, which runs to its end.
- **The process that started the interpreter ends.** The interpreter ends too. On Linux the system does it. On other systems, a thread inside the interpreter watches the parent process and ends the interpreter with `os._exit`.

> **Note:** On systems other than Linux, this watch is best effort, like the audit hook. A function can defeat it on purpose. A long call into native code, such as a pattern match that backtracks without end, delays it until the call returns or the processor-time limit ends the interpreter. A function that stops its own process stays.

### The scratch dir and its quota

The scratch directory is the function's working directory and its temporary directory. It holds the bundle's files, three files of the runtime (`__cs_audit.py`, `__cs_runtime.py`, `__cs_module.py`) and whatever the function writes.

The quota is `cs_invoker_pool.limits.python_scratch_mb`: 64 MB by default, the same for every function. A version cannot ask for more. The files the interpreter starts with do not count.

| | In namespaces (Linux, the default) | As the server's user |
| --- | --- | --- |
| What the directory is | A tmpfs of the interpreter: memory of the invoker's container, outside the function's `memory_mb` | A directory on the host's disk |
| How the quota applies | The kernel refuses the write that passes it, with `errno.ENOSPC` | The runner measures the directory after each response. If it is over, the interpreter is not kept and the directory is deleted. The response stands |
| Number of files | One file or directory for every 16 KiB of quota: 4,096 by default | The same, measured after the response |
| During one activation | Bounded | **Not bounded**: the function can write what the disk holds |

In both cases one file cannot grow beyond the `RLIMIT_FSIZE` limit above. A function in namespaces that fills the directory with one file gets `EFBIG`; with several files it gets `ENOSPC`.

Handle a full scratch directory like a full disk:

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

If you do not handle the error, the function fails with `Exception`, and the next activation gets a new interpreter with an empty directory. `os.statvfs` on the directory shows the room left in namespaces.

## Kept interpreters

Starting Python is slow, so a server keeps the interpreter after a successful activation and gives it the next activation of the same version. That activation finds `function.py` already loaded.

This happens with `cs_invoker_pool.isolation.mode: process`, the default. With `mode: none`, and in `cs fn test`, every activation starts a new interpreter.

An interpreter serves only one tenant, namespace, function, version and bundle, with the same secrets, memory limit and `python3`. If any of them changes, the next activation gets a new interpreter.

### What stays between activations

| Stays | Is reset |
| --- | --- |
| Module globals, such as a cache or a parsed configuration | `event`, `ctx`, the deadline and the log |
| Files in the scratch directory | `os.environ`, as `function.py` left it when it loaded |
| Threads the handler left running | The working directory and `sys.stdout`, `sys.stderr`, `sys.stdin`, likewise |

What this means for your code:

- **Do not rely on globals being there, or being empty.** For a clean start in each activation, keep state in the handler's variables.
- **Delete temporary files when you are done.** The scratch quota covers all the activations of an interpreter together.
- **Memory adds up too.** What the module keeps counts against `memory_mb` in later activations.
- **Do not leave threads running.** What they log after the response goes to the log of the next activation, and their host calls run as part of it.

### When an interpreter is replaced

| Event | Interpreter |
| --- | --- |
| The handler returned, even a value that breaks the response rule | Kept |
| The handler raised a `cs.CsError` of its own | Kept |
| Any other exception, including an uncaught `cs.HostError` | Replaced, because the module's state may be half changed |
| Timeout, canceled call, crash, `sys.exit`, `os._exit`, unhandled `MemoryError`, uncaught audit-hook denial, broken bridge | Replaced |
| Too little processor time left for the next activation | Replaced |
| Outside namespaces, the scratch directory is over its quota | Replaced |
| On Linux, its processor time could not be read | Replaced |

It also ends with its function process, which waits at most a minute for the next call and runs at most 1,000. See [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function).

### Processor time of a kept interpreter

`RLIMIT_CPU` counts the whole life of a process, so a kept interpreter starts with 1 second more than the allowance of its first activation. An activation's allowance is the time left until its deadline, rounded up to whole seconds, plus 1 second.

- The interpreter gets another activation only while it has that activation's allowance left, and at most 1 second more.
- An activation that uses more than its allowance fails with `CPULimitExceeded`, even if it returned a response. One that keeps going is ended at most 1 second of processor time later.
- A function that computes a lot therefore gets new interpreters often. One that uses a millisecond per call can serve a thousand calls with one.
- Threads left running between activations use this time too.

On Linux the runner measures the time from outside the interpreter. On other systems it relies on what the interpreter reports with each response.

> **Note:** That report is a known limitation outside Linux. The function runs in the same process and can change it. Time that its threads use after a response is not counted before the next activation starts, so the system may end that activation before it used its allowance. `RLIMIT_CPU` still bounds the interpreter as a whole.

## Error propagation

A failed activation records a status, an error type, a message and a code. The runtime decides them from how the handler and the interpreter ended, never from text the function printed.

| What happened | Status | Error type | Code |
| --- | --- | --- | --- |
| The handler returned a valid response | `success` | (none) | (none) |
| `cs.CsError` raised | `error` | `Exception`, with your code and `retryable` | `CS_RUNTIME_EXCEPTION` |
| `cs.HostError` not caught | `error` | `Exception` | `CS_RUNTIME_EXCEPTION` |
| `cs.HostError` not caught: refused by the tenant's egress policy | `error` | `EgressDenied` | `CS_EGRESS_DENIED` |
| `cs.HostError` not caught: a heartbeat reported that the activity was canceled | `error` | `ActivityCanceled` | `CS_CADENCE_CANCELED` |
| Any other exception; `function.py` cannot be loaded; no handler | `error` | `Exception` | `CS_RUNTIME_EXCEPTION` |
| The value is not JSON, breaks the response rule or is larger than 8 MiB as JSON | `error` | `ValidationError` | `CS_RUNTIME_EXCEPTION` |
| The deadline passed | `timeout` | `Timeout` | `CS_RUNTIME_TIMEOUT` |
| The caller stopped waiting | `error` | `Canceled` | `CS_RUNTIME_EXCEPTION` |
| Uncaught audit-hook denial | `error` | `CapabilityDenied` | `CS_RUNTIME_CAPABILITY_DENIED` |
| Unhandled `MemoryError`, on Linux. Elsewhere it is an `Exception` | `error` | `MemoryLimitExceeded` | `CS_RUNTIME_MEMORY_LIMIT` |
| Processor-time limit | `error` | `CPULimitExceeded` | `CS_RUNTIME_EXCEPTION` |
| The interpreter ended without a response: `sys.exit(1)`, `os._exit(0)`, a crash, the kernel's out-of-memory killer | `error` | `Exception` | `CS_RUNTIME_EXCEPTION` |
| The function broke the [bridge](#the-bridge) protocol | `error` | `ResponseDecodeError` | `CS_RUNTIME_EXCEPTION` |
| `python3` is not on the `PATH` | `error` | `RuntimeUnavailable` | `CS_RUNTIME_EXCEPTION` |
| The system refused the namespaces (Linux, `isolation.python: namespaces`) | `error` | `IsolationUnavailable` | `CS_RUNTIME_EXCEPTION` |
| The interpreter or its bridge could not be started | `error` | `BridgeError` | `CS_RUNTIME_EXCEPTION` |
| The scratch directory could not be written, or a bundle path leaves it | `error` | `TempDirError` | `CS_RUNTIME_EXCEPTION` |
| The bundle cannot be read or has no `function.py` | `error` | `BundleError` | `CS_VALIDATION_MANIFEST_INVALID` |
| The manifest is not valid | `error` | `ManifestError` | `CS_VALIDATION_MANIFEST_INVALID` |
| Outside Linux, the interpreter ended itself as though its parent process were gone | `error` | `RuntimeCrashed` | `CS_RUNTIME_EXCEPTION` |
| The function process around the interpreter ended without a response | `error`, or `timeout` for `Timeout` | `RuntimeCrashed`, `CPULimitExceeded`, `Canceled` or `Timeout` | `CS_RUNTIME_EXCEPTION`, or `CS_RUNTIME_TIMEOUT` for `Timeout` |

- **The message** of an exception is its traceback, without the runtime's frames. For a `cs.CsError` it is your message. For an interpreter that exited with an error, an uncaught audit-hook denial included, it is the end of what it wrote to descriptor 2, or the exit status when it wrote nothing.
- **Exit codes 77 and 71 are reserved.** The runtime uses 77 for an audit-hook denial and, outside Linux, 71 for a missing parent process. A function that exits with one of them is classified the same way.
- **Over HTTP**, the gateway returns `504 CS_RUNTIME_TIMEOUT` for a timeout, `500 CS_RUNTIME_MEMORY_LIMIT` for `MemoryLimitExceeded` and `500 CS_RUNTIME_EXCEPTION` for every other failure.
- **Secrets are redacted.** The values of the version's secrets appear as `[redacted]` in the log and in the error.

[Error Codes](Reference-Error-Codes) explains each `CS_*` code.

### What is cut

| What | Setting | Default | When it is larger |
| --- | --- | --- | --- |
| Response, encoded as JSON | `cs_invoker_pool.limits.max_result_bytes` | 256 KiB | The end of the body is cut, and the response gets the header `X-CS-Truncated: response` |
| Error message | `cs_invoker_pool.limits.max_error_bytes` | 64 KiB | The message is cut |
| Log | `cs_invoker_pool.limits.max_log_bytes` | 1 MiB | The log is cut |

The activation is marked as truncated, and its status does not change. The response limit applies to the JSON encoding, so a body full of `<` is cut sooner than its length suggests.

## The bridge

You need this section only to debug the runtime or to assess its security.

The runner and the interpreter talk over two pipes. The interpreter reads on descriptor 3 and writes on descriptor 4. At start it closes every other descriptor it inherited, except its standard streams. A frame is a length (four bytes, network order) followed by a JSON document of at most 8 MiB. `cs` raises a `ValueError` for a host call that would be larger.

```mermaid
sequenceDiagram
    participant Runner as runner
    participant Py as python3
    participant Host as host calls

    Runner->>Py: start python3 -I -S
    Py-->>Py: limits, audit hook, module cs, function.py
    Py->>Runner: ready
    Runner->>Py: invoke {event, ctx}
    Py->>Runner: call kv.get
    Runner->>Host: check the manifest, read the key
    Host-->>Runner: value or error
    Runner->>Py: answer
    Py->>Runner: log lines
    Py->>Runner: result
    alt the interpreter is kept
        Runner->>Py: next invoke
    else
        Runner->>Py: close the bridge
    end
```

| From | Message | Meaning |
| --- | --- | --- |
| Interpreter | `ready` | `function.py` loaded and has a handler. |
| Runner | `invoke` | A request, numbered from 1: `{"event", "ctx"}`. |
| Interpreter | `call` | A host call, with its number, its operation and its arguments. |
| Runner | `answer` | The result of the call with that number: a value or a typed error. |
| Interpreter | `log` | A log line and its level. |
| Interpreter | `result` | What the handler returned, and the processor time used. |
| Interpreter | `error` | How the request failed, and the processor time used. Number 0 means `function.py` could not be loaded. |

- **The bridge is the security boundary, not the module `cs`.** A function can write to descriptor 4 itself. The runner checks every call it receives, so this reaches nothing that `cs` does not.
- **A frame that breaks the protocol ends the interpreter** with `ResponseDecodeError`: one that is too large, is not JSON, has an unknown type or responds before the request.
- **Host calls run one at a time.** Threads can call at once; each waits its turn and gets its own result.

## Example: reconcile a balance

This handler reads state, calls an external service and writes the new state. Its manifest grants the prefix `recon:` with the ops `get` and `setIf`, and the host `api.example.com`.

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

- **The result** has no `statusCode`, so the caller gets `200` with the summary as JSON.
- **`cs.kv.set_if`** writes only if nobody changed the state since the handler read it. If somebody did, the function fails with `retryable=True`, and queued work can be retried.
- **A host that the manifest does not list** fails with `CS_RUNTIME_CAPABILITY_DENIED` before anything is sent.

## Test on your machine

`cs fn test` runs the function with the server's runtime code: the same interpreter flags, environment, process limits, audit hook and manifest checks. Four things differ:

- **No namespaces.** The function runs as you, with your view of the files. Test only code you trust.
- **No kept interpreter.** Every run starts a new one.
- **No services.** `cs.kv`, `cs.codeq.publish` and `cs.http.fetch` raise a `cs.HostError` that explains why. Add `--stack <file> --tenant <tenant>` to use the services of a stack: see [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack). `cs.invoke` works in neither mode.
- **A local identity.** Without `--stack`, the tenant and the namespace are `local`.

The deadline is the manifest's `limits.timeoutMs`. Pass secrets with `--env NAME=VALUE`, and choose the trigger with `--trigger`.

For a unit test, put a stand-in module `cs` in `sys.modules`, import `function.py` and call `handler(event, ctx)`. This does not apply the limits, the audit hook or the manifest checks.

## Performance characteristics

Starting CPython takes most of the time of a first activation. Later activations of the version use the [kept interpreter](#kept-interpreters) and cost far less. These times are for a handler that returns at once, on an Apple M1 Max. The Linux column is a container under Docker Desktop on the same Mac, with namespaces. Measure your own installation before you set alerts.

| Measurement | macOS | Linux container |
| --- | --- | --- |
| Activation, new interpreter | 31 ms | 19 ms |
| Activation, kept interpreter | 0.1 ms | 0.13 ms |
| Through a function process, new interpreter | 30 ms | 19 ms |
| Through a function process, kept interpreter | 0.2 ms | 0.25 ms |
| One host call over the bridge | 18 µs (`cs.kv.get`, keys in memory) | 78 µs (`cs.env.get`) |
| One log line | 4 to 6 µs | Not measured |

- **A host call to a real service** adds that service's time.
- **Outside namespaces**, measuring the scratch directory after each response adds about 0.03 ms for a few files on macOS, and 18 ms for 3,000 files in 300 directories.
- **Concurrent activations** run in separate processes, so they do not share an interpreter lock.

### Choose a runtime

| Runtime | Choose it when |
| --- | --- |
| [`cs-js`](Creating-Functions-JavaScript) | The function is small and sensitive to latency. It has the lowest cold start. |
| `cs-python` | You need the Python standard library, a pure-Python package or existing Python code. Cold start is higher, and each host call crosses the bridge. |
| [`cs-wasm`](Creating-Functions-WebAssembly) | The function is performance-critical, or you want to publish a compiled binary from your own toolchain. |

Triggers, versions, aliases and capabilities work the same in all three.

## Limitations

- **Workflows:** Python cannot implement Cadence workflows (decision tasks). Only `cs-js` can. Python can run Cadence activities, and start and signal workflows.
- **Native extensions:** not supported.
- **Memory:** limited on Linux only.
- **Isolation:** the audit hook is best effort everywhere. Without namespaces, nothing else separates the function from the host.
- **Scratch quota:** set by the operator for every function. Outside namespaces it does not bound a single activation.
- **Host calls:** served one at a time within an activation.

## Operational considerations

If you run invokers that serve Python functions, check these points:

- **Install `python3` in the image.** The server image does not include it. Python with its standard library adds roughly 25 to 40 MiB. `pip` is not needed.
- **Patch `python3` yourself.** Rebuild the image when CPython ships a security fix. Sous needs no change.
- **Allow the namespaces.** The kernel and the container's seccomp and AppArmor profiles must let the invoker create user, mount, PID, network, IPC and UTS namespaces and mount in them. The invoker's `/readyz` and the gauge `cs_python_isolation_available` show whether they work. See [Security](Operators-Security#the-runtimes) and [Kubernetes](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces).
- **Plan memory for the scratch directories.** In namespaces, each interpreter that runs or is kept can hold its bundle's files plus `python_scratch_mb` in the container's memory, besides `memory_mb`. [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) has the sum.
- **Plan memory for the runner.** For each running activation it holds at most one 8 MiB frame and the log, up to `max_log_bytes`.
- **Do not treat the denylist as complete.** It is a subset of [CPython's audit events](https://docs.python.org/3/library/audit_events.html). To deny more, add a seccomp profile, or change `auditHookSource` in `internal/runtime/python/host.go` and rebuild.
- **Set wider duration alerts for Python than for JavaScript.** `cs_invocations_total` has a `runtime` label. `cs_invocation_duration_seconds` has only `tenant` and `trigger`. See [Observability](Operators-Observability).

## Test the runtime itself

If you change the runtime, run its tests:

```bash
go test ./internal/runtime/python/ ./internal/runtime/types/
```

- **Tests that need an interpreter are skipped** when `python3` is not on the `PATH`.
- **The namespace tests run on Linux only**, and are skipped where the system refuses the namespaces. Set `SOUS_REQUIRE_PYTHON_ISOLATION` to make them fail instead, as the Linux CI job does.
- **A run on macOS does not cover** the namespaces or the Linux processor-time clock. A run on Linux does not cover the thread that watches the parent process (`parent_other_test.go`).
- **The type stubs are tested against the module.** `internal/runtime/types` fails when `cs_python.pyi` and the module `cs` differ.
- **The [Parity Harness](Development-Tools-Parity-Harness)** runs the same fixtures through every runtime, Python included.

## Next steps

- **Look up a host call or an error code:** [Host Contract](Reference-Host-Contract) and [Error Codes](Reference-Error-Codes).
- **Publish and promote a function:** [Local Dev to Publish](Tutorial-Local-Dev-to-Publish).
- **Decide who may call it and what it reaches:** [Roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).
- **Ship dependencies:** [Packages](Managing-Functions-Packages).
- **Assess the risks:** [Security](Operators-Security).
