# Adding a runtime

A **runtime** runs the code of functions written in one language. This page explains how to add one to Sous: the interface you implement, where you connect it, and the behavior it must share with the runtimes that exist.

## Before you start

- **Check that Sous would accept it.** Sous has one runtime per language. A new one must cover a language or a way of running code that none covers today. Every host call, check and fixture has to work in every runtime, so a second runtime for the same language doubles that work.
- **Open an issue with the label `epic`** and agree on the design first.
- **Read the existing runtimes** and the [Host Contract](Reference-Host-Contract).

| Proposal | What it is |
|---|---|
| Python on Pyodide instead of CPython | A variant of `cs-python`, behind a manifest field or a deployment option |
| JavaScript on Bun instead of Goja | A replacement of `cs-js`, not a runtime beside it |
| A language that no runtime covers | A candidate for a new runtime |

## The existing runtimes

| Runtime | Code | How it runs a function |
|---|---|---|
| `cs-js` | `internal/runtime/runner.go` | In the Goja interpreter, in the same process. The default when the manifest names no runtime |
| `cs-python` | `internal/runtime/python/runner.go` | In a `python3` process that it talks to over [a bridge](Creating-Functions-Python#the-bridge) of two pipes |
| `cs-wasm` | `internal/runtime/wasm/runner.go` | In wazero, in the same process. Rejects a module with an unknown import |

`cs-python` and `cs-wasm` are **adapters**: they implement the interface below. `cs-js` is the runner that receives every call and hands the functions of other runtimes to their adapters.

## The interface

Your adapter implements `Executor`, from `internal/runtime/registry.go`:

```go
type Handler interface {
    Name() string
}

type Executor interface {
    Handler
    Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) ExecutionOutput
}
```

- `Name` returns the name that the manifest uses, such as `cs-python`.
- `Execute` runs one invocation from start to end. It gets the bundle as a tar archive and the request, and returns the outcome.

`ExecutionOutput` is in `internal/runtime/outcome.go`:

```go
type ExecutionOutput struct {
    Status       string
    Result       *domain.FunctionResponse
    Error        *domain.InvocationError
    Logs         []string
    Truncated    bool
    DurationMS   int64
    ResolvedCode cserrors.Code
    Runtime      string
    Timing       Timing
}
```

`Status` is `success`, `error` or `timeout`. Use the helpers in the same file to fill it: `SetResult` for a response, `SetFailure` for a failure, and `Failed` when the function could not start.

One adapter serves many invocations at the same time, so keep no state of an invocation on it.

## Add the adapter

### 1. Name the runtime

Add a constant such as `RuntimeCS<Name>` to `internal/domain/runtime.go`, and add it to `SupportedManifestRuntimes`. Add the name to the `runtime` enum in `spec/cs.function.script.v1.json`, and the name of the function's code file to `entryFileForRuntime` in `internal/bundle/bundle.go`.

The manifest now accepts the name. A program without your adapter fails such a function with `CS_RUNTIME_UNSUPPORTED`.

### 2. Write the package

Create `internal/runtime/<name>/` with a `runner.go`: a type with `Name` and `Execute`, and a constructor `New(w runtime.Wiring)`. Do not use `init()`. No runtime registers itself.

A `runtime.Wiring` is everything the program gives a runtime:

| Fields | What they are |
|---|---|
| `KV`, `CodeQ`, `Cadence`, `Workflows`, `Invoker` | What serves the function's host calls |
| `MaxResultBytes`, `MaxErrorBytes`, `MaxLogBytes` | The size limits of the outcome |
| `HTTPClient` | Sends the function's HTTP requests. If it is nil, create one with `egress.NewHTTPClient` |
| `AllowPrivateHosts` | Lets functions reach private addresses. For tests only |
| `Code` | The cache of compiled code |
| `Bundles` | The bundles already unpacked and parsed |
| `IsolatePython`, `KeepPython`, `PythonScratchMB` | Settings of `cs-python` only |

Call `w.WithDefaults()` first. It fills the fields that are empty.

### 3. Read the bundle once

Start `Execute` like this:

```go
read := runtime.ReadBundle(r.bundles.Open(bundleBytes), readBundle)
```

Your function `readBundle` unpacks and checks the bundle, and returns a value of your own type with its size. Invocations of the same bundle share this value, so:

- put nothing of an invocation in it;
- never change it, or the bytes of the bundle, afterwards.

If your runtime compiles code, keep the result in `Wiring.Code`. Use a key made of the runtime, the kind of code and the digest of its content, and give an estimate of its size in memory. Run every invocation in a new instance.

### 4. Serve the host calls

Build a `runtime.Host` for each invocation with `runtime.NewHost`, and connect the calls of your language to its methods. Do not write the calls again. For every call, the host:

- checks the manifest's capabilities;
- keeps the function inside its tenant;
- fails with the same typed errors in every runtime;
- writes the log in one format, without the secrets.

Then use the shared helpers for the rest:

| For | Use |
|---|---|
| The `ctx` that the function gets | `runtime.ContextDoc(request)` |
| Turning the function's return value into a response | `runtime.ResponseOf` or `runtime.ResponseOfJSON` |
| Classifying a failure | `runtime.Classify` |
| Removing secrets from an error message | `Host.Redact` |

### 5. Connect it to the programs

Add the adapter in two places:

| Program | Function | Used by |
|---|---|---|
| Server | `newRuntimes` in `cmd/cs-server/runtimes.go` | The invoker, and the processes that run functions |
| CLI | `runtimes` in `cmd/cs-cli/main.go` | `cs fn test` |

Today the server's function is:

```go
func newRuntimes(w runtime.Wiring) *runtime.Registry {
    return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), python.New(w))...)
}
```

`runtime.Placeholders()` returns an empty slot for every runtime name. An adapter that comes later in the list replaces the slot of its name. `internal/archtest` rejects an import of an adapter from anywhere but `cmd/` and tests.

Then teach the CLI about the language: the `--runtime` names in `internal/cli/flags.go`, and a template under `internal/cli/templates/files/<name>/`.

### 6. Describe it in the host contract

Add the runtime to `spec/cs.host.v1.json`: the name it gives each host call, and the calls it does not offer. Copy the file into [Host Contract](Reference-Host-Contract). The tests of `spec/` compare the contract, the code and the page.

### 7. Join the parity harness

The harness runs every runtime that the manifest accepts, so yours joins with its name. It skips a fixture that has no code for your runtime.

1. Return your runner from `realRunner` in `internal/runtime/parity/parity_test.go`, beside the others.
2. Add a function for your runtime to every fixture in `test/parity/fixtures/`. Do not change what a fixture expects.
3. Run it:

```bash
make test-parity
```

A runtime that gives another outcome fails the build. See [Parity Harness](Development-Tools-Parity-Harness).

## The behavior it must have

### Capabilities

A function reaches the outside only through the host calls. Offer the calls of the [host contract](Reference-Host-Contract#host-calls) with the same arguments, the same errors and the same checks. Do not add a call that other runtimes lack: that changes the contract of the platform, and needs its own design.

The calls cover logs, keys, codeQ, HTTP, secrets, calls to other functions, and Cadence. All three runtimes offer them, except `cs.cadence.scheduleActivity`, which only `cs-js` has. In `cs-wasm` they are the `cs_*` imports.

### Isolation

A function gets no access to the host except through the host calls: no system calls, no network and no shared files.

By default each function runs in its own process, which `internal/worker` starts. With `cs_invoker_pool.isolation.mode: none` it runs inside the invoker. Your adapter must work in both.

| Runtime | What isolates the function |
|---|---|
| `cs-js` | Goja has no files, processes, sockets or native modules |
| `cs-wasm` | wazero, with a fixed list of imports |
| `cs-python` | An audit hook, which is best effort, and on Linux namespaces that hide the host's files, processes and network |

> **Warning:** Do not take `cs-python` as the model for isolation. The audit hook is not a sandbox. Without the namespaces (on other systems, or with `cs_invoker_pool.isolation.python: none`) the interpreter reads every file that the server's user can read, credentials included. See [Security](Operators-Security#the-runtimes).

### Deadline and cancellation

The request carries its deadline in `deadline_ms`. Stop the function in both cases:

| When | Status | Error type | Code |
|---|---|---|---|
| The deadline passes | `timeout` | `Timeout` | `CS_RUNTIME_TIMEOUT` |
| `ctx` is canceled, because the caller went away | `error` | `Canceled` | `CS_RUNTIME_EXCEPTION` |

The existing runtimes interrupt Goja, kill the interpreter process, or close the WebAssembly module.

### Memory

Get the limit from `runtime.MemoryLimitMB(ctx, manifest)`. It is the version's `memory_mb`, or the manifest's when the context has none.

| Runtime | How it applies the limit |
|---|---|
| `cs-js` | Calls `runtime.ArmMemoryGuard` before the function's code runs. The guard ends the function's process when it passes the limit |
| `cs-wasm` | Limits the module's linear memory, and arms the guard with 256 MB more for wazero itself |
| `cs-python` | The interpreter sets `RLIMIT_DATA` on itself. This works on Linux only |

The guard exists only in a function's own process. Report the failure with the error type `MemoryLimitExceeded` (`runtime.ErrorTypeMemoryLimit`), the code `CS_RUNTIME_MEMORY_LIMIT` and the message from `runtime.MemoryLimitMessage`.

### Size limits and logs

Cut the result, the error and the log at the limits of the `Wiring`, and set `Truncated` when you cut. `SetResult`, `SetFailure` and `Host.Logs` do this for you.

The host also sends each log line on as the function writes it. If a function's process is ended, the lines written so far are kept.

### Workflows

Only `cs-js` runs Cadence workflows. A workflow is replayed from its history, so its code must be deterministic: no random numbers, no clock and no network outside the workflow API. A runtime that wants to run workflows must guarantee this for its language. See `internal/cadence/workflow/executor.go` and the [Determinism Linter](Development-Tools-Determinism-Linter).

## Checklist

Your adapter is ready for review when:

- [ ] The runtime's name is in `internal/domain/runtime.go` and in the manifest schema.
- [ ] `internal/runtime/<name>/runner.go` has `Name`, `Execute` and `New(w runtime.Wiring)`, and no `init()`.
- [ ] Every host call goes through `runtime.Host`.
- [ ] The deadline, cancellation and the memory limit work as described above.
- [ ] Results, errors and logs are cut at the limits, and `Truncated` says so.
- [ ] Unit tests cover at least success, a denied capability, a timeout and a broken bundle.
- [ ] `cmd/cs-server/runtimes.go` and `cmd/cs-cli/main.go` build the adapter.
- [ ] The host contract describes the runtime.
- [ ] Every parity fixture has a function for it, and `make test-parity` passes.
- [ ] A wiki page explains how to write a function for it.
- [ ] An issue tracks the work.

## Next steps

- [Host Contract](Reference-Host-Contract): everything a function gets from the platform.
- [Parity Harness](Development-Tools-Parity-Harness): the fixture format and how to read a failure.
- [Contributors: Resources](Contributors-Resources): tests, CI and the pull request.
