# Adding a runtime

A runtime in Sous is an implementation of the runtime registry contract declared in `internal/runtime/registry.go`.

It is the component that, given a tar bundle and an invocation envelope, evaluates the user's code and returns an `ExecutionOutput`.
A function's runtime is found by name.
The manifest's `runtime` field is matched against a `runtime.Registry` that the program's composition root builds and hands to whoever dispatches functions.
Adding a runtime to Sous therefore means implementing the execution contract and wiring the adapter into that registry where the programs build it.

This page is the contract every new adapter must meet.
It exists because the platform means to make a hard promise to callers: that the capability model, the egress posture, the timeout budget, the deterministic-mode constraints, and the parity guarantees are identical across runtimes.
The in-tree adapters do not all keep that promise yet; the sections below say where cs-python and cs-wasm fall short.

A new adapter that meets those constraints is a candidate for inclusion.
An adapter that bends them — even slightly, for a "convenient" deviation — is not.

## The three existing adapters

The three existing adapters are the reference for what "in-tree" looks like.

**cs-js** at `internal/runtime/runner.go` is the in-tree JS adapter.
It is implemented directly on `*Runner` and uses Goja for in-process JS evaluation.
It is the implicit default for an empty `runtime` field.
The dispatch helper short-circuits to it before consulting the registry.

**cs-python** at `internal/runtime/python/runner.go` is the `python3` subprocess adapter.
It landed under E3.01.
It sends the request to the interpreter, serves its host calls and takes its answer over a bridge of two pipes (see [Creating Functions: Python](Creating-Functions-Python#the-bridge)).

**cs-wasm** at `internal/runtime/wasm/runner.go` is the wazero-backed wasm adapter.
It landed under E3.02.
It validates imports against a stable ABI allowlist (`internal/runtime/wasm/abi.go`) and executes the bundle in-process.

cs-python and cs-wasm implement the `Executor` interface; cs-js is the `*Runner` that hands them their functions.
None of them registers itself: no package has an `init()` that touches a registry, and there is no process-wide registry.
The parity fixtures carry code for cs-js only, so today they exercise cs-js alone; the cs-python and cs-wasm cells are skipped.

Read them before you start.

## The registry contract

The registry is small and lives in one file: `internal/runtime/registry.go`.

There are exactly two interfaces an adapter cares about.

### `Handler`

```go
type Handler interface {
    Name() string
}
```

`Name()` returns the canonical slug — `cs-js`, `cs-python`, `cs-wasm`.

A handler that only implements `Name()` (a "slot") makes the runtime known to the registry.
It cannot execute anything, however.
The manifest validator accepts the runtime names in `domain.SupportedManifestRuntimes`, whether or not a program wires their adapters.

### `Executor`

```go
type Executor interface {
    Handler
    Execute(ctx context.Context, bundleBytes []byte, request domain.InvocationRequest) ExecutionOutput
}
```

`Execute` is the entire execution surface.

It receives the raw tar bundle and the invocation request.
It returns an `ExecutionOutput` value defined in `internal/runtime/outcome.go`:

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
}
```

A new adapter implements `Name()` and `Execute()` on its own concrete type.
That is the full interface obligation.

Note that the older verb triad (`LoadBundle` / `Invoke` / `Cleanup`) from an earlier design is no longer the contract.
The surface is intentionally a single `Execute` call that owns its own lifecycle from bundle to result.

## How a runtime is wired

No runtime registers itself.
Each program builds the registry of its runtimes in its composition root, from a `runtime.Wiring`, and passes it to whoever dispatches a function by its runtime.

A `runtime.Wiring` (`internal/runtime/wiring.go`) is what every runtime gives the functions it runs: the `KVProvider` behind `cs.kv`, the `CodeQProvider` behind `cs.codeq`, the byte budgets of the outcome, the HTTP client that sends the requests of functions (nil gives each runtime its own), whether private addresses may be reached (tests only), the `runtime.CodeCache` in which the runtimes keep the code they compiled, so that a function is compiled once and not at every invocation (nil gives each runtime its own), and the `runtime.OpenBundles` in which they keep what they read from a bundle, so that it is unpacked, parsed and hashed once (nil gives each runtime its own too). A runtime that compiles code keeps it there under a key of its own kind and the digest of the code, with an estimate of the memory it takes, and still runs it in a runtime and an instance of its own for every invocation. A runtime reads a bundle with `runtime.ReadBundle`, into a type of its own that holds what it needs of the bundle and nothing of an invocation, and that nothing changes afterwards: `Execute` begins with `runtime.ReadBundle(r.bundles.Open(bundleBytes), readBundle)`, and the invocations that come with the same bytes share what `readBundle` returned. That is why the bytes of a bundle given to `Execute` are never changed afterwards, by its caller or by the runtime.
Every adapter has a constructor that takes one: `wasm.New(w)`, `python.New(w)`, and `runtime.New(w, registry)` for the cs-js runner, which also takes the registry it hands the other runtimes' functions to.
`NewRunner(kv, codeq, maxResult, maxError, maxLog)` remains in each package as the shorthand for a Wiring of those five; the cs-js one wires no registry.

`runtime.Placeholders()` returns a slot for every runtime the manifest accepts.
A registry starts from them and adds the adapters the program has:

```go
func newRuntimes(w runtime.Wiring) *runtime.Registry {
    return runtime.NewRegistry(append(runtime.Placeholders(), wasm.New(w), python.New(w))...)
}
```

That is `cmd/cs-server/runtimes.go`.
`NewRegistry` registers in order and is last-write-wins, so an adapter replaces the slot of its runtime.
A runtime that keeps its slot is known by name, and a function of it fails with `CS_RUNTIME_UNSUPPORTED` instead of running elsewhere.

The function `newRuntimes` is a `runtime.Assembler`: it builds a registry for whatever Wiring it is given.
cs-server hands it to the two places that run functions:

- the invoker role, through `roles.Deps.Runtimes`. `invoker.New` calls it once, with the invoker's store, publisher and configured limits, and wires the cs-js runner with the result;
- a function's process, through `worker.RunIfChild(newRuntimes)`. The process calls it once, for its first invocation, with the invoker on the other end of its pipes as store and publisher and one HTTP client for all its runtimes, and runs every later invocation on what it built (`internal/worker/runtimes_unix.go`).

`cs fn test` builds its own registry the same way, with `runtimes` in `cmd/cs-cli/main.go`, which `internal/cli/localrun` calls with a wiring whose store, publisher and HTTP client fail every call: an offline run has none of the services of the platform. With `--stack` it calls it with the wiring that `stack` in `cmd/cs-cli/stack.go` builds from the configuration of a server: the store and the publisher of `internal/hostservices`, the ones the invoker wires, over the storage and the queue that configuration names.

A program or test that wires no registry (a nil `Assembler`, or `runtime.NewRunner`) runs cs-js functions only; a function of another runtime fails with `CS_RUNTIME_UNSUPPORTED`.

When an `Execute` call lands in the cs-js `*Runner.Execute` path with a non-cs-js runtime name, `selectRunner` asks the runner's registry for the runtime's `Executor` and delegates to it.
A slot is not an `Executor`, and the call returns `CS_RUNTIME_UNSUPPORTED`.

There is no other dispatch path.

## What the platform requires

The interface surface is small, but the platform's behavioural contract is not.

A new runtime must meet every constraint below.
cs-js meets them. cs-python and cs-wasm meet only some of them, as the sections below say, and the parity harness exercises cs-js alone today.

### Capability model

User code reaches the outside world only through host APIs that the runtime explicitly binds.

cs-js exposes `cs.kv`, `cs.codeq`, `cs.http`, `cs.cadence`, `cs.env`, and `cs.log` — nothing else.

cs-python offers the same calls in the module `cs`, which the runner serves over a bridge to the interpreter with the same `runtime.Host` (`internal/runtime/python/dispatch.go`). cs-wasm exports the imports `wasm.Imports` lists (`internal/runtime/wasm/host*.go`): logging, the keys, codeQ, HTTP, the secrets and calls of other functions, and no Cadence calls.

A new runtime must expose the surface of the [host contract](Reference-Host-Contract) (`spec/cs.host.v1.json`), which says, for each runtime, under which name it offers each host call and which calls it does not offer yet.
The arguments must match.
The error shapes must match.
The capability gates (manifest `kv.prefixes` and `kv.ops`, `codeq.publishTopics`, `http.allowHosts`, etc.) must be honoured identically.

The way to get there is to adapt `runtime.Host`, not to write the calls again: the host of one invocation, built with `runtime.NewHost`, has a method for each host call that checks it against the manifest, confines it to the tenant, keeps the log in the one format of every runtime with the secrets taken out, and fails with a typed error. cs-js (`internal/runtime/bind_*.go`) and cs-wasm (`internal/runtime/wasm/host_*.go`) are adapters of it. What a function answers becomes its response by `runtime.ResponseOf`, the same rule in every runtime. Add the runtime to the contract, with the names of its calls, and the tests of `spec/` hold the two to each other.

The `ctx` value handed to the function must match as well.
In particular, every adapter passes `ctx.trigger.source` as `runtime.TriggerSource(request.Trigger)` returns it: what started the invocation, without the platform's own `retry_policy` entry.

The capability model is documented in [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

If your runtime exposes a host API that another runtime does not, you have widened the platform contract.
That is a design change, not an adapter.

### Isolation

User code does not get unrestricted access to the host.

By default every adapter runs inside a function process of its own (`internal/worker`), which runs one version of one function of one tenant; with `cs_invoker_pool.isolation.mode: none` it runs inside the invoker.
An adapter must work in both.

The cs-js adapter runs in a Goja isolate with no filesystem, no process spawn, no host network, and no native modules.
Egress goes through the bound `cs.http` helper that enforces the manifest allowlist and the private-IP block.

The cs-wasm adapter runs in wazero with a validated import list.
The list admits only the ABI under `internal/runtime/wasm/abi.go`.

The cs-python adapter runs CPython as a subprocess in a scratch directory with a curated environment (`childEnv` in `interpreter.go`) and an audit hook (`internal/runtime/python/host.go`), and on Linux in namespaces of its own (`sandbox_linux.go`).
The child does not inherit the parent's environment, and the hook refuses process spawning, sockets and native loading on a best-effort basis.
It is not a sandbox: the interpreter can read every file the server's user can read, its credential files included (see [Security](Operators-Security#the-runtimes)). It does not meet the posture below.

A new runtime must enforce the posture of cs-js and cs-wasm.
No host syscalls without a capability check.
No implicit egress.
No shared filesystem with the parent.

### Wall-time and memory caps

Every `Execute` call carries a `deadline_ms` in the invocation envelope.
The adapter must stop the user code when that deadline passes, and report the status `timeout` with the error type `Timeout` and the code `CS_RUNTIME_TIMEOUT`.

The `context.Context` of the call can end before the deadline.
For an invocation whose caller waits, the invoker's context ends when that caller goes away.
The adapter must propagate this cancellation to the user code as well.
The reference adapters do: cs-js interrupts the Goja runtime and reports the status `error` with the error type `Canceled`; cs-python runs the interpreter under `exec.CommandContext`, which kills it; cs-wasm creates its wazero runtime with `WithCloseOnContextDone`, which closes the module.
The last two report an ordinary `error`.

Memory caps are enforced by the runtime layer and by the function process around it.
The limit of an invocation is `runtime.MemoryLimitMB(ctx, manifest)`: the version's `memory_mb`, or the manifest's when the context carries none (`internal/runtime/limits.go`).
cs-js calls `runtime.ArmMemoryGuard` just before user code runs, and the guard of the function process ends the process when the function holds more than the limit.
cs-wasm hands the module its linear memory through a limiter that refuses to grow beyond the limit (`internal/runtime/wasm/memory.go`), and arms the guard with the limit plus 256 MB for wazero itself.
cs-python has the interpreter put `RLIMIT_DATA` and `RLIMIT_CPU` on itself before user code runs (`limitsSource` in `internal/runtime/python/host.go`); the memory limit holds on Linux only.

Any new runtime must offer a comparable knob.
A failure at the memory limit is reported with the error type `runtime.ErrorTypeMemoryLimit` (`MemoryLimitExceeded`), the code `CS_RUNTIME_MEMORY_LIMIT` and the message `runtime.MemoryLimitMessage`.
An adapter whose user code logs should also hand each line to `runtime.LogSink(ctx)` as it is written, so that a function process that is ended keeps the lines written until then.

### Result and log truncation

`ExecutionOutput.Truncated` reports whether the runtime had to drop bytes from the result or the log stream.

The byte budgets (`MaxResultBytes`, `MaxErrorBytes`, `MaxLogBytes` of the `runtime.Wiring`) are passed into the adapter's constructor.
They must be respected exactly.

The cs-js `boundedBuffer` (and its python and wasm counterparts) are the reference implementation.
Copy the pattern.

### Deterministic mode for workflow handlers

When a function is invoked as a workflow handler, the runtime must reject non-deterministic constructs.
That covers random, wall-clock time, and network calls outside the workflow API.

The publish-time static linter under `internal/cadence/determinism` catches the obvious cases for cs-js.
Per-runtime checks layer on top.

A new runtime that wants to host workflow handlers must implement determinism at the language level.
See E8 and the cs-js implementation in `internal/cadence/workflow/executor.go`.

### Parity harness

The suite in `internal/runtime/parity` dispatches every registered runtime against every fixture under `test/parity/fixtures/` that carries code for it (the fixture's `files.<runtime>`); a fixture without code for a runtime is skipped for it.

The matrix has a column for every runtime the manifest accepts, so a new runtime joins it with its name, but it is only exercised once fixtures carry code for it.
If any fixture diverges, the build fails.

A new runtime should come with its version of every fixture in the set, unmodified in what it asserts.
Adding a new fixture is fine.
Subsetting an existing one is not.

See [Parity Harness](Development-Tools-Parity-Harness) for the fixture format.

## The bar for inclusion

Sous deliberately ships one authoritative adapter per language.

cs-js is the authoritative JavaScript runtime.
cs-python is the authoritative Python runtime.
cs-wasm is the authoritative WebAssembly runtime.

A new adapter is a candidate for inclusion only if it covers a language or execution surface that no existing adapter covers.

That bar exists for a concrete reason.

Every runtime in the tree carries an ongoing parity tax.
Every fixture, every host API, every capability check has to be reimplemented and kept in sync.
Two adapters for the same language means two parity surfaces to maintain.

The platform is happier with one reference adapter per language and a clear extension story (host APIs, dependency bundles, secret backends) for the cases that motivate a flavoured variant.

### Practical examples

A "cs-python-fast" adapter that uses Pyodide instead of CPython is not a separate adapter.
It is a configuration of the cs-python adapter, gated behind a manifest flag or a deploy option.

A "cs-js-bun" adapter that swaps Goja for Bun would need to replace cs-js, not run alongside it.

Proposals that fit those shapes should open an `epic`-labelled issue first.
The design conversation usually decides whether the variant is an internal switch or a wholesale replacement before any code lands.

## A checklist for a new adapter

A new in-tree adapter is ready for review when every box below is ticked.

- A new package under `internal/runtime/<name>/` with a `runner.go` that defines a concrete type with `Name()` and `Execute()` methods.
- A `New(w runtime.Wiring)` constructor, and no `init()`.
- A runtime slug added to `internal/domain/runtime.go` (the `RuntimeCS<Name>` constant and `SupportedManifestRuntimes`) so manifest parsing accepts it and `runtime.Placeholders` gives it a slot.
- Capability bindings that match the cs-js surface byte-for-byte: `cs.kv`, `cs.codeq`, `cs.http` (with allowlist and private-IP block), `cs.cadence`, `cs.env`, `cs.log`.
- Wall-time and memory caps wired to the same knobs the reference adapters use.
- Result, error, and log truncation that honour `maxResultBytes`, `maxErrorBytes`, `maxLogBytes` and set `ExecutionOutput.Truncated`.
- A unit test next to `runner.go` covering at least the happy path, the capability-denied path, the timeout path, and the bundle-error path.
- The adapter added to `newRuntimes` in `cmd/cs-server/runtimes.go`, which wires it for the invoker and for the function processes, and to `runtimes` in `cmd/cs-cli/main.go` for `cs fn test`.
- A green run of `make test-parity` with the new adapter active in the matrix.
- A roadmap task issue under E3 (or its successor epic) tracking the work, with the standard `E{epic}.{task}: {summary}` commit prefix on every PR.

The contract is narrow on purpose.
Meet it, pass the harness, and the new runtime is indistinguishable from the in-tree set from a caller's perspective.

That is the point.
