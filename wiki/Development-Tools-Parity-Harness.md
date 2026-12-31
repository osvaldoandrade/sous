# Development Tools: Parity Harness

The parity harness is the test suite that keeps the three runtimes alike. It runs the same scenario in `cs-js`, `cs-python` and `cs-wasm`, and fails when they give different results. You need it when you contribute to Sous: when you change a runtime, add a host call or add a runtime.

To test a function of your own, use [Local Test](Development-Tools-Local-Test).

## Run it

From the root of the repository:

```bash
make test-parity
```

This runs `go test ./internal/runtime/parity/...`, which takes a few seconds. It needs no server. `cs-js` and `cs-wasm` run inside the test process, and each `cs-python` cell starts a `python3`. Without a `python3` on the `PATH`, the `cs-python` cells are skipped.

| To run | Command |
|---|---|
| Everything, with one line for each cell and skip | `go test -v ./internal/runtime/parity/...` |
| One runtime, without comparing it with the others | `go test ./internal/runtime/parity/... -run 'TestSuiteMatrix/cs-js'` |
| One scenario in every runtime | `go test ./internal/runtime/parity/... -run 'TestSuiteMatrix/.*/simple-echo'` |

CI has no separate parity job. The harness runs on every pull request, in the `go test -race ./...` step of `.github/workflows/ci.yml`.

## How it works

A **fixture** is a JSON file in `test/parity/fixtures/`. It holds an event, the code of the same function in each runtime, and the expected result. A **cell** is one fixture in one runtime.

The harness does two checks:

1. **Each cell against the fixture.** The subtest `TestSuiteMatrix/<runtime>/<fixture>` runs the function in the real runner of its runtime, and compares the result with the fixture's `expected`.
2. **The runtimes against each other.** The subtest `TestSuiteMatrix/agree/<fixture>` compares every runtime that ran the fixture with the first one. This finds differences in fields that `expected` does not mention.

The second check compares the status, the resolved code, the error's type, code and `retryable`, the response's status code, headers and body, and the log lines. A body that is JSON is compared as JSON. The error message is left out, because each runtime words its own failures.

Neither check reads the key-value store. To test what a function writes, make the function read the value back and return it, as `kv-roundtrip` does.

A cell is skipped, not failed, when the fixture has no code for its runtime. Each cell gets its own bundle, built with the same code as a publish, and its own empty key-value store in memory. The request's IDs, tenant and principal are fixed values.

## Add a fixture

1. Create `test/parity/fixtures/<name>.json`. Use a short name in lower case with dashes that says what the fixture checks. You do not register it: the harness loads every `.json` file in the directory.

2. Write the `cs-js` function first, in `files`, and the `expected` result. `cs-js` is the reference runtime.

3. Port the function to `cs-python`, in `test/parity/fixtures/<name>/function.py`, and name the file in `filesFrom`. The host calls have the same names in snake case, such as `cs.kv.set_if` for `cs.kv.setIf`. The exception is `cs.kv.delete` for `cs.kv.del`.

4. Port it to `cs-wasm`. Write the module's source in Go, in `internal/runtime/parity/guests_test.go`, and build `module.wasm` from it:

   ```bash
   go test ./internal/runtime/parity -run TestTheWasmFixturesAreBuiltFromTheirSource -update
   ```

   Name the module `<name>/module.wasm` in `filesFrom`.

5. Run `make test-parity` until every cell and every `agree` subtest passes.

6. Add the name to the list in `TestTheCorpusCoversTheThreeRuntimes`, in `parity_test.go`. That test fails if the fixture later loses one of its runtimes.

If you cannot port the function to a runtime, leave that runtime out and say why in `description`.

The three functions may use the idioms of their language. Only what the harness observes must match: the response, the error and the log. A `cs-python` handler returns the same shape as a `dict`; see [Python](Creating-Functions-Python#handler-contract).

### Example

`test/parity/fixtures/simple-echo.json`:

```json
{
  "name": "simple-echo",
  "description": "Returns the event verbatim with a deterministic header. cs-wasm has no function here: a module without a JSON encoder cannot echo the event.",
  "manifest": {
    "schema": "cs.function.script.v1",
    "runtime": "cs-js",
    "entry": "function.js",
    "handler": "default",
    "limits": {"timeoutMs": 2000, "memoryMb": 64, "maxConcurrency": 1},
    "capabilities": {
      "kv":    {"prefixes": ["ctr:"], "ops": ["get", "set", "del"]},
      "codeq": {"publishTopics": ["jobs.*"]},
      "http":  {"allowHosts": ["example.com"], "timeoutMs": 1500}
    }
  },
  "files": {
    "cs-js": {
      "function.js": "export default async function handle(event, ctx) { return { statusCode: 200, headers: {\"x-parity\":\"1\"}, body: JSON.stringify(event) } }"
    }
  },
  "filesFrom": {
    "cs-python": {"function.py": "simple-echo/function.py"}
  },
  "trigger": {"type": "api", "source": {}},
  "event": {"hello": "world"},
  "expected": {
    "status": "success",
    "responseShape": {
      "statusCode": 200,
      "body": "{\"hello\":\"world\"}"
    },
    "headers": {"x-parity": "1"}
  }
}
```

## Fixture reference

The format is the `Fixture` struct in [`internal/runtime/parity/fixture.go`](https://github.com/osvaldoandrade/sous/blob/main/internal/runtime/parity/fixture.go).

| Field | Meaning |
|---|---|
| `name` | Required. The name of the subtest. Fixtures run in the order of their names |
| `description` | One sentence on what the fixture checks |
| `manifest` | The function's manifest. The harness sets `runtime` and `entry` for each cell and keeps the rest. To test a limit or a capability, set it here |
| `files` | The code, inline: runtime, then path in the bundle, then content |
| `filesFrom` | The code, in files: runtime, then path in the bundle, then path relative to the fixture's directory |
| `env` | The function's secrets, which `cs.env` returns |
| `trigger` | The request's trigger, usually `{"type": "api"}` |
| `event` | The event: any JSON value |
| `deadlineOffsetMs` | The deadline, in milliseconds from the start of the run. `0` or absent uses the manifest's `timeoutMs`. A negative value is a deadline that has already passed |
| `expected` | The expected result. See below |

Loading fails, with the path of the fixture, when:

- the file is not valid JSON;
- `name` is missing;
- neither `files` nor `filesFrom` has code;
- a path of `filesFrom` leaves the fixture's directory;
- `files` and `filesFrom` both name the same file.

### `expected`

Every field is optional. The harness compares only the fields you set, so leave out what the runtimes do not guarantee, such as the duration.

| Field | Passes when |
|---|---|
| `status` | The status is equal: `success`, `error` or `timeout` |
| `resolvedCode` | The platform's error code is equal, for example `CS_RUNTIME_TIMEOUT` |
| `responseShape` | Each key you list (`statusCode`, `headers`, `body`, `isBase64Encoded`) has an equal value. Other keys are ignored |
| `bodyJson` | The body, decoded from JSON, is equal. The order of keys and the spacing do not count |
| `headers` | Each header you list has an equal value. Names are case-sensitive |
| `logs` | The log has exactly these lines, in this order. `[]` means no lines |
| `logSubstrings` | Each text appears somewhere in the log, in any order |
| `errorType` | The error's type is equal |
| `errorCode` | The code that the function chose for its error is equal |
| `retryable` | The error's `retryable` is equal |
| `errorSubstrings` | Each text appears in the error message |

There are no custom comparison rules. If two runtimes differ in a detail such as trailing whitespace, fix the runtime.

## Read a failure

A cell that differs from `expected` prints one line for the cell and one for each field. For example:

```text
parity drift: runtime=cs-python fixture=kv-roundtrip
  - responseShape.body: want=42 got=42.0
```

Runtimes that differ from each other print:

```text
cs-js and cs-python differ in logs: [] != [[info] extra]
```

Start from which cells fail:

| What fails | Likely cause |
|---|---|
| One runtime | That runtime changed its behaviour, or its version of the function is wrong |
| Every runtime, one fixture | The fixture expects something that Sous does not guarantee, or the contract changed |
| Every fixture | The harness itself. Its own tests are in `internal/runtime/parity` |
| Only `agree` | The runtimes differ in a field that `expected` does not set |

Then look at the field:

| Field | Usual cause | Fix |
|---|---|---|
| `responseShape.body`, `bodyJson`, `body` | The runtimes encode a value differently | Correct the encoding in the runtime. When only the order of keys or the spacing differs, compare with `bodyJson` |
| `logs` | The runtimes format or order lines differently | Correct the runtime that differs from `cs-js` |
| `resolvedCode`, `errorType`, `errorCode` | The runtimes report the same failure as different errors | Correct the runtime, never the fixture: functions and callers depend on these codes |
| `headers` | A header is missing, or has another value or another case | Correct the runtime or the function |

Remove a field from `expected` only when the platform does not guarantee it.

## The fixtures

| Fixture | What the runtimes agree on |
|---|---|
| `simple-echo` | The function returns the event, with a fixed header |
| `response-json` | A value that is not an HTTP response becomes a 200 with the value as JSON and `content-type: application/json` |
| `response-empty` | A function that returns nothing gives an empty 200 |
| `response-http` | An object with a numeric `statusCode` is the HTTP response, with its headers and body |
| `log-emission` | The `[info]`, `[warn]` and `[error]` lines of the log |
| `function-error` | A failure with the function's own code, `ORDER_MISSING`, that is not retryable |
| `kv-roundtrip` | A value that is written and read back |
| `kv-incr` | Two calls of `incr`, and the integer that the store then holds |
| `kv-set-if` | Which conditional writes happen, and the value they leave |
| `env-secrets` | A secret, redacted in the log; a secret that does not exist; and the names of the secrets |
| `capability-refused` | The code, message and `retryable` of a refused call that the function handles |
| `capability-denied` | A refused call that the function does not handle. The run fails with the type `Exception` and the code `CS_RUNTIME_EXCEPTION`, and the message contains `CS_RUNTIME_CAPABILITY_DENIED` and `kv prefix not allowed`. The `cs-wasm` module passes the refusal on with `cs_fail_last` |
| `heartbeat-refused` | The code, message and `retryable` of a heartbeat outside a Cadence activity |
| `workflow-domain-refused` | The code, message and `retryable` of a call to a Cadence domain that the manifest does not list |
| `workflow-unreachable` | The code, message and `retryable` of a call to Cadence when the runtime has none |
| `timeout` | A function that runs past `limits.timeoutMs` ends with the status `timeout` and `CS_RUNTIME_TIMEOUT` |

Every fixture has a `cs-js` and a `cs-python` function. `simple-echo` and `kv-roundtrip` have no `cs-wasm` module, because they read the event and the modules have no JSON decoder.

The `cs-wasm` modules are in the repository already built, so you do not need `wat2wasm`. A test fails when a module does not match its source.

### What has no fixture

- `cs.codeq.publish`, `cs.http.fetch` and `cs.invoke`.
- The codes `CS_RUNTIME_MEMORY_LIMIT` and `CS_EGRESS_DENIED`.
- Heartbeats that Cadence records, and calls that Cadence answers. The harness has no Cadence, so the tests of each runtime and of the stack cover them.
- Cadence workflows.

A new fixture for one of the first two is a good contribution.

## Add a runtime to the harness

The harness takes its list of runtimes from `runtime.Placeholders()`, which has every runtime that the manifest accepts. A new runtime joins with its name, and its cells are skipped until fixtures have code for it.

1. Give the runtime a runner with the method `Execute(ctx, bundleBytes, request)`, the `Executor` interface in `internal/runtime/parity/parity.go`.
2. Return that runner from `realRunner` in `parity_test.go`. Without this, the runtime gets the `cs-js` runner, which refuses its bundles with `CS_RUNTIME_UNSUPPORTED`.
3. If the runtime needs a program on the machine, add it to `unavailable` in the same file, with the reason. Its cells are then skipped where the program is missing.
4. Add the runtime's code to the fixtures.

[Adding a Runtime](Contributors-Adding-a-Runtime) covers the rest of the work.

## Where it fits among the tests

| Tests | Where | What they check |
|---|---|---|
| Of each runtime | `internal/runtime/`, `internal/runtime/python/`, `internal/runtime/wasm/` | One runtime on its own |
| Parity harness | `internal/runtime/parity/` | That the runtimes agree |
| Integration and stack | `test/integration/`, `test/stack/` | The full path, from publish to call |

When you change a runtime, update its own tests first, then run the parity harness.

## Next steps

- [Adding a Runtime](Contributors-Adding-a-Runtime): everything a new language needs.
- [Host Contract](Reference-Host-Contract): the behaviour that the fixtures check.
- [What to Contribute](Contributors-What-to-Contribute): other places to help.
