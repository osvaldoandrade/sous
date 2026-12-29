# Reference: Host Contract

The host contract says what a function gets from the platform, the same in every runtime: the `ctx` it is called with, the event of each trigger, how what it answers becomes the response of the invocation, how it fails, and the host calls it can make. Its source is `spec/cs.host.v1.json`, which this page transcribes verbatim; `spec/host_test.go`, `spec/host_calls_test.go` and the tests of each runtime keep it true to the code: the Go types, `cs.d.ts`, `cs_python.pyi` and the imports a cs-wasm module may have. The packages for function authors in `sdk/function` are held to the same files: the npm package and the PyPI distribution ship `cs.d.ts` and `cs_python.pyi`, and the crate `sous-function` declares the imports of `spec/wasm/cs_host.h`.

The contract is versioned by runtime: a runtime keeps to the version its key in `runtimes` names, `cs-js@1`, `cs-python@1` and `cs-wasm@1`. A change that would break a function written against a version is a new version of the runtime.

Every runtime adapts one Go implementation of the host calls, `runtime.Host` (`internal/runtime/host*.go`): one per invocation, which checks each call against the manifest, confines it to the tenant of the invocation, takes the secrets of the version out of the log and of the error, and fails with a typed error. cs-js binds its methods to the global `cs`; cs-wasm to the `cs_*` imports; cs-python serves the functions of the module `cs` over the bridge between the runner and the interpreter (see [Creating Functions: Python](Creating-Functions-Python#the-bridge)). Besides the host calls, the contract names what else a runtime gives a function: the class it fails with a code of its own with, and [helpers](#helpers) that run in the function.

## The ctx

The second argument of the handler, or the `ctx` of the request a cs-wasm function reads, is the same document in every runtime (`runtime.ContextDoc`): `activation_id`, `deadline_ms` (Unix milliseconds), `tenant`, `namespace`, `function`, `ref` (`alias`, `version`), `trigger` (`type`, `source`) and `principal` (`sub`, `roles`); a function that another called with `cs.invoke` is invoked as that function, `{sub: "function:<namespace>/<function>", roles: []}`. New fields may be added; none of these goes away within a version. [Creating Functions: JavaScript](Creating-Functions-JavaScript#the-ctx-object) says what each holds.

## Triggers and their events

| `trigger.type` | Started by | The event | Keys of `trigger.source` |
| --- | --- | --- | --- |
| `api` | `POST .../functions/{name}:invoke` on the control plane | The `event` of the request body, any JSON value | `path`, `mode` |
| `http` | A request to `/v1/web/...` on the HTTP gateway | The request as an HTTP API payload, version 2.0: `version`, `routeKey`, `rawPath`, `rawQueryString`, `headers` (without `Authorization`), `requestContext.http` (`method`, `path`), `body` in base64, `isBase64Encoded: true` | `path`, `traceparent`, and `parent_activation_id` when another function made the request |
| `schedule` | A tick of a schedule | The `payload` of the schedule | `schedule_name`, `tick_id` |
| `subscription` | A message of a codeQ topic a subscription binds | The message decoded from JSON, or a string when it is not JSON | `binding`, `topic`, `envelope_id`, `delivery` |
| `cadence` | A task of a Cadence activity a worker binding takes, or a local activity of a workflow | `{type: "cadence.activity", cadence: {...}, input: {raw_base64, codec, content_type}}`; the input is not decoded | `domain`, `tasklist`, `workflowId`, `runId`, `activityId`, `activityType`, `workflowType`, `attempt`, and `local`, `true`, in a local activity |
| `invoke` | A call of [`cs.invoke`](#calling-another-function) by another function of the tenant | The event of the call, as JSON; `null` when it has none | `parent_activation_id`, `root_activation_id`, `depth` |

Queued work — an async API call, a tick, a message of a subscription — also carries `attempt`, the number of the attempt from 1, and from the second attempt on `retry_of`, the activation of the first. No trigger has the type `codeq`: a message of a codeQ topic reaches a function as `subscription`, and a queued API call keeps `api`. The name is reserved.

## Response

What a function answers becomes the response of the invocation by one rule, `runtime.ResponseOf`, in every runtime. cs-js applies it to the value the handler returns or resolves to; cs-python to the value `handler` returns, sent as JSON over the bridge, so that what the function prints never changes it; cs-wasm to the JSON that `handle` returns.

| The function answers | The response |
| --- | --- |
| Nothing: `undefined` or `null` in cs-js, `None` in cs-python, JSON `null`, `0` or no bytes in cs-wasm | `200`, no headers, no body |
| An object whose `statusCode` is a number | That response: `statusCode` (an integer from 100 to 599), `headers` (an object of strings), `body` (a string), `isBase64Encoded`. Other fields are dropped. |
| Any other value: a string, a number, an array, an object without a numeric `statusCode` | `200`, `content-type: application/json`, the value as JSON in the body |
| An answer that breaks the rule, or a value JSON cannot hold | The invocation fails with error type `ValidationError` and code `CS_RUNTIME_EXCEPTION` |

Two edge cases follow from the rule. `{ "body": "x" }` has no `statusCode`, so it is a value: the response is `200` with the body `{"body":"x"}`, not `x`. `{ "statusCode": "200" }` has a status that is not a number, so it is a value too. A function that means an HTTP response always sets a numeric `statusCode`.

cs-wasm, which gets its answer as bytes, differs in one point: it sends bytes that are not JSON as the body, with `200` and no headers, for guests without a JSON encoder. In cs-python a value `json.dumps` cannot encode, such as `bytes`, a `set` or `NaN`, is a value JSON cannot hold.

A response larger than `max_result_bytes` of the invoker (256 KiB by default), encoded as JSON, keeps its status and headers and loses the end of its body, and the activation is marked truncated.

## Errors

A failed invocation records an `InvocationError`, which its caller gets too: `type`, `message`, `stack`, and, for a failure the function chose, `code` and `retryable`. The type says what happened, and is set where the platform detects it, never from the text of an error: a function that throws `Error("timeout")` fails with `Exception`.

| Type | Status | When |
| --- | --- | --- |
| `Exception` | `error` | The function threw, failed with an error of its own, or its cs-python interpreter could not load `function.py`, exited with an error or ended without an answer. |
| `Timeout` | `timeout` | The function did not finish by its deadline. |
| `Canceled` | `error` | The caller stopped waiting and the function was stopped. |
| `MemoryLimitExceeded` | `error` | The function held more memory than its `memory_mb`. |
| `CPULimitExceeded` | `error` | The process of the function used up its processor time. |
| `IsolationUnavailable` | `error` | The system refused the namespaces a cs-python interpreter runs in; the function did not run. |
| `StackOverflow` | `error` | A cs-js function nested more than 10,000 calls, or the stack of a function process was full. |
| `RuntimeCrashed` | `error` | The process of the function ended without an answer for another reason. |
| `RuntimePanic` | `error` | The runtime itself failed while it ran the function. |
| `ValidationError` | `error` | The answer breaks the [response rule](#response). |
| `ResponseDecodeError` | `error` | cs-python: the interpreter sent over its bridge what is not a frame of its protocol, and was ended at once. |
| `ImportError` | `error` | cs-js: the function imported what its bundle does not have. |
| `EgressDenied` | `error` | A request the tenant's egress policy refused ended the function. |
| `CapabilityDenied` | `error` | cs-python: a refusal of the audit hook ended the function. |
| `ForbiddenImport` | `error` | cs-wasm: the module imports a function that is not a host call. |
| `ActivityCanceled` | `error` | The function ended on the cancellation of its Cadence activity that a heartbeat reported. |

### Failures a function chooses

A function may fail on purpose with a code of its own and say whether running the work again may succeed: `{"code": "CARD_DECLINED", "message": "the card was declined", "retryable": false}`. In Go this is `runtime.FunctionError`, which a runtime hands over in that shape. The invocation fails as an `Exception` whose error carries `code` and `retryable`. A code is a letter followed by up to 63 letters, digits, `_`, `.` or `-` (`domain.ValidateFunctionErrorCode`); codes that start with `CS_` are the platform's, and a function cannot choose one.

Queued work — an async API call, a tick of a schedule, a message of a subscription — honours `retryable`: `false` never runs again, `true` runs again while the retry policy has attempts left, and without it the policy decides by the names of the failure, the code the function chose among them (see [Retries](Managing-Functions-Retries#what-counts-as-a-failure)). Where a caller waits, repeating stays the caller's decision.

cs-js gives a function the class `CsError`, a global that is also `cs.CsError`:

```js
throw new CsError("ORDER_MISSING", "no such order", { retryable: false })
```

A `CsError` is an `Error` whose `name` is `CsError`, with the fields `code` and `retryable`, which cannot be changed once it is made; `retryable` is absent when it is not given, and `cause` is kept as an `Error` keeps it. It may be thrown from a function or an async one, and a subclass of it fails the same way. A code the schema refuses, or a `retryable` that is not a boolean, makes the constructor throw a `CsError` of the platform, `CS_VALIDATION_FAILED`. cs-wasm gives a module the import `cs_fail`, which takes the failure in that shape as JSON and does not return; a code of the platform is not one it takes. cs-python gives a function the class `cs.CsError`, which it raises: `raise cs.CsError("ORDER_MISSING", "no such order", retryable=False)`; `retryable` is `None` when it is not given. A code the schema refuses fails the invocation as an `Exception` without it.

## Host calls

| Call | cs-js | cs-python | cs-wasm | Fails with |
| --- | --- | --- | --- | --- |
| `log` | `cs.log.info`, `cs.log.warn`, `cs.log.error` | `cs.log.info`, `cs.log.warn`, `cs.log.error`, and what it prints | `cs_log_write` | — |
| `kv.get` | `cs.kv.get` | `cs.kv.get` | `cs_kv_get2`, `cs_kv_get` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_STORAGE_READ_FAILED`, `CS_STORAGE_UNAVAILABLE` |
| `kv.set` | `cs.kv.set` | `cs.kv.set` | `cs_kv_set` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_STORAGE_WRITE_FAILED`, `CS_STORAGE_UNAVAILABLE` |
| `kv.del` | `cs.kv.del` | `cs.kv.delete` | `cs_kv_del` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_STORAGE_WRITE_FAILED`, `CS_STORAGE_UNAVAILABLE` |
| `kv.incr` | `cs.kv.incr` | `cs.kv.incr` | `cs_kv_incr` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_STORAGE_CAS_FAILED`, and the failures of the storage |
| `kv.setIf` | `cs.kv.setIf` | `cs.kv.set_if` | `cs_kv_set_if` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_STORAGE_CAS_FAILED`, and the failures of the storage |
| `codeq.publish` | `cs.codeq.publish` | `cs.codeq.publish` | `cs_codeq_publish` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_CODEQ_PUBLISH_FAILED`, `CS_CODEQ_UNAVAILABLE`, `CS_CODEQ_NOT_CONNECTED` |
| `http.fetch` | `cs.http.fetch` | `cs.http.fetch` | `cs_http_fetch2`, `cs_http_fetch` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_EGRESS_DENIED`, `CS_VALIDATION_FAILED`, `CS_HTTP_FETCH_FAILED` |
| `env.get` | `cs.env.get` | `cs.env.get` | `cs_env_get` | — |
| `env.list` | `cs.env.list` | `cs.env.list` | `cs_env_list` | — |
| `cadence.heartbeat` | `cs.cadence.heartbeat` | `cs.cadence.heartbeat` | `cs_cadence_heartbeat` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_CADENCE_HEARTBEAT_FAILED`, `CS_CADENCE_CANCELED`, and in cs-wasm `CS_VALIDATION_FAILED` for details that are not JSON |
| `cadence.scheduleActivity` | `cs.cadence.scheduleActivity` | — | — | always `CS_RUNTIME_CAPABILITY_DENIED`: workflows only |
| `cadence.startWorkflow` | `cs.cadence.startWorkflow` | `cs.cadence.start_workflow` | `cs_cadence_start_workflow` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_ALREADY_EXISTS`, `CS_NOT_FOUND`, `CS_CADENCE_UNAVAILABLE` |
| `cadence.signalWorkflow` | `cs.cadence.signalWorkflow` | `cs.cadence.signal_workflow` | `cs_cadence_signal_workflow` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_NOT_FOUND`, `CS_CADENCE_UNAVAILABLE` |
| `cadence.signalWithStartWorkflow` | `cs.cadence.signalWithStartWorkflow` | `cs.cadence.signal_with_start_workflow` | `cs_cadence_signal_with_start_workflow` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_ALREADY_EXISTS`, `CS_NOT_FOUND`, `CS_CADENCE_UNAVAILABLE` |
| `cadence.queryWorkflow` | `cs.cadence.queryWorkflow` | `cs.cadence.query_workflow` | `cs_cadence_query_workflow` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_NOT_FOUND`, `CS_CADENCE_QUERY_FAILED`, `CS_CADENCE_UNAVAILABLE` |
| `cadence.cancelWorkflow` | `cs.cadence.cancelWorkflow` | `cs.cadence.cancel_workflow` | `cs_cadence_cancel_workflow` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_NOT_FOUND`, `CS_CADENCE_UNAVAILABLE` |
| `cadence.terminateWorkflow` | `cs.cadence.terminateWorkflow` | `cs.cadence.terminate_workflow` | `cs_cadence_terminate_workflow` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_NOT_FOUND`, `CS_CADENCE_UNAVAILABLE` |
| `cadence.describeWorkflow` | `cs.cadence.describeWorkflow` | `cs.cadence.describe_workflow` | `cs_cadence_describe_workflow` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_NOT_FOUND`, `CS_CADENCE_UNAVAILABLE` |
| `cadence.workflowResult` | `cs.cadence.workflowResult` | `cs.cadence.workflow_result` | `cs_cadence_workflow_result` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_NOT_FOUND`, `CS_CADENCE_WORKFLOW_FAILED`, `CS_RUNTIME_TIMEOUT`, `CS_CADENCE_UNAVAILABLE` |
| `invoke` | `cs.invoke` | `cs.invoke` | `cs_invoke` | `CS_RUNTIME_CAPABILITY_DENIED`, `CS_VALIDATION_FAILED`, `CS_NOT_FOUND`, `CS_INVOKE_FAILED`, `CS_INVOKE_DEPTH_EXCEEDED`, `CS_RUNTIME_TIMEOUT`, `CS_CONCURRENCY_LIMIT`, `CS_TENANT_INFLIGHT_LIMIT`, `CS_INVOKER_UNAVAILABLE`, and the failures of reading the function (see [Calling another function](#calling-another-function)) |

A dash marks a call a runtime does not offer; the contract says so with `"offered": false`, and the tests fail when a runtime offers a call the contract does not name for it. `cadence.scheduleActivity` is the only one: it belongs to workflows, which are written in cs-js.

The calls of the workflow API of Cadence, `cadence.startWorkflow` to `cadence.workflowResult`, start and talk to the workflows of the domains that `capabilities.cadence.domains` lists, each of which must be a domain of the tenant (`cs_cadence_poller.tenant_domains`). The invoker makes them, also for a function in a process of its own. [Workflow Clients](Programming-Model-Workflow-Clients) describes them, with an example in each runtime.

`log` writes the line `[level] message` in every runtime: a string is the message as it is, any other value is the message as JSON, so `cs.log.info("reading counter")` in cs-js and cs-python and `cs_log_write(0, "reading counter")` in cs-wasm all write `[info] reading counter`. The values of the version's secrets are replaced by `[redacted]`, and the log is cut at `max_log_bytes` (1 MiB by default). In cs-js and cs-python a call takes several values, which it writes on one line joined by a space, each by the same rule: `cs.log.info("order", 42, { ok: true })` in cs-js and `cs.log.info("order", 42, {"ok": True})` in cs-python write `[info] order 42 {"ok":true}`. An `Error`, wherever it is in a value, is written as `{name, message, stack}` with its own fields, such as the `code` and `retryable` of a `CsError`, and its `cause`. A line a cs-python function prints is a line at `info`, and one it writes to standard error a line at `error`.

In cs-js `http.fetch` takes a body as a string, as bytes (an `ArrayBuffer`, a typed array or a `DataView`) or as any other value, sent as JSON with `content-type: application/json` unless the headers name a content-type. Its answer also has `ok`, and the methods `text()`, `json()`, `bytes()` and `arrayBuffer()`, which read the body as the `Response` of the Fetch API does and return at once. The checks and the limits of the request are those of every runtime.

A host call fails with a typed error: a code of the platform and whether making the call again may succeed. A service behind a call that fails without a code — a driver that answers a plain error, a pipe that breaks — fails the call with the code of the call's failure, with its error as the cause: `CS_STORAGE_READ_FAILED` for `kv.get`, `CS_STORAGE_WRITE_FAILED` for `kv.set`, `kv.del`, `kv.incr` and `kv.setIf`, `CS_CODEQ_PUBLISH_FAILED` for `codeq.publish`, `CS_HTTP_FETCH_FAILED` for `http.fetch`, `CS_CADENCE_HEARTBEAT_FAILED` for `cadence.heartbeat`, `CS_CADENCE_UNAVAILABLE` for `cadence.startWorkflow` and the other calls of the workflow API of Cadence, and `CS_INVOKER_UNAVAILABLE` for `invoke`. The host of the invocation does this (`runtime.Host`), so every runtime gives a function the same code for the same failure; `CS_INTERNAL` is left for an error nothing gave a code to.

| Code | Retryable | When |
| --- | --- | --- |
| `CS_RUNTIME_CAPABILITY_DENIED` | no | The manifest does not grant the call: the op or the prefix of a key, a topic, a host, a scheme or a Cadence domain; also the platform's own topics, private addresses, a response body over the limit, a heartbeat outside a Cadence activity, a Cadence domain that is no longer the tenant's. |
| `CS_EGRESS_DENIED` | no | The tenant's egress policy refuses the host. |
| `CS_VALIDATION_FAILED` | no | An argument the call cannot take. |
| `CS_STORAGE_READ_FAILED`, `CS_STORAGE_WRITE_FAILED`, `CS_STORAGE_UNAVAILABLE` | yes | The storage of keys failed or cannot be reached. |
| `CS_STORAGE_CAS_FAILED` | yes | `kv.incr` or `kv.setIf` gave up because the key kept changing under it. |
| `CS_CODEQ_PUBLISH_FAILED`, `CS_CODEQ_UNAVAILABLE` | yes | codeQ did not take the message or cannot be reached. |
| `CS_CODEQ_NOT_CONNECTED` | no | The tenant has no codeQ credential, or it was refused. |
| `CS_HTTP_FETCH_FAILED` | yes | The request could not be completed: the host could not be resolved or reached, the connection or TLS failed, too many redirects, or the request ran out of its timeout. |
| `CS_CADENCE_HEARTBEAT_FAILED` | yes | Cadence could not be told. |
| `CS_CADENCE_CANCELED` | no | The workflow asked to cancel the activity. |
| `CS_ALREADY_EXISTS` | no | `cadence.startWorkflow`, `cadence.signalWithStartWorkflow`: an open run holds the workflow ID, or the `workflowIdReusePolicy` of the start refuses it. The message names the run. |
| `CS_CADENCE_QUERY_FAILED` | no | `cadence.queryWorkflow`: the workflow answered the query with a failure, its own message. |
| `CS_CADENCE_WORKFLOW_FAILED` | no | `cadence.workflowResult`: the run failed, timed out, was canceled or was terminated. The message says which, with the reason and the details Cadence recorded. |
| `CS_CADENCE_UNAVAILABLE` | yes | The calls of the workflow API: Cadence could not be reached, did not answer in time, was too busy or failed; also a runtime that reaches no Cadence. |
| `CS_NOT_FOUND` | no | `invoke`: the function, the alias or the version does not exist, or the function was deleted. The calls of the workflow API: Cadence has no such domain, workflow or run, or the run a signal, a cancellation or a termination names closed already. |
| `CS_INVOKE_FAILED` | no, unless the called function said so | `invoke`: the called function failed. The error carries the code and the word on retrying of a failure it chose. |
| `CS_INVOKE_DEPTH_EXCEEDED` | no | `invoke`: the chain of calls would go deeper than `cs_invoker_pool.limits.invoke_depth`. |
| `CS_RUNTIME_TIMEOUT` | yes | `invoke`: the called function did not finish by its deadline. `cadence.workflowResult`: the run is still open when the wait ends. |
| `CS_CONCURRENCY_LIMIT`, `CS_TENANT_INFLIGHT_LIMIT` | yes | `invoke`: no room in the invoker, in the tenant's share of it or in the function's `max_concurrency` now; the call does not wait for one. |
| `CS_INVOKER_UNAVAILABLE` | yes | `invoke`: the function could not be given to an invoker or a process. |
| `CS_SIGNATURE_INVALID`, `CS_SECRET_NOT_FOUND` | no | `invoke`: the signature of the version no longer verifies, or a secret of the version does not exist. |
| `CS_SECRET_UNAVAILABLE` | yes | `invoke`: the secrets of the version could not be read. |
| `CS_INTERNAL` | yes | The call failed with an error that neither the platform nor the call gave a code to, as every error without a code of its own is in the platform. |

How the function gets the error depends on the runtime. cs-js throws a `CsError` whose `code` is the code above, `retryable` what the table says of it, and message `CODE: what happened`, so that a function tells failures apart by their code: `catch (e) { if (e.code === "CS_STORAGE_CAS_FAILED") ... }`. A function that does not catch it, or throws it again, fails as the error would: an `Exception` without a code of its own, or the type the error sets, such as `ActivityCanceled`. cs-python raises `cs.HostError`, a `cs.CsError` with the same `code`, `retryable` and text, and a function that does not catch it, or raises it again, fails the same way. cs-wasm returns a status from every call — `0` for success, `1` for a success with nothing to answer (a key without a value), `-1` for an argument the host cannot take, `-2` for a refusal (`CS_RUNTIME_CAPABILITY_DENIED`, `CS_EGRESS_DENIED`), `-3` for any other failure, and `-4`, from `cs_cadence_heartbeat` alone, once the workflow asked to cancel the activity (`CS_CADENCE_CANCELED`) — and `cs_last_error` answers the last failure as `{"code", "message", "retryable"}`. A module that does not handle that failure fails with it through `cs_fail_last()`, which does not return, as a cs-js function fails that does not catch the error: the same type, such as `EgressDenied` or `ActivityCanceled`, the same code it resolves to, the message `CODE: what happened`, and, for a function `cs_invoke` called that failed on purpose, that function's code and word on retrying. The calls that answer bytes write them through a buffer descriptor the module passes. `cs_kv_get` and `cs_http_fetch`, of the first ABI, still answer bytes packed in an `i64`, and `0` when there is nothing or the call failed; `cs_kv_get` ends the invocation when the storage fails, so that a missing key is never taken for a failure. A module keeps the imports it was built against: cs-wasm adds imports and does not change them.

## Calling another function

`invoke(ref, event, options)` calls a function of the tenant and waits for its answer. In cs-js it is `cs.invoke("billing/charge@prod", {amount: 7}, {timeoutMs: 2000})`; in cs-wasm `cs_invoke` takes `{"ref", "event", "timeoutMs"}` as JSON and answers JSON through a buffer descriptor, or a negative status when the call is refused or fails, and `cs_last_error` says why, with the failure the called function chose as `functionError`. In cs-python it is `cs.invoke("billing/charge@prod", {"amount": 7}, timeout_ms=2000)`, which returns a `cs.InvokeResponse` and raises `cs.HostError`, whose `function_error` is the failure the called function chose, a `cs.CsError`.

- **The ref** is `function`, `namespace/function`, and `@alias` or `@version` after it, such as `notify`, `notify@3` or `billing/charge@prod`. A function without a namespace is one of the caller's namespace; one without an alias or a version runs the latest version.
- **The capability.** The function must be one of `capabilities.invoke.functions` of the caller's manifest, by its name in the caller's namespace or as `namespace/function`; any of its aliases and versions may be called. A function that is not listed is refused with `CS_RUNTIME_CAPABILITY_DENIED` before anything is read, and so is every call of a manifest without the section. The called function's `authz` does not apply: the caller's manifest decides.
- **The run.** The function runs as an activation of its own, with its own manifest, limits and secrets, never the caller's. Its trigger is `invoke`, and `ctx.trigger.source` holds `parent_activation_id`, the caller's activation, `root_activation_id`, the first activation of the chain, and `depth`, how many calls of `cs.invoke` lead to it from there. Its `ctx.principal` is the caller: `{sub: "function:<namespace>/<function>", roles: []}`; a function that needs the end user's identity gets it in the event. The activation is a child of the caller's in [the tree of activations](Operators-Observability#tracing).
- **The deadline** is the earliest of the caller's deadline, the called function's timeout and `timeoutMs` of the call. When the caller stops — its deadline passes, or whoever waited for it went away — the called function stops too.
- **The depth.** A chain of calls goes at most `cs_invoker_pool.limits.invoke_depth` calls deep from its first function, 8 by default and at most 32; the call that would go deeper fails with `CS_INVOKE_DEPTH_EXCEEDED` and nothing runs, so that functions that call each other, A to B to A, end.
- **Room.** The caller keeps its place in the invoker while the called function runs, so the call does not wait for a place of its own: without room in the invoker, in the tenant's share or in the function's `max_concurrency` it fails at once with `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT`, and calling again later may succeed.
- **The event** is any JSON value, at most 6 MiB of it; the called function gets it as a caller of the API would send it.
- **The result** is what the function answered, under the [response rule](#response), and the activation that ran it: `{activationId, statusCode, headers, body, isBase64Encoded}`. An answer with any status, `500` among them, is a result. In cs-js `json()` returns the body decoded from JSON, `null` for no body, and `text()` the body as text, decoded from base64 when it is; neither is a field of the result, so a function may return it as its own response. In cs-python the result is a `dict` with the same fields and the same `json()` and `text()`, which a function may return as its own response too.
- **Failures.** A called function that failed fails the call with `CS_INVOKE_FAILED`; one that ran out of time with `CS_RUNTIME_TIMEOUT`. The error names the function and its activation. A failure the called function chose carries its code and its word on retrying, so that a caller that does not catch it fails with that code: an uncaught `CARD_DECLINED` of `billing/charge` is the caller's `CARD_DECLINED`. A failure to read the function or its secrets keeps its code: `CS_STORAGE_READ_FAILED`, `CS_STORAGE_UNAVAILABLE`, `CS_SIGNATURE_INVALID`, `CS_SECRET_NOT_FOUND` or `CS_SECRET_UNAVAILABLE`.

## Keys and values

`kv.*` is the key-value store of the tenant, which all its functions share. A key starts with one of `capabilities.kv.prefixes` of the manifest (at most 64), and each call needs its op in `capabilities.kv.ops`: `get`, `set`, `del`, `incr` or `setIf`. Values are JSON text in every runtime: cs-js and cs-python store a value as JSON, compact and with the keys of its objects in order, and read it back decoded; cs-wasm stores the bytes the module gives, which should be JSON, and reads back what is stored. A missing, expired or empty key has no value. A value can have up to 3.5 MiB. `ttlSeconds` keeps a value for that many seconds; 0 or less keeps it until it is deleted.

`kv.get` followed by `kv.set` is not atomic: two invocations that overlap both read the old value, and one update is lost. Two calls are:

- `kv.incr(key, by, ttlSeconds)` adds `by`, a whole number, 1 when left out, to the integer under the key, 0 when it has none, stores the sum as a JSON integer and returns it. Increments at once all count. The integer stays within 2^53-1 either way, the largest a JavaScript number holds exactly; past it, or on a value that is not a JSON integer, the call fails with `CS_VALIDATION_FAILED`. `ttlSeconds` is how long a key it creates lives; a key that has a value keeps its expiry, so a counter with a lifetime counts in a fixed window.
- `kv.setIf(key, value, condition)` stores the value only where the key has no value (`{ifAbsent: true}`) or only where it holds a value equal to an expected one (`{equals: expected}`), and returns whether it did. Values are compared as JSON: the order of the keys of an object, the spaces and the way a number is written do not matter. With `ifAbsent` and a `ttlSeconds` it is a lock that expires; with `equals` it is a compare-and-swap.

In CefasDB both read the key and write it on the condition that it did not change in between, and try again when it did: CefasDB v0.9.4 keeps a conditional put of one row under contention, and nothing else that would do. After a bounded number of tries the call fails with `CS_STORAGE_CAS_FAILED`, and calling again may succeed.

## Helpers

A runtime also gives a function code that runs in the function, reaches nothing of the platform and needs no capability. Each helper has the name and the behaviour other runtimes of its language give it, so that a function that uses one runs there unchanged. They are what the bodies of HTTP need: the event of the `http` trigger and the input of a Cadence activity hold their bytes in base64, `http.fetch` answers its body in base64, and a response with `isBase64Encoded` carries base64.

| Helper | cs-js | cs-python | cs-wasm |
| --- | --- | --- | --- |
| base64 and a string of bytes | `atob`, `btoa` | the standard library | the module's own |
| UTF-8 | `TextEncoder`, `TextDecoder` (UTF-8 alone) | the standard library | the module's own |
| base64 and bytes | `Uint8Array.fromBase64`, `Uint8Array.prototype.toBase64` | the standard library | the module's own |

In cs-js `atob`, `btoa`, `TextEncoder` and `TextDecoder` are the globals of the Web, with the behaviour of the WHATWG standards; `Uint8Array.fromBase64` and `toBase64` are the base64 of ECMAScript (the arraybuffer-base64 proposal), with their options: `alphabet` (`base64` or `base64url`), `lastChunkHandling` (`loose`, `strict` or `stop-before-partial`) and `omitPadding`. The body of an HTTP request as JSON is `JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.body)))`, and bytes answered are `{ statusCode: 200, body: bytes.toBase64(), isBase64Encoded: true }`.

## The contract

Source: `spec/cs.host.v1.json`.

```json
{
  "$id": "cs.host.v1",
  "title": "The host contract of Sous functions",
  "description": "What a function gets from the platform, the same in every runtime: the ctx it is called with, the event of each trigger, how what it answers becomes a response, how it fails, and the host calls it can make. spec/host_test.go and the tests of each runtime keep it true to the code. A runtime keeps to the version of this contract its key names (cs-js@1, cs-python@1, cs-wasm@1); a change that breaks a function written against it is a new version.",
  "runtimes": {
    "cs-js@1": {
      "runtime": "cs-js",
      "description": "JavaScript in goja. The handler is the default export of function.js, called as handler(event, ctx); the host calls are the functions of the global cs.",
      "hostCallErrors": "A host call that fails throws a CsError (errors.functionError.runtimes): its code is the code of the platform, CS_INTERNAL for an error nothing gave a code to; retryable is what errors.hostCalls says of the code; its message is \"CODE: what happened\". A function that does not catch it, or throws it again, fails as the error would: an Exception without a code of its own, or the type the error sets, such as ActivityCanceled."
    },
    "cs-python@1": {
      "runtime": "cs-python",
      "description": "Python 3 in a process of its own. The handler is handler(event, ctx), a function at the top level of function.py; the runtime sends it the request and gets back what it returns over a bridge, two pipes of the process, so that what it prints, on standard output or standard error, is its log and never its answer. The host calls are the functions of the module cs, which the runtime installs before function.py loads.",
      "hostCallErrors": "A host call that fails raises cs.HostError, a cs.CsError whose code, message and retryable are those of the typed error of the host, and whose text is \"CODE: what happened\"; its code is the code of the platform, CS_INTERNAL for an error nothing gave a code to, as in cs-js. A function that does not catch it, or raises it again, fails as the error would: an Exception, or the type the error sets, such as ActivityCanceled or EgressDenied. An argument that cannot be sent as JSON raises TypeError or ValueError before the call is made."
    },
    "cs-wasm@1": {
      "runtime": "cs-wasm",
      "description": "A WebAssembly module in wazero. Its export handle(ptr, len) gets {\"event\", \"ctx\"} as JSON in its memory and returns its answer packed as (ptr << 32) | len; the host calls are imports of the module env. spec/wasm/cs_host.h declares the whole ABI in C: the imports, the exports a module provides, the statuses and the constants.",
      "hostCallErrors": "Every call returns an i32 status, one of statuses: 0 or 1 when it succeeded, negative when it failed. A call that answers bytes takes the address of a buffer descriptor (cs_buf: two little-endian u32, the address of the bytes and their length), which it checks before it does anything; on 0 it asked the module's cs_alloc for room, copied the bytes there and wrote the descriptor, and on any other status the descriptor is {0, 0}. The bytes are the module's to free. cs_last_error answers the last failure of a call in the invocation as JSON, in the error model of errors.hostCalls. cs_kv_get and cs_http_fetch, of the first ABI, answer bytes packed as (ptr << 32) | len instead, or 0 when there is nothing, the call was refused or it failed, and cs_last_error says which; cs_kv_get ends the invocation when the storage fails, so that a missing key is never taken for a failure.",
      "statuses": {
        "0": "The call succeeded.",
        "1": "The call succeeded with nothing to answer: the key has no value, the version has no such secret, the condition of cs_kv_set_if did not hold and nothing was written, a workflow answered a query or completed with nothing, or no call failed yet.",
        "-1": "An argument the host cannot take: memory out of bounds, a result the module has no room for, or CS_VALIDATION_FAILED.",
        "-2": "The call was refused: CS_RUNTIME_CAPABILITY_DENIED or CS_EGRESS_DENIED.",
        "-3": "Anything else the call failed with, such as a failure of the storage, of codeQ or of Cadence.",
        "-4": "The workflow asked to cancel the Cadence activity the invocation runs: CS_CADENCE_CANCELED, which cs_cadence_heartbeat alone answers. Nothing of the platform failed: the module is asked to stop."
      },
      "errorImports": {
        "cs_last_error": "cs_last_error(out) answers the last failure of a host call in this invocation as JSON {code, message, retryable}, or 1 when none failed. A failure that carries the failure a function chose, a function cs_invoke called that failed on purpose, has it as functionError, errors.functionError as cs_fail takes it, with that function's own word on retrying; retryable stays what errors.hostCalls says of the code, as in cs-js. A call that succeeds leaves it as it was, and cs_last_error itself does not change it. Its code is the code of errors.hostCalls the failure carries, as in cs-js.",
        "cs_fail": "cs_fail(ptr, len) fails the invocation with the failure the module chose, errors.functionError as JSON, and does not return. A failure it cannot take, such as a code of the platform or bytes that are not JSON, ends the invocation with CS_VALIDATION_FAILED instead; a failure of the platform is cs_fail_last's.",
        "cs_fail_last": "cs_fail_last() fails the invocation with the last failure of a host call in it, the one cs_last_error answers, as cs-js fails when a function lets the error of a host call through: the type and the code the error resolves to (EgressDenied for CS_EGRESS_DENIED, ActivityCanceled for the CS_CADENCE_CANCELED of a heartbeat, an Exception otherwise), the message CODE: what happened, and, for a function cs_invoke called that failed on purpose, that function's code and word on retrying. It does not return. Before any call failed it ends the invocation with CS_VALIDATION_FAILED."
      },
      "versioning": "Imports are added to cs-wasm@1 and never changed, so that a module keeps working with the imports it was built against: cs_kv_get and cs_http_fetch keep their packed answer beside cs_kv_get2 and cs_http_fetch2, the same calls with a status."
    }
  },
  "ctx": {
    "description": "The second argument of the handler, the same document in every runtime (runtime.ContextDoc). New fields may be added; none of these goes away within a version.",
    "type": "object",
    "required": ["activation_id", "deadline_ms", "tenant", "namespace", "function", "ref", "trigger", "principal"],
    "properties": {
      "activation_id": { "type": "string", "description": "The activation of this run, where its result and its log are recorded." },
      "deadline_ms": { "type": "integer", "description": "When the invocation must end, in Unix milliseconds." },
      "tenant": { "type": "string" },
      "namespace": { "type": "string" },
      "function": { "type": "string" },
      "ref": {
        "type": "object",
        "description": "The alias or version the invocation named, and the version it runs.",
        "properties": {
          "alias": { "type": "string" },
          "version": { "type": "integer" }
        }
      },
      "trigger": {
        "type": "object",
        "description": "What started the invocation: one of the types of triggers, and its source, without the retry policy.",
        "properties": {
          "type": { "enum": ["api", "http", "schedule", "subscription", "cadence", "invoke"] },
          "source": { "type": "object" }
        }
      },
      "principal": {
        "type": "object",
        "description": "Who the function is invoked as. A function that another called with cs.invoke is invoked as that function: sub function:<namespace>/<function>, and no roles.",
        "properties": {
          "sub": { "type": "string" },
          "roles": { "type": "array", "items": { "type": "string" } }
        }
      }
    }
  },
  "triggers": {
    "description": "The event of each type of trigger, and the keys of ctx.trigger.source. Queued work (an async API call, a tick, a message of a subscription) also carries attempt, the number of the attempt from 1, and from the second attempt on retry_of, the activation of the first.",
    "api": {
      "from": "POST .../functions/{name}:invoke on the control plane (internal/roles/control/invoke.go).",
      "event": "The event field of the request body, any JSON value.",
      "source": ["path", "mode"]
    },
    "http": {
      "from": "A request to /v1/web/... on the HTTP gateway (internal/roles/gateway/invoke.go).",
      "event": "The request in the shape of an HTTP API payload, version 2.0: {version: \"2.0\", routeKey: \"$default\", rawPath, rawQueryString, headers, requestContext: {http: {method, path}}, body, isBase64Encoded: true}. The body is always base64; headers leave out Authorization.",
      "source": ["path", "traceparent", "parent_activation_id"]
    },
    "schedule": {
      "from": "A tick of a schedule, run by the invoker (internal/roles/invoker/schedules.go).",
      "event": "The payload of the schedule, unchanged on every tick.",
      "source": ["schedule_name", "tick_id", "attempt", "retry_of"]
    },
    "subscription": {
      "from": "A message of a codeQ topic that a subscription binds the function to (internal/roles/invoker/subscriptions.go).",
      "event": "The message decoded from JSON, or a string when it is not JSON.",
      "source": ["binding", "topic", "envelope_id", "delivery", "attempt", "retry_of"]
    },
    "invoke": {
      "from": "A call of cs.invoke by another function of the tenant, which waits for the answer (internal/app/invocation/nested.go).",
      "event": "The event of the call, as JSON; null when the call has none.",
      "source": ["parent_activation_id", "root_activation_id", "depth"]
    },
    "cadence": {
      "from": "A task of a Cadence activity that a worker binding takes (internal/roles/poller/activity.go), or a local activity of a workflow, which the poller runs in the decision task that asks for it (internal/roles/poller/local.go).",
      "event": "{type: \"cadence.activity\", cadence: {domain, tasklist, workflowId, runId, activityId, activityType, workflowType, attempt, local}, input: {raw_base64, codec, content_type}}. The input is not decoded: raw_base64 holds the bytes Cadence delivered, or those the workflow gave a local activity. local is there, and true, in a local activity alone.",
      "source": ["domain", "tasklist", "workflowId", "runId", "activityId", "activityType", "workflowType", "attempt", "local"]
    },
    "codeq": {
      "produced": false,
      "description": "No trigger has this type: a message of a codeQ topic reaches a function as subscription, and a queued API call keeps api. The name is reserved."
    }
  },
  "response": {
    "description": "How what a function answers becomes the response of the invocation, which the HTTP gateway sends and every other caller records. One rule for every runtime, runtime.ResponseOf: cs-js applies it to the value the handler returns or resolves to, cs-python to the value the handler returns, as JSON, cs-wasm to the JSON that handle returns.",
    "rules": [
      "Nothing answers 200 with no body: undefined or null in cs-js, None in cs-python, JSON null, a result of 0 or of no bytes in cs-wasm.",
      "An object whose statusCode is a number is an HTTP response. statusCode must be an integer from 100 to 599; headers, when present, an object whose values are strings; body, when present, a string; isBase64Encoded, when present, a boolean that says body is base64. Its other fields are dropped.",
      "Any other value answers 200 with the value as JSON in the body and the header content-type: application/json. An object without a numeric statusCode is such a value, even when it has a body or headers: {\"body\": \"x\"} answers the JSON {\"body\":\"x\"}, and {\"statusCode\": \"200\"} answers itself as JSON.",
      "An answer that breaks these rules, or a value that cannot be encoded as JSON, fails the invocation with error type ValidationError and code CS_RUNTIME_EXCEPTION.",
      "cs-wasm only: bytes that are not JSON are the body as they are, with 200 and no headers, for guests without a JSON encoder. cs-python only: a value json.dumps cannot encode, such as bytes, a set or NaN, fails as a value that cannot be encoded as JSON.",
      "A response larger than max_result_bytes of the invoker, encoded as JSON, keeps its status and headers and loses the end of its body, and the invocation is marked truncated."
    ],
    "schema": {
      "type": "object",
      "required": ["statusCode"],
      "properties": {
        "statusCode": { "type": "integer", "minimum": 100, "maximum": 599 },
        "headers": { "type": "object", "additionalProperties": { "type": "string" } },
        "body": { "type": "string" },
        "isBase64Encoded": { "type": "boolean" }
      }
    },
    "limits": {
      "maxResultBytes": 262144
    },
    "examples": [
      {
        "name": "nothing",
        "response": { "statusCode": 200, "headers": {}, "body": "" }
      },
      {
        "name": "null",
        "value": null,
        "response": { "statusCode": 200, "headers": {}, "body": "" }
      },
      {
        "name": "an object",
        "value": { "ok": true },
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"ok\":true}" }
      },
      {
        "name": "a string",
        "value": "hello",
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "\"hello\"" }
      },
      {
        "name": "a number",
        "value": 7,
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "7" }
      },
      {
        "name": "an array",
        "value": [1, "two", false],
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "[1,\"two\",false]" }
      },
      {
        "name": "a body without a status",
        "value": { "body": "x" },
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"body\":\"x\"}" }
      },
      {
        "name": "a status that is not a number",
        "value": { "statusCode": "201", "body": "x" },
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"body\":\"x\",\"statusCode\":\"201\"}" }
      },
      {
        "name": "a response",
        "value": { "statusCode": 201, "headers": { "x-made": "1" }, "body": "made" },
        "response": { "statusCode": 201, "headers": { "x-made": "1" }, "body": "made" }
      },
      {
        "name": "a status alone",
        "value": { "statusCode": 204 },
        "response": { "statusCode": 204, "headers": {}, "body": "" }
      },
      {
        "name": "a response with other fields",
        "value": { "statusCode": 200, "body": "ok", "cookies": ["a=1"] },
        "response": { "statusCode": 200, "headers": {}, "body": "ok" }
      },
      {
        "name": "a body in base64",
        "value": { "statusCode": 200, "body": "aGk=", "isBase64Encoded": true },
        "response": { "statusCode": 200, "headers": {}, "body": "aGk=", "isBase64Encoded": true }
      },
      {
        "name": "a body that is not a string",
        "value": { "statusCode": 200, "body": { "a": 1 } },
        "error": "ValidationError"
      },
      {
        "name": "a header that is not a string",
        "value": { "statusCode": 200, "headers": { "x-n": 1 } },
        "error": "ValidationError"
      },
      {
        "name": "a status out of range",
        "value": { "statusCode": 700 },
        "error": "ValidationError"
      },
      {
        "name": "a status that is not an integer",
        "value": { "statusCode": 200.5 },
        "error": "ValidationError"
      }
    ]
  },
  "errors": {
    "description": "How an invocation fails. Its record and its caller get an InvocationError: the type of the failure, what it says and, for a failure the function chose, the code it chose and whether running the work again may succeed. The type is set where the platform detects what happened, never from the text of an error.",
    "invocation": {
      "type": "object",
      "properties": {
        "type": { "type": "string", "description": "One of types below." },
        "message": { "type": "string", "description": "What the function or the platform said, cut to max_error_bytes, with the values of the version's secrets replaced by [redacted]." },
        "stack": { "type": "string" },
        "code": { "type": "string", "description": "The code of a failure the function chose. A failure the platform detected has none." },
        "retryable": { "type": "boolean", "description": "Whether the function said its work may succeed when it runs again. Absent when it said nothing." }
      }
    },
    "types": {
      "Exception": { "status": "error", "description": "The function threw, failed with an error of its own, or its cs-python interpreter could not load function.py, exited with an error or ended without an answer." },
      "Timeout": { "status": "timeout", "description": "The function did not finish by its deadline. A request of the function that ran out of a shorter timeout of its own is not one." },
      "Canceled": { "status": "error", "description": "The caller stopped waiting and the function was stopped." },
      "MemoryLimitExceeded": { "status": "error", "description": "The function held more memory than its memory_mb." },
      "CPULimitExceeded": { "status": "error", "description": "The process of the function used up its processor time." },
      "IsolationUnavailable": { "status": "error", "description": "The system refused the namespaces a cs-python interpreter runs in; the function did not run." },
      "StackOverflow": { "status": "error", "description": "A cs-js function nested more than 10000 calls, or the stack of a function process was full." },
      "RuntimeCrashed": { "status": "error", "description": "The process of the function ended without an answer for another reason." },
      "RuntimePanic": { "status": "error", "description": "The runtime itself failed while it ran the function." },
      "ValidationError": { "status": "error", "description": "The answer of the function breaks the response rule." },
      "ResponseDecodeError": { "status": "error", "description": "cs-python: the interpreter sent over its bridge what is not a frame of its protocol: a frame over the limit, cut short, not JSON, or where the protocol does not allow it. The runtime ends such an interpreter at once." },
      "ImportError": { "status": "error", "description": "cs-js: the function imported what its bundle does not have." },
      "EgressDenied": { "status": "error", "description": "A request the tenant's egress policy refused ended the function." },
      "CapabilityDenied": { "status": "error", "description": "cs-python: a refusal of the audit hook ended the function." },
      "ForbiddenImport": { "status": "error", "description": "cs-wasm: the module imports a function that is not a host call." },
      "ActivityCanceled": { "status": "error", "description": "The function ended on the cancellation of its Cadence activity that a heartbeat reported." }
    },
    "functionError": {
      "description": "A failure the function chose: a code of its own, what it says, and whether running the work again may succeed (runtime.FunctionError). It fails the invocation as an Exception whose InvocationError carries code and retryable. A runtime hands one over in this shape.",
      "schema": {
        "type": "object",
        "required": ["code", "message"],
        "properties": {
          "code": {
            "type": "string",
            "pattern": "^[A-Za-z][A-Za-z0-9_.-]{0,63}$",
            "not": { "pattern": "^[Cc][Ss]_" },
            "description": "Codes that start with CS_ are the platform's."
          },
          "message": { "type": "string" },
          "retryable": { "type": "boolean" }
        }
      },
      "retry": "Queued work (an async API call, a tick of a schedule, a message of a subscription) honours retryable: false never runs again; true runs again while the retry policy has attempts left; without it the policy decides by the names of the failure, the code among them. Where a caller waits, repeating stays the caller's decision.",
      "runtimes": {
        "cs-js@1": {
          "offered": true,
          "names": ["CsError", "cs.CsError"],
          "description": "throw new CsError(code, message, { retryable, cause }), from a function or an async one. A CsError is an Error whose name is CsError, with the own fields code and retryable, which cannot be changed once it is made; retryable is absent when it is not given. The constructor throws a CsError of the platform, CS_VALIDATION_FAILED, for a code the schema refuses or a retryable that is not a boolean. A subclass of CsError fails the same way."
        },
        "cs-python@1": {
          "offered": true,
          "names": ["cs.CsError"],
          "description": "raise cs.CsError(code, message, retryable=None), an Exception with the fields code, message and retryable; retryable is None when it is not given. A code the schema refuses fails the invocation as an Exception without it. The cs.HostError a host call raises is a subclass of it, whose code is one of the platform."
        },
        "cs-wasm@1": { "offered": true, "names": ["cs_fail"], "description": "cs_fail(ptr, len) takes the failure as JSON in this shape and fails the invocation with it; it does not return. A code the schema refuses, or bytes that are not JSON, end the invocation with CS_VALIDATION_FAILED instead. The Rust crate sous-function wraps it as CsError." }
      }
    },
    "hostCalls": {
      "description": "A host call fails with a typed error: one of these codes of the platform, what happened, and whether making the call again may succeed. A service behind a call that fails without a code fails the call with the code of the call's failure, its error the cause, the same in every runtime: CS_STORAGE_READ_FAILED for kv.get, CS_STORAGE_WRITE_FAILED for kv.set, kv.del, kv.incr and kv.setIf, CS_CODEQ_PUBLISH_FAILED for codeq.publish, CS_HTTP_FETCH_FAILED for http.fetch, CS_CADENCE_HEARTBEAT_FAILED for cadence.heartbeat, CS_CADENCE_UNAVAILABLE for cadence.startWorkflow and the other calls of the workflow API of Cadence, and CS_INVOKER_UNAVAILABLE for invoke; CS_INTERNAL is left for an error nothing gave a code to. The runtimes hand it to the function as each says in runtimes.",
      "codes": {
        "CS_RUNTIME_CAPABILITY_DENIED": { "retryable": false, "description": "The manifest does not grant the call: the op or the prefix of a key, a topic, a host, a scheme or a Cadence domain. Also the platform's own topics, private addresses, a response body over the limit, a heartbeat outside a Cadence activity, and a Cadence domain that is no longer the tenant's." },
        "CS_EGRESS_DENIED": { "retryable": false, "description": "The tenant's egress policy refuses the host." },
        "CS_VALIDATION_FAILED": { "retryable": false, "description": "An argument the call cannot take." },
        "CS_STORAGE_READ_FAILED": { "retryable": true, "description": "The storage of keys could not be read." },
        "CS_STORAGE_WRITE_FAILED": { "retryable": true, "description": "The storage of keys could not be written, or the value is too large." },
        "CS_STORAGE_UNAVAILABLE": { "retryable": true, "description": "The storage of keys cannot be reached." },
        "CS_STORAGE_CAS_FAILED": { "retryable": true, "description": "kv.incr or kv.setIf gave up because the key kept changing under it." },
        "CS_CODEQ_PUBLISH_FAILED": { "retryable": true, "description": "codeQ did not take the message." },
        "CS_CODEQ_UNAVAILABLE": { "retryable": true, "description": "codeQ cannot be reached." },
        "CS_CODEQ_NOT_CONNECTED": { "retryable": false, "description": "The tenant has no codeQ credential, or it was refused." },
        "CS_HTTP_FETCH_FAILED": { "retryable": true, "description": "The request could not be completed: the host could not be resolved or reached, the connection or TLS failed, too many redirects, or the request ran out of its timeout." },
        "CS_CADENCE_HEARTBEAT_FAILED": { "retryable": true, "description": "Cadence could not be told." },
        "CS_CADENCE_CANCELED": { "retryable": false, "description": "The workflow asked to cancel the activity. A function that does not catch it ends as ActivityCanceled." },
        "CS_NOT_FOUND": { "retryable": false, "description": "The function, the alias or the version a call names does not exist, or the function was deleted. For a call of the workflow API of Cadence: Cadence has no such domain, workflow or run, or the run a signal, a cancellation or a termination names closed already." },
        "CS_INVOKE_FAILED": { "retryable": false, "description": "The function a call ran failed. The error names it and its activation, and carries the code and the word on retrying of a failure it chose, so that a function that does not catch it fails the same way." },
        "CS_INVOKE_DEPTH_EXCEEDED": { "retryable": false, "description": "The call would go deeper than cs_invoker_pool.limits.invoke_depth calls from the first function of the chain. Nothing ran." },
        "CS_RUNTIME_TIMEOUT": { "retryable": true, "description": "The function a call ran did not finish by its deadline, or the run cadence.workflowResult waits for is still open when the wait ends." },
        "CS_CONCURRENCY_LIMIT": { "retryable": true, "description": "The invoker, or the function, runs as many invocations as it may: a call does not wait for room, so that functions that wait for each other cannot hold every place. Nothing ran." },
        "CS_TENANT_INFLIGHT_LIMIT": { "retryable": true, "description": "The tenant runs its share of the invoker. Nothing ran." },
        "CS_INVOKER_UNAVAILABLE": { "retryable": true, "description": "The function could not be given to an invoker or a process, or the runtime reaches no invoker." },
        "CS_SIGNATURE_INVALID": { "retryable": false, "description": "The signature of the version a call names no longer verifies. Nothing ran." },
        "CS_SECRET_NOT_FOUND": { "retryable": false, "description": "A secret of the version a call names does not exist. Nothing ran." },
        "CS_SECRET_UNAVAILABLE": { "retryable": true, "description": "The secrets of the version a call names could not be read. Nothing ran." },
        "CS_ALREADY_EXISTS": { "retryable": false, "description": "A start of a workflow whose ID an open run holds, or that the workflowIdReusePolicy of the start refuses. The message names the run." },
        "CS_CADENCE_UNAVAILABLE": { "retryable": true, "description": "Cadence could not be reached, or failed the call without a reason of its own: it did not answer in time, was too busy, or failed. Also a runtime that reaches no Cadence." },
        "CS_CADENCE_QUERY_FAILED": { "retryable": false, "description": "The workflow answered the query with a failure: its handler failed, or it has none of that query type. The message is the workflow's." },
        "CS_CADENCE_WORKFLOW_FAILED": { "retryable": false, "description": "The run cadence.workflowResult waits for closed without a result: it failed, timed out, was canceled or was terminated. The message says which, with the reason and the details Cadence recorded." },
        "CS_INTERNAL": { "retryable": true, "description": "The call failed with an error that neither the platform nor the call gave a code to, as every error without a code of its own is in the platform." }
      }
    }
  },
  "kv": {
    "description": "The key-value store of the tenant, which all its functions share. A key is text that starts with one of capabilities.kv.prefixes of the manifest; each call needs its op in capabilities.kv.ops. Values are JSON text: cs-js and cs-python store a value as JSON, compact and with the keys of its objects in order, and read it back decoded; cs-wasm stores the bytes the module gives, which should be JSON, and reads back what is stored. A missing, expired or empty key has no value. kv.setIf compares values as JSON: the order of the keys of an object, the spaces and the way a number is written do not matter. kv.incr keeps a JSON integer.",
    "ttl": "ttlSeconds, a whole number of seconds; 0 or less keeps the value until it is deleted.",
    "atomic": "kv.incr and kv.setIf are atomic: of calls at once on a key, every increment counts and a condition is checked against what the key holds as the call writes. The storage reads the key and writes it on the condition that it did not change in between, and tries again when it did, a bounded number of times; then the call fails with CS_STORAGE_CAS_FAILED, and calling again may succeed.",
    "limits": {
      "maxValueBytes": 3670016,
      "maxPrefixes": 64,
      "maxInteger": 9007199254740991
    }
  },
  "calls": {
    "log": {
      "description": "Writes a line of the activation's log: [level] message, where the message is a string as it is and any other value as JSON. The values of the version's secrets are replaced by [redacted]. A line past the limit is cut, and later lines are left out.",
      "args": [
        { "name": "level", "type": "string", "description": "info, warn or error; any other level is info." },
        { "name": "value", "description": "What to log." }
      ],
      "result": "Nothing.",
      "errors": [],
      "limits": { "maxLogBytes": 1048576 },
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.log.info", "cs.log.warn", "cs.log.error"], "description": "cs.log.info(...values) writes the values on one line, joined by a space, each a string as it is and any other value as JSON; no value is an empty message. An Error, wherever it is in a value, is written as {name, message, stack} with its own fields, such as the code and retryable of a CsError, and its cause; an object inside itself as \"[Circular]\". A call reads 10000 values inside objects and arrays, and 64 levels deep; past that a value is written as goja exports it." },
        "cs-python@1": { "offered": true, "names": ["cs.log.info", "cs.log.warn", "cs.log.error"], "description": "cs.log.info(*values) logs its values joined by spaces, each a string as it is and anything else as JSON. A line the function prints is a line at info, one it writes to standard error a line at error." },
        "cs-wasm@1": { "offered": true, "names": ["cs_log_write"], "description": "cs_log_write(level, ptr, len): level 0 is info, 1 warn, 2 error, any other info; the message is the bytes as text." }
      }
    },
    "kv.get": {
      "description": "The value of a key, or none.",
      "capability": { "kvOp": "get" },
      "args": [{ "name": "key", "type": "string" }],
      "result": "The value: decoded from JSON in cs-js and cs-python, or the stored text when it is not JSON; null (None) when the key has none.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_STORAGE_READ_FAILED", "CS_STORAGE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.kv.get"] },
        "cs-python@1": { "offered": true, "names": ["cs.kv.get"] },
        "cs-wasm@1": { "offered": true, "names": ["cs_kv_get2", "cs_kv_get"], "description": "cs_kv_get2(key_ptr, key_len, out) answers the stored bytes, or 1 when the key has none. cs_kv_get(key_ptr, key_len), of the first ABI, returns them packed, or 0 when the key has none or the call is refused." }
      }
    },
    "kv.set": {
      "description": "Stores a value under a key, for ttlSeconds or until it is deleted. The last write wins: a read followed by a write is not atomic; kv.incr and kv.setIf are.",
      "capability": { "kvOp": "set" },
      "args": [
        { "name": "key", "type": "string" },
        { "name": "value", "description": "Any JSON value." },
        { "name": "ttlSeconds", "type": "integer", "optional": true }
      ],
      "result": "Nothing.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_STORAGE_WRITE_FAILED", "CS_STORAGE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.kv.set"], "description": "cs.kv.set(key, value, { ttlSeconds })" },
        "cs-python@1": { "offered": true, "names": ["cs.kv.set"], "description": "cs.kv.set(key, value, ttl_seconds=0)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_kv_set"] }
      }
    },
    "kv.del": {
      "description": "Removes a key. A key without a value is no failure.",
      "capability": { "kvOp": "del" },
      "args": [{ "name": "key", "type": "string" }],
      "result": "Nothing.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_STORAGE_WRITE_FAILED", "CS_STORAGE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.kv.del"] },
        "cs-python@1": { "offered": true, "names": ["cs.kv.delete"] },
        "cs-wasm@1": { "offered": true, "names": ["cs_kv_del"] }
      }
    },
    "kv.incr": {
      "description": "Adds a whole number to the integer under a key, 0 when it has none, stores the sum as a JSON integer and returns it, atomically. A key it creates lives for ttlSeconds when they are given; a key that has a value keeps its expiry, so that a counter with a lifetime counts in a fixed window.",
      "capability": { "kvOp": "incr" },
      "args": [
        { "name": "key", "type": "string" },
        { "name": "by", "type": "integer", "optional": true, "description": "What to add, 1 when left out; negative subtracts." },
        { "name": "ttlSeconds", "type": "integer", "optional": true }
      ],
      "result": "The sum, an integer.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_STORAGE_CAS_FAILED", "CS_STORAGE_READ_FAILED", "CS_STORAGE_WRITE_FAILED", "CS_STORAGE_UNAVAILABLE"],
      "limits": { "maxInteger": 9007199254740991 },
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.kv.incr"], "description": "cs.kv.incr(key, by, { ttlSeconds })" },
        "cs-python@1": { "offered": true, "names": ["cs.kv.incr"], "description": "cs.kv.incr(key, by=1, ttl_seconds=0)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_kv_incr"], "description": "cs_kv_incr(key_ptr, key_len, by, ttl_seconds, sum): by is an i64, which the module passes, 1 included; the sum is written at sum as a little-endian i64." }
      }
    },
    "kv.setIf": {
      "description": "Stores a value under a key only where the key has no value, or only where it holds a value equal to the expected one, compared as JSON, and returns whether it did, atomically. The lock of a resource is kv.setIf with ifAbsent and a ttlSeconds; a compare-and-swap is kv.setIf with equals.",
      "capability": { "kvOp": "setIf" },
      "args": [
        { "name": "key", "type": "string" },
        { "name": "value", "description": "Any JSON value." },
        { "name": "condition", "description": "{ifAbsent: true} or {equals: expected}, one of the two, and an optional ttlSeconds." }
      ],
      "result": "true when it wrote, false when the condition did not hold.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_STORAGE_CAS_FAILED", "CS_STORAGE_READ_FAILED", "CS_STORAGE_WRITE_FAILED", "CS_STORAGE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.kv.setIf"], "description": "cs.kv.setIf(key, value, { ifAbsent: true, ttlSeconds }) or cs.kv.setIf(key, value, { equals: expected, ttlSeconds })" },
        "cs-python@1": { "offered": true, "names": ["cs.kv.set_if"], "description": "cs.kv.set_if(key, value, if_absent=True, ttl_seconds=...) or cs.kv.set_if(key, value, equals=expected, ttl_seconds=...)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_kv_set_if"], "description": "cs_kv_set_if(key_ptr, key_len, val_ptr, val_len, condition, expected_ptr, expected_len, ttl_seconds): condition 0 writes where the key has no value, 1 where it holds the expected bytes, compared as JSON. It returns 0 when it wrote and 1 when the condition did not hold." }
      }
    },
    "codeq.publish": {
      "description": "Publishes a message on a codeQ topic of the tenant, with the tenant's codeQ credential. The topic must be one of capabilities.codeq.publishTopics, or match one that ends in *; topics that start with cs. are the platform's and always refused.",
      "capability": { "manifest": "capabilities.codeq.publishTopics" },
      "args": [
        { "name": "topic", "type": "string" },
        { "name": "payload", "description": "Any JSON value. cs-wasm sends bytes that are not JSON as a string." }
      ],
      "result": "Nothing, once codeQ took the message.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_CODEQ_PUBLISH_FAILED", "CS_CODEQ_UNAVAILABLE", "CS_CODEQ_NOT_CONNECTED"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.codeq.publish"] },
        "cs-python@1": { "offered": true, "names": ["cs.codeq.publish"] },
        "cs-wasm@1": { "offered": true, "names": ["cs_codeq_publish"] }
      }
    },
    "http.fetch": {
      "description": "Makes an HTTP request. The host must be in capabilities.http.allowHosts and allowed by the tenant's egress policy, and must not be a private address, checked before the request, at every redirect and when the connection is dialed. Only http and https. The request carries X-CS-Parent-Activation to the installation's gateway alone.",
      "capability": { "manifest": "capabilities.http" },
      "args": [
        { "name": "url", "type": "string" },
        { "name": "options", "optional": true, "description": "{method, headers, body, timeoutMs}: method GET by default, headers an object of strings, body a string, timeoutMs a shorter timeout than the manifest's. cs-js also takes bytes or a JSON value as body, and cs-wasm isBase64Encoded for a body in base64." }
      ],
      "result": "{status, headers, body, isBase64Encoded: true}: headers by their names in lower case, the body always in base64.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_EGRESS_DENIED", "CS_VALIDATION_FAILED", "CS_HTTP_FETCH_FAILED"],
      "limits": { "maxTimeoutMs": 30000, "maxResponseBodyBytes": 16777216, "maxRedirects": 5 },
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.http.fetch"], "description": "The body is a string as it is; the bytes of an ArrayBuffer, a typed array or a DataView; or any other value as JSON, with content-type: application/json unless headers names a content-type, and CS_VALIDATION_FAILED for a value JSON cannot hold. The result also has ok, whether status is from 200 to 299, and the methods text(), json(), bytes() and arrayBuffer(), which read the body as the Response of the Fetch API does, text as UTF-8 without a byte order mark, and return at once." },
        "cs-python@1": { "offered": true, "names": ["cs.http.fetch"], "description": "cs.http.fetch(url, method=, headers=, body=, json=, timeout_ms=): body is a str or bytes, json a value sent as JSON. It returns a cs.FetchResponse: status, headers, body as bytes, text() and json()." },
        "cs-wasm@1": { "offered": true, "names": ["cs_http_fetch2", "cs_http_fetch"], "description": "cs_http_fetch2(req_ptr, req_len, out) takes {url, method, headers, body, isBase64Encoded, timeoutMs} as JSON and answers the result as JSON. cs_http_fetch(req_ptr, req_len), of the first ABI, returns it packed, or 0 when the request is refused or fails." }
      }
    },
    "env.get": {
      "description": "A secret the version's configuration names (config.secrets), fetched from the secret provider when the invocation starts.",
      "capability": { "manifest": "config.secrets of the version" },
      "args": [{ "name": "name", "type": "string" }],
      "result": "The value, or null for a name the version does not have.",
      "errors": [],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.env.get"] },
        "cs-python@1": { "offered": true, "names": ["cs.env.get"] },
        "cs-wasm@1": { "offered": true, "names": ["cs_env_get"], "description": "cs_env_get(name_ptr, name_len, out) answers the value, or 1 for a name the version does not have." }
      }
    },
    "env.list": {
      "description": "The names of the secrets, sorted, without their values.",
      "capability": { "manifest": "config.secrets of the version" },
      "args": [],
      "result": "An array of names.",
      "errors": [],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.env.list"] },
        "cs-python@1": { "offered": true, "names": ["cs.env.list"] },
        "cs-wasm@1": { "offered": true, "names": ["cs_env_list"], "description": "cs_env_list(out) answers the names as a JSON array." }
      }
    },
    "cadence.heartbeat": {
      "description": "Records details, as JSON, as the progress of the Cadence activity the invocation runs. The invoker sends at most cs_cadence_poller.heartbeat.max_per_second heartbeats of an activity a second; a call that comes sooner returns at once. In a local activity of a workflow, which is no task of Cadence's, the call records nothing and returns.",
      "capability": { "trigger": "cadence" },
      "args": [{ "name": "details", "optional": true, "description": "Any JSON value." }],
      "result": "Nothing.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_CADENCE_HEARTBEAT_FAILED", "CS_CADENCE_CANCELED"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.heartbeat"] },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.heartbeat"] },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_heartbeat"], "description": "cs_cadence_heartbeat(details_ptr, details_len) takes the details as JSON, no bytes for none, and returns 0 once the heartbeat is recorded. Once the workflow asked to cancel the activity it returns -4, and cs_last_error answers CS_CADENCE_CANCELED: a module that then ends with cs_fail_last ends as ActivityCanceled, as a cs-js function does that does not catch the error, and one that answers completes the activity. It returns -2 outside a Cadence activity, -1 for details that are out of the memory of the module or are not JSON (CS_VALIDATION_FAILED), and -3 when Cadence could not be told (CS_CADENCE_HEARTBEAT_FAILED)." }
      }
    },
    "cadence.startWorkflow": {
      "description": "Starts a run of a workflow of a Cadence domain of capabilities.cadence.domains, which must still be a domain of the tenant (cs_cadence_poller.tenant_domains), and returns it. The decisions of the run go to its task list, where a worker of the workflow, of Sous (a binding of kind workflow) or any other, takes them. Cadence gives the start a request of its own: a call made again starts another run, or is refused, as workflowIdReusePolicy says.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "domain", "type": "string" },
        { "name": "workflowId", "type": "string" },
        { "name": "workflowType", "type": "string" },
        { "name": "taskList", "type": "string" },
        { "name": "input", "optional": true, "description": "Any JSON value, sent as its JSON; null or left out sends none." },
        { "name": "executionStartToCloseTimeoutSeconds", "type": "number", "description": "How long the run may take." },
        { "name": "taskStartToCloseTimeoutSeconds", "type": "number", "optional": true, "description": "How long a decision task of the run may take; 10 when left out." },
        { "name": "workflowIdReusePolicy", "type": "string", "optional": true, "description": "AllowDuplicateFailedOnly, AllowDuplicate, RejectDuplicate or TerminateIfRunning: whether a workflow ID an earlier run used may start another. Left out, Cadence applies AllowDuplicateFailedOnly. An ID an open run holds is refused but by TerminateIfRunning." },
        { "name": "retryPolicy", "optional": true, "description": "{initialIntervalSeconds, backoffCoefficient, maximumIntervalSeconds, maximumAttempts, nonRetriableErrorReasons, expirationIntervalSeconds}, as the retry policy of cs.workflow.scheduleActivity." },
        { "name": "cronSchedule", "type": "string", "optional": true, "description": "A cron expression: Cadence starts a run at every time it names." },
        { "name": "memo", "optional": true, "description": "An object of JSON values that Cadence keeps with the run, which cadence.describeWorkflow shows." },
        { "name": "searchAttributes", "optional": true, "description": "An object of the search attributes the run starts with, by name, each with a JSON value, which Cadence indexes the run by and cadence.describeWorkflow shows. Cadence takes the names its cluster has registered, each with a value of the type of the attribute, and refuses a start that names another, or a value of another type, with CS_VALIDATION_FAILED." }
      ],
      "result": "{workflowId, runId}: the run it started.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_ALREADY_EXISTS", "CS_NOT_FOUND", "CS_CADENCE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.startWorkflow"], "description": "cs.cadence.startWorkflow({domain, workflowId, workflowType, taskList, input, executionStartToCloseTimeoutSeconds, ...}): one object, with the members of args." },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.start_workflow"], "description": "cs.cadence.start_workflow(domain, workflow_id, workflow_type, task_list, input=None, *, execution_start_to_close_timeout_seconds, task_start_to_close_timeout_seconds=0, workflow_id_reuse_policy=None, retry_policy=None, cron_schedule=None, memo=None, search_attributes=None) returns {\"workflowId\", \"runId\"}." },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_start_workflow"], "description": "cs_cadence_start_workflow(req_ptr, req_len, out) takes the members of args as JSON, as cs-js takes them, and answers {workflowId, runId} as JSON in out." }
      }
    },
    "cadence.signalWorkflow": {
      "description": "Sends a signal, with an input, to a run of a workflow of a domain of capabilities.cadence.domains: the run runId names, or the open run of workflowId without one.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "domain", "type": "string" },
        { "name": "workflowId", "type": "string" },
        { "name": "runId", "type": "string", "optional": true },
        { "name": "signalName", "type": "string" },
        { "name": "input", "optional": true, "description": "Any JSON value; null or left out sends none." }
      ],
      "result": "Nothing, once Cadence recorded the signal.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_NOT_FOUND", "CS_CADENCE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.signalWorkflow"], "description": "cs.cadence.signalWorkflow({domain, workflowId, runId, signalName, input})" },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.signal_workflow"], "description": "cs.cadence.signal_workflow(domain, workflow_id, signal_name, input=None, *, run_id=None)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_signal_workflow"], "description": "cs_cadence_signal_workflow(req_ptr, req_len) takes the members of args as JSON." }
      }
    },
    "cadence.signalWithStartWorkflow": {
      "description": "Sends a signal to the open run of workflowId, of a domain of capabilities.cadence.domains, which Cadence starts first, as cadence.startWorkflow does, when the ID has no open run; and returns the run the signal went to.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "start", "description": "The members of the args of cadence.startWorkflow." },
        { "name": "signalName", "type": "string" },
        { "name": "signalInput", "optional": true, "description": "Any JSON value; null or left out sends none." }
      ],
      "result": "{workflowId, runId}: the run the signal went to.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_ALREADY_EXISTS", "CS_NOT_FOUND", "CS_CADENCE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.signalWithStartWorkflow"], "description": "cs.cadence.signalWithStartWorkflow({...start, signalName, signalInput}): one object." },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.signal_with_start_workflow"], "description": "cs.cadence.signal_with_start_workflow(domain, workflow_id, workflow_type, task_list, signal_name, signal_input=None, *, input=None, execution_start_to_close_timeout_seconds, ...), with the keyword arguments of start_workflow." },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_signal_with_start_workflow"], "description": "cs_cadence_signal_with_start_workflow(req_ptr, req_len, out) takes the members of a start, signalName and signalInput as JSON, and answers {workflowId, runId} as JSON in out." }
      }
    },
    "cadence.queryWorkflow": {
      "description": "Asks a run of a workflow of a domain of capabilities.cadence.domains a query, and returns what the workflow answered. A worker of the workflow answers it; the call waits for it ten seconds at the most.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "domain", "type": "string" },
        { "name": "workflowId", "type": "string" },
        { "name": "runId", "type": "string", "optional": true },
        { "name": "queryType", "type": "string" },
        { "name": "args", "optional": true, "description": "Any JSON value; null or left out sends none." }
      ],
      "result": "What the workflow answered: decoded from JSON in cs-js and cs-python, or the text when it is not JSON; null (None) when it answered nothing.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_NOT_FOUND", "CS_CADENCE_QUERY_FAILED", "CS_CADENCE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.queryWorkflow"], "description": "cs.cadence.queryWorkflow({domain, workflowId, runId, queryType, args})" },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.query_workflow"], "description": "cs.cadence.query_workflow(domain, workflow_id, query_type, args=None, *, run_id=None)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_query_workflow"], "description": "cs_cadence_query_workflow(req_ptr, req_len, out) takes the members of args as JSON, and answers the bytes the workflow answered in out, or 1 when it answered nothing." }
      }
    },
    "cadence.cancelWorkflow": {
      "description": "Asks a run of a workflow of a domain of capabilities.cadence.domains to cancel itself, for cause: the workflow decides what it does. A run whose cancellation was asked already is no failure.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "domain", "type": "string" },
        { "name": "workflowId", "type": "string" },
        { "name": "runId", "type": "string", "optional": true },
        { "name": "cause", "type": "string", "optional": true }
      ],
      "result": "Nothing, once Cadence recorded the request.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_NOT_FOUND", "CS_CADENCE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.cancelWorkflow"], "description": "cs.cadence.cancelWorkflow({domain, workflowId, runId, cause})" },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.cancel_workflow"], "description": "cs.cadence.cancel_workflow(domain, workflow_id, *, run_id=None, cause=None)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_cancel_workflow"], "description": "cs_cadence_cancel_workflow(req_ptr, req_len) takes the members of args as JSON." }
      }
    },
    "cadence.terminateWorkflow": {
      "description": "Ends a run of a workflow of a domain of capabilities.cadence.domains at once, for reason, with details: the workflow runs no more code.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "domain", "type": "string" },
        { "name": "workflowId", "type": "string" },
        { "name": "runId", "type": "string", "optional": true },
        { "name": "reason", "type": "string", "optional": true },
        { "name": "details", "optional": true, "description": "Any JSON value; null or left out sends none." }
      ],
      "result": "Nothing, once Cadence ended the run.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_NOT_FOUND", "CS_CADENCE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.terminateWorkflow"], "description": "cs.cadence.terminateWorkflow({domain, workflowId, runId, reason, details})" },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.terminate_workflow"], "description": "cs.cadence.terminate_workflow(domain, workflow_id, *, run_id=None, reason=None, details=None)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_terminate_workflow"], "description": "cs_cadence_terminate_workflow(req_ptr, req_len) takes the members of args as JSON." }
      }
    },
    "cadence.describeWorkflow": {
      "description": "Says what Cadence knows of a run of a workflow of a domain of capabilities.cadence.domains: the run runId names, or the open run of workflowId, or else its last one.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "domain", "type": "string" },
        { "name": "workflowId", "type": "string" },
        { "name": "runId", "type": "string", "optional": true }
      ],
      "result": "{workflowId, runId, workflowType, taskList, status, closeStatus, startTimeMs, closeTimeMs, memo, searchAttributes}: status is OPEN or CLOSED; closeStatus is COMPLETED, FAILED, CANCELED, TERMINATED, CONTINUED_AS_NEW or TIMED_OUT, and null while the run is open; the times are Unix milliseconds, closeTimeMs null while the run is open; memo is what the start kept, each field a JSON value, or the text of one that is not JSON; searchAttributes are the search attributes of the run, those of its start with what its workflow set since, read the same way, and an empty object for a run that has none.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_NOT_FOUND", "CS_CADENCE_UNAVAILABLE"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.describeWorkflow"], "description": "cs.cadence.describeWorkflow({domain, workflowId, runId})" },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.describe_workflow"], "description": "cs.cadence.describe_workflow(domain, workflow_id, *, run_id=None) returns a dict of the members of the result." },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_describe_workflow"], "description": "cs_cadence_describe_workflow(req_ptr, req_len, out) takes the members of args as JSON, and answers the description as JSON in out." }
      }
    },
    "cadence.workflowResult": {
      "description": "Waits until a run of a workflow of a domain of capabilities.cadence.domains closes and returns its result: the run runId names, or the open run of workflowId, or else its last one. It waits timeoutMs when the call gives it, and never past half a second before the deadline of the invocation, so that the function hears of a run still open and may answer. A run that continued as new is followed to the run it started.",
      "capability": { "manifest": "capabilities.cadence.domains" },
      "args": [
        { "name": "domain", "type": "string" },
        { "name": "workflowId", "type": "string" },
        { "name": "runId", "type": "string", "optional": true },
        { "name": "timeoutMs", "type": "integer", "optional": true, "description": "A shorter wait than the time the invocation has left." }
      ],
      "result": "What the run completed with: decoded from JSON in cs-js and cs-python, or the text when it is not JSON; null (None) when it completed with nothing. A run that failed, timed out, was canceled or was terminated fails the call with CS_CADENCE_WORKFLOW_FAILED, and one still open when the wait ends with CS_RUNTIME_TIMEOUT.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_NOT_FOUND", "CS_CADENCE_WORKFLOW_FAILED", "CS_RUNTIME_TIMEOUT", "CS_CADENCE_UNAVAILABLE"],
      "limits": { "reserveMs": 500 },
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.workflowResult"], "description": "cs.cadence.workflowResult({domain, workflowId, runId, timeoutMs})" },
        "cs-python@1": { "offered": true, "names": ["cs.cadence.workflow_result"], "description": "cs.cadence.workflow_result(domain, workflow_id, *, run_id=None, timeout_ms=0)" },
        "cs-wasm@1": { "offered": true, "names": ["cs_cadence_workflow_result"], "description": "cs_cadence_workflow_result(req_ptr, req_len, out) takes the members of args as JSON, and answers the bytes the run completed with in out, or 1 when it completed with nothing. A refusal returns -2; an argument the host cannot take -1; any failure of Cadence, the codes of errors among them, -3, which cs_last_error tells apart." }
      }
    },
    "invoke": {
      "description": "Calls a function of the tenant that capabilities.invoke lists, any alias or version of it, and waits for its answer. The function runs as an activation of its own, under its own manifest and secrets, a child of the caller's in the tree of activations, with the trigger invoke; it is invoked as the caller (ctx.principal), and its authz does not apply: the caller's manifest decides. It runs until the earliest of the caller's deadline, its own timeout and the timeoutMs of the call, and stops when the caller stops. A chain of calls goes at most cs_invoker_pool.limits.invoke_depth calls deep from its first function, so that functions that call each other end. While the function runs the caller keeps its place in the invoker: a call that finds no room fails at once instead of waiting for one.",
      "capability": { "manifest": "capabilities.invoke" },
      "args": [
        { "name": "ref", "type": "string", "description": "[namespace/]function[@alias|@version]: a function of the caller's namespace, or of another namespace of the tenant, and an alias or a version of it. Neither is the latest version." },
        { "name": "event", "optional": true, "description": "Any JSON value; null when left out." },
        { "name": "options", "optional": true, "description": "{timeoutMs}: a shorter timeout than the function's own." }
      ],
      "result": "What the function answered, under the response rule, and the activation that ran it: {activationId, statusCode, headers, body, isBase64Encoded}. An answer with any status, 500 among them, is a result; only a failure of the function is an error. cs-js adds json(), the body decoded from JSON or null when there is none, and text(), the body as text, decoded from base64 when it is; neither is a field the result is encoded with, so a function may answer it as its own response.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED", "CS_VALIDATION_FAILED", "CS_NOT_FOUND", "CS_INVOKE_FAILED", "CS_INVOKE_DEPTH_EXCEEDED", "CS_RUNTIME_TIMEOUT", "CS_CONCURRENCY_LIMIT", "CS_TENANT_INFLIGHT_LIMIT", "CS_INVOKER_UNAVAILABLE", "CS_STORAGE_READ_FAILED", "CS_STORAGE_UNAVAILABLE", "CS_SIGNATURE_INVALID", "CS_SECRET_NOT_FOUND", "CS_SECRET_UNAVAILABLE"],
      "limits": { "maxEventBytes": 6291456, "defaultMaxDepth": 8, "maxDepth": 32 },
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.invoke"], "description": "cs.invoke(ref, event, { timeoutMs })" },
        "cs-python@1": { "offered": true, "names": ["cs.invoke"], "description": "cs.invoke(ref, event=None, timeout_ms=0) returns a cs.InvokeResponse, a dict with the fields of the result and the methods json() and text(), which a function may return as its own response. A call that fails raises cs.HostError; when the called function failed on purpose, its function_error is the failure that function chose, a cs.CsError." },
        "cs-wasm@1": { "offered": true, "names": ["cs_invoke"], "description": "cs_invoke(req_ptr, req_len, out) takes {ref, event, timeoutMs} as JSON and answers the result as JSON in out. A call that is refused or fails returns a negative status, and cs_last_error says why: a called function that failed is CS_INVOKE_FAILED, with the failure it chose, if it chose one, as functionError." }
      }
    },
    "cadence.scheduleActivity": {
      "description": "Workflows only: they run in an executor of their own, with cs.workflow. In a function the call always fails.",
      "args": [],
      "result": "Never returns.",
      "errors": ["CS_RUNTIME_CAPABILITY_DENIED"],
      "runtimes": {
        "cs-js@1": { "offered": true, "names": ["cs.cadence.scheduleActivity"] },
        "cs-python@1": { "offered": false },
        "cs-wasm@1": { "offered": false }
      }
    }
  },
  "helpers": {
    "description": "What a runtime gives a function besides the host calls: code that runs in the function, reaches nothing of the platform and needs no capability. Each helper has the name and the behaviour other runtimes of its language give it, so that the code of a function that uses one runs there unchanged.",
    "encoding": {
      "description": "Base64 and UTF-8, which the bodies a function handles need: the event of the http trigger and the input of a Cadence activity hold their bytes in base64, cs.http.fetch answers its body in base64, and a response with isBase64Encoded carries base64.",
      "runtimes": {
        "cs-js@1": {
          "offered": true,
          "names": ["atob", "btoa", "TextEncoder", "TextDecoder", "Uint8Array.fromBase64", "Uint8Array.prototype.toBase64"],
          "description": "The globals of the Web: atob and btoa, the forgiving base64 of the Infra standard of WHATWG between base64 and a string of bytes, which throw an Error named InvalidCharacterError; TextEncoder, with encoding and encode; and TextDecoder for UTF-8 alone, with the labels of UTF-8, fatal, ignoreBOM and decode(input, {stream}), as the Encoding standard of WHATWG decodes it. And the base64 of ECMAScript (the arraybuffer-base64 proposal): Uint8Array.fromBase64(string, {alphabet, lastChunkHandling}), which throws a SyntaxError for what is not base64, and Uint8Array.prototype.toBase64({alphabet, omitPadding})."
        },
        "cs-python@1": { "offered": false, "description": "The standard library has base64, str.encode and bytes.decode." },
        "cs-wasm@1": { "offered": false, "description": "A module brings its own." }
      }
    }
  }
}
```
