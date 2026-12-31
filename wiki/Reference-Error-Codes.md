# Reference: Error Codes

Look up here any `CS_*` code that Sous returns, logs or stores in an activation (the record of one run of a function): what it means and what to do about it. For a function that failed, see also the [error types](#error-types).

## Read an error response

Every error response of Sous has the same JSON body:

```json
{
  "error": {
    "code": "CS_VALIDATION_FAILED",
    "message": "config.timeout_ms: must be at most 900000",
    "request_id": "<request-id>",
    "details": [
      {"field": "config.timeout_ms", "message": "must be at most 900000"}
    ]
  }
}
```

| Field | Meaning |
|---|---|
| `code` | The stable identifier of the error. Branch on it, never on the message. |
| `message` | A short summary for people. |
| `request_id` | The ID to search for in the log of the control plane, the gateway or the invoker. Absent when the error has none. |
| `details` | Present when fields of the request are at fault. Each entry has the field's path in the request, such as `name` or `config.timeout_ms`, and what is wrong with it. |

The code alone decides the HTTP status, so a code always has the same status. The mapping is `StatusCode` in `internal/httpx/status.go`. The codes are defined in `internal/errors/errors.go`, and Go clients have them as `api.ErrorCode`.

## Decide what to do

| Action | Codes |
|---|---|
| **Get a new token**, then repeat | `CS_AUTHN_*` |
| **Fix the request or the setup**, then repeat | `CS_VALIDATION_*`, `CS_SIGNATURE_*`, `CS_WORKFLOW_NON_DETERMINISTIC`, `CS_AUTHZ_*`, `CS_NOT_FOUND`, `CS_SECRET_NOT_FOUND`, `CS_ACTIVATION_TTL_EXPIRED`, `CS_METHOD_NOT_ALLOWED`, `CS_ALREADY_EXISTS`, `CS_IDEMPOTENCY_CONFLICT` without `Retry-After`, `CS_CODEQ_NOT_CONNECTED`, `CS_CODEQ_PUBLISH_FAILED`, `CS_BUNDLE_TOO_LARGE`, `CS_BODY_TOO_LARGE` |
| **Wait and repeat** the same request, after `Retry-After` when the response has it | `CS_RATE_LIMITED`, `CS_TENANT_INFLIGHT_LIMIT`, `CS_CONCURRENCY_LIMIT`, `CS_IDEMPOTENCY_CONFLICT` with `Retry-After`, every `CS_*_UNAVAILABLE`, `CS_STORAGE_CAS_FAILED` |
| **Read the activation** and fix the function | `CS_RUNTIME_*` |
| **Tell the operator**, with the `request_id` | `CS_INTERNAL` that persists, and any other 5xx |

If you send an `Idempotency-Key`, you can repeat the request with the same key after any failure: it takes effect once.

To alert on errors, use the metrics in [Observability](Operators-Observability#metrics), which count responses by HTTP status.

## Authentication (HTTP 401 / 503)

Sous could not verify who is calling. The gateway and the control plane check each token themselves, against the signing keys (JWKS) that Tikti publishes. They do not ask Tikti about each token.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_AUTHN_MISSING_TOKEN` | 401 | The request has no `Authorization: Bearer` header. | Send a valid token from Tikti. |
| `CS_AUTHN_INVALID_TOKEN` | 401 | The token is malformed, or failed the signature, issuer, audience or tenant check. | Get a new token. Check the Tikti audience and the clocks of the machines. |
| `CS_AUTHN_EXPIRED_TOKEN` | 401 | The time in the token's `exp` claim has passed. | Get a new token from Tikti. |
| `CS_IDENTITY_UNAVAILABLE` | 503 | Sous could not get Tikti's signing keys, so it could neither accept nor reject the token. The token may be valid. | Check that Tikti's JWKS endpoint responds, then repeat the request. |

## Authorization (HTTP 403)

Sous knows who is calling, but the caller may not do this.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_AUTHZ_DENIED` | 403 | No role of the caller allows the action. Also: a worker binding or a manifest names a Cadence domain that the tenant does not own. | Grant the role in Tikti, or call a tenant or namespace you may use. For a domain, name one of the tenant's, or have the operator add it to `cs_cadence_poller.tenant_domains`. |
| `CS_AUTHZ_ROLE_MISSING` | 403 | The version's role allowlist for this trigger is empty, or has none of the caller's roles. | Publish the version with the role in `authz.invoke_*_roles`, or call with a token that has a listed role. |
| `CS_AUTHZ_RESOURCE_MISMATCH` | 403 | The tenant in the path is not the token's tenant. | Use a token of the right tenant. |

## Validation (HTTP 400 / 422)

The request, the manifest or the bundle breaks a rule.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_VALIDATION_FAILED` | 400 | The body is not JSON, a field is unknown or has the wrong type, a value is out of range, or an `Idempotency-Key` has the wrong form. `details` names the field when there is one. | Fix the request. The schemas are in [Schemas](Reference-Schemas). |
| `CS_VALIDATION_MANIFEST_INVALID` | 400 | `manifest.json` violates `cs.function.script.v1`. This includes a `runtime` other than `cs-js`, `cs-python` or `cs-wasm`. | Fix `manifest.json` and run `cs publish` again, which uploads a new draft. |
| `CS_VALIDATION_NAME_INVALID` | 400 | The name of a tenant, namespace, function or alias does not match its pattern. `details` names the field when there is one. | Use the patterns in [Schemas](Reference-Schemas). |
| `CS_VALIDATION_UNSUPPORTED_CODEC` | 400 | The `input_codec` or `output_codec` of a worker binding is not a [codec](Event-Sources-Cadence-Activities#codecs) of the Cadence poller. | Use `json`, `msgpack` or `raw`. |
| `CS_SIGNATURE_MISSING` | 400 | The installation requires signed bundles, and this publish has no signature. | Sign the publish with the tenant's key: `cs publish --sign-key <key-file>`. |
| `CS_SIGNATURE_INVALID` | 400 | At publish: the signature does not verify, or names a key that is not the tenant's active key or is revoked. At a call: the version's signature no longer verifies, for example because its key was revoked. | Check the bundle and sign again with the active key. If a version's key was revoked, publish the version again, signed with the active key. |
| `CS_WORKFLOW_NON_DETERMINISTIC` | 422 | The [determinism linter](Development-Tools-Determinism-Linter) found banned calls in a workflow at publish. | Use the `cs.workflow` replacement that the violation names (`now()`, `random()`, `sideEffect`, `sleep`), or move the I/O into an activity. |

## Not found and routing (HTTP 404 / 405 / 410)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_NOT_FOUND` | 404 | Something the request names does not exist: a function (or it was deleted), draft, version, alias, activation, schedule, worker binding, subscription or signing key. Also: no route has this path. For a function's call to a workflow: Cadence has no such domain, workflow or run, or the run to signal, cancel or terminate is already closed. | Check the name and the namespace. List what exists. |
| `CS_SECRET_NOT_FOUND` | 404 | A secret in the version's `secrets` does not exist in the configured vault. The function did not run. | Create the secret, or publish with the right reference. |
| `CS_SIGNATURE_KEY_NOT_FOUND` | 404 | The tenant has no signing key yet: you published with a signature, or read the active key, before the first rotation. | Create the key with `POST /v1/tenants/{tenant}/signing-keys/rotate` or `cs signing-key rotate`. |
| `CS_METHOD_NOT_ALLOWED` | 405 | The path exists, but not with this method. | Use a method from the response's `Allow` header. |
| `CS_ACTIVATION_TTL_EXPIRED` | 410 | The activation is older than its retention time, and its record is gone. | Read activations sooner, or have the operator lengthen the retention. |

## Conflict (HTTP 409)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_ALREADY_EXISTS` | 409 | Another record has the place of the one you create. See [Records that already exist](#records-that-already-exist). | Depends on the case. |
| `CS_IDEMPOTENCY_CONFLICT` | 409 | The key or the draft was already used. See [Idempotency conflicts](#idempotency-conflicts). | Depends on the case. |
| `CS_CODEQ_NOT_CONNECTED` | 409 | The codeQ credential of the tenant or of the installation is missing, or Tikti rejected it. | Store a valid Tikti API key in the tenant's secret `codeq/credential`, or in the installation's configuration. See [codeQ](Enabled-Services-codeQ#creating-the-credentials). |

### Records that already exist

With `CS_ALREADY_EXISTS`, what to do depends on the record that is in the way:

| What exists | Recovery |
|---|---|
| A function of the same name with another runtime, entry or handler | Pick another name, or delete the function first |
| A function whose delete has not finished | Delete it again to finish, then create it |
| A schedule, subscription or worker binding of the same name | Change it with `PUT`, or pick another name |
| Another enabled subscription that consumes the topic | Delete the other subscription, or use another topic |
| For a function that calls `cs.cadence.startWorkflow` or `cs.cadence.signalWithStartWorkflow`: an open run with the same workflow ID, or an earlier run that the call's `workflowIdReusePolicy` does not allow to reuse. The message names the run | Talk to that run, or start with another ID or policy |

### Idempotency conflicts

`CS_IDEMPOTENCY_CONFLICT` has three cases:

| Case | Recovery |
|---|---|
| The same caller used the `Idempotency-Key` before, on the same method and path, with another body or query | Send the original request, or use a new key |
| The same request with this key is still running, on any replica. The response has `Retry-After: 1`, and nothing ran for it | Repeat the request after `Retry-After` to get the first one's response |
| You published a draft that was already published with other code or configuration | Upload a new draft and publish that |

## Size limits (HTTP 413)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_BUNDLE_TOO_LARGE` | 413 | The bundle is larger than `cs_control.limits.max_bundle_bytes`, as uploaded or with its imports added at publish. | Make the bundle smaller, or have the operator raise the limit. |
| `CS_BODY_TOO_LARGE` | 413 | A request body to the control plane is larger than 32 MiB, or one to a function through the gateway is larger than `cs_http_gateway.limits.max_body_bytes`. Sous rejects the body; it does not cut it. | Send a smaller body, or split the upload. |

A result or a log over its limit does not fail the call. Sous cuts it: see [Codes that appear only in logs](#codes-that-appear-only-in-logs).

## Rate and concurrency limits (HTTP 429)

In all three cases the function did not run, and the response has a `Retry-After` header. You can repeat the request.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_RATE_LIMITED` | 429 | The tenant is over its request rate (`cs_http_gateway.rate_limits.tenant_rps`), or the function over its own (`function_rps`, when set). The gateway and the control plane's `:invoke` route each count their requests, in token buckets. | Slow down, and repeat after `Retry-After`. |
| `CS_TENANT_INFLIGHT_LIMIT` | 429 | The tenant already runs its share of an invoker: 64 calls at once by default, set with `CS_INVOKER_TENANT_INFLIGHT`. Returned at once. | Repeat after `Retry-After`, wait for running calls to end, or have the operator raise the share. |
| `CS_CONCURRENCY_LIMIT` | 429 | The invoker is at its own limit, `cs_invoker_pool.workers.max_inflight`; returned at once. Or the function already ran `max_concurrency` times, and no place came free before the deadline that the version's timeout sets. A `cs.invoke` call does not wait for a place: it fails at once. | Repeat after `Retry-After`. Raise `max_inflight`, add invokers, or publish the function with a larger `limits.maxConcurrency`. |

The last two codes carry `Retry-After: 1`. They are only for callers that wait: an HTTP request or a synchronous API call. Queued work, from the installation's queues or a subscription's topic, never fails this way. It goes back to its queue for a while, without using a retry attempt or a delivery, so a tenant at its limit does not delay the others.

## Server and dependencies (HTTP 500 / 503)

A code that ends in `_UNAVAILABLE` has status 503. The other failures here have status 500.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_INTERNAL` | 500 | The server failed, and not because of the request. Every error without a code of its own gets this one. The message does not say why; the server's log does, under the same `request_id`. | Repeat the request. If it keeps failing, give the `request_id` to the operator. |
| `CS_INVOKER_UNAVAILABLE` | 503 | No invoker ran the function for a caller that waits. Either the process has no `invoker` role and the invoker at `cs_invoker_pool.url` did not respond or rejected the process, or the invoker could not start or reach a function process (message: `the invoker could not give the invocation to a process`). If the connection to the invoker broke during the call, the function may have run. | Check that processes with the `invoker` role run and that `cs_invoker_pool.url` reaches them. Read the invoker's log for why function processes do not start. Then repeat the request. |
| `CS_STORAGE_UNAVAILABLE` | 503 | [CefasDB](Enabled-Services-CefasDB) is unreachable or rejected the installation's credential. Or it did not respond to a read for a call within `server.invocation_reads` (two attempts of 300 ms by default). | Repeat the request. `/readyz` and the service's log name the cause. |
| `CS_STORAGE_WRITE_FAILED` | 500 | CefasDB rejected a write, for example because the record is too large. | Read the service's log for the reason. Repeating the same request does not help. |
| `CS_STORAGE_READ_FAILED` | 500 | Sous could not read or decode a record. | Read the service's log, which names the record. |
| `CS_STORAGE_CAS_FAILED` | 500 | Other requests kept changing the record while this one changed it: a schedule, subscription, worker binding, alias or signing key, or a trigger of a function you delete. Sous tried eight times and gave up; the change is not stored. Also: two executions of one activation ended, and the other one was recorded. | Repeat the change. For an activation, do nothing: the recorded result stands. |
| `CS_CODEQ_UNAVAILABLE` | 503 | codeQ is unreachable or not ready, or does not let the installation manage schedules. | Check the codeQ service, and the message for a missing scope. Sous reconnects without a restart. |
| `CS_CODEQ_PUBLISH_FAILED` | 500 | codeQ rejected a message or a schedule, or the topic is reserved for the platform. | Read the message: codeQ's own reason follows `codeQ refused it:`, such as a body over its limit or a topic name it does not accept. Check the topic name and the message size. |
| `CS_SECRET_UNAVAILABLE` | 503 | Sous could not reach the secret provider, or the provider rejected the request. When the secrets are those of the version you call, the function did not run. | Check the secret provider, then repeat the request. Queued work goes back to its queue and is delivered again. |

[Migrations](Operators-Migrations#cefasdb-replaces-kvrocks) lists the older names of the storage codes.

## Runtime (HTTP 200, 500 or 504, depending on path)

The function ran and failed. What you receive depends on how you called it:

| Call | Response when the function fails |
|---|---|
| HTTP gateway | `504 CS_RUNTIME_TIMEOUT` for a timeout, `500 CS_RUNTIME_MEMORY_LIMIT` for the memory limit, `500 CS_RUNTIME_EXCEPTION` for everything else |
| Synchronous `:invoke` on the control plane | `200`, with the activation's `status` and `error` (type and message) in the body. For a timeout, `504 CS_RUNTIME_TIMEOUT`, whose message names the activation |

A function that returns a response has not failed, whatever its `statusCode`: the gateway passes the response on.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_RUNTIME_TIMEOUT` | 504 | The function did not finish by its deadline. The activation has status `timeout` and error type `Timeout`. Inside a function, a call can fail with it too: the function that `cs.invoke` called did not finish in time, or the run that `cs.cadence.workflowResult` waited for was still open when the wait ended. | Raise the timeout in the manifest, or make the function faster. Read the activation's log. A function that waits for a run can ask again later. |
| `CS_RUNTIME_MEMORY_LIMIT` | 500 | The function used more than its version's `memory_mb`. Error type `MemoryLimitExceeded`. | Publish a version with a larger `limits.memoryMb`, or keep less in memory. |
| `CS_RUNTIME_EXCEPTION` | 500 | Any other failure: an uncaught exception, an invalid result, a denied capability, a cancellation, a limit of processor time or call depth, a process that ended. | Read the activation's error type and log, then fix the function. |

In the message of a failed function, as in its log, Sous replaces the values of the version's secrets with `[redacted]`.

### Codes a function sees

A call that a function makes to Sous (a **host call**, such as `cs.http.fetch`) fails with one of these codes, and so does an import. The function can catch the failure of a host call. If it does not, the function fails, and the HTTP gateway returns `CS_RUNTIME_EXCEPTION`. The code is then in the message, not in the response's `code`.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_RUNTIME_CAPABILITY_DENIED` | 500 | The function used something that its manifest's capabilities do not allow. | Add the capability to `manifest.json` and publish again. |
| `CS_EGRESS_DENIED` | 403 | The tenant's [egress allowlist](Operators-Security#egress-allowlists) blocks the host of an HTTP request. | Add the host to the tenant's egress policy, or remove the request. |
| `CS_IMPORT_NOT_FOUND` | 422 | A `cs-js` function imported a bare specifier that is not in its bundle's import map, or whose frozen file is missing or altered. | Declare the import in `manifest.json` and publish again. |
| `CS_HTTP_FETCH_FAILED` | 500 | `cs.http.fetch` could not complete the request: the host did not resolve or respond, the connection or TLS failed, there were too many redirects, or the request ran out of its timeout. | Repeating the request may work. Check the host and the request's timeout. |
| `CS_INVOKE_FAILED` | 500 | The function that `cs.invoke` called failed. The error names that function and its activation. If that function chose its failure, the error carries its code and whether to retry. | Read the called function's activation: `GET /v1/tenants/{tenant}/activations/{id}`. |
| `CS_INVOKE_DEPTH_EXCEEDED` | 500 | The `cs.invoke` call would make the chain of calls deeper than `cs_invoker_pool.limits.invoke_depth`. The called function did not run. | Look for functions that call each other without end. Raise the limit only for a chain that is meant to be that deep. |

A host call can also fail with other codes of this page, such as `CS_NOT_FOUND`, `CS_STORAGE_UNAVAILABLE` or the [Cadence codes](#cadence-http-500--503). The [host contract](Reference-Host-Contract#host-calls) lists the codes of each call and says whether repeating it may work.

### Error types

The `error.type` of a failed activation says what happened, in more detail than the code. The [retry policy](Managing-Functions-Retries) matches it in `retryable_errors`, next to the codes `CS_RUNTIME_TIMEOUT` and `CS_RUNTIME_EXCEPTION`.

Sous sets the type from what it detects, never from the text of an error. A function that throws `Error("payment gateway timeout")` fails with `Exception` and is not retried as a timeout.

| Error type | Status | HTTP gateway | When |
|------------|--------|--------------|------|
| `Timeout` | `timeout` | `504 CS_RUNTIME_TIMEOUT` | The function did not finish by its deadline. A request of the function that ran out of its own shorter timeout does not count. |
| `Canceled` | `error` | `500 CS_RUNTIME_EXCEPTION` | The caller stopped waiting, and Sous stopped the function. `cs-js` reports it. For any runtime, Sous ends a function process that does not stop within 500 ms and reports this type. |
| `Exception` | `error` | `500 CS_RUNTIME_EXCEPTION` | The function threw, whatever the message, or the `cs-python` interpreter exited with an error. |
| `MemoryLimitExceeded` | `error` | `500 CS_RUNTIME_MEMORY_LIMIT` | The function used more than its version's `memory_mb`. Message: `the function used more memory than its limit of N MB`. |
| `CPULimitExceeded` | `error` | `500 CS_RUNTIME_EXCEPTION` | The function's process, or its Python interpreter, used up its processor time. Message: `the function used more than N seconds of processor time`. |
| `StackOverflow` | `error` | `500 CS_RUNTIME_EXCEPTION` | A `cs-js` function nested more than 10,000 calls, or the stack of a function process was full. |
| `RuntimeCrashed` | `error` | `500 CS_RUNTIME_EXCEPTION` | The function's process ended without a result for another reason. Message: `the process that ran the function ended unexpectedly`. Outside Linux, also a `cs-python` interpreter that ended itself as if its parent process were gone; the message says that (see [Python](Creating-Functions-Python#error-propagation)). |
| `RuntimePanic` | `error` | `500 CS_RUNTIME_EXCEPTION` | The runtime itself failed while it ran the function, for example inside `cs.http.fetch`. The message says only that. The cause is in the process's log (`the runtime of a function panicked`), and the process keeps serving. `cs fn test` prints this failure like any other. |
| `ValidationError` | `error` | `500 CS_RUNTIME_EXCEPTION` | The function returned an invalid result. |
| `CapabilityDenied` | `error` | `500 CS_RUNTIME_EXCEPTION` | `cs-python`: the audit hook denied an operation, and that ended the function. |
| `EgressDenied` | `error` | `500 CS_RUNTIME_EXCEPTION` | The tenant's egress policy denied a request, and the function did not catch it. |
| `ImportError` | `error` | `500 CS_RUNTIME_EXCEPTION` | `cs-js`: the function imported something its bundle does not have. |
| `ForbiddenImport` | `error` | `500 CS_RUNTIME_EXCEPTION` | `cs-wasm`: the module imports a function that is not a host call. |

The pages of [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly) describe the types of each runtime, and the [host contract](Reference-Host-Contract#errors) lists every type. [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) says where each limit applies.

## Cadence (HTTP 500 / 503)

A function's calls to Cadence fail with these codes, as thrown errors. As with [other host calls](#codes-a-function-sees), the function can catch them. A `cs-wasm` module gets a negative status instead, and reads the code with `cs_last_error`.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_CADENCE_HEARTBEAT_FAILED` | 500 | `cs.cadence.heartbeat` could not record the heartbeat. Cadence rejected it or is unreachable, the invoker has no Cadence address (`cs_cadence_poller.cadence.addr`), or the call is not a Cadence activity with a task token. `cs_cadence_heartbeat` returns `-3`. | Check the Cadence address of the invoker processes. The function may catch the error and continue. |
| `CS_CADENCE_CANCELED` | 500 | A heartbeat found that the workflow asked to cancel the activity (error type `ActivityCanceled`). If the function does not catch it, the function ends and the Cadence poller reports the activity as canceled. `cs_cadence_heartbeat` returns `-4`, and the module ends the same way with `cs_fail_last`. | Catch it to clean up before the function ends. |
| `CS_CADENCE_UNAVAILABLE` | 503 | A workflow call (`cs.cadence.startWorkflow` and the related calls) could not reach Cadence, or Cadence was too busy, did not respond in time or failed without giving a reason. Also: the invoker has no Cadence address (`cs_cadence_poller.cadence.addr`). The `cs-wasm` status is `-3`. | Repeating the call may work. Check the Cadence address of the invoker processes. |
| `CS_CADENCE_QUERY_FAILED` | 500 | The workflow that `cs.cadence.queryWorkflow` queried returned a failure: its query handler failed, or it has none for that query type. The message is the workflow's. | Fix the query type, or the workflow's handler. |
| `CS_CADENCE_WORKFLOW_FAILED` | 500 | The run that `cs.cadence.workflowResult` read closed without a result: it failed, timed out, was canceled or was terminated. The message says which, with the reason and the details Cadence recorded. | Read the run with `cs.cadence.describeWorkflow`, or in Cadence. |

## Codes that appear only in logs

No error response carries these codes. The HTTP column is the status the code is defined with.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_RESULT_TOO_LARGE` | 413 | In the invoker's log: Sous cut something of an activation to its limit, such as a result over `cs_invoker_pool.limits.max_result_bytes`. The outcome of the run does not change. The caller gets the cut response, with the header `X-CS-Truncated: response`. | Return less, or store the content with `cs.kv` and return its key. |
| `CS_LOG_LIMIT_EXCEEDED` | 413 | The last line of an activation's log, `[warn] CS_LOG_LIMIT_EXCEEDED`: Sous cut the log, the result or the error message to its limit. The run does not fail because of it. | Log less. In long-running work, log a sample. |
| `CS_CODEQ_SUBSCRIBE_FAILED` | 500 | The invoker cannot consume a topic, because the topic is reserved for the platform or no tenant is given. | Check the subscription's topic name. For topics that codeQ refuses, see [codeQ](Enabled-Services-codeQ#troubleshooting). |
| `CS_CADENCE_RESPOND_FAILED` | 500 | The Cadence poller could not report an activity's result to Cadence. It does not repeat the call. | Cadence times the activity out and retries it by its own policy. If it keeps happening, check Cadence. |

## Codes that nothing returns

These codes are defined, but no part of Sous returns or logs them. You do not need to handle them.

| Code | HTTP | What happens instead |
|------|------|-------------|
| `CS_VALIDATION_BUNDLE_TOO_LARGE` | 400 | A bundle over the limit fails with `CS_BUNDLE_TOO_LARGE` (413). |
| `CS_RUNTIME_UNSUPPORTED` | 400 | A publish with an unknown runtime fails with `CS_VALIDATION_MANIFEST_INVALID`. If the invoker's binary lacks the runtime, the activation fails with the error type `RuntimeUnsupported`. |
| `CS_CODEQ_CORRELATION_TIMEOUT` | 504 | Synchronous calls do not use codeQ. A function that reaches its timeout ends with status `timeout`. |
| `CS_RETRY_EXHAUSTED` | 502 | When queued work has used its attempts, codeQ gets the last attempt's result as a failure, and a copy goes to the dead-letter topic with the error in `last_error_code`. See [Retries](Managing-Functions-Retries). |
| `CS_CADENCE_POLL_FAILED` | 500 | The Cadence poller logs a failed poll as `cadence poll failed` and polls again after 200 ms. Check the Cadence address and the poller's log. |
| `CS_SCHEDULER_STATE_WRITE_FAILED` | 500 | Sous has no scheduler process. codeQ produces the ticks of schedules. |
