# Reference: Error Codes

Every Sous error response carries the same JSON envelope: `{"error": {"code": "CS_*", "message": "...", "request_id": "...", "details": [{"field": "...", "message": "..."}]}}`. The `code` field is the stable machine-readable identifier; the `message` field is a short human-readable summary; the `request_id` field correlates the failure with the control plane, gateway, or invoker log line that produced it. `details` is there when the request is invalid because of some of its fields: each names a field by its path in the request, such as `name` or `config.timeout_ms`, and what is wrong with it. Callers should switch on the code, not the message. HTTP status is derived from the code by `StatusCode` in `internal/httpx/errors.go`, never from the text of an error, so a given code always maps to the same status — this lets clients build retry policies on the code alone. The categories below enumerate the codes the platform emits today; the source of truth is `internal/errors/errors.go`, and package `api` has the same codes for clients (`api.ErrorCode`).

In short: 400 for an invalid request, 401 and 403 for the token, 404 `CS_NOT_FOUND` for a record or a route that does not exist, 405 `CS_METHOD_NOT_ALLOWED`, 409 `CS_ALREADY_EXISTS` or `CS_IDEMPOTENCY_CONFLICT`, 413 for a body too large, 429 for a limit, 500 `CS_INTERNAL`, 503 when CefasDB, codeQ or another dependency is out of reach, and 504 `CS_RUNTIME_TIMEOUT` when a function that a caller waits for does not end by its deadline.

## Authentication (HTTP 401 / 503)

These codes come from the Tikti driver that the HTTP gateway and the control plane verify tokens with. They mean the platform could not verify who is making the call. Sous checks a token itself, against the signing keys Tikti publishes (JWKS); it does not ask Tikti about each token.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_AUTHN_MISSING_TOKEN` | 401 | The request did not carry an `Authorization: Bearer` header. | Attach a valid token from Tikti. |
| `CS_AUTHN_INVALID_TOKEN` | 401 | The token is malformed, or failed the signature, issuer, audience or tenant check. | Re-issue the token; verify Tikti audience and clock skew. |
| `CS_AUTHN_EXPIRED_TOKEN` | 401 | The token's `exp` claim is in the past. | Refresh the token through the standard OAuth2 flow. |
| `CS_IDENTITY_UNAVAILABLE` | 503 | Tikti's signing keys could not be fetched, so the token could be neither accepted nor refused. The token may be valid. | Check that Tikti's JWKS endpoint answers; repeat the request. |

## Authorization (HTTP 403)

These codes come from the authz middleware after authentication succeeds. They mean the caller is known but lacks the required role or scope.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_AUTHZ_DENIED` | 403 | The principal has no role permitting this action, or a worker binding names a Cadence domain that its tenant does not own. | Grant the missing role in Tikti or re-target the call at a permitted tenant/namespace; for a domain, name one of the tenant's, or have the operator give it in `cs_cadence_poller.tenant_domains`. |
| `CS_AUTHZ_ROLE_MISSING` | 403 | A handler-specific role check rejected the request. | Add the named role (see `VersionAuthz.invoke_*_roles` for invoke paths). |
| `CS_AUTHZ_RESOURCE_MISMATCH` | 403 | The principal's tenant does not match the resource path. | Use the token issued for the correct tenant. |
| `CS_EGRESS_DENIED` | 403 | A user-code HTTP call was blocked by the per-tenant egress allowlist. | Add the host to the tenant's egress policy, or remove the call. |

## Validation (HTTP 400 / 422)

Validation codes come from the manifest and payload validators. They indicate the caller-supplied input is malformed or out of range.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_VALIDATION_FAILED` | 400 | Generic validation failure: a body that is not JSON, a field the request does not have or of the wrong type, a value out of range, an `Idempotency-Key` of the wrong form. The `details` of the envelope name the field at fault when there is one. | Fix the payload per the schema in [Reference-Schemas](Reference-Schemas). |
| `CS_VALIDATION_MANIFEST_INVALID` | 400 | `manifest.json` violates `cs.function.script.v1`. | Fix `manifest.json` and publish again with `cs publish`, which uploads a new draft. |
| `CS_VALIDATION_BUNDLE_TOO_LARGE` | 400 | Defined, but nothing returns it. A bundle over the cap is refused with `CS_BUNDLE_TOO_LARGE` (413). | None. |
| `CS_VALIDATION_NAME_INVALID` | 400 | A tenant/namespace/function/alias identifier does not match its pattern; `details` names it. | Use the patterns documented in [Reference-Schemas](Reference-Schemas). |
| `CS_VALIDATION_UNSUPPORTED_CODEC` | 400 | The `input_codec` or `output_codec` of a worker binding names a codec the poller does not have; see [Cadence activities](Event-Sources-Cadence-Activities#codecs). | Use `json`, `msgpack` or `raw`. |
| `CS_RUNTIME_UNSUPPORTED` | 400 | The manifest declares a runtime that has no registered adapter. | Use `cs-js`, `cs-python`, or `cs-wasm` — whatever the cluster has installed. |
| `CS_SIGNATURE_MISSING` | 400 | The cluster requires signed bundles and this publish has none. | Sign the bundle with a tenant key. |
| `CS_SIGNATURE_INVALID` | 400 | The bundle signature failed verification, names a key that is not the tenant's active one, or names a key the tenant revoked. An invocation of a version whose signature does not verify any more, because its key was revoked for example, fails with it too. | Re-sign with the active key; verify bundle integrity. A version signed with a revoked key must be published again, signed with a key in use. |
| `CS_IMPORT_NOT_FOUND` | 422 | cs-js code referenced a bare specifier that is not in the frozen import map. | Declare the import in `manifest.json` and re-publish. |
| `CS_WORKFLOW_NON_DETERMINISTIC` | 422 | The publish-time determinism linter flagged banned APIs in a workflow bundle. | Use the `cs.workflow` replacement that the violation's message names (`now()`, `random()`, `sideEffect`, `sleep`), or move the I/O into an activity. |

## Not Found (HTTP 404 / 410)

These codes mean the path or reference is well-formed but the backing record is missing.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_SECRET_NOT_FOUND` | 404 | The secret reference does not resolve in the configured vault. | Create the secret or fix the path in `VersionConfig.Secrets`. |
| `CS_SIGNATURE_KEY_NOT_FOUND` | 404 | The tenant has no signing key: a signed publish, or a read of the active key, before the tenant's first rotation. | Create the key with `POST /v1/tenants/{tenant}/signing-keys/rotate`. |
| `CS_NOT_FOUND` | 404 | A record the request names does not exist: the function, schedule, worker binding or subscription of the path, a deleted function, the draft, version, alias, activation or signing key the request refers to. A path that no route of the control plane or the gateway has is answered so too. For a function's call to a workflow, Cadence has no such domain, workflow or run, or the run a signal, a cancellation or a termination names closed already. | Check the name and the namespace; list what exists. |
| `CS_ACTIVATION_TTL_EXPIRED` | 410 | The requested activation record has aged past its retention window. | Refer to fresh activations; lengthen retention if needed. |

## Routing (HTTP 405)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_METHOD_NOT_ALLOWED` | 405 | The path exists, but none of its routes serves the method of the request. The `Allow` header lists the methods they serve. | Use one of the methods in `Allow`. |

## Conflict (HTTP 409)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_ALREADY_EXISTS` | 409 | Another record holds the place of the one to create: a function of the same name with another runtime, entry or handler, a function whose delete has not finished, a schedule, a subscription or a worker binding of the same name, or a topic that another enabled subscription consumes. For a function, `cs.cadence.startWorkflow` or `cs.cadence.signalWithStartWorkflow` of a workflow ID that an open run holds, or that the `workflowIdReusePolicy` of the start refuses; the message names the run. | Pick another name, change the record that has it with `PUT`, finish the delete by deleting again, or delete the other subscription. A function talks to the run that holds the ID, or starts with another ID or policy. |
| `CS_IDEMPOTENCY_CONFLICT` | 409 | The `Idempotency-Key` of the request was used before with another request (another body or query, for the same caller, method and path), or a run of the same request still holds it, at any replica: that answer carries `Retry-After: 1`, and nothing ran for it. A publish of a draft that was published before with other code or configuration answers it too. | Send the original request, or pick a new key. For a request still in progress, repeat it after `Retry-After` to get its answer. |

## Rate and Concurrency Limits (HTTP 429)

The two concurrency codes are answered to a caller that waits (HTTP, a synchronous API call) at once and with `Retry-After: 1`. The function did not run, so the request may be repeated. Queued work is never refused this way. Queued work that finds no room goes back to its queue for a while, without using an attempt of its retry policy or a delivery of its message, so that one tenant at its limit does not hold up the work of the others. That holds for the installation's queues and for the topic of a subscription.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_RATE_LIMITED` | 429 | The tenant exceeded its request rate at the gateway (a token bucket per tenant). | Back off; the response carries `Retry-After`. |
| `CS_TENANT_INFLIGHT_LIMIT` | 429 | The tenant already runs as many invocations at once as its share of an invoker allows (64 by default, `CS_INVOKER_TENANT_INFLIGHT`). | Repeat after `Retry-After`; wait for activations to drain or raise the tenant cap. |
| `CS_CONCURRENCY_LIMIT` | 429 | The invoker is at its own limit (`cs_invoker_pool.workers.max_inflight`), or the function ran `max_concurrency` times for as long as this invocation could wait: until the deadline set by the version's timeout. | Repeat after `Retry-After`; raise `max_inflight`, add invokers, or raise the function's `maxConcurrency`. |

## Invoker (HTTP 503)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_INVOKER_UNAVAILABLE` | 503 | No invoker could be reached to run the function for a caller that waits. It is answered at once, by a process that does not have the `invoker` role itself, when the invoker named by `cs_invoker_pool.url` does not answer or refuses the process. The invoker answers it too, with the message `the invoker could not give the invocation to a process`, when it could not start or reach a function process. In both cases the function did not run. | Check that processes with the `invoker` role run and that `cs_invoker_pool.url` reaches them, or read the invoker's log for why it cannot start function processes; then repeat the request. |

## Server (HTTP 500)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_INTERNAL` | 500 | The server failed for a reason that is not the request's. Every error that carries no code of its own is answered this way. The message does not carry the cause; the server's log has it, under the same `request_id`. | Repeat the request; if it keeps failing, report the `request_id` to the operator. |

## Storage (HTTP 5xx)

These codes surface failures of the database, [CefasDB](Enabled-Services-CefasDB). The names they replaced are in [Migrations](Operators-Migrations#cefasdb-replaces-kvrocks). A `_UNAVAILABLE` suffix maps to 503; other failures default to 500.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_STORAGE_UNAVAILABLE` | 503 | CefasDB is unreachable or refused the credential of the installation, or did not answer a read of an invocation within `server.invocation_reads` (two attempts of 300 ms by default). | Retry; `/readyz` and the service log name the cause. |
| `CS_STORAGE_WRITE_FAILED` | 500 | CefasDB refused a write, for example because the record is too large. | The service log has the reason. Repeating the same request will not help. |
| `CS_STORAGE_READ_FAILED` | 500 | A record could not be read or decoded. | The service log names the record. |
| `CS_STORAGE_CAS_FAILED` | 500 | Two executions of one activation ended, and the other one was recorded. Also a change of a schedule, a subscription or a worker binding that other requests wrote every time the change read it, eight times over: nothing of the change is stored. | None for an activation; the invocation is answered with the recorded result. Repeat a change. |

## codeQ (HTTP 409 / 5xx / 504)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_CODEQ_UNAVAILABLE` | 503 | codeQ could not be reached or is not ready. | Check the codeQ service; Sous reconnects without a restart. |
| `CS_CODEQ_NOT_CONNECTED` | 409 | A codeQ credential of a tenant, or of the installation, is missing, was refused by Tikti or belongs to another tenant: the API key that creates tasks, or the account whose sign-in works on them. | Store a valid Tikti API key in the tenant's secret `codeq/credential` and the account of its consumers in `codeq/worker`, or the installation's in its configuration. A consumer without its account says so in the log of the invoker. |
| `CS_CODEQ_PUBLISH_FAILED` | 500 | codeQ refused a message, or its topic is reserved for the platform. | Read the message, which carries codeQ's own reason after `codeQ refused it:`, such as a body over its limit or a topic name it does not take; check the topic name and the size of the message. |
| `CS_CODEQ_SUBSCRIBE_FAILED` | 500 | A topic cannot be consumed, or codeQ refused to return a result. | Check the topic name and the credential's scopes. |
| `CS_CODEQ_CORRELATION_TIMEOUT` | 504 | Not returned any more. Before synchronous invocations went straight to an invoker, the gateway and the control plane answered it when the result of a queued invocation did not arrive in time. The code is still defined. | None. A function that reaches its timeout ends with status `timeout`. |

## Runtime (HTTP 200, 500 or 504, depending on path)

Runtime errors occur while the function runs. When the function returns a structured response, the gateway returns it with the function's `statusCode`. The codes below cover the cases where the function failed before a response could form. The HTTP gateway answers such a failure with one of the first three codes, chosen by the status and the error type of the activation (`failureCode` in `internal/roles/gateway/invoke.go`): `504` for a timeout, `500` for the others. A synchronous `:invoke` call through the control plane answers `200` with the `status` and the `error` (type and message) of the activation in the body, but `504 CS_RUNTIME_TIMEOUT` for a function that did not end by its deadline, whose message names the activation.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_RUNTIME_TIMEOUT` | 504 | The function did not finish by its deadline: the activation has status `timeout` and error type `Timeout`. The caller waited for it, at the gateway or on a synchronous `:invoke`. For a function, also the run `cs.cadence.workflowResult` waited for was still open when the wait ended. | Increase the timeout in the manifest, or speed up the function; read the activation for its log. A function that waits for a run asks again later. |
| `CS_RUNTIME_MEMORY_LIMIT` | 500 | The function held more than its version's `memory_mb`: error type `MemoryLimitExceeded`. | Publish a version with a larger `limits.memoryMb`, or hold less in memory. |
| `CS_RUNTIME_EXCEPTION` | 500 | Every other failure of the function: an uncaught exception, an invalid result, a capability denial, a cancellation, a limit of processor time or call depth, a process that ended. The error type in the activation tells them apart. | Read the error type and the activation log; fix the function. |
| `CS_RUNTIME_CAPABILITY_DENIED` | 500 | User code attempted a side effect outside the declared capability block. The code appears in the error message; the HTTP gateway answers the failure with `CS_RUNTIME_EXCEPTION`. | Add the required capability to `manifest.json` and re-publish. |
| `CS_HTTP_FETCH_FAILED` | 500 | A request of the function (`cs.http.fetch`) could not be completed: the host could not be resolved or reached, the connection or TLS failed, there were too many redirects, or the request ran out of its timeout. The function sees it and may catch it; one it does not catch fails it, and the HTTP gateway answers `CS_RUNTIME_EXCEPTION`. | Repeating the request may succeed; check the host and the timeout of the request. |
| `CS_INVOKE_FAILED` | 500 | A function that the function called with `cs.invoke` failed. The error names the called function and its activation, and carries the code and the word on retrying of a failure that function chose. The calling function sees it and may catch it; one it does not catch fails it with that code, and the HTTP gateway answers `CS_RUNTIME_EXCEPTION`. | Read the activation of the called function: `GET /v1/tenants/{tenant}/activations/{id}`. |
| `CS_INVOKE_DEPTH_EXCEEDED` | 500 | A call of `cs.invoke` would go deeper than `cs_invoker_pool.limits.invoke_depth` calls from the first function of the chain; the called function did not run. The calling function sees it and may catch it. | Look for functions that call each other without end; raise the limit only for a deeper chain that is meant to be. |
| `CS_SECRET_UNAVAILABLE` | 503 | The secret provider could not be reached or rejected the request. | Inspect the secret provider health; activations retry against other replicas. |

The values of the version's secrets are replaced by `[redacted]` in the message of a failed function, as in its log. The codes a host call of a function fails with, and whether making the call again may succeed, are in the [host contract](Reference-Host-Contract#host-calls).

### Error types

The `error.type` of a failed activation says what happened. It is what the [retry policy](Managing-Functions-Retries) matches in `retryable_errors`, next to the codes `CS_RUNTIME_TIMEOUT` and `CS_RUNTIME_EXCEPTION`. The runtime sets it where it detects what happened (the deadline, the caller going away, a refusal of the platform), never from the text of an error: a function that throws `Error("payment gateway timeout")` fails with `Exception`, is not retried as a timeout, and leaves its process fit for the next invocation.

| Error type | Status | HTTP gateway | When |
|------------|--------|--------------|------|
| `Timeout` | `timeout` | `504 CS_RUNTIME_TIMEOUT` | The function did not finish by its deadline. A request of the function that ran out of a shorter timeout of its own is not one. |
| `Canceled` | `error` | `500 CS_RUNTIME_EXCEPTION` | The caller stopped waiting and the function was stopped. cs-js reports it; for any runtime, a function process that does not stop within 500 ms is ended and reported so. |
| `Exception` | `error` | `500 CS_RUNTIME_EXCEPTION` | The function threw, whatever the message, or the cs-python interpreter exited with an error. |
| `MemoryLimitExceeded` | `error` | `500 CS_RUNTIME_MEMORY_LIMIT` | The function held more than its version's `memory_mb`. Message: `the function used more memory than its limit of N MB`. |
| `CPULimitExceeded` | `error` | `500 CS_RUNTIME_EXCEPTION` | The function's process, or its Python interpreter, used up its processor time. Message: `the function used more than N seconds of processor time`. |
| `StackOverflow` | `error` | `500 CS_RUNTIME_EXCEPTION` | A cs-js function nested more than 10,000 calls, or the stack of a function process was full. |
| `RuntimeCrashed` | `error` | `500 CS_RUNTIME_EXCEPTION` | The function's process ended without an answer for another reason. Message: `the process that ran the function ended unexpectedly`. On a system other than Linux, also a cs-python interpreter that ended itself as though the process that started it were gone, with a message that says so (see [Python](Creating-Functions-Python#error-propagation)). |
| `RuntimePanic` | `error` | `500 CS_RUNTIME_EXCEPTION` | The runtime itself failed while it ran the function, for example a host function such as `cs.http.fetch`. The message says only that; what failed goes to the log of the process (`the runtime of a function panicked`), which goes on serving, and `cs fn test` prints the outcome as for any other failure. |

The runtimes report further types for failures of their own, such as `ValidationError` for an invalid result, `CapabilityDenied` for a cs-python audit-hook denial that ended the function, `EgressDenied` and `ImportError` for a cs-js function, and `ForbiddenImport` for a cs-wasm module; see the pages of [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly). Where each limit applies is in [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function).

## Cadence (HTTP 5xx)

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_CADENCE_POLL_FAILED` | 500 | Defined, but nothing returns it. A failed long-poll is logged (`cadence poll failed`) and repeated after 200 ms. | Inspect the Cadence address and the poller's log. |
| `CS_CADENCE_RESPOND_FAILED` | 500 | Responding the task back to Cadence failed. The poller logs it and does not repeat the call. | Cadence times the activity out and retries it by its own policy; persistent failures indicate Cadence-side trouble. |
| `CS_CADENCE_HEARTBEAT_FAILED` | 500 | `cs.cadence.heartbeat` could not record the heartbeat: Cadence refused it or could not be reached, the invoker has no Cadence frontend (`cs_cadence_poller.cadence.addr`), or the invocation is not a Cadence activity with a task token. The function sees it as a thrown error; a cs-wasm module as the status `-3` of `cs_cadence_heartbeat`. | Check the Cadence address of the invoker processes; a function may catch the error and go on. |
| `CS_CADENCE_CANCELED` | 500 | A heartbeat found that the workflow requested the cancellation of the activity (error type `ActivityCanceled`). A function that does not catch it ends, and the poller answers the activity as canceled. A cs-wasm module gets the status `-4` from `cs_cadence_heartbeat`, and ends the same way with `cs_fail_last`. | Catch it to clean up before the function ends. |
| `CS_CADENCE_UNAVAILABLE` | 503 | A call of a function to the workflow API of Cadence (`cs.cadence.startWorkflow` and the calls beside it) could not reach Cadence, or Cadence failed it without a reason of its own: it did not answer in time, was too busy, or failed. Also a call in an invoker that has no Cadence frontend (`cs_cadence_poller.cadence.addr`). The function sees it as a thrown error; a cs-wasm module as the status `-3`, with the code in `cs_last_error`. | Repeating the call may succeed; check the Cadence address of the invoker processes. |
| `CS_CADENCE_QUERY_FAILED` | 500 | The workflow that `cs.cadence.queryWorkflow` queried answered with a failure: its handler of the query failed, or it has none of that type. The message is the workflow's. | Fix the query type, or the handler of the workflow. |
| `CS_CADENCE_WORKFLOW_FAILED` | 500 | The run whose result `cs.cadence.workflowResult` read closed without one: it failed, timed out, was canceled or was terminated. The message says which, with the reason and the details Cadence recorded. | Read the run with `cs.cadence.describeWorkflow`, or in Cadence. |
| `CS_RETRY_EXHAUSTED` | 502 | Defined, but nothing returns it. Work that used up its attempts is answered on codeQ as failed, with the result of its last attempt, and a copy goes to the dead-letter topic; the envelope there carries the error of the last attempt in `last_error_code`. | See [Retries and dead letters](Managing-Functions-Retries). |

## Internal (HTTP 5xx / 413)

These codes are emitted by limit checks and miscellaneous internal failures.

| Code | HTTP | Description | Recovery |
|------|------|-------------|----------|
| `CS_BUNDLE_TOO_LARGE` | 413 | The bundle bytes exceed the configured cap. | Trim the bundle or request a larger limit. |
| `CS_BODY_TOO_LARGE` | 413 | A JSON body of the control plane is larger than 32 MiB, or a body sent to a function through the gateway is larger than `cs_http_gateway.limits.max_body_bytes`. The body is refused, not cut. | Send a smaller request or chunk the upload. |
| `CS_RESULT_TOO_LARGE` | 413 | The function's response exceeds the response-size cap. | Return less, or store the content with `cs.kv` and return its key. |
| `CS_LOG_LIMIT_EXCEEDED` | 413 | An activation produced more log bytes than allowed. | Reduce logging; long-running work should sample. |
| `CS_SCHEDULER_STATE_WRITE_FAILED` | 500 | Not returned any more. It reported a failed write of the tick state of the scheduler, which no longer exists: codeQ produces the ticks of schedules. The code is still defined. | None. |

## How a client should react

A robust caller switches on the code and chooses one of three actions: re-authenticate (the `CS_AUTHN_*` family), fix and retry (`CS_VALIDATION_*`, `CS_AUTHZ_*`, `CS_*_NOT_FOUND`, `CS_METHOD_NOT_ALLOWED`, `CS_ALREADY_EXISTS`, `CS_IDEMPOTENCY_CONFLICT` without `Retry-After`), or back off and retry (`CS_RATE_LIMITED`, `CS_TENANT_INFLIGHT_LIMIT`, `CS_CONCURRENCY_LIMIT`, `CS_IDEMPOTENCY_CONFLICT` with `Retry-After`, `CS_*_UNAVAILABLE`, `CS_CODEQ_*`, `CS_CADENCE_*` but `CS_CADENCE_QUERY_FAILED` and `CS_CADENCE_WORKFLOW_FAILED`, which a function sees and handles). A request sent with an `Idempotency-Key` can be repeated with the same key after any failure: it takes effect once. Anything in the 5xx range that is not in the back-off list should be surfaced to a human — those are the cases where the platform itself is misbehaving. See [Observability](Operators-Observability) for the matching metric labels.
