# Event Sources: HTTP

The HTTP gateway runs a function for each HTTP request and returns the function's result as the HTTP response. Use it when the caller waits for the answer: webhooks, browser requests and calls between services.

The gateway is the `gateway` role of `cs-server`. It passes each call straight to an **invoker**, the role that runs functions. Nothing is queued: when the invoker has no room, the caller gets a `429` at once. Sous never retries an HTTP call; the client decides whether to repeat it.

## Before you start

- A running Sous and a CLI session. See [Getting Started](Developers-Getting-Started).
- Terms used here: a **version** is an immutable published bundle, an **alias** is a name such as `prod` that points at one version, and an **activation** is the record of one run.

## Publish a function and call it

1. Create a function:

   ```bash
   cs fn init orders
   ```

2. Replace `orders/function.js` with this handler:

   ```js
   export default async function handle(event, ctx) {
     if (event.requestContext.http.method !== "POST") {
       return { statusCode: 405, headers: { allow: "POST" } }
     }
     // The gateway always sends the body in base64.
     const text = new TextDecoder().decode(Uint8Array.fromBase64(event.body))
     const order = JSON.parse(text)
     return {
       statusCode: 201,
       headers: { "content-type": "application/json" },
       body: JSON.stringify({ received: order.id }),
     }
   }
   ```

3. Publish it, and say who may call it:

   ```bash
   cs fn deploy orders --alias prod --invoke-http-roles cs:function:invoke:http
   ```

   Without `--invoke-http-roles`, nobody can call the version.

4. Call it through the gateway:

   ```bash
   cs http orders@prod -d '{"id":42}'
   ```

   ```text
   {"received":42}
   ```

The same call with `curl`, for the tenant `acme-dev` on a local gateway:

```bash
curl -i -X POST http://localhost:8081/v1/web/acme-dev/default/orders/prod \
  -H "Authorization: Bearer $(cs auth token)" \
  -H 'Content-Type: application/json' \
  -d '{"id":42}'
```

For a larger example, see [Sample Apps: HTTP Handler](Sample-Apps-HTTP-Handler).

## The URL

```text
/v1/web/{tenant}/{namespace}/{function}/{ref}
/v1/web/{tenant}/{namespace}/{function}/{ref}/<any path>
```

| Part | Meaning |
|---|---|
| `tenant` | The tenant that owns the function. It must be the tenant of the caller's token. |
| `namespace`, `function` | The function to run. |
| `ref` | A positive number is a version. Anything else is an alias. |
| `<any path>` | Optional. The function reads it in `event.rawPath` and can route on it. |

**Methods.** The gateway accepts every HTTP method and passes it to the function in `event.requestContext.http.method`. The function decides which methods it serves.

**Aliases.** The gateway resolves the alias on each request, so moving an alias needs no restart. Each process keeps what it read for a short time. A change made through the same process applies at once. A change made through another process applies within `server.invocation_reads.cache_ttl_ms` (1000 ms by default).

## Who may call a function

A request passes these checks in order:

| Check | Error when it fails |
|---|---|
| The `Authorization: Bearer <token>` header is present | `401 CS_AUTHN_MISSING_TOKEN` |
| Tikti issued the token, and its signature, issuer and audience are valid | `401 CS_AUTHN_INVALID_TOKEN` |
| The token has not expired | `401 CS_AUTHN_EXPIRED_TOKEN` |
| The token belongs to the tenant in the URL | `403 CS_AUTHZ_RESOURCE_MISMATCH` |
| The token grants the action `cs:function:invoke:http` | `403 CS_AUTHZ_DENIED` |
| The token has one of the roles in the version's `authz.invoke_http_roles` | `403 CS_AUTHZ_ROLE_MISSING` |

The action lets a caller use the HTTP path at all. The role list then restricts each version, so you can grant the action widely and still protect one sensitive function.

- **An empty list admits nobody.** No tenant or namespace setting replaces it.
- **The list belongs to the version.** Moving an alias to a version with a stricter list restricts the callers of that alias.
- **A revoked token works until it expires.** The gateway verifies tokens with Tikti's signing keys, which it caches for `plugins.authn.tikti.jwks_cache_seconds` (300 by default), and does not ask Tikti about each request. Choose token lifetimes in Tikti accordingly.
- **The function never sees the token.** It gets the caller's `sub` and `roles` in `ctx.principal`.

[Tikti IAM](Enabled-Services-Tikti-IAM) explains tokens, roles and actions.

## The event the function receives

```json
{
  "version": "2.0",
  "routeKey": "$default",
  "rawPath": "/v1/web/acme-dev/default/orders/prod/items/42",
  "rawQueryString": "verbose=1",
  "headers": { "content-type": "application/json" },
  "requestContext": {
    "http": { "method": "POST", "path": "/v1/web/acme-dev/default/orders/prod/items/42" }
  },
  "body": "eyJpZCI6NDJ9",
  "isBase64Encoded": true
}
```

| Field | Content |
|---|---|
| `version`, `routeKey` | Always `"2.0"` and `"$default"`. The event has the shape of an AWS API Gateway v2 payload. |
| `rawPath` | The full request path, including what follows `{ref}`. |
| `rawQueryString` | The query string as received. The gateway does not parse it. |
| `headers` | One string per header. Names are in lower case, and repeated values are joined with a comma. `Authorization` is left out. |
| `requestContext.http` | The method and the path. |
| `body` | The request body, always in base64. |
| `isBase64Encoded` | Always `true`. |

The body is in base64 whatever its content type, so binary data arrives unchanged. Decode it before you use it; [Base64 and UTF-8](Creating-Functions-JavaScript#base64-and-utf-8) shows how in cs-js.

`ctx.trigger.type` is `"http"`. `ctx.trigger.source` holds:

| Key | Content |
|---|---|
| `path` | The request path. |
| `traceparent` | The request's `traceparent` header, or an empty string. |
| `parent_activation_id` | The activation that made the call. Present only when the request had the `X-CS-Parent-Activation` header. |

The event travels to the invoker in an `InvocationRequest`; see [Schemas](Reference-Schemas#2-invocationrequest).

## The response

To choose the status and the headers, return an object with a numeric `statusCode`:

```json
{
  "statusCode": 200,
  "headers": { "content-type": "application/json" },
  "body": "{\"ok\":true}",
  "isBase64Encoded": false
}
```

What the client gets depends on what the function returns:

| The function returns | The client gets |
|---|---|
| An object whose `statusCode` is a number | That status, those headers and that body |
| Nothing (`undefined`, `null`, no output) | `200` with no body |
| Any other value, such as a string, an array or `{ "ok": true }` | `200` with the value as JSON and `content-type: application/json` |

The rule is the same in every runtime; see the [host contract](Reference-Host-Contract#response).

- **Binary bodies.** Encode the body in base64 and set `isBase64Encoded: true`. If the body is not valid base64, the gateway sends it as it is.
- **Content type.** Set `content-type` yourself in a structured response. The gateway adds no default.
- **CORS.** The gateway adds no `Access-Control-*` headers and does not answer preflight requests. Handle `OPTIONS` in the function and return the headers there.
- **Cookies.** A header has one value, so a response can set only one `Set-Cookie`.
- **Size.** A result larger than `cs_invoker_pool.limits.max_result_bytes` (256 KiB by default, measured as JSON) is cut at the end of its body. The response then has the header `X-CS-Truncated: response`. The header also appears when only the function's log was cut.
- **Streaming.** Not supported: no chunked progress and no server-sent events. For long work, start the function through the control plane with `mode: async`, and let the client poll the activation or progress that the function stores.

### Headers the gateway adds

| Header | When |
|---|---|
| `X-Request-Id` | Every response. It is the request's own `X-Request-Id`, or an ID the gateway generates. |
| `X-CS-Answer-From: function` | The function returned this response, replayed responses included. Errors of the gateway never carry it. |
| `X-CS-Idempotency-Replay: 1` | The response is a stored one. See [Repeat a request safely](#repeat-a-request-safely). |
| `Retry-After` | On `429`, and on a `409` for a request that is still running. In seconds. |

Use `X-CS-Answer-From` to tell a function's own error body from an error of the gateway. The gateway replaces any value that the function sets.

## Repeat a request safely

Send an `Idempotency-Key` header to run the function once, however often the client sends the request:

```bash
cs http orders@prod -d '{"id":42}' --idempotency-key order-42-create
```

A key has 8 to 128 characters: letters, digits, `_` and `-`. Any other key fails with `400 CS_VALIDATION_FAILED`.

A key belongs to one caller (`sub`), one function and one `ref`, so different callers and functions can use the same key. The gateway compares the method, the path, the query string and the body to decide whether a request is the same one. Headers do not count.

| A request with a key that was used before | Response |
|---|---|
| Same request, and the first one was answered with a status below 500 | The stored response, with `X-CS-Idempotency-Replay: 1` |
| Same request, and the first one still runs | `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After: 1`. Repeat it later to get the answer. |
| Same request, and the function failed or returned a status of 500 or above | The same outcome, read from the activation. The function does not run again, and there is no replay header. |
| Same request, and the first one was refused before the function ran, such as a `429` | The function runs. |
| Same request, and the gateway does not know how the first one ended, such as a `503` from an invoker that did not answer | `409` until the hold ends. Then the request goes to the invoker again. |
| A different request | `409 CS_IDEMPOTENCY_CONFLICT`. The function does not run. |

All gateway replicas share the keys, which are stored in CefasDB. The gateway checks the token and the roles before it looks up a key. Every request counts against the rate limit, replays included.

**A lost connection does not stop the run.** With a key, the function continues when the client disconnects, and the gateway stores its answer. [Without a key, the function is interrupted](#when-the-client-disconnects).

### How long a key lasts

- **While the function runs,** the run holds the key until the function's deadline plus 30 seconds at most. If the gateway stops during the run, the key becomes free when that time ends.
- **A stored response** lasts one hour from the first request. You cannot configure this.
- **After that hour,** a different request with the same key runs. The same request still maps to the same activation. While that activation is stored (`cs_control.limits.activation_ttl_seconds`), the invoker returns its result without running the function.

Use a new, globally unique key, such as a UUID, for every operation. To run an identical request again on purpose, use a new key.

## When there is no room

Two kinds of limit apply: a rate, which the gateway checks, and a number of functions that run at once, which the invoker checks.

### Request rate

Each tenant has a token bucket: `tenant_rps` requests a second, in bursts of as many. You can add a second bucket for each function with `function_rps`.

```yaml
cs_http_gateway:
  rate_limits:
    tenant_rps: 200     # per tenant
    function_rps: 0     # per function, on top; 0 sets no limit
```

A request over a rate fails with `429 CS_RATE_LIMITED`. The message is `tenant rate limit exceeded` or `function rate limit exceeded`, and `Retry-After` says how many seconds to wait, at least 1. A request refused by the function's bucket does not use up the tenant's rate.

- **The rate applies per gateway process.** With three replicas, a tenant can make three times `tenant_rps` requests a second.
- **Requests without a valid token are not limited.** Limit them in front of the gateway.
- **The control plane counts separately.** Its [`:invoke` route](Developers-REST-API#17-invoke-control-plane-api) uses the same settings with its own buckets.

### Functions running at once

| Limit | Default | What the caller gets |
|---|---|---|
| Functions running in one invoker: `cs_invoker_pool.workers.max_inflight` | 2048 in `config.example.yaml` | `429 CS_CONCURRENCY_LIMIT` at once |
| One tenant's share of an invoker: the environment variable `CS_INVOKER_TENANT_INFLIGHT` | 64 | `429 CS_TENANT_INFLIGHT_LIMIT` at once |
| Copies of one version in one invoker: its `max_concurrency` | From the manifest | The call waits for a place until its deadline, then fails with `429 CS_CONCURRENCY_LIMIT` |

These responses carry `Retry-After: 1`. The function did not run, so the client can repeat the request.

[Capacity and Limits](Operators-Capacity-and-Limits) explains how to size these limits.

## Timeouts

The version's timeout sets the call's deadline. It includes the time spent waiting for a `max_concurrency` place. At the deadline the runtime stops the function, the client gets `504 CS_RUNTIME_TIMEOUT`, and the activation has the status `timeout` and the error type `Timeout`.

The gateway's listener has its own timeouts, under `cs_http_gateway.http`:

| Setting | Default | Limits |
|---|---|---|
| `read_timeout_ms` | 15000 | Receiving the request, with its body. After that, the gateway closes the connection and the function does not run. |
| `write_timeout_ms` | 60000 | Sending the response. For a function call it counts from the call's deadline, so it never cuts a function short. |
| `idle_timeout_ms` | 60000 | Keeping an unused connection open. |

A function may run for up to 15 minutes. If you have a proxy or a load balancer in front of the gateway, let it wait at least as long as your longest function.

When the invoker runs in another process, the gateway waits for it until 15 seconds after the deadline. Then the client gets `503 CS_INVOKER_UNAVAILABLE`.

### When the client disconnects

Without an `Idempotency-Key`, the function is interrupted. The activation has the status `error` and the error type `Canceled`. What the function did before that stays done. A client that must learn the outcome despite a lost connection sends a key.

## Limits

| Limit | Setting | Default | Error |
|---|---|---|---|
| Request body | `cs_http_gateway.limits.max_body_bytes` | 6291456 (6 MiB, before base64) | `413 CS_BODY_TOO_LARGE` |
| Request headers | `cs_http_gateway.limits.max_header_bytes` | 65536 (64 KiB) | `400 CS_VALIDATION_FAILED` |
| Query string | `cs_http_gateway.limits.max_query_bytes` | 16384 (16 KiB) | `400 CS_VALIDATION_FAILED` |

These limits and the request rates apply to the whole installation. You cannot set them per tenant.

Base64 makes a body a third larger: a 6 MiB body is 8 MiB in the event. An invoker in another process accepts invocations of up to 32 MiB.

## Errors

Every error of the gateway has the same JSON body:

```json
{ "error": { "code": "CS_RATE_LIMITED", "message": "tenant rate limit exceeded", "request_id": "req_..." } }
```

| Status and code | Cause | What to do |
|---|---|---|
| `400 CS_VALIDATION_FAILED` | Headers or query string too large, or a malformed `Idempotency-Key` | Fix the request |
| `401 CS_AUTHN_MISSING_TOKEN`, `CS_AUTHN_INVALID_TOKEN`, `CS_AUTHN_EXPIRED_TOKEN` | See [Who may call a function](#who-may-call-a-function) | Get a new token |
| `403 CS_AUTHZ_RESOURCE_MISMATCH`, `CS_AUTHZ_DENIED`, `CS_AUTHZ_ROLE_MISSING` | See [Who may call a function](#who-may-call-a-function) | Use a token with the right tenant and roles, or publish a version with other roles |
| `404 CS_NOT_FOUND` | The path is not a route, or the function, alias or version does not exist | Check the URL |
| `405 CS_METHOD_NOT_ALLOWED` | An operational route, such as `/healthz`, does not serve the method | Use a method from the `Allow` header |
| `409 CS_IDEMPOTENCY_CONFLICT` | See [Repeat a request safely](#repeat-a-request-safely) | Wait and repeat, or use a new key |
| `413 CS_BODY_TOO_LARGE` | The body is over the limit | Send less |
| `429 CS_RATE_LIMITED`, `CS_CONCURRENCY_LIMIT`, `CS_TENANT_INFLIGHT_LIMIT` | See [When there is no room](#when-there-is-no-room) | Repeat after `Retry-After` |
| `500 CS_RUNTIME_EXCEPTION` | The function threw, was denied a capability, passed its processor or call-depth limit, or its process ended | Read the function's log |
| `500 CS_RUNTIME_MEMORY_LIMIT` | The function used more memory than its `memory_mb` | Raise the limit, or use less |
| `503 CS_IDENTITY_UNAVAILABLE` | The gateway cannot get Tikti's signing keys | Check Tikti, then repeat |
| `503 CS_INVOKER_UNAVAILABLE` | The gateway cannot reach an invoker, or the invoker could not start a process for the function | See [Troubleshooting](#troubleshooting) |
| `504 CS_RUNTIME_TIMEOUT` | The function did not finish by its deadline | Raise the timeout, or do less |
| `CS_STORAGE_*` (`503` or `500`) | CefasDB failed | See the warning below |

> **Warning:** A `CS_STORAGE_*` error does not prove that the function did not run. The invoker records the activation after the function returns. If that write fails, the client gets the storage error instead of the function's response.

**Functions choose their own error responses.** A function that returns `{"statusCode": 400, "body": "..."}` gives the client that `400` with that body. A function that throws gives a `500` with the gateway's error body. That body contains the error's message, with the values of the version's secrets replaced by `[redacted]`.

[Error Codes](Reference-Error-Codes) lists every code and the [error types](Reference-Error-Codes#error-types) of failed functions.

### Request ID and activation ID

The **request ID** identifies the HTTP request. The gateway returns it in `X-Request-Id`, on every response. The error body repeats it as `request_id`, except when authentication fails. Give it to your operators when a request fails.

The **activation ID** identifies the function's run. You need it to read the run's log. The gateway does not return it. If your clients need it, put `ctx.activation_id` in the function's response.

## Call one function from another

To call a function of the same tenant, use [`cs.invoke`](Programming-Model-Functions#calling-another-function). It needs no token and does not pass through the gateway.

You can also call the gateway with `cs.http.fetch`. That request is like any other client's:

- The function must send its own `Authorization` header. Sous adds no credential.
- The gateway applies every check on this page, including the called version's roles.
- The manifest must allow the gateway's host.

To link the two activations, an operator lists the gateway's host names in `cs_invoker_pool.parent_activation_hosts`. Requests to those hosts, and to no others, then carry the header `X-CS-Parent-Activation` with the caller's activation ID. The called activation is recorded as a child of the caller's, and you can read the tree through the REST API at `GET /v1/tenants/{tenant}/activations/{id}/tree`.

Each call is a new activation, also when a function calls itself. If the caller does not need the result, publish a message to a [codeQ topic](Event-Sources-codeQ-Topics) instead.

## How a request flows

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as HTTP gateway
    participant T as Tikti
    participant K as CefasDB
    participant I as Invoker

    C->>G: POST /v1/web/{tenant}/{ns}/{fn}/{ref}
    G->>T: get signing keys (cached)
    T-->>G: keys
    G->>G: check token, tenant, rate
    G->>K: resolve alias, read version (cached)
    G->>G: check action, roles, sizes
    opt Idempotency-Key
        G->>K: hold the key
    end
    G->>I: invoke
    alt no room
        I-->>G: refused
        G-->>C: 429, Retry-After: 1
    else room
        I->>K: read bundle (cached)
        I->>I: wait for max_concurrency, run function
        I->>K: write activation and log
        I-->>G: result
        G-->>C: status, headers, body
        opt Idempotency-Key
            G->>K: store the response
        end
    end
```

- **Gateway to invoker.** In one process this is a function call. In separate processes it is `POST /internal/v1/invoke` at `cs_invoker_pool.url`. That endpoint accepts only processes of the same installation, which prove it with the installation's codeQ credential. It refuses users' tokens.
- **Activation.** The invoker writes the final state and the log in one write, before the client gets its response. You can therefore read both at once. While the function runs, there is no `running` record. A version with `durability: async` is answered before the write, and live logs also change what is written when; see [Durability of activations](Programming-Model-Functions#durability-of-activations).
- **codeQ.** This path does not use it.

[Capacity and Limits](Operators-Capacity-and-Limits#latency-of-a-synchronous-call) has latency measurements.

## Asynchronous calls

The gateway has no asynchronous mode: every request waits for the function or is refused. To start work without waiting, use one of these:

- **The control plane's invoke route** with `mode: async`, or `cs invoke --async`. It returns `202` with the activation's address in `Location`. `GET /v1/tenants/{tenant}/activations/{id}?wait=30s` then waits for the end, for up to 60 seconds per request. See [REST API](Developers-REST-API#181-get-activation).
- **A [schedule](Event-Sources-Schedule).**
- **A message on a [codeQ topic](Event-Sources-codeQ-Topics)** that the function subscribes to.

### Compared with the other triggers

| | HTTP | Cadence activity | Schedule, codeQ message |
|---|---|---|---|
| Path to the invoker | Direct | Direct | Through codeQ |
| Invoker full | `429` to the client | The activity fails, and Cadence's policy decides | The work waits in its queue |
| Function fails | The client decides | Cadence's policy decides | Sous retries if the [retry policy](Managing-Functions-Retries) says so |
| Runs as | The caller of the request | A service principal | A service principal, such as `sp:cs-scheduler` |
| Same work twice | `Idempotency-Key` | Activation ID from the task token | Activation ID from the tick or the message |

## Operate the gateway

**Run it.** By default the gateway shares a process with the control plane and the invoker. To separate them, start it with `--roles gateway` or `--roles control,gateway`, and set `cs_invoker_pool.url` to the invoker's address. A process without the `invoker` role does not start without that setting.

**Configure it.** The gateway reads its settings at start, so restart it to apply a change.

| Setting | What it is for |
|---|---|
| `cs_http_gateway` | Address (`:8081` in `config.example.yaml`), timeouts, size limits and rates |
| `plugins.authn.tikti` | The Tikti whose tokens the gateway accepts |
| `plugins.persistence.cefasdb.addr` | The database with versions and idempotency keys |
| `cs_invoker_pool.url` | Where the invoker is, when it runs in another process |
| `plugins.messaging.codeq` | Required, although the gateway publishes nothing: its credential identifies the processes of one installation to each other |

See the [Configuration Reference](Operators-Configuration-Reference).

**Check it.** These routes need no token:

| Route | Meaning |
|---|---|
| `/healthz` | `200` while the process runs |
| `/readyz` | `200` when CefasDB answers, otherwise the storage error, such as `503 CS_STORAGE_UNAVAILABLE`. It does not check codeQ. |
| `/metrics` | Prometheus metrics, unless `server.metrics.addr` gives them a port of their own |

**Stop or replace it.** On SIGINT or SIGTERM the gateway accepts no new requests and gives running ones `server.shutdown_grace_ms` (10000 by default) to finish. A second signal ends the process at once. Set the grace period to your longest function. The gateway keeps no state that a restart loses, except the rate buckets and the calls it has in flight.

**Watch it.**

| Metric | Shows |
|---|---|
| `cs_api_requests_total{service="gateway",route,method,status}` | Requests. `route` is the route pattern, or `unmatched`. |
| `cs_api_request_duration_seconds{service="gateway",route}` | Request duration |
| `cs_invoker_refused_total{reason}` | Calls refused by the invoker: `invoker`, `tenant` or `function` |
| `cs_invoker_inflight{tenant}` | Invocations each tenant has in the invoker |
| `cs_invocations_total{trigger="http"}` | Function runs |
| `cs_invocation_duration_seconds{trigger="http"}` | Function duration |

A process serves the same metrics on each of its ports, so scrape only one. The gateway does not log each request. With `server.tracing` set, each request is a span that continues the caller's trace; see [Tracing](Operators-Observability#tracing).

## Try it on the local stack

```bash
make stack-up
make build
make stack-config
./bin/cs-server --config .stack/run/sous.yaml
```

A request without a token returns `401`:

```bash
curl -i http://localhost:8081/v1/web/acme-dev/default/orders/prod
```

```text
HTTP/1.1 401 Unauthorized
Content-Type: application/json
X-Request-Id: req_...

{"error":{"code":"CS_AUTHN_MISSING_TOKEN","message":"missing bearer token"}}
```

If you change the gateway, its unit tests are in `internal/roles/gateway`. `make test-stack` runs the end-to-end tests against the running stack, and `make bench-sync` measures the latency of a synchronous call.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `429 CS_CONCURRENCY_LIMIT`, and `cs_invoker_refused_total{reason="invoker"}` grows | The invoker runs `max_inflight` functions | Raise `cs_invoker_pool.workers.max_inflight`, or add invokers |
| `429 CS_TENANT_INFLIGHT_LIMIT`, reason `tenant` | The tenant uses its whole share | Slow the client down, or raise `CS_INVOKER_TENANT_INFLIGHT` |
| `429 CS_CONCURRENCY_LIMIT` after a wait, reason `function` | Calls waited for a `max_concurrency` place until their deadline | Raise the version's `max_concurrency`, or make the function faster |
| `503 CS_INVOKER_UNAVAILABLE` | No invoker answers | Check that a process with `--roles invoker` runs and that `cs_invoker_pool.url` points at it |
| The same, with `the invoker refused this process` | The two processes have different installation credentials | Give both the same `plugins.messaging.codeq` credential |
| The same, with `the invoker could not give the invocation to a process` | The invoker could not start a function process | Read the invoker's log |
| `504 CS_RUNTIME_TIMEOUT` | The function is slower than its timeout | Publish a version with a longer timeout, or do less work |
| The connection closes with no response | The client sent the request more slowly than `read_timeout_ms`, or a proxy gave up first | Raise the timeout that ended it |
| An activation with the error type `Canceled` | The client disconnected | Send an `Idempotency-Key` if the run must finish |

## Next steps

- [Creating Functions: JavaScript](Creating-Functions-JavaScript): everything a handler can use.
- [Tikti IAM](Enabled-Services-Tikti-IAM): give callers tokens and roles.
- [Observability](Operators-Observability): logs, metrics and traces of your calls.
- [codeQ Topics](Event-Sources-codeQ-Topics) and [Schedule](Event-Sources-Schedule): run functions when no caller waits.
