# Event Sources: HTTP

The HTTP gateway (the `gateway` role of `cs-server`) is the synchronous front door of Sous. It accepts the HTTP request, authenticates it against Tikti, maps the HTTP envelope onto an InvocationRequest, hands that request straight to an invoker, and answers the client with the function's result. Nothing is queued on this path. When the invoker role runs in the same process, the hand-over is a function call; when it runs in other processes, it is one HTTP request to the invoker's internal endpoint (`POST /internal/v1/invoke`). The gateway does not publish to codeQ and does not poll the database for a result. An invoker that has no room refuses the call at once, and the gateway tells the client so with a 429, instead of letting the request wait in a queue.

The HTTP path exists primarily for low-latency, user-facing workloads where the caller expects a response within seconds: webhooks from external SaaS systems, browser-originated AJAX traffic terminated at the edge, and machine-to-machine RPC where the caller wants the function's reply on the same socket. The gateway is the only Sous component that converts an inbound HTTP request into a function activation, and it does so without leaking transport details into user code: headers become a flat map, the body becomes a base64 string, the URL is split into path components and query string, and a single InvocationRequest goes to the invoker. The invoker treats HTTP-triggered activations the same way it treats scheduled or Cadence-triggered ones.

The gateway is intentionally a thin proxy. It does not parse function bodies, it does not run user code, and it does not own retry semantics: a caller that waits is never retried by Sous, so repeating a call belongs to the client. The pieces it does own are the ones that must live close to the HTTP socket: token verification, per-tenant rate limiting, idempotency replay, body and header size enforcement, and the translation of the invoker's refusals into HTTP answers. The rest of this page walks through each of those responsibilities, the URL contract that funnels traffic to them, and the error model the gateway exposes when any of them fails.

## URL shape and routing

The gateway exposes a single family of routes for invoking published functions. The canonical shape is `/v1/web/{tenant}/{namespace}/{function}/{ref}` and a path-catchall variant `/v1/web/{tenant}/{namespace}/{function}/{ref}/*` which captures anything the caller appends after the reference. Both routes are registered on the same handler in `internal/roles/gateway/main.go`:

```go
pr.HandleFunc("/v1/web/{tenant}/{namespace}/{function}/{ref}", s.invokeHTTP)
pr.HandleFunc("/v1/web/{tenant}/{namespace}/{function}/{ref}/*", s.invokeHTTP)
```

The four named segments are the addressing tuple. `tenant` selects the Tikti tenant whose tokens may be used to authenticate and whose quotas the request will draw from. `namespace` is the in-tenant grouping that owns the function definition, mirroring the `tenant/namespace/function` triple used everywhere else in the control plane. `function` selects a specific function within that namespace. `ref` resolves to a concrete version on the invocation path.

The `ref` segment is overloaded by design: it accepts either a numeric version id or an alias name. The gateway parses it once with `strconv.ParseInt`. A successful parse with a positive value is treated as a literal version; anything else (including the common case of a string like `prod` or `stable`) is treated as an alias and resolved against the alias table for the function. The two-line implementation lives in `invokeHTTP`:

```go
if parsed, err := strconv.ParseInt(ref, 10, 64); err == nil && parsed > 0 {
    version = parsed
} else {
    alias = ref
}
resolvedVersion, err := s.store.ResolveVersion(r.Context(), tenant, namespace, function, alias, version)
```

`ResolveVersion` returns the integer version id, and the rest of the handler operates on that. The resolution happens on every request rather than being baked into the URL because alias targets can change at runtime: promoting `prod` from version 17 to version 18 is a single store mutation and the next request observes the new target without any restart on the gateway.

Anything after the resolved `ref` is the path-catchall remainder. The gateway does not consume that suffix itself; it stays in `r.URL.Path` and is surfaced to the function inside the event object so the function can dispatch on it like a sub-route. A request to `/v1/web/t_abc123/payments/reconcile/prod/orders/42` therefore reaches the same handler as a request to `/v1/web/t_abc123/payments/reconcile/prod`, but the function sees the `/orders/42` tail through `rawPath`.

The router itself is `github.com/go-chi/chi/v5`. Aside from the two invoke routes, the gateway registers a small set of operational endpoints: `/healthz` for liveness, `/readyz` for access to CefasDB and codeQ, and `/metrics` for Prometheus scraping. None of those go through the authenticated middleware chain, so probes do not need a Tikti token.

The choice to keep the invoke surface to a single URL family is deliberate. Sous does not expose method-specific routes (`GET /functions/{name}`, `POST /functions/{name}/invoke`) because the gateway treats every HTTP method uniformly: the method is data, not part of the route, and the function decides what to do with it. A function that wants to handle only `POST` inspects `requestContext.http.method` and returns a 405 on any other verb. The gateway will not reject `GET`, `PUT`, `DELETE`, or `PATCH` based on the URL — that policy belongs in the function. The same applies to `OPTIONS`: there is no gateway-level preflight handling, so a function that needs CORS owns the preflight in its handler.

## Authentication

Every request to the invoke routes must carry a Tikti bearer token in the `Authorization` header. The middleware is installed by `pr.Use(authz.AuthnMiddleware(authnProvider))` in `internal/roles/gateway/main.go` and runs before the rate limiter, so a request without a valid token is refused before it counts against a tenant. The provider is configured through `plugins.authn` in `config.example.yaml`; the driver is `tikti`, which verifies the token's signature with the keys Tikti publishes and checks its issuer, audience and expiry.

Verification produces a principal record with the fields the gateway needs to make policy decisions: `sub` (the subject identifier, unique within the tenant), `tenant` (the tenant id the token was issued against), `roles` (the list of role strings carried by the subject), and the token's expiry. The middleware attaches that principal to the request context, and the handler retrieves it through `authz.PrincipalFromContext`:

```go
principal, ok := authz.PrincipalFromContext(r.Context())
if !ok {
    cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
    return
}
```

A missing or malformed token surfaces as `CS_AUTHN_INVALID_TOKEN` (HTTP 401) — the middleware never lets a request reach the handler without a principal, but the handler asserts the invariant defensively. An expired token is `CS_AUTHN_EXPIRED_TOKEN`; a header that is absent entirely is `CS_AUTHN_MISSING_TOKEN`. All three map to 401 through the prefix-based switch in `internal/errors/errors.go`.

The principal's tenant must equal the tenant segment in the URL. `ownTenantMiddleware` enforces that right after authentication, also before the rate limiter, and the handler checks it again:

```go
if !authz.TenantMatches(principal, tenant) {
    cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
    return
}
```

The cross-tenant check is what stops a token issued for tenant A from invoking a function published by tenant B. The deeper Tikti semantics — how tokens are minted, how service principals are scoped — live in [IAM with Tikti](Enabled-Services-Tikti-IAM).

A subtlety worth calling out: the gateway forwards only `sub` and `roles` from the principal onto the InvocationRequest's `principal` block, not the raw token. The function never sees the bearer token. If a function needs to call another Sous function on the caller's behalf, it requests a fresh service-principal token through the runtime egress shim rather than replaying the inbound one. That keeps the blast radius of a compromised function bounded: even a malicious function cannot escalate to acting as the caller against systems outside Sous, because the token never leaves the gateway.

The gateway does not call Tikti for each request. It caches Tikti's signing keys (`plugins.authn.tikti.jwks_cache_seconds`, default 300) and fetches them again when a token names a key it does not know. The tradeoff is that a revoked token is accepted until it expires; operators choose the lifetime of access tokens in Tikti according to their security posture.

## Authorization

Authentication answers "who is this caller?". Authorization answers "are they allowed to invoke this specific version?". The gateway performs two distinct authorization checks, in order.

The first check is the action gate. The principal must hold a role that permits the HTTP invoke action:

```go
if !authz.CheckAction(principal, "cs:function:invoke:http") {
    cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "action denied"), requestID(r))
    return
}
```

`cs:function:invoke:http` is one of the canonical actions enumerated in the Tikti policy catalogue (see [IAM with Tikti](Enabled-Services-Tikti-IAM) for the complete list). A token that lacks any role mapped to that action cannot use the synchronous HTTP path at all, even if it carries permissions for the REST control plane or for schedules.

The second check is the per-version role allowlist. Every version record stores an `authz.invoke_http_roles` list in its config. After the handler resolves the version and fetches its metadata, it requires the principal's roles to intersect that list:

```go
if err := authz.RequireRoleIntersection(meta.Config.Authz.InvokeHTTPRoles, principal); err != nil {
    cserrors.WriteHTTP(w, err, requestID(r))
    return
}
```

When the intersection is empty, `RequireRoleIntersection` returns `CS_AUTHZ_DENIED`, which the error mapper turns into HTTP 403. The two-stage design lets a tenant grant `cs:function:invoke:http` broadly to a service tier while still restricting individual sensitive functions (a refund endpoint, an admin RPC) to a narrower role set through the per-version allowlist. An empty allowlist means "deny everyone" — there is no implicit fallthrough.

The allowlist is versioned, not aliased. Promoting `prod` from a permissive version 17 to a stricter version 18 instantly tightens which roles can invoke through `prod`, because the gateway resolves the alias to the version and reads the allowlist off the version metadata. There is no caching of allowlist decisions across requests — the check runs every time — because the store lookups happen anyway to fetch `TimeoutMS`. Operators rotating role assignments observe the new policy on the next request without any restart.

There is no per-namespace or per-tenant fallback allowlist. The version's `invoke_http_roles` is the only source of truth. This is a deliberate flatness: there are no policies to inherit, no precedence rules to debug, and no surprise grants when a tenant-level policy is widened. Every version carries its own allowlist, and the publish step requires the field to be set explicitly; a function published without an allowlist cannot be invoked at all.

## Idempotency

The gateway accepts an optional `Idempotency-Key` request header. When present, it opts the call into a dedup cache that lets clients retry safely without re-executing the function. The middleware that enforces the contract is `idempotencyMiddleware` in `internal/roles/gateway/idempotency_mw.go`; the handler applies it after it has authorized the caller for the function, because a stored answer is as confidential as the function itself.

The wire format of the header is `[A-Za-z0-9_-]{8,128}`, enforced by `idempotencyKeyPattern`. Keys that do not match are rejected with `CS_VALIDATION_FAILED` (HTTP 400) before any function work begins. The constraint is intentional: it is large enough to hold a UUID or a hash, narrow enough that misconfigured clients cannot poison the cache by submitting arbitrary blobs as keys.

A record belongs to the caller who chose the key: its name is composed of tenant, caller (`sub`), namespace, function, ref and key. Two callers, or two functions, can use the same key without meeting each other. The fingerprint tells different requests with the same key apart. It is a SHA-256 over the method, the path, the query string and the body. The middleware then calls `store.Start` to start the request under the key:

```go
storeKey := buildStoreKey(r, key)
fp := fingerprint(r, body)
activationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(storeKey+"\n"+fp)).String()
started, err := store.Start(r.Context(), storeKey, activationID, fp, ttl, hold)
```

`Start` is one conditional write in CefasDB. Of the requests with the same key that arrive at once, at one replica or several, exactly one gets `started.Run` and runs the function; its run holds the record. Four outcomes follow. When the request runs, the middleware runs the invocation, captures the response with `capturingWriter`, and commits what the function answered back to the store so the next attempt can replay it. When the previous attempt reached a terminal state, the middleware replays the cached status, headers, and body, and stamps `X-CS-Idempotency-Replay: 1` on the response so observers can tell a fresh activation from a replay. When another run of the same request holds the record, the middleware returns `CS_IDEMPOTENCY_CONFLICT` (HTTP 409) with `Retry-After: 1` and does not run the function; the client repeats the request and, once the run answered, gets its answer. When the key matches an existing record but the fingerprint differs, the middleware returns `CS_IDEMPOTENCY_CONFLICT` (HTTP 409) without re-executing the function — the client signalled "this is the same request" but presented a different one, and the gateway refuses to guess which copy is authoritative.

A run that gets no answer to commit decides what becomes of the key (`keyedRun.settle`). A request that was refused before the function ran, such as a 429 for lack of room, gives the key up, so the retry runs the function. So does a function that answered with a status of 500 or above: its activation holds the outcome, and the retry gets it from the invoker. A run whose outcome the gateway does not know, such as a 503 because the invoker did not answer, keeps the key: the function may still run, and a retry is told to come back until the hold ends.

A run holds the key until its function's deadline plus 30 seconds (`idempotencyHoldGrace`), the time for the invoker to record the outcome and for the gateway to store the answer. A gateway that stops during a run never gives the key up; the hold ends at that time all the same, and the next request with the key runs. It asks for the same activation ID, so if the first run left a record of its activation, the invoker answers from that record and does not run the function again; a function that failed gives the retry the same failure. A record lasts one hour, and at least as long as the hold of its run. The records are in CefasDB and shared by all gateway replicas, so a retry that reaches another replica, or the same one after a restart, is replayed or told to wait as well. The store interface is `internal/idempotency.Store`.

A request that carries an `Idempotency-Key` is not interrupted when its client disconnects. Such a client means to ask again and get the answer of this one run, so the run goes on to its end and its answer is stored under the key. A request without a key is interrupted when its client goes away; see "Sync vs async modes" below.

The activation id is derived as well. With an idempotency key, it is a deterministic UUIDv5 of the record's name and the fingerprint; without one, the gateway generates a fresh UUIDv4. A retry of the same request therefore asks for the same activation, even if the gateway that produced the first answer died before it stored it.

The fingerprint deserves a closer look. Headers are not part of it, because clients and proxies change them between attempts. It guards against an entire failure mode peculiar to retried writes: a client that retries a `POST /charges` with the same idempotency key but a different amount must not have the second attempt silently turn into a replay of the first. The fingerprint mismatch surfaces that bug to the client immediately as a 409 rather than letting it become a data inconsistency. Clients that need to retry with a modified body should use a new key; the cost of fingerprinting on every call is a single hash over bytes the gateway already holds in memory, so it is essentially free.

The interaction between idempotency and rate limiting is worth pinning down. Rate limiting bills every request, replay or not — a replay still costs one token. This is intentional: replays consume the same gateway capacity (TCP, TLS, header parsing, store lookup) as fresh requests, and tenants that mass-retry should observe the same backpressure. Idempotency, by contrast, only suppresses function execution; the gateway still authenticates the caller, counts the request against the rate limit, and checks the caller's permission to invoke the function before consulting the stored records. There is no shortcut that lets a client trade a long-lived idempotency key for free invocations.

## Rate limiting

The gateway enforces a per-tenant token bucket on every invoke request. The middleware runs after authentication and the tenant check, so only a tenant's own callers can use up its tokens. Requests without a valid token are refused earlier and are not limited by the gateway; limit them in front of it. The bucket is keyed by the tenant rather than by IP or by token — Sous is multi-tenant and quotas live on the tenant. The middleware is `internal/roles/gateway/ratelimit_mw.go`, and the buckets are in `internal/ratelimit`, which the control plane's `:invoke` route uses as well, with the same setting and buckets of its own (see [REST API](Developers-REST-API#17-invoke-control-plane-api)).

The bucket is a textbook token-bucket: `TenantRPS` tokens replenish per second up to `TenantBurst`. Both knobs come from `internal/limits`, which in turn reads `cs_http_gateway.rate_limits` from `config.example.yaml`:

```yaml
cs_http_gateway:
  rate_limits:
    tenant_rps: 200
    function_rps: 0
```

When the bucket has tokens, the request proceeds. When it is empty, the gateway returns `CS_RATE_LIMITED` with HTTP 429 and a `Retry-After` header expressed in whole seconds, computed from the time until the next token would replenish:

```go
if ok, refusal := limiter.Allow(tenant, namespace, function); !ok {
    w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(refusal.RetryAfter)))
    httpx.WriteHTTP(w, cserrors.New(cserrors.CSRateLimited, refusal.Error()), requestID)
    return
}
```

`refusal.Error()` is `tenant rate limit exceeded` or `function rate limit exceeded`, and `Retry-After` is at least 1. The limiter holds one bucket per tenant, and one per function when `function_rps` is set, in a `sync.Map`; a request moves its bucket with a compare-and-swap, so no lock is shared between them. A sweep that a request starts in the background forgets the buckets that have been full for 10 minutes, so the map stays bounded in long-running gateways without contention. Requests that do not carry a tenant in their URL — the health, ready, and metrics endpoints — bypass the limiter entirely.

Rejections are counted per bucket for tests and observability. The 429 status is the gateway's only backpressure signal to the client; the gateway never queues or delays a request internally, so the round-trip cost of a rejected call is bounded by the middleware path.

The same `rate_limits` block carries `function_rps`, the rate of one function of a tenant, `0` in the example and by default, which sets none. Above `0`, each function, named by its tenant, namespace and name, has a token bucket of `function_rps` tokens of its own on top of its tenant's. A request takes its tenant's token first, then its function's; one its function's bucket refuses gets `429 CS_RATE_LIMITED` with the message `function rate limit exceeded` and a `Retry-After` of its own, and gives the tenant's token back, so that a busy function does not use up the rate of the other functions of its tenant. Beyond the rates, what bounds a single function is the `max_concurrency` of its version, and what bounds a tenant is its share of the invoker. The invoker enforces both, by lining up or refusing invocations as described under "Sync vs async modes" below and in [Capacity and Limits](Operators-Capacity-and-Limits).

The rate limiter survives gateway replica turnover. Each replica owns an independent bucket, which means a tenant's effective RPS is `tenant_rps × replicas`. That is the intended behaviour: scaling out gateway replicas is also how a tenant's headroom scales. A tenant that needs a hard global cap independent of replica count uses a coordinator on the codeQ side (a subscription with a max-concurrency limit) rather than relying on the gateway. The gateway's bucket is a fairness device, not a billing meter.

## HTTP-to-event mapping

Once the request has cleared authentication, rate limiting, authorization, and idempotency, the gateway converts it into the `event` object that the function handler receives. The shape is stable across triggers — the same field names appear when a function is invoked by a schedule or by Cadence — but the HTTP-specific fields are the ones the gateway populates. The exact construction lives in `runInvocation`:

```go
event := map[string]any{
    "version":         "2.0",
    "routeKey":        "$default",
    "rawPath":         r.URL.Path,
    "rawQueryString":  r.URL.RawQuery,
    "headers":         flattenHeaders(r.Header),
    "requestContext":  map[string]any{"http": map[string]any{"method": r.Method, "path": r.URL.Path}},
    "body":            base64.StdEncoding.EncodeToString(body),
    "isBase64Encoded": true,
}
```

`rawPath` is the full request path including the path-catchall remainder, which is how a function inspects whatever the client appended after the function reference. `rawQueryString` is the raw query string as received; the gateway does not parse it, leaving URL decoding policy to the function. `requestContext.http.method` and `requestContext.http.path` redundantly carry the method and path so the function does not need to inspect `rawPath` to dispatch on verb.

The headers map is built by `flattenHeaders`, which leaves out `Authorization`, lowercases the header names and joins repeated values with a comma. `Authorization` is the caller's credential for Sous, so the function does not get it; `ctx.principal` carries the verified caller. This collapses the multi-value semantics of `http.Header` into a flat string map, which is the shape user code expects and which serializes cleanly into JSON:

```go
func flattenHeaders(header http.Header) map[string]string {
    out := make(map[string]string, len(header))
    for k, values := range header {
        if strings.EqualFold(k, "Authorization") {
            continue
        }
        if len(values) > 0 {
            out[strings.ToLower(k)] = strings.Join(values, ",")
        }
    }
    return out
}
```

The body is always base64-encoded. The gateway treats the request body as opaque bytes — it does not attempt to detect UTF-8 or apply a content-type-specific decoding step. The encoded string is handed on verbatim, and `isBase64Encoded` is set to `true` to signal the encoding to the function. Functions that need raw bytes decode the base64 of the body, `Uint8Array.fromBase64(event.body)` in cs-js; functions that need a UTF-8 string apply both steps, `new TextDecoder().decode(...)` of those bytes (see [Base64 and UTF-8](Creating-Functions-JavaScript#base64-and-utf-8)). This is the same shape AWS API Gateway uses for v2 payloads, by design, so functions migrated from other platforms behave predictably.

The body has a size cap that the handler checks before the encoding step:

```go
body, err := readBoundedBody(r, int64(s.cfg.CSHTTPGateway.Limits.MaxBodyBytes))
```

The cap is `cs_http_gateway.limits.max_body_bytes` from `config.example.yaml` (default 6 MiB). Exceeding it produces `CS_BODY_TOO_LARGE` (HTTP 413). Two companion caps guard headers and query strings — `max_header_bytes` (64 KiB default) and `max_query_bytes` (16 KiB default) — and surface as `CS_VALIDATION_FAILED` (HTTP 400) when exceeded.

Two pieces of trigger metadata travel alongside the event but outside of it. The handler builds a `triggerSource` map carrying the URL path and the inbound `traceparent` header, and it propagates the `X-CS-Parent-Activation` header into `parent_activation_id` when the request originated from another Sous activation via the runtime egress shim. That parent chain is what lets the control plane materialize an agent decision tree later; the detail belongs to [Observability](Operators-Observability) but the gateway is the producer of those links for HTTP-triggered work. The function reads the map as `ctx.trigger.source`, with the keys `path`, `traceparent` and, when the header was present, `parent_activation_id`.

The `trigger.type` field is always the literal string `"http"` for requests arriving on this path; a function invoked by a schedule sees `trigger.type == "schedule"` instead. The schema for the trigger block, including the enum of accepted types, is part of `cs.invoke.v1` (see [Reference: Schemas](Reference-Schemas#2-invocationrequest)):

```json
"trigger": {
  "type": "object",
  "required": ["type", "source"],
  "properties": {
    "type": { "enum": ["http", "schedule", "cadence", "api", "subscription"] },
    "source": { "type": "object" }
  }
}
```

The full InvocationRequest that the gateway builds carries nine top-level fields: `activation_id`, `request_id`, `tenant`, `namespace`, `ref` (with nested `function`/`alias`/`version`), `trigger`, `principal`, `deadline_ms`, and `event`. All nine are required, and the gateway populates all nine on every request. The schema is the contract; the gateway's responsibility is to honour it exactly so the invoker, and whatever reads the activation later, can rely on the shape without defensive checks.

## Response wrapping

The gateway expects the function to return a structured response object so the HTTP layer can be reconstructed faithfully. The shape is `FunctionResponse` in `internal/domain/invocation.go` (the `result` of `cs.results.v1`, see [Reference: Schemas](Reference-Schemas#3-invocationresult)) and the response carries four optional fields:

```json
{
  "statusCode": 200,
  "headers": { "content-type": "application/json" },
  "body": "base64 or utf8",
  "isBase64Encoded": true
}
```

The mapping back to the HTTP wire is straightforward. The gateway writes every header from `result.Result.Headers` onto the response, writes the status code, and then writes the body — decoding it from base64 first if `isBase64Encoded` is true:

```go
for k, v := range result.Result.Headers {
    w.Header().Set(k, v)
}
w.WriteHeader(result.Result.StatusCode)
if result.Result.IsBase64Encoded {
    decoded, err := base64.StdEncoding.DecodeString(result.Result.Body)
    if err == nil {
        _, _ = w.Write(decoded)
        return
    }
}
_, _ = w.Write([]byte(result.Result.Body))
```

Three behaviours follow from this contract. First, a function that returns a structured response is responsible for setting `content-type`. The gateway does not inject a default; whatever the function declares is what the client receives. The base64 fallback when decoding fails is deliberately silent — a function that claims base64 but writes UTF-8 will see its raw bytes go out anyway rather than a 500, on the principle that turning a working function into a broken one over an encoding mismatch is worse than letting a slightly-malformed response pass through.

Second, CORS is the function's responsibility. The gateway does not synthesize `Access-Control-Allow-Origin` headers, does not intercept preflight `OPTIONS` requests, and does not strip CORS headers from upstream responses. A function that needs to be callable from a browser handles the preflight in its own handler and emits the appropriate `Access-Control-*` headers in its response object; the gateway then writes them onto the wire unchanged.

Third, a function does not have to return a structured response. What it answers becomes the response by one rule, the same in every runtime (the `response` of the [host contract](Reference-Host-Contract#response)): an object whose `statusCode` is a number is the structured response; nothing (`undefined`, `null`, no output) is a `200` with no body; any other value — a string, a number, an array, an object without a numeric `statusCode` such as `{ "ok": true }` or `{ "body": "x" }` — is a `200` whose body is the value as JSON, with `content-type: application/json`. The structured shape is the only way to set another status or other headers.

A function that fails (it throws, times out, or passes one of its limits) does not produce a `result` block. Instead, the result carries an `error` block which the gateway maps to `CS_RUNTIME_TIMEOUT`, `CS_RUNTIME_MEMORY_LIMIT` or `CS_RUNTIME_EXCEPTION`. The full error model is covered below.

The response shape is deliberately minimal. There is no streaming, no chunked transfer for function-controlled progress, and no server-sent events. A client that needs intermediate state uses an async pattern — it starts the function through the control plane with `mode: async`, the function writes its progress to an external store, or to `cs.kv` from where another function serves it, and the client polls. The synchronous HTTP path is for request-response, not for long-lived bidirectional channels. Functions that need streaming behaviour are a non-goal for the gateway today and are tracked separately on the roadmap.

The headers the function sets are written with `w.Header().Set`, which replaces any existing value rather than appending. This matters for `Set-Cookie`: a function that wants to emit multiple cookies must concatenate them into a single header value or, since `Set-Cookie` is the one header where the HTTP standard explicitly forbids comma-joining, choose a different cookie-bundling strategy. The gateway intentionally does not special-case `Set-Cookie` semantics; the structured response shape treats every header as a flat string map, and the function is responsible for working within that contract.

## Sync vs async modes

The gateway operates in synchronous mode only. Once the InvocationRequest is built, the handler calls the invoker and waits for its answer:

```go
result, err := s.invoker.Invoke(ctx, invocation)
```

`s.invoker` is an `invoke.Invoker` (package `internal/invoke`). In a process that also has the `invoker` role it is the invoker itself, and the call is a function call. In a process without that role it is an `invoke.Remote`, which sends the invocation as JSON to `POST /internal/v1/invoke` at the address in `cs_invoker_pool.url` and reads the result from the response. The processes of one installation recognize each other on that endpoint by a Tikti access token of the installation's own codeQ API key; a user's token for Sous is refused there. Either way nothing is published to codeQ, and nobody polls the database for a result.

The handler generates a fresh `req_<uuid>` request id per request and puts it on the InvocationRequest, where it ends up on the activation record. Nothing is correlated by it any more.

The invoker admits the invocation, runs the function, and records what happened. For a caller that waits, nothing is written before the function runs. After the function has returned, the final state of the activation and its log are written in one durable write, and only then is the gateway answered. A client that has its answer can therefore read the activation and its logs back through the REST API immediately. There is no record with status `running` for such an invocation while it runs. If the write fails, the client gets the storage error (a 5xx), not the function's answer.

An invoker without room refuses the call instead of queueing it:

- When the invoker already runs as many functions as `cs_invoker_pool.workers.max_inflight` allows, the answer is `429 CS_CONCURRENCY_LIMIT`, at once.
- When the tenant already runs as many functions as its share allows (64 at once per tenant by default; the environment variable `CS_INVOKER_TENANT_INFLIGHT` changes it), the answer is `429 CS_TENANT_INFLIGHT_LIMIT`, at once.
- Both answers carry `Retry-After: 1`. Nothing ran, so the client may repeat the request.
- The function's own `max_concurrency` does not refuse at once. Callers wait in line for the function until the deadline of their invocation, which is the version's timeout. A caller whose deadline comes while it waits gets `429 CS_CONCURRENCY_LIMIT`, and the function did not run for it.
- When the invoker role is in another process and cannot be reached, or the invoker cannot start a process for the function, the answer is `503 CS_INVOKER_UNAVAILABLE`, at once.

An asynchronous mode where the gateway returns 202 with an activation id and the result is fetched later through the REST API is on the roadmap but not yet implemented. There is no `?async=true` query parameter or `X-CS-Async` header today; every request waits until the function completes or the call is refused. Clients that need fire-and-forget semantics use the control plane's invoke endpoint with `mode: async`, a schedule, or a message on a codeQ topic the function subscribes to. An async call answers `202` with the activation at `Location`, already on record as `queued`, and `GET /v1/tenants/{tenant}/activations/{id}?wait=30s` holds until it finished, for up to 60 seconds per request (see [REST API](Developers-REST-API#181-get-activation)).

The handler passes the request's context to the invoker. When the client cancels the request (closes the TCP connection, hits its own client-side timeout), that context ends and the function is interrupted; the test of the cs-js runtime requires it to stop within 100 ms of the cancellation. The activation is recorded with status `error`. For a cs-js function the error type is `Canceled`. A cs-python or cs-wasm function is stopped as well, and its activation is recorded as an ordinary error. The exception is a request with an `Idempotency-Key`: it runs to its end whatever its client does, and its answer is stored under the key (see "Idempotency").

Because the queue is no longer on this path, a call costs little more than the function, the hand-over to the function's process, and one write. The measurements, with functions in processes of their own and inside the invoker, are in [Capacity and Limits](Operators-Capacity-and-Limits#latency-of-a-synchronous-call). `make bench-sync` repeats them on a running local stack.

## Timeouts

Two layers of timeout bound a call. The inner layer is the function's wall-time cap. Every version carries a `Config.TimeoutMS` value that the handler propagates into the InvocationRequest as `deadline_ms`:

```go
deadline := time.Now().Add(time.Duration(meta.Config.TimeoutMS) * time.Millisecond)
```

The invoker hands `deadline_ms` to the runtime, which stops the function when wall-clock time exceeds it. The activation is recorded with status `timeout` and error type `Timeout`. The gateway answers the client with HTTP 504 and `CS_RUNTIME_TIMEOUT`. The same deadline bounds the wait for a place under `max_concurrency`, so the time a call spends in line is taken from the time its function has left to run.

There is no correlation timeout any more. `CS_CODEQ_CORRELATION_TIMEOUT` (HTTP 504) does not occur on this path, because the gateway no longer waits for a result to appear in the database. When the invoker is in another process, the gateway's request to it ends 15 seconds after the function's deadline at the latest: the invoker stops the function at its deadline and records the outcome before it answers. An invoker that has not answered by then is reported as `503 CS_INVOKER_UNAVAILABLE`.

The outer layer sits on the HTTP server itself, with timeouts set under `cs_http_gateway.http` (see [Configuration Reference](Operators-Configuration-Reference)). The write timeout (`write_timeout_ms`, default 60 s) bounds how long the server takes from the end of a request's headers to the end of its answer. A request that runs a function counts it from the invocation's deadline instead: the handler moves the write deadline of its connection to that deadline plus the write timeout (`invoke.ExtendWriteDeadline`) before it calls the invoker. A function may therefore use its whole `TimeoutMS`, up to 15 minutes, and its answer is not cut. A proxy or load balancer in front of the gateway must allow requests that long.

The read timeout (`read_timeout_ms`, default 15 s) bounds how long the gateway waits for a request, its body included. A client that sends its body too slowly hits it first; the connection is closed without any function execution. The default is large enough for large uploads on slow links and small enough that slow connections do not pile up.

The idle timeout (`idle_timeout_ms`, default 60 s) controls how long the gateway keeps a keep-alive connection open between requests. The 60-second budget matches typical client libraries' connection pool defaults so clients on long-lived pools do not see frequent reconnect storms.

## Errors

The gateway distinguishes four error categories, each with its own HTTP shape and operational meaning.

The first category is gateway-level errors. These are the errors the gateway produces before it calls the invoker. They include `CS_AUTHN_MISSING_TOKEN` and `CS_AUTHN_INVALID_TOKEN` (401), `CS_AUTHZ_DENIED` (403), `CS_AUTHZ_RESOURCE_MISMATCH` for a cross-tenant token (403), `CS_VALIDATION_FAILED` for an oversized header or malformed idempotency key (400), `CS_BODY_TOO_LARGE` (413), `CS_IDEMPOTENCY_CONFLICT` (409), and `CS_RATE_LIMITED` (429). A path that no route has is `404 CS_NOT_FOUND`, and a method the route does not serve `405 CS_METHOD_NOT_ALLOWED`. All of them carry a JSON envelope of the form

```json
{ "error": { "code": "CS_RATE_LIMITED", "message": "tenant rate limit exceeded", "request_id": "..." } }
```

and the mapping from code to status is centralized in `internal/httpx/errors.go` so the gateway and the other roles of Sous agree on the contract. The client owns the retry decision: 429 and 503 are retryable, 4xx authentication errors are not.

The second category is refusals of the invoker. The invoker had no room, or could not be reached, and the function did not run. `CS_CONCURRENCY_LIMIT` and `CS_TENANT_INFLIGHT_LIMIT` are HTTP 429 and carry `Retry-After: 1`; `CS_INVOKER_UNAVAILABLE` is HTTP 503. The handler adds the header in `writeInvokeError`:

```go
if errors.As(err, &csErr) && (csErr.Code == cserrors.CSConcurrencyLimit || csErr.Code == cserrors.CSTenantInflightLim) {
    w.Header().Set("Retry-After", "1")
}
```

A refused call is not stored under an `Idempotency-Key`, so repeating it runs the function.

The third category is failures of the function. When the function throws, times out, passes one of its limits, or its process ends, the invoker returns an InvocationResult whose `result` is nil and whose `error` carries the type and the text of the failure, with the values of the version's secrets replaced by `[redacted]`. The gateway answers with a code chosen by `failureCode`, HTTP 504 for a timeout and 500 for the others, and forwards the message verbatim:

```go
func failureCode(result domain.InvocationResult) cserrors.Code {
    switch {
    case result.TimedOut():
        return cserrors.CSRuntimeTimeout
    case result.Error != nil && result.Error.Type == runtime.ErrorTypeMemoryLimit:
        return cserrors.CSRuntimeMemory
    }
    return cserrors.CSRuntimeException
}
```

`CS_RUNTIME_TIMEOUT` is a timeout, `CS_RUNTIME_MEMORY_LIMIT` a function that held more than its `memory_mb` (error type `MemoryLimitExceeded`), and `CS_RUNTIME_EXCEPTION` every other failure: an exception, a capability denial, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed`. A result with neither a `result` nor an `error` is answered `CS_RUNTIME_EXCEPTION` with the message `missing function result`. The error types are listed in [Error Codes](Reference-Error-Codes#error-types).

Functions that want to return a 4xx or 5xx without the gateway intercepting it should set `statusCode` explicitly in the structured response. A function that returns `{"statusCode": 400, "body": "..."}` produces an HTTP 400 with the function's body; a function that throws produces an HTTP 500 with the platform's error envelope. The split lets functions distinguish business-logic failures (validation, not-found) from infrastructure failures (unhandled exception).

A function may answer with a body that looks like the platform's error envelope, for example because it passes on the answer of another Sous call. The header `X-CS-Answer-From` tells the two apart. The gateway sets it to `function` on every answer that a function returned, replays of stored answers included, and replaces any value the function gave it. The gateway's own errors never carry it. A gateway older than the header sends it on no answer; there a client has only the body to go by.

The fourth category is infrastructure errors. When CefasDB does not answer, resolving the version fails with a `CS_STORAGE_*` code before the function runs, and when the write that records the activation fails after it ran, the client gets that storage error instead of the function's answer. When the persistence provider is unreachable, `/readyz` fails and the deployment's readiness probe takes the gateway out of rotation. codeQ does not count: no error of this path comes from publishing to codeQ, because nothing is published, and the gateway stays ready while codeQ is down.

The complete error catalogue is documented in [Error Codes](Reference-Error-Codes). The gateway never returns an unstructured error body: every error of its own carries the JSON envelope above.

The `request_id` field on the envelope is the gateway's request id, not the activation id. It is the value threaded through every middleware via `observability.RequestIDFromContext` and returned in the `X-Request-Id` response header, and is what a client quotes to platform operators when triaging a specific failure. The activation id, which is the identifier the function and the invoker use, is separate. The gateway does not put it on the response; a function that wants its client to know it reads `ctx.activation_id` and includes it in its response. The split is intentional: a client investigating a 403 needs the gateway request id to talk to platform operators; a client investigating a function bug needs the activation id to inspect the function's logs. Coupling them would muddle both conversations.

Errors emitted before authentication completes (a malformed token, a missing header) still get a request id. The `observability.RequestIDMiddleware` runs first in the chain, so even a request rejected by the rate limiter has a stable id.

## Sequence diagram

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as HTTP gateway
    participant T as Tikti
    participant I as Invoker
    participant K as CefasDB

    C->>G: POST /v1/web/{tenant}/{ns}/{fn}/{ref}
    G->>T: GET signing keys (cached)
    T-->>G: JWKS
    G->>G: verify token: principal{sub, tenant, roles}
    G->>G: tenant check, rate limit
    G->>K: ResolveVersion + GetVersion(meta)
    G->>G: authz: action + per-version roles
    opt Idempotency-Key
        G->>K: Reserve(key, fingerprint)
    end
    G->>I: Invoke(InvocationRequest)
    alt no room in the invoker or in the tenant's share
        I-->>G: CS_CONCURRENCY_LIMIT or CS_TENANT_INFLIGHT_LIMIT
        G-->>C: 429 with Retry-After: 1
    else admitted
        I->>K: read version and bundle (bundle cached by digest)
        I->>I: wait for a max_concurrency place, execute function (deadline_ms)
        I->>K: record final state and log, one write
        I-->>G: InvocationResult
        G-->>C: HTTP response (status + headers + body)
        opt Idempotency-Key
            G->>K: Commit(answer)
        end
    end
```

Step 9 is a function call when the gateway and the invoker are roles of one process, and an HTTP request to `POST /internal/v1/invoke` when the invoker runs in other processes. codeQ is not part of this path. The gateway holds no state of the invocation: a gateway process can be replaced at any time, and what it loses are the calls it had in flight. Their clients see a broken connection and repeat the request; a client that repeats with the same `Idempotency-Key` gets the outcome of the first run if that run finished, from any replica.

## Observability surface

The gateway serves `/metrics` on its listener. A process serves the same set of series on every port it listens on, so each process is scraped once, on one port. The series that describe this path are `cs_api_requests_total{service="gateway",route,method,status}` and the histogram `cs_api_request_duration_seconds{service="gateway",route}`. The `route` label is the matched route pattern, or `unmatched`, and not the request path, so that tenants and function names do not multiply the series. A 429 of the rate limiter and a 429 of the invoker both count under `status="429"`; the invoker's refusals are counted separately in `cs_invoker_refused_total{reason}`, with the reasons `invoker`, `tenant` and `function`. The function runs themselves are counted in `cs_invocations_total{trigger="http"}` and timed in `cs_invocation_duration_seconds{trigger="http"}`.

Every response carries an `X-Request-Id` header: the value of the request's own `X-Request-Id` header, or an id the gateway generated. Error envelopes repeat it as `request_id`. The gateway writes no log line per request. It logs a warning (`"service":"cs-http-gateway"`) when the answer to a request with an `Idempotency-Key` could not be stored.

The gateway stores the request's `traceparent` header in `trigger.source.traceparent`, where it can be correlated with the traces of the caller. With `server.tracing` set, the request is also a span that continues the caller's trace, and the invocation a span within it (see [Tracing](Operators-Observability#tracing)); without it, Sous does not export spans of its own. Calls from one function to another are linked through the parent activation (see "Agent-to-agent invocation" below).

## Operational notes

The gateway is a role of `cs-server`. With the default roles it shares a process with the control plane and the invoker. An installation that runs functions apart from its APIs starts the gateway with `--roles control,gateway` (or `--roles gateway`) and sets `cs_invoker_pool.url` to where the invoker processes are reached; a process without the `invoker` role refuses to start without that setting.

The gateway has no warm-up requirement. A freshly-started replica accepts traffic immediately; the first request pays one round-trip to Tikti for its signing keys. On SIGINT or SIGTERM the server stops accepting requests and lets the requests in flight finish for up to 10 seconds. A second signal ends the process at once.

Configuration reloads are not hot. Changes to `cs_http_gateway.rate_limits`, `cs_http_gateway.limits`, or the authn driver require a process restart to take effect. The deploy contract assumes rolling replacement of pods is the only way to change behaviour; there is no SIGHUP handler and no admin API to mutate live config. Operators tuning quotas under load do so by editing the config and rolling the deployment, accepting the brief connection-drain window the load balancer handles.

The gateway is stateless. In its memory are only Tikti's signing keys and the rate-limiter bucket map, and a restart discards both. CefasDB holds everything else: version metadata, function bundles, idempotency records, activation records. A gateway replica can be replaced at any time without coordination, and the platform's correctness does not depend on the identity of which replica handled a given request.

## Worked example: a synchronous POST

Suppose a client posts a JSON payload to `/v1/web/t_abc123/payments/reconcile/prod` with `Content-Type: application/json`, a bearer token, and an idempotency key `req-2026-05-19-batch-7`. The wire trace through the gateway is the following.

The chi recoverer wraps the entire handler so a panic in any middleware or handler returns a 500 rather than crashing the process. `observability.RequestIDMiddleware` reads `X-Request-Id` from the inbound headers or generates a fresh id if it is absent, stamps the same value on the response, and stashes it in the request context. `AuthnMiddleware` reads the bearer token, verifies it with Tikti's signing keys, and attaches the principal to the context. `ownTenantMiddleware` confirms that the principal belongs to `t_abc123`, the tenant in the URL. The rate limiter finds (or creates) the tenant's bucket, decrements one token, and forwards the request to `invokeHTTP`.

The handler retrieves the principal, confirms the action grant, resolves `prod` to version 18 through `ResolveVersion`, fetches the version metadata through `GetVersion`, checks that the principal's roles intersect `authz.invoke_http_roles`, validates the query string and header sizes, and reads the body up to the 6 MiB cap. The idempotency middleware then reads the key, confirms it matches the pattern, computes the fingerprint, derives the activation id, reserves the slot, and finds it fresh — so it wraps the response writer and forwards to `runInvocation`. That generates a fresh `req_<uuid>` request id, computes a deadline `TimeoutMS` milliseconds in the future, builds the event object with the base64-encoded body, builds the InvocationRequest, and hands it to the invoker through `s.invoker.Invoke`.

The invoker takes a place for the invocation in its own limit and in the tenant's share, finds that no activation with this id has finished yet, reads the metadata of version 18 and its bundle (from its cache, or from CefasDB the first time, where it is verified against its digest), waits for one of the version's `max_concurrency` places, and runs the function. After the function has returned, the invoker writes the activation's final state and its log in one write and returns the InvocationResult. The handler reads `result.Result.Headers`, writes each one onto the response, marks the response with `X-CS-Answer-From: function`, writes `result.Result.StatusCode`, decodes the body if the function set `isBase64Encoded`, and writes the bytes.

Control returns to the idempotency middleware, which sees that the function answered with a status below 500, captures the bytes the handler wrote, marshals them into a `cachedResponse`, and commits them to the dedup store. A subsequent retry of the same request with the same key will replay this cached response without re-invoking the function, stamped with `X-CS-Idempotency-Replay: 1`. The record lasts one hour.

The same flow under a 5xx response from the function diverges at the commit step: the middleware sees `cw.status >= 500` and skips the commit, leaving the reservation in place but un-terminal. A retry of the same request with the same key is handed to the invoker again under the same activation id. That activation has finished, so the invoker answers from its record and does not run the function again; a client that wants another execution uses a new key. The flow under a refusal (a 429 or a 503 from the invoker) differs in one point: no activation exists, so the retry runs the function.

## Body encoding details

The decision to base64 the body on every request, regardless of content type, has consequences worth spelling out. The most obvious is size: base64 inflates the payload by 33%, so a 1 MiB JSON request is 1.33 MiB inside the InvocationRequest. The cap on `max_body_bytes` (6 MiB) is denominated in raw bytes before encoding, so a 6 MiB request becomes an 8 MiB event. When the invoker runs in another process, the invocation travels to it as JSON, and the invoker's internal endpoint accepts invocations of up to 32 MiB. The design accepts the inflation cost in exchange for two properties.

The first property is binary safety. A function that receives a PNG upload, a gzip payload, or a Protocol Buffers message gets exact bytes back through `base64.decode`. There is no UTF-8 sanitization, no zero-byte handling, no end-of-string ambiguity to debug. The function controls every byte the client sent.

The second property is JSON safety. The InvocationRequest is JSON whenever it leaves the process: on the way to an invoker in another process, and on the way into the cs-python and cs-wasm runtimes. A body that contains a literal double-quote, a backslash, or an embedded null byte would require either escaping (which complicates the contract) or a multipart envelope (which complicates everything else). Base64 sidesteps both: the body is always a 7-bit ASCII string and the request is always valid JSON, whatever the payload represents.

The structured response on the way back uses the same encoding contract. A function returning JSON sets `isBase64Encoded: false` and `body: "<JSON string>"`. A function returning binary sets `isBase64Encoded: true` and `body: "<base64 string>"`. The asymmetry between inbound (always encoded) and outbound (encoded only when binary) reflects the asymmetry of the call sites: the gateway sees raw HTTP bytes and must encode unconditionally, while the function emits typed values into a structured object and can pick the right encoding per response.

## Idempotency record lifecycle

An idempotency record passes through three states. The `Start` call creates a record in the running state with the activation id, the fingerprint and the run that holds it, or takes over a record no run holds any more. Concurrent calls with the same key, at any gateway replica, find the record held and get a 409 with `Retry-After: 1`; the function does not run for them. The holding run leaves the running state in one of two ways: `Commit` or `Release`. When its gateway stops before either, the hold ends at the function's deadline plus `idempotencyHoldGrace`, and the record is then free for the next call, which runs under the same activation id.

The `Commit` call moves the record to the terminal state, attaching the cached response. From this point forward, the same request with the same key produces a replay; a different one with the same key produces a 409. The `Release` call frees the record without an answer, after a refusal or a server error of the function, so that the next call runs at once.

The record expires one hour after it was created, and never while its run holds it. The TTL is not configurable.

After that, a different request with the same key is a new one and runs. The same request, however, still has the same activation id. As long as its first activation is stored (`cs_control.limits.activation_ttl_seconds`), the invoker answers with the result of that activation, without the replay header. To run an identical request again, use a new key. Generate a globally unique one (a UUIDv4, a timestamp-prefixed hash) for every logical request.

## Configuration reference

The configuration surface that the gateway reads is documented inline in `config.example.yaml`. The fields that matter on the HTTP path are:

```yaml
cs_http_gateway:
  http:
    addr: :8081
  limits:
    max_body_bytes: 6291456     # 6 MiB request body cap
    max_header_bytes: 65536     # 64 KiB header budget
    max_query_bytes: 16384      # 16 KiB query string cap
  rate_limits:
    tenant_rps: 200             # steady-state replenishment per tenant
    function_rps: 0             # per function, on top; 0 sets none
```

`plugins.authn.tikti` names the Tikti whose tokens the gateway accepts. `plugins.persistence.cefasdb.addr` is the database the gateway reads version metadata from and keeps idempotency records in. `cs_invoker_pool.url` is where a gateway process without the `invoker` role reaches the invoker. `plugins.messaging.codeq` must be configured although the gateway publishes nothing: a token of the installation's codeQ API key is what the processes of an installation show each other. The gateway's readiness check does not include codeQ. The full reference lives in [Configuration Reference](Operators-Configuration-Reference).

A tenant that wants tighter caps than the gateway defaults uses the per-version `Config.TimeoutMS` to constrain wall time, and the per-version `authz.invoke_http_roles` to constrain who can invoke. The gateway-wide limits (`max_body_bytes`, `max_header_bytes`, `tenant_rps`, `function_rps`) are deployment-level dials, not per-tenant overrides. The second limit a tenant meets is its share of the invoker: 64 invocations at once by default, set for all tenants with the environment variable `CS_INVOKER_TENANT_INFLIGHT`.

## Agent-to-agent invocation

The gateway is the entry point for one Sous function calling another. When function A executes and needs to invoke function B over HTTP, the cs-js (or cs-python, cs-wasm) runtime egress shim issues an outbound HTTPS request to the same `/v1/web/{tenant}/{namespace}/{function}/{ref}` URL. The egress shim stamps two headers on that outbound request that are special to the platform: `Authorization: Bearer <service-principal-token>` and `X-CS-Parent-Activation: <activation_id-of-A>`. The second goes only to the hosts named in `cs_invoker_pool.parent_activation_hosts`, the names under which functions reach this gateway; a request to any other host never carries it.

The bearer token is minted by the runtime against the tenant's service principal; the function never sees the platform's signing key, only the resulting short-lived token. The gateway verifies the token like that of any other request, observes the service-principal role, and applies the per-version allowlist on function B as normal. There is no special pathway for inter-function calls; they go through every middleware identically. This keeps the security boundary uniform — the gateway is the only place where authentication and authorization checks live for HTTP-triggered invocations.

The `X-CS-Parent-Activation` header is the lineage link. The handler reads it through `observability.ParentActivationHeader` (whose value is the string `X-CS-Parent-Activation`) and copies it into `triggerSource.parent_activation_id`:

```go
if parent := strings.TrimSpace(r.Header.Get(observability.ParentActivationHeader)); parent != "" {
    triggerSource["parent_activation_id"] = parent
}
```

That field, persisted on the InvocationRequest and ultimately on the activation record, is what the control plane uses to materialize an agent decision tree: function A's activation is the parent, function B's activation is the child, and any further calls from B form deeper levels. Operators tracing a slow user-visible request through a fanout of agent calls follow the parent chain, not the trace span tree alone, because the parent chain is durable and queryable through the REST API while spans live in the trace backend with whatever retention policy the operator chose.

Functions that call themselves recursively — a fixed-point iteration, a tail-call agent loop — produce a chain of activations rather than reusing the same activation id. The gateway builds a fresh InvocationRequest on every call, including recursive ones, because the activation id is the identity of one execution and a recursive call is one execution away from its caller. Functions that should not hold the caller while the next iteration runs publish it to a codeQ topic they subscribe to rather than going through the synchronous HTTP path.

## Request lifecycle inside the gateway

A request's path through the gateway is shaped by the order in which middleware is registered on the chi router in `internal/roles/gateway/main.go`. The order matters because each middleware can reject a request without invoking the next, so the sequence determines which checks run first on a malformed or unauthorized call.

`middleware.Recoverer` wraps everything. A panic in any handler or middleware is caught here and converted into a 500 with a generic error envelope. Without it, a single bad request could crash the gateway pod. `observability.RequestIDMiddleware` runs next so every subsequent log line has a stable id. Health and metrics endpoints branch off here — they are registered before the authenticated group and skip the rest of the chain.

The authenticated group, registered as `r.Group(func(pr chi.Router) {...})`, adds `AuthnMiddleware`, `ownTenantMiddleware` and `rateLimitMiddleware`, in this order, before mounting `invokeHTTP`. A caller without a valid token, or of another tenant, is refused before anything is counted against the tenant.

The handler does the resolution, the authorization for the function and the size checks. Only then does it apply `idempotencyMiddleware` around `runInvocation`, which hands the invocation to the invoker and waits for its answer. The order matters: a stored answer is given only to a caller who may invoke the function, and the body is read only up to its limit. The `capturingWriter` in the idempotency middleware sits in front of `runInvocation` so the response bytes are observable to the dedup commit step. Every answer of the function below 500 is stored for replay. Refusals are not, whether they come before `runInvocation` or from the invoker.

## Failure modes and recovery

Four failure modes recur frequently enough in operational practice to deserve explicit treatment.

The first is "the invoker has no room". The client sees a 429 with `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT` and `Retry-After: 1`. Nothing ran and no activation exists; the client repeats the request. `cs_invoker_refused_total{reason}` says which limit was hit. The reason `invoker` means the invoker process was at `cs_invoker_pool.workers.max_inflight`: raise it or add invoker processes. The reason `tenant` means the tenant was at its share. The reason `function` means callers waited for a place under the version's `max_concurrency` until their deadline: the function is too slow for its traffic, or its `max_concurrency` is too low. `cs_invoker_inflight{tenant}` shows how many invocations each tenant holds a place for.

The second is "no invoker can be reached". The client sees a 503 with `CS_INVOKER_UNAVAILABLE`, at once. Most often it occurs in installations that run the invoker in other processes than the gateway. Check that processes with `--roles invoker` are running and that `cs_invoker_pool.url` names them. A message that says the invoker refused this process means the two processes do not have the same installation credential (`plugins.messaging.codeq.credential`). The invoker itself answers the same code, in any installation, with the message `the invoker could not give the invocation to a process` when it could not start a function process; its log says why.

The third is "the function timed out". The function exceeded its `TimeoutMS` and the runtime stopped it. The client sees a 504 with `CS_RUNTIME_TIMEOUT`, and the activation record has status `timeout` and error type `Timeout`. The fix is application-level: either reduce the function's work or increase `TimeoutMS` on the version. A function that passed its memory limit is the same kind of failure: the client sees a 500 with `CS_RUNTIME_MEMORY_LIMIT`, and the fix is a version with a larger `memoryMb` or a function that holds less.

The fourth is "the client went away". The client closed the TCP socket before the function completed (mobile network drop, browser tab close, intermediate proxy timeout). The function is interrupted and the activation is recorded with status `error` (error type `Canceled` on cs-js). Side effects the function had already produced stay. A request with an `Idempotency-Key` is treated differently: its run goes on to its end, its answer is stored, and the client gets that answer when it asks again with the same key. Clients that must learn the outcome of a call despite a lost connection therefore send an idempotency key.

## Testing the gateway locally

The gateway is exercised by the tests under `internal/roles/gateway/*_test.go`. Each test spins up the chi router with fake persistence, messaging and authn providers and a stand-in for the invoker, then issues HTTP requests against the router using `httptest`. The tests cover the happy path, the authentication failure modes, the role-allowlist mismatch, the body-too-large rejection, the rate-limiter trip, the idempotency replay, the idempotency conflict, the refusals of the invoker (429 with `Retry-After`, 503), and a client that hangs up, with and without an `Idempotency-Key`.

Running the gateway against real dependencies takes the [local stack](Operators-Deployment-Docker-Compose) of Tikti, CefasDB and codeQ:

```bash
make stack-up
make build
make stack-config
./bin/cs-server --config .stack/run/sous.yaml
```

The last command starts the control plane on `:8080`, the gateway on `:8081` and the invoker in one process. Issuing a request without a token returns the expected 401:

```
curl -i http://localhost:8081/v1/web/t_abc123/payments/reconcile/prod
HTTP/1.1 401 Unauthorized
Content-Type: application/json
X-Request-Id: ...

{"error":{"code":"CS_AUTHN_MISSING_TOKEN","message":"...","request_id":"..."}}
```

The `/healthz` endpoint can be hit without a token and returns 200 immediately. The `/readyz` endpoint pings the persistence provider and codeQ; against an unreachable CefasDB it returns 503 with `CS_STORAGE_UNAVAILABLE`, and against an unreachable codeQ 503 with `CS_CODEQ_UNAVAILABLE`. Operators use `/readyz` to gate load-balancer routing on both.

`make test-stack` runs the end-to-end tests against the running stack. They include the roles in separate processes: a 429 at once from a full invoker, a client that hangs up, and a 503 without an invoker. `make bench-sync` measures the latency of a synchronous web call on the running stack.

## Comparison with other event sources

Sous has four event sources: HTTP through the gateway, schedules, Cadence activity polling through the Cadence poller, and codeQ subscriptions. Each one ends in the same `InvocationRequest`, but with different trigger semantics and a different path to the invoker.

The HTTP path and the Cadence path have a caller that waits, and both go straight to an invoker without a queue. A tick of a schedule and a message of a subscription reach the invoker through codeQ, and nobody waits for them. The difference shows when the invoker is full: a caller that waits is refused at once (an HTTP client gets a 429; an activity is failed, and Cadence retries it by its own policy), while queued work waits for room in the queue, or, from a subscription, in its own consumer, so that one tenant at its limit does not hold up the work of the others. It also shows after a failure: Sous never retries a call whose caller waits, and retries queued work when the installation's retry policy says so. The schemas converge (every trigger produces an `InvocationRequest` with `trigger.type` and `trigger.source`), but the gateway's middleware stack is unique.

The HTTP path is also the only one where the client provides authentication credentials per request. Schedules and Cadence use service principals, not per-invocation tokens. A tick that fires at 03:00 UTC carries no bearer token; it runs as the principal `sp:cs-scheduler`, whose roles the per-version `invoke_schedule_roles` allowlist is checked against.

The HTTP path supports idempotency through the `Idempotency-Key` header. A schedule has no such header and needs none for redelivery: the activation id of a tick follows from the tick, so a tick that codeQ delivers twice runs once. The Cadence poller derives the activation id from the task token, so a task that Cadence delivers again reuses the same activation. Functions that need cross-trigger idempotency implement it in their own logic, keying off a request-supplied value that survives the trigger boundary.

For a complete function behind this path, see [Sample Apps: HTTP Handler](Sample-Apps-HTTP-Handler). For work that should not hold a caller, see [Schedule](Event-Sources-Schedule), [codeQ Topics](Event-Sources-codeQ-Topics) and the control plane's `mode: async` in the [REST API](Developers-REST-API). For the underlying storage of activations and idempotency reservations, see [CefasDB](Enabled-Services-CefasDB).
