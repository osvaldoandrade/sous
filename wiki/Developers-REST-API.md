# Developers: REST API

Sous exposes two production HTTP surfaces. The control plane (the `control`
role of the server, `cs-server`) hosts the lifecycle and management API —
function CRUD, draft upload, version publish, alias bookkeeping, schedules,
Cadence worker bindings, codeQ subscription bindings, tenant signing keys,
tenant egress policy, activation records and logs, and audit history. The
synchronous invocation surface is the HTTP gateway (the `gateway` role), a thin
admission-controlled router that turns an authenticated HTTPS request into an
invocation, hands it straight to an invoker, and waits for the result. The two
are roles of one server binary and run in one process or apart; each keeps its
own listener. Both speak JSON over HTTPS, both share the same authentication
and error-envelope contracts, and both expose `/healthz`, `/readyz`, and
`/metrics` for platform operators.

Every URL is versioned at `/v1` and namespaced by tenant. The path layout is
the same on both surfaces: `/v1/tenants/{tenant}/...` for control-plane
resources and `/v1/web/{tenant}/{namespace}/{function}/{ref}` for synchronous
invokes. Resource names follow the regular expressions documented in
[Architecture](Operators-Architecture) and validated by `internal/domain`:

| Token            | Pattern                                |
|------------------|----------------------------------------|
| `tenant`         | `[a-z][a-z0-9-]{1,62}`, or `t_[a-z0-9]{6,32}` |
| `namespace`      | `[a-z][a-z0-9_-]{2,63}`                |
| `function` / `name` | `[a-z][a-z0-9_-]{2,63}`             |
| `alias`          | `[a-z][a-z0-9_-]{1,31}`                |
| `version`        | positive int64                         |
| `activation_id`  | UUID: v4 (random) or v5 (derived), depending on how the work started; see section 1.8 |
| `draft_id`       | `drf_` + 32 hex characters             |

A tenant id is the `tid` of the identity provider. The first tenant form is
the one Tikti and codeQ share; the second is the form Sous used on its own
and is still accepted for existing data.

Every request carries `Authorization: Bearer <tikti-token>`, except the
health and metrics endpoints, the OpenAPI document (below),
`GET /v1/info` (section 1.1.1) and `GET /v1/auth/provider` (section 1.15.1).
The Tikti integration is the source of truth for tenant scoping (see
[IAM with Tikti](Enabled-Services-Tikti-IAM)); the gateway middleware validates the token,
extracts the principal, and rejects mismatches between the URL `{tenant}` and
the principal's tenant claim with `403 CS_AUTHZ_RESOURCE_MISMATCH`. Each
endpoint declares a single permission action (e.g. `cs:function:publish`); the
caller's role-set must include it or the response is
`403 CS_AUTHZ_DENIED`. Mutating endpoints emit an audit event after the change is stored — see
[ledgerDB Audit](Enabled-Services-ledgerDB-Audit) for the durability and shape
contract.

Two idempotency mechanisms apply. Lifecycle endpoints (`POST .../functions`,
publish) are intrinsically idempotent on their natural keys: re-posting an
identical `CreateFunctionRequest` returns the existing record with `200 OK`
rather than allocating a duplicate; a publish that failed halfway can be
repeated with the same draft and finishes under the same version number, and
re-publishing a draft that has already been consumed answers `200 OK` with the
version its publish made. On top of that, every `POST` and `PUT` of the control
plane (but the rotation of a signing key) and every request of the gateway
honor an `Idempotency-Key` header: the same request repeated with the key gets
the stored answer instead of running again — see section 3.3 for the control
plane and section 2.2 for the gateway.

Errors share a single envelope across both surfaces. Every error response
carries a JSON body of the form `{"error": {"code": "CS_*", "message": "...",
"request_id": "req_...", "details": [...]}}`, described in section 3.1. The
`request_id` is the value of the
`X-Request-Id` header that the observability middleware stamps on every
incoming request; clients should echo it back when reporting incidents. A
record that the request names and that does not exist is
`404 CS_NOT_FOUND`, and so is a path that no route has; a method that the
routes of a path do not serve is `405 CS_METHOD_NOT_ALLOWED`, with `Allow`.
A failure of the server itself is `500 CS_INTERNAL`: its
message does not say what failed, and the server's log has the cause under
the same `request_id`. The
mapping from `CS_*` code to HTTP status, and the full catalogue of codes,
are in [Reference: Error Codes](Reference-Error-Codes).

Rate limits apply at two layers. The HTTP gateway enforces a per-tenant
token-bucket on the invoke path (`/v1/web/...`) with the rate and burst
sourced from `cs_http_gateway.rate_limits.tenant_rps`, and, when
`cs_http_gateway.rate_limits.function_rps` is above 0, a per-function one on
top; exceeding a bucket returns `429 CS_RATE_LIMITED` with a `Retry-After`
header in whole seconds, and a message that says which rate it was
(`tenant rate limit exceeded` or `function rate limit exceeded`).
Apart from the rate, an invocation whose caller waits is refused at once when
the invoker has no room for it: `429 CS_TENANT_INFLIGHT_LIMIT` or
`429 CS_CONCURRENCY_LIMIT`, both with `Retry-After: 1` (sections 1.7 and 2.1).
The control plane does not currently enforce a per-tenant request quota at
the HTTP layer — the natural backpressure is the database — but
publish-bound bundle, log, and result sizes are bounded by
`internal/limits.Limits` and surface as `CS_BUNDLE_TOO_LARGE` /
`CS_BODY_TOO_LARGE` / `CS_LOG_LIMIT_EXCEEDED`. See
[Capacity and Limits](Operators-Capacity-and-Limits) for the configured ceilings.

Both listeners serve Prometheus metrics under `/metrics` and a Tikti-free
liveness probe under `/healthz` / `/readyz`. `/healthz` always returns `200`;
`/readyz` returns `200` when CefasDB and codeQ accept the installation's
credentials, and a `5xx` or `409` error envelope otherwise. A process serves
the same measurements on every port it listens on, so a scraper reads one port
of each process. The full observability layer is described in
[Observability](Operators-Observability).

The rest of this document is a reference, endpoint by endpoint, organised by
surface and by resource. Endpoints are documented in the form they appear in
`internal/roles/control/main.go` and `internal/roles/gateway/main.go`; the request and
response schemas link to [Reference: Schemas](Reference-Schemas) for the
canonical JSON-Schema definitions.

The control plane and the gateway also serve the OpenAPI document of this
API, at `GET /v1/openapi.json` and, in YAML, at `GET /v1/openapi.yaml`.
Neither needs a token. The document's source is
`api/openapi/openapi.yaml`.

The same contract is written in Go in package `api`
(`github.com/osvaldoandrade/sous/api`), which depends on the standard library
alone: a type for the body of every request and every answer, `api.ErrorCode`
with the codes of [Error Codes](Reference-Error-Codes), the error envelope,
and `api.List`, the envelope of a page of a listing. The SDKs and the CLI are
built on it. Each schema of the document is the type of the package with its
name, but for a few variants of one type and the pages of the lists, whose
schema `<X>List` is `api.List[api.X]`, and the handlers answer with those
types; tests fail when the
document and the types, the routers, the statuses the handlers answer or the
query parameters they read disagree. The package and the document are
version v1: within it they change additively only, so a client built on v1
keeps working.

---

## 1. Control plane

The control-plane HTTP server listens on `cs_control.http.addr` (default
`:8080`). Routes are defined in `internal/roles/control/main.go` and dispatched
through `go-chi`. The middleware stack is, in order:

1. `observability.RequestIDMiddleware` — stamps `X-Request-Id`.
2. `httpx.Recover` — a handler that panics is answered `500 CS_INTERNAL` in
   the error envelope, with the request's ID; the panic and its stack go to
   the server's log, not to the client.
3. `Metrics.Middleware("control")` — counts and times the request under the
   route pattern it matched (`cs_api_requests_total`,
   `cs_api_request_duration_seconds`).
4. `authz.AuthnMiddleware(authnProvider)` — Tikti bearer validation
   (skipped for `/healthz`, `/readyz`, `/metrics`, the OpenAPI document,
   `/v1/info` and `/v1/auth/provider`).
5. `s.idempotent()` — the `Idempotency-Key` of a `POST` or `PUT` (section
   3.3).

A path that no route has is answered `404 CS_NOT_FOUND`, and a method that
the routes of a path do not serve `405 CS_METHOD_NOT_ALLOWED` with `Allow`,
both in the error envelope and without a token (`httpx.AnswerUnrouted`); the
gateway does the same.

Each handler then calls `s.authorize(...)` to extract the principal, match
the URL tenant against the principal's tenant claim, and check the requested
action against the principal's role-set.

### 1.1 Health and metrics

```
GET /healthz
GET /readyz
GET /metrics
```

`GET /healthz` returns `{"status": "ok"}` once the process is past
`http.Serve`. `GET /readyz` calls `Ping` on the persistence and messaging
providers and returns `{"status": "ready"}` only when both answer; on
failure it returns the underlying envelope: `CS_STORAGE_UNAVAILABLE`,
`CS_CODEQ_UNAVAILABLE`, `CS_CODEQ_NOT_CONNECTED` when the codeQ credential
was refused, or `CS_IDENTITY_UNAVAILABLE` when Tikti cannot issue the token
for codeQ. `GET /metrics`
serves the measurements of the process in the Prometheus exposition format
(`observability.Metrics`); the series are listed in
[Observability](Operators-Observability).

#### 1.1.1 Server information

```
GET /v1/info
```

What a client negotiates with, without a token (`api.Info`): the release of
the server, the version of the API, the limits of the installation and its
features.

```json
{
  "version":     "v1.2.3",
  "api_version": "v1",
  "limits": {
    "max_bundle_bytes":       16777216,
    "max_request_body_bytes": 33554432,
    "max_web_body_bytes":     6291456,
    "max_timeout_ms":         900000,
    "max_memory_mb":          4096,
    "max_concurrency":        100,
    "draft_ttl_seconds":      86400
  },
  "features": {
    "runtimes":         ["cs-js", "cs-python", "cs-wasm"],
    "cadence":          true,
    "signing_required": false
  }
}
```

`version` is `devel` for a build that is not a release.
`max_bundle_bytes` is `cs_control.limits.max_bundle_bytes`,
`max_request_body_bytes` the largest JSON body the control plane reads,
`max_web_body_bytes` the largest body the gateway passes to a function
(`cs_http_gateway.limits.max_body_bytes`), and the limits of a version are
those `publish.ValidateConfig` enforces. `runtimes` are the runtimes the
server wires, `cadence` says whether `cs_cadence_poller.cadence.addr` is set,
and `signing_required` is `plugins.signing.required`.
None of these endpoints require authentication; deployments should restrict
them to the cluster network. See cited source `internal/roles/control/main.go`.

### 1.2 Functions

A `FunctionRecord` is the durable identity of a function (tenant, namespace,
name, runtime, entry, handler, creation/deletion timestamps). The handler
helpers live in `internal/roles/control/lifecycle.go`; the record is `Function` in
`internal/domain/function.go`.

#### 1.2.1 Create function

```
POST /v1/tenants/{tenant}/namespaces/{namespace}/functions
```

Allocates a new function in the tenant namespace. The body is the
`CreateFunctionRequest` shape:

```json
{
  "name": "reconcile",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default"
}
```

Required action: `cs:function:create`. Tenant, namespace, and `name` are
validated against the patterns in section 0; invalid identifiers return
`400 CS_VALIDATION_NAME_INVALID`. `runtime`, `entry`, and `handler` default
to `cs-js`, `function.js`, and `default` respectively when omitted; `entry`
defaults to `function.js` whatever the runtime, so a client that creates a
`cs-python` or `cs-wasm` function sends `function.py` or `module.wasm`
itself, as `cs fn create --runtime` does. This endpoint does not check
`runtime`; the runtimes are `cs-js`, `cs-python`, and `cs-wasm`, and the
manifest's `runtime` is checked at publish (see
[JavaScript](Creating-Functions-JavaScript),
[Python](Creating-Functions-Python) and
[WebAssembly](Creating-Functions-WebAssembly)).

Idempotency: when a function with the same `(tenant, namespace, name,
runtime, entry, handler)` already exists, the response is `200 OK` with the
existing record; when the existing record's runtime, entry, or handler
differ, the response is `409 CS_ALREADY_EXISTS`. A deleted function
can be created again (section 1.2.3); while its delete has not finished, the
response is `409 CS_ALREADY_EXISTS`. The
contract is enforced in `Service.Create` in
`internal/app/functions/create.go`.

Response `201 Created` (new) or `200 OK` (idempotent hit):

```json
{
  "tenant": "t_abc123",
  "namespace": "payments",
  "name": "reconcile",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "created_at_ms": 1731600000000,
  "deleted_at_ms": null
}
```

#### 1.2.2 Read function

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}
```

Returns the `FunctionRecord`, its aliases, and the latest published
`VersionRecord` (or `null` when no version has been published).

Required action: `cs:function:read`.

Query parameters:

| Param              | Type    | Default | Effect                                  |
|--------------------|---------|---------|-----------------------------------------|
| `include_deleted`  | boolean | `false` | When `true`, also returns a function whose delete has not finished, with `deleted_at_ms` set. Otherwise such a function is `404 CS_NOT_FOUND`, like one that does not exist. |

Response `200`:

```json
{
  "function": { "tenant": "...", "namespace": "...", "name": "...", "runtime": "...", "entry": "...", "handler": "...", "created_at_ms": 0, "deleted_at_ms": null },
  "aliases":  [ { "alias": "prod", "version": 17, "updated_at_ms": 0 } ],
  "latest_version": { "version": 17, "sha256": "...", "config": { }, "published_at_ms": 0, "signature": null }
}
```

The `latest_version` field is `null` when no version exists. See
[Programming Model: Functions](Programming-Model-Functions#lifecycle-draft-version-alias) for state
transitions.

Section 1.2.4 lists the functions of a namespace.

#### 1.2.3 Delete function

```
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}
```

Stops the function on every path and frees its name. Required action:
`cs:function:delete`. The delete goes in three steps:

1. The function is marked deleted (`deleted_at_ms`). From then on nothing
   runs it: the invoker, which runs the functions of every trigger (the
   gateway, `:invoke`, schedules, subscriptions, Cadence activities), and the
   Cadence poller, which runs workflows, check that the function exists and
   is not deleted before they resolve its version. A caller that waits gets
   `404 CS_NOT_FOUND`; queued work for it fails for good instead of returning
   to the queue. This holds at once in the process that answered the delete.
   Another `cs-server` process may have read the function as live a moment
   before, and runs it until it reads it again, for up to
   `server.invocation_reads.cache_ttl_ms` (1 s by default).
2. What triggers it is removed: its schedules, with their rules on codeQ, its
   subscriptions, and its activities in worker bindings. A worker binding left
   without activities is deleted; one that maps other activities keeps them.
   Each trigger is written as the delete read it. One that another request
   changes at the same moment, pointing it at another function or adding an
   activity to it, is read again and keeps that change, and one that another
   request deletes stays deleted.
3. Its aliases, versions and drafts are removed, and the record last.

A function created again under the name starts without aliases or versions,
and a publish of the deleted function that was still under way stores no
version and moves no alias for it (section 1.4); neither does a draft upload
or an alias change under way reach it. Its version numbers go on
from the last number the deleted function gave out and are never reused: the
counter survives the delete, so a version number always names the same code.
Bundles and SBOMs are stored under their digests and are not removed.

Response `204 No Content`, without a body.

A function that does not exist, or whose delete finished, is
`404 CS_NOT_FOUND`. A delete that stopped midway (an error, a crash) leaves
the function marked, and running the delete again finishes it. The audit
event `function.delete` lists, in its `detail`, the schedules and
subscriptions removed and the worker bindings changed.

#### 1.2.4 List functions

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions?limit=&cursor=
```

Required action: `cs:function:read`. A page of the functions of the
namespace, by name, as section 3.2 describes. A function whose delete has
started is left out. A function is listed from the moment its create
answers; a create that failed after it stored the record is completed, and
listed, by repeating it.

Response `200` (`api.List[api.Function]`):

```json
{
  "items": [
    { "tenant": "t_abc123", "namespace": "payments", "name": "reconcile", "runtime": "cs-js",
      "entry": "function.js", "handler": "default", "created_at_ms": 1731600000000, "deleted_at_ms": null }
  ],
  "next_cursor": ""
}
```

#### 1.2.5 List namespaces

```
GET /v1/tenants/{tenant}/namespaces?limit=&cursor=
```

Required action: `cs:function:read`. A page of the namespaces of the tenant
that hold a function whose delete has not started, by name. A namespace has
no record of its own: it exists while it holds functions.

Response `200` (`api.List[api.Namespace]`):

```json
{ "items": [ { "name": "billing" }, { "name": "payments" } ], "next_cursor": "" }
```

### 1.3 Draft upload

```
PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/draft
```

Uploads the candidate bundle for a future version. The control plane reads
the files, builds the canonical bundle (sorted entries, tar layout), and
computes the SHA-256 digest. The bundle must include `manifest.json` (parsed
at publish time, not here) and the runtime-specific entry file. Required
action: `cs:function:draft:upload`. The function must exist and not be
deleted, or the answer is `404 CS_NOT_FOUND`; so it is when a delete comes
before the draft is stored, and a function created again under the name does
not get the draft.

The body comes in one of three formats, chosen by its `Content-Type`:

| `Content-Type` | Body |
|----------------|------|
| `application/json` (or none) | The `UploadDraftRequest` shape: `files` maps each relative path to its bytes in base64. |
| `application/gzip` or `application/x-gzip` | The bundle as a `.tar.gz`, such as `tar -C dir -czf bundle.tar.gz .` makes. |
| `application/x-tar` | The bundle as a `.tar`. |

JSON request body:

```json
{
  "files": {
    "function.js":    "BASE64",
    "manifest.json":  "BASE64"
  }
}
```

An archive may hold regular files and directories. Directories are skipped,
and a leading `./` is taken off each path, so a path in the archive is the
path in the bundle. A path may appear once; a symbolic link, a hard link or a
device is `400 CS_VALIDATION_FAILED`, and so is a body that is not gzip or not
tar. Whatever the format, the same files make the same canonical bundle and
the same `sha256`.

```
curl -X PUT -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/gzip" --data-binary @bundle.tar.gz \
  "http://localhost:8080/v1/tenants/$TENANT/namespaces/$NS/functions/$FN/draft"
```

Limits:

- Decoded bundle size must be `<= cs_control.limits.max_bundle_bytes`
  (default 16 MiB). Larger bundles return `413 CS_BUNDLE_TOO_LARGE`. The body
  itself is capped too, and a larger one is refused with the same `413` as
  soon as the cap is crossed: an archive body at `max_bundle_bytes` (its files
  as well, however well they compress), a JSON body at the base64 size of
  `max_bundle_bytes` plus 1 MiB.
- Time: the body of an upload may take the read timeout of the control plane
  (`cs_control.http.read_timeout_ms`, default 10 s) plus the time its largest
  allowed size takes at 128 KiB/s (about 2 minutes for a 16 MiB `.tar.gz`, 3
  for its JSON), and the answer gets the write timeout after that.
- TTL: drafts expire `cs_control.limits.draft_ttl_seconds` after creation
  (default 24 h). Expired drafts cannot be published; the publish handler
  rejects them with `400 CS_VALIDATION_FAILED`.

Response `200`:

```json
{
  "draft_id":      "drf_01h7c...",
  "sha256":        "9f...c1",
  "size_bytes":    1234,
  "expires_at_ms": 1731686400000
}
```

The returned `draft_id` is the identifier the publish endpoint consumes.
Multiple concurrent uploads for the same function return distinct
`draft_id`s, each with its own TTL window.

### 1.4 Publish version

```
POST /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions
```

Promotes a draft to an immutable version. The control plane re-derives the
canonical SHA, verifies it against the draft record (defence against
in-flight tampering), parses the manifest, resolves declared imports into a
frozen `deps/` subtree, builds the canonical tar bundle, reserves the next
`version` integer for the draft, and stores the bundle, the CycloneDX 1.5 SBOM,
the version record and (optionally) the alias supplied in the request body, in
this order. The version exists once its record is stored.

A publish that fails halfway can be repeated with the same `draft_id` and the
same body, and finishes under the same version number. A publish repeated
after it ended, because its answer was lost, answers `200 OK` with the version
it made (its `version`, `sha256` and `published_at_ms`), as long as the
consumed draft is kept: `cs_control.limits.draft_ttl_seconds` after the
publish. Nothing changes then: no version is stored, no event is audited and
the alias does not move again. If the version already exists with other code
or configuration, or the repeated request asks for another configuration than
the version has (the limits it leaves out, and the capabilities, are the
manifest's), the answer is `409 CS_IDEMPOTENCY_CONFLICT`. The number of an
abandoned publish is never used, so versions can have gaps.

Required action: `cs:function:publish`. The function must exist and not be
deleted, or the answer is `404 CS_NOT_FOUND`; so does a `draft_id` that does
not exist or whose record expired.

A delete of the function can cross a publish that found it. When the delete
comes before the version is stored, the publish answers `404 CS_NOT_FOUND`.
Whenever it comes, a function created again under the name meanwhile gets
nothing of the publish: no version, and no alias moved; and the versions that
function publishes take numbers that no other version had.

Request body (`PublishVersionRequest`):

```json
{
  "draft_id": "drf_01h7c...",
  "alias":    "prod",
  "config": {
    "timeout_ms":      3000,
    "memory_mb":       64,
    "max_concurrency": 1,
    "env":             { "LOG_LEVEL": "info" },
    "capabilities": {
      "kv":    { "prefixes": ["ctr:"], "ops": ["get", "set"] },
      "codeq": { "publish_topics": ["jobs.*"] },
      "http":  { "allow_hosts": ["api.example.com"], "timeout_ms": 1500 }
    },
    "authz": {
      "invoke_http_roles":     ["role:app"],
      "invoke_schedule_roles": ["role:worker"],
      "invoke_cadence_roles":  ["role:cadence"]
    },
    "secrets": ["DB_PASSWORD=vault/payments/db#json-field:value"],
    "durability": "sync",
    "logs": "end",
    "sampling": { "mode": "tail", "tail_on_error": true, "tail_on_slow_ms": 250 }
  }
}
```

Omitted `config.timeout_ms`, `memory_mb`, and `max_concurrency` inherit
from the manifest `limits` block, and an omitted `config.durability` the
manifest's `durability`, `sync` when the manifest names none.
`config.capabilities` is always the manifest `capabilities` block, in the
shape above (`invoke` only when the manifest lists functions under it): the
runtimes apply the capabilities of the manifest in the bundle and no others.
A request may leave it out, or repeat it; one whose `config.capabilities` is
any other value, `{}` included, is `400 CS_VALIDATION_FAILED` naming
`config.capabilities`, and nothing is stored. The version is stored and
signed with the manifest's.
The `runtime` of the draft's manifest, `cs-js` when it names none, must be
the runtime of the function, which it was created with: a version runs on the
runtime its manifest names, and the function says which one its versions run
on. A draft of another runtime is `400 CS_VALIDATION_FAILED` naming
`manifest.runtime`, and nothing is stored. A function that changes its
runtime is another function: create one, or delete this one and create it
again.
`durability` is `sync` or `async`: when the activation of a call whose
caller waits is written, before the answer or after it (section 1.8,
[Durability of activations](Programming-Model-Functions#durability-of-activations));
any other value is `400 CS_VALIDATION_FAILED` naming `config.durability`. A
version without the member in its `config` has `sync`. In the same way an
omitted `config.logs` takes the manifest's `logs`, `end` when the manifest
names none. `logs` is `end` or `live`: whether the lines the function logs
are written only with the final state of the activation, or also while it
runs, for a reader that follows them (section 1.8.2,
[Live logs](Programming-Model-Functions#live-logs)); any other value is
`400 CS_VALIDATION_FAILED` naming `config.logs`, and a version without the
member has `end`. An omitted
`config.sampling` takes the manifest's `sampling`, whose camelCase fields
(`headPerMinute`, `tailOnError`, `tailOnSlowMs`) become the snake case ones
above; a version with none keeps every activation. `sampling` says which
activations of the version are kept in full when their trigger carries no
policy of its own: `mode` `always`, `head` with `head_per_minute`, `tail`
with `tail_on_error` or `tail_on_slow_ms`, or `probabilistic` with
`probability` (see
[Observability](Operators-Observability#activation-sampling)). A policy that
its mode refuses, or a mode other than these in lowercase, is
`400 CS_VALIDATION_FAILED` naming `config.sampling`. The legal ranges enforced by
`publish.ValidateConfig` (`internal/app/publish/config.go`):

| Field             | Min | Max     |
|-------------------|-----|---------|
| `timeout_ms`      | 1   | 900000  |
| `memory_mb`       | 16  | 4096    |
| `max_concurrency` | 1   | 100     |

Out-of-range values return `400 CS_VALIDATION_FAILED`, whose `details` name the
field, such as `config.timeout_ms`.

Optional request header `X-CS-Signature`: `<kid>:<signature>`, the id
of the tenant's active signing key and the base64-encoded Ed25519
signature of the payload
`signing.VersionPayload(kid, sha, tenant, namespace, function, config)`,
which covers the bundle and the configuration the version is stored with (the `config` of the request,
with the manifest's limits for the fields it leaves out and the
manifest's capabilities). When `plugins.signing.required` is `true`, the header is
mandatory; when it is `false` (the default in `config.example.yaml`),
the header is optional but, if supplied, must verify. The signed sha is
the one the response returns: that of the bundle after the declared
imports were frozen into it, which is the draft's sha when the manifest
declares no imports. [Signing and SBOM](Managing-Functions-Signing-and-SBOM)
gives the layout of the payload, the canonical form of the
configuration and a worked example. See [Security](Operators-Security) for the trust model and
section 1.13 below for the key-management endpoints.

Signature outcomes:

| Condition                                            | Status | Code                          |
|------------------------------------------------------|--------|-------------------------------|
| `required=true`, header absent                       | 400    | `CS_SIGNATURE_MISSING`        |
| Not `<kid>:<base64>`, or `kid` not the active key    | 400    | `CS_SIGNATURE_INVALID`        |
| The active key was revoked (section 1.13.3)          | 400    | `CS_SIGNATURE_INVALID`        |
| Tenant has not rotated yet                           | 404    | `CS_SIGNATURE_KEY_NOT_FOUND`  |
| Signature does not verify                            | 400    | `CS_SIGNATURE_INVALID`        |

When the manifest declares `cadence.kind == "workflow"`, the control plane
runs the static determinism linter from `internal/cadence/determinism`. Any
banned API call (`Date.now`, `Math.random`, `setTimeout`, bare `fetch`,
etc.) fails the publish with `422 CS_WORKFLOW_NON_DETERMINISTIC`. The
response body extends the standard error envelope with a `violations[]`
array describing each call site so the publishing agent can render
actionable diagnostics:

```json
{
  "error": {
    "code":       "CS_WORKFLOW_NON_DETERMINISTIC",
    "message":    "workflow function contains 1 nondeterministic call(s); see violations[]",
    "request_id": "req_01h7c...",
    "violations": [
      { "file": "function.js", "line": 12, "col": 5, "api": "Date.now" }
    ]
  }
}
```

Response `201` (or `200` for a publish of a draft an earlier publish
consumed):

```json
{
  "version":         17,
  "sha256":          "9f...c1",
  "published_at_ms": 1731600000000
}
```

On success the publish handler also:

1. Persists the CycloneDX 1.5 SBOM for the new version (see section 1.5).
2. Marks the draft consumed; a second publish call with the same
   `draft_id` answers `200` with this version, as described above.
3. Stamps the optional alias in the request body to point at the new
   version (when supplied).

#### 1.4.1 List versions

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions?limit=&cursor=
```

Required action: `cs:function:read`. A page of the published versions of the
function, by number, oldest first, as section 3.2 describes. Each item is
the `Version` that `latest_version` of section 1.2.2 shows. A function that
does not exist, or whose delete has started, is `404 CS_NOT_FOUND`.

#### 1.4.2 Read a version

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}
```

Required action: `cs:function:read`. The `Version`. A `version` that is not
a number from 1 on is `400 CS_VALIDATION_FAILED`; a function that does not
exist or whose delete has started, or a version it does not have, is
`404 CS_NOT_FOUND`.

### 1.5 SBOM

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom
```

Returns the persisted CycloneDX 1.5 Software Bill of Materials for the
named version. The handler lives in `internal/roles/control/sbom.go`. Required
action: `cs:function:read` (the same as version metadata read).

Response `200`:

- Header: `Content-Type: application/vnd.cyclonedx+json; version=1.5`
- Body: the canonical CycloneDX 1.5 JSON document. It names the version,
  and is byte-identical when the same publish is repeated. The document lists the
  runtime and every file of the draft with its SHA-256, and gives the
  bundle digest as the `cs:bundle.sha256` property. The document format
  has room for resolved imports and for the signing identity
  (`cs:signing.*`), but the publish path does not fill them in today.

Errors:

| Status | Code                     | When                                              |
|--------|--------------------------|---------------------------------------------------|
| 400    | `CS_VALIDATION_FAILED`   | `version` is non-numeric or `<= 0`                |
| 403    | `CS_AUTHZ_DENIED`        | Principal lacks `cs:function:read`                |
| 404    | `CS_NOT_FOUND`           | No such version, or no SBOM stored for it (`sbom not found`) |

Versions published before SBOM persistence shipped must be re-published to
backfill their SBOM. See [Security](Operators-Security) for the supply-chain trust
model.

### 1.6 Aliases

A function alias is a tenant-scoped pointer from a stable label (e.g.
`prod`, `canary`) to a numeric version. Aliases are how the synchronous
invoke surface refers to versions without callers pinning to a specific
integer.

#### 1.6.1 Set alias

```
PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}
```

Points `{alias}` at a published version. The control plane verifies that
the function exists and the target version too; a missing one returns `404
CS_NOT_FOUND`. Required action: `cs:function:alias:set`. The alias is set only
on the function that was found: when a delete of it comes first, the answer is
`404 CS_NOT_FOUND`, and a function created again under the name keeps its
aliases as they are.

Request body:

```json
{ "version": 17 }
```

Response `200`:

```json
{ "alias": "prod", "version": 17, "updated_at_ms": 1731600000000 }
```

An alias mutation writes one record; concurrent readers see either the
previous or the new value, never a torn state. Section 1.6.4 deletes an
alias.

#### 1.6.2 List aliases

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases?limit=&cursor=
```

Required action: `cs:function:read`. A page of the aliases of the function,
by name, as section 3.2 describes. A function that does not exist, or whose
delete has started, is `404 CS_NOT_FOUND`.

Response `200` (`api.List[api.Alias]`):

```json
{
  "items": [
    { "alias": "canary", "version": 18, "updated_at_ms": 1731603600000 },
    { "alias": "prod",   "version": 17, "updated_at_ms": 1731600000000 }
  ],
  "next_cursor": ""
}
```

This answer used to be `{"aliases": [...]}`, in no set order, for a function
that did not exist too. It is now a page of a list, like every list of v1.

#### 1.6.3 Read alias

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}
```

Required action: `cs:function:read`. Response `200`: the `Alias`, as the
answer of section 1.6.1. A function that does not exist or whose delete has
started, or an alias it does not have, is `404 CS_NOT_FOUND`; an alias that
breaks its pattern is `400 CS_VALIDATION_NAME_INVALID`.

#### 1.6.4 Delete alias

```
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}
```

Required action: `cs:function:alias:delete`. Response `204 No Content`. The
version stays. Whatever runs the function through the alias (an invocation,
a tick of a schedule, a message of a subscription, a Cadence activity) is
not found from then on, until the alias is set again. A function that does
not exist or whose delete has started, or an alias it does not have, is
`404 CS_NOT_FOUND`. The audit event is `function.alias.delete`.

### 1.7 Invoke (control-plane API)

```
POST /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke
```

Direct invocation via the control plane. This path is intended for
operators and administrative tooling — the production application flow is
the gateway invoke described in section 2.1. Required action:
`cs:function:invoke:api`. The caller must also hold one of the roles in the
version's `config.authz.invoke_http_roles`, or the response is
`403 CS_AUTHZ_ROLE_MISSING`.

Request body (`InvokeAPIRequest`):

```json
{
  "ref":   { "alias": "prod" },
  "mode":  "sync",
  "event": { "x": 1 }
}
```

`ref.version` is also accepted; when both are set, `version` wins (the
resolver matches the gateway). `mode` is `sync` (wait for the result, the
default) or `async` (return immediately with the activation ID), in any case.
Any other `mode` is `400 CS_VALIDATION_FAILED`, and nothing runs or is queued.

In `sync` mode the control plane hands the invocation straight to an invoker:
a function call when the `invoker` role is in the same process,
`POST /internal/v1/invoke` on the invoker's listener otherwise. Nothing is
queued. The invoker answers after the function returned and the final state of
the activation and its log were stored in one write, so the activation can be
read back as soon as this call returns.

Response `200` (sync, function returned successfully):

```json
{
  "activation_id": "8c3f...",
  "status":        "success",
  "result":        { "statusCode": 200, "headers": {}, "body": "ok" },
  "duration_ms":   12,
  "error":         null
}
```

Response `202` (async), with the header
`Location: /v1/tenants/{tenant}/activations/8c3f...`:

```json
{ "activation_id": "8c3f...", "status": "queued" }
```

The activation is on record, with the status `queued`, before the answer is
sent, so `GET` at `Location` reads it at once. To wait for the outcome, read
it with `?wait=` (section 1.8.1): the answer is held until the activation
finished, for up to 60 seconds per request.

A sync call whose function fails is still a `200`: `status` is `error`,
`result` is `null`, and `error` carries the type and the message, and, for a
failure the function chose, its `code` and `retryable` (see
[Host Contract](Reference-Host-Contract#errors)). A function
that reaches its timeout is `504 CS_RUNTIME_TIMEOUT` instead, in the error
envelope, whose message names the activation; its record and its log tell the
rest (section 1.8). The function's deadline is the version's `timeout_ms`,
counted from the moment the control plane accepted the call. A sync call can
also be refused before the function runs:

| Status | Code                        | When                                                                 |
|--------|-----------------------------|----------------------------------------------------------------------|
| 429    | `CS_RATE_LIMITED`           | The tenant is over its request rate on this route (see below). Carries `Retry-After`. Async calls as well. |
| 429    | `CS_TENANT_INFLIGHT_LIMIT`  | The tenant already runs as many invocations at once as its share of the invoker allows (64 by default). Carries `Retry-After: 1`. |
| 429    | `CS_CONCURRENCY_LIMIT`      | The invoker is at `cs_invoker_pool.workers.max_inflight`, or the function ran `max_concurrency` times for as long as this call could wait, which is until its deadline. Carries `Retry-After: 1`. |
| 503    | `CS_INVOKER_UNAVAILABLE`    | The control plane runs without the `invoker` role and could not reach the invoker at `cs_invoker_pool.url`, or the invoker could not start a process for the function. |

After a `429` or a `503` nothing ran, so the request may be repeated. If the
write that records the activation fails, the caller gets the storage error
(`5xx`), not the function's answer. When the client disconnects while it
waits, the function is interrupted and the activation is recorded with the
status `error`; the cs-js runtime records the error type `Canceled`.

In `async` mode the control plane records the activation as `queued`, puts
the invocation on the codeQ topic `cs.invoke` and answers `202`; a function
that is deleted, or whose alias or version does not exist, is
`404 CS_NOT_FOUND` instead, and nothing is recorded or queued. If the record
cannot be written, the call fails and nothing is queued; if codeQ refuses the
invocation, the call fails and the queued record, whose ID nobody was told,
expires with the activation TTL. An invoker takes the invocation from the
queue and moves the record from `queued` to `running` to its outcome, which is
read from the activation (section 1.8.1). If the function is deleted before an
invoker takes the invocation, the activation ends with the status `error` and
the error type `CS_NOT_FOUND`. Queued work is not refused for
lack of room: when its tenant runs its share of the invoker, or the function
runs `max_concurrency` times, it goes back to the queue for a while, without
using an attempt of the retry policy, and the invoker takes other work
meanwhile. A failed attempt is repeated when the
installation's retry policy allows it, each attempt as an activation of its
own, listed as a child of the first (section 1.8.3). Sous never retries a sync
call. See [Retries and dead letters](Managing-Functions-Retries).

Calls to this route, sync or async, count against the tenant's request rate
with the per-tenant token bucket the gateway applies (section 2), and the same
setting: `cs_http_gateway.rate_limits.tenant_rps` requests per second, in
bursts of as many, and the per-function bucket of `function_rps` when it is
above 0. The control plane keeps buckets of its own, per process. A
call over the rate is `429 CS_RATE_LIMITED` with `Retry-After` in whole
seconds, and nothing runs or is queued; only the callers of the tenant in the
path count against it. The other routes of the control plane are not limited.

### 1.8 Activations

The control plane exposes the durable activation record produced by the
invoker. An invocation whose caller waited (HTTP, a sync API call, a Cadence
activity) is recorded in one write after the function returned and before the
caller is answered, so it never shows the status `running`. When the version's
`config.durability` is `async`, a web call or a sync API call without an
`Idempotency-Key` is answered first and recorded afterwards, in a batch with
other activations: **a read of its activation right after the answer may
answer `404 CS_NOT_FOUND`, and the lists and the logs may not show it yet**,
for up to the lag of the invoker's queue (`cs_invoker_activation_lag_seconds`,
usually a few milliseconds). Calls with an `Idempotency-Key`, Cadence
activities and queued work are recorded before the answer whatever the
version says. An async API call
is recorded as `queued` when the control plane accepts it. Queued work (an
async API call, a tick of a schedule, a message of a subscription) is recorded
as `running` when it starts and updated when it ends. `queued` and `running`
are the only states that change; `success`, `error` and `timeout` are final. Records are tenant-scoped; the `{namespace}` and function
name are not in the path because activation IDs are globally unique within
a tenant. Required action: `cs:activation:read` for all four endpoints.

An activation ID is a UUID. Where it comes from depends on how the work
started:

| Work | `activation_id` |
|------|-----------------|
| `POST .../functions/{name}:invoke`, sync or async | Random, UUID v4. |
| Gateway request without `Idempotency-Key` | Random, UUID v4. |
| Gateway request with `Idempotency-Key` | UUID v5 of the caller, the function reference, the key and the request fingerprint (section 2.2). |
| Cadence activity task | UUID v5 of the tenant and the task token, so a task delivered again keeps its activation. |
| Tick of a schedule | UUID v5 of the schedule and the tick. |
| Message of a subscription | UUID v5 of the binding and the message. |
| Second and later attempt of retried work | UUID v5 of the first attempt's ID and the attempt number (section 1.8.3). |

Section 1.8.4 lists the finished activations of a tenant, newest first.

#### 1.8.1 Get activation

```
GET /v1/tenants/{tenant}/activations/{activation_id}
```

Returns the `ActivationRecord`. With the query parameter `wait`, the
answer is held while the activation is `queued` or `running`, until it reached
its final state or the wait is over, whichever comes first, and is `200` with
the record either way: its `status` says whether it finished. `wait` is a
duration such as `30s` or `1m`, or a number of seconds, and is cut to 60
seconds; anything else is `400 CS_VALIDATION_FAILED`. An activation that is
not on record, or that expired, is answered at once, as without `wait`. A
client that waits longer asks again. When the invoker that runs the activation
is in the same process as the control plane, the answer leaves as soon as the
outcome is on record; otherwise the control plane reads the record again,
after 100 ms at first and then twice as long each time, up to every 2 s. A
client that goes away while it waits is not answered. Work that the retry
policy repeats ends its first activation with the first attempt: the later
attempts are activations of their own, listed under it (section 1.8.3).

```
GET /v1/tenants/{tenant}/activations/{activation_id}?wait=30s
```

Response shape:

```json
{
  "activation_id":     "8c3f...",
  "tenant":            "t_abc123",
  "namespace":         "payments",
  "function":          "reconcile",
  "ref":               { "function": "reconcile", "alias": "prod", "version": 17 },
  "trigger":           { "type": "http", "source": { "path": "/v1/web/..." } },
  "status":            "success",
  "start_ms":          1731600000000,
  "end_ms":            1731600000012,
  "duration_ms":       12,
  "result_truncated":  false,
  "result":            { "statusCode": 200, "headers": {}, "body": "ok" },
  "error":             null,
  "request_id":        "req_01h7c...",
  "resolved_version":  17,
  "parent_activation_id": "",
  "root_activation_id":   "8c3f...",
  "sampling_decision":    ""
}
```

When the persisted `result` body was truncated (`>
cs_invoker_pool.limits.max_result_bytes`, default 256 KiB), the response
sets `result_truncated: true` and stamps the header `X-CS-Truncated:
result`. When the activation record has aged past
`cs_control.limits.activation_ttl_seconds` (default 7 days), the response
is `410 CS_ACTIVATION_TTL_EXPIRED` for three more lifetimes (21 days with the
default). After that, and for an ID that never existed, it is
`404 CS_NOT_FOUND` ("activation not found").

#### 1.8.2 Activation logs

```
GET /v1/tenants/{tenant}/activations/{activation_id}/logs
```

Returns a page of the log the runtime wrote for the activation. The response
shape switches between a JSON envelope (default), newline-delimited JSON
(`Accept: application/x-ndjson` or `?format=ndjson`), and Server-Sent
Events (`Accept: text/event-stream` or `?format=sse`). The mode is
negotiated in `negotiateLogStream` in `internal/roles/control/activation_logs.go`.

The invoker stores the log whole when the function has returned, together
with the final state of the activation or right after it. Until then, while
the activation is `queued` or `running`, the log reads as an empty page.

Query parameters:

| Param      | Type    | Default | Notes                                                             |
|------------|---------|---------|-------------------------------------------------------------------|
| `cursor`   | string  | (start) | Opaque pagination cursor returned as `next_cursor` previously.    |
| `limit`    | int     | 100     | Max 500; out-of-range values fall back to 100.                    |
| `format`   | string  | json    | One of `ndjson`, `sse`. Wins over the `Accept` header.            |

Default JSON response (`200`):

```json
{
  "chunks":      ["[info] hello", "[info] world"],
  "cursor":      "2",
  "next_cursor": "2",
  "truncated":   false
}
```

`next_cursor` is the value to pass back as `cursor` on the next request.
When the server returns fewer chunks than `limit`, `next_cursor` is empty
to signal end-of-stream; the legacy `cursor` field is preserved for
backward-compatibility with existing clients.

Streaming variants: each line of the log is a `LogEntry`, `{"offset": n,
"line": "..."}`, where `offset` is the number of the line in the log from 0
and `line` is what the function logged, line breaks included. The page ends
with a `LogTrailer`, `{"eof": ..., "next_cursor": "...", "truncated": ...}`.

- **NDJSON** (`Content-Type: application/x-ndjson`): one JSON object per
  line of the response: a `LogEntry` for each line of the log, then the
  `LogTrailer`. A line break inside a log line is escaped in its JSON, so it
  never splits an entry.

  ```
  {"offset":0,"line":"[info] hello"}
  {"offset":1,"line":"[error] Error: boom\n    at handler (function.js:3:9)"}
  {"eof":true,"next_cursor":"2","truncated":false}
  ```

- **SSE** (`Content-Type: text/event-stream`): an `event: log` for each
  line of the log, whose `data` is the `LogEntry`, then an `event: trailer`
  whose `data` is the `LogTrailer`. The `data` of every event is JSON on a
  single line, so a log line that holds line breaks stays one event.

  ```
  event: log
  data: {"offset":0,"line":"[info] hello"}

  event: trailer
  data: {"eof":false,"next_cursor":"1","truncated":false}
  ```

`eof` is `true` only when there is nothing more to read: the log is complete,
which it is once the activation finished, and the page reaches its last line;
or the log is live, the call that wrote it is over without an end on record,
and the page reaches the last line there is.
A page of a log that goes on, and any page of an activation that is still
`queued` or `running`, has `"eof": false`; a client that follows the log asks
again with `cursor` set to `next_cursor` until it reads `"eof": true`. The
JSON envelope keeps its paging as it is and has no `eof`.

While the activation runs, the log reads as the lines written so far when the
version's `logs` is `live` (see
[Live logs](Programming-Model-Functions#live-logs)), and as empty otherwise.
Once it finished, the log stored whole has the same lines at the same
offsets, so a client that follows it reads on from its cursor.

`wait` holds the answer while the page from `cursor` has no line and the log
is not complete: a duration such as `30s` or `1m`, or a number of seconds,
cut to `60s`, as for an activation (section 1.8.1). The answer comes as soon
as a line is there or the log is complete, and else at the end of the wait,
with no line and `"eof": false`. A wait that is not a duration is
`400 CS_VALIDATION_FAILED`. A client follows a log with `wait`, and after a
page without a line reads the activation to learn whether it ended; this is
what `cs logs --follow` and the `Follow` of the SDKs do.

```
GET /v1/tenants/{tenant}/activations/{activation_id}/logs?format=ndjson&cursor=12&wait=30s
```

When the cumulative log bytes for the activation reach
`cs_invoker_pool.limits.max_log_bytes` (default 1 MiB), the response sets
the header `X-CS-Truncated: logs` and the chunk list contains a trailing
sentinel `{"truncated": true, "reason": "log_limit_exceeded",
"limit_bytes": 1048576}`. Subsequent log writes for that activation are
dropped to keep the cap strict.

#### 1.8.3 Activation tree

```
GET /v1/tenants/{tenant}/activations/{activation_id}/tree
```

Returns the bounded BFS walk of the activation's child tree, used by the
CLI and dashboards to render agent decision trees. The traversal caps
out at `activation_tree_max_depth = 10` and
`activation_tree_max_nodes = 1000`; reaching either cap sets `truncated:
true`. Cycles are deduplicated by activation ID.

Response `200`:

```json
{
  "activation_id": "8c3f...",
  "tree": {
    "activation_id":        "8c3f...",
    "parent_activation_id": "",
    "root_activation_id":   "8c3f...",
    "function":             "reconcile",
    "version":              17,
    "trigger_type":         "http",
    "status":               "success",
    "start_ms":             1731600000000,
    "duration_ms":          12,
    "children":             [ ]
  },
  "truncated": false,
  "max_depth": 10,
  "max_nodes": 1000
}
```

Activations that have aged out of the tree but whose children still
exist appear as placeholder nodes with empty function/status so callers
can still see the shape of the partial tree.

The attempts of retried work show up here as well: every attempt after the
first is an activation of its own and a child of the first attempt, whose ID is
the one an async caller was given. So do the functions that a function called
with `cs.invoke`: each is a child of the caller's activation, with
`trigger_type` `invoke`.

#### 1.8.4 List activations

```
GET /v1/tenants/{tenant}/activations?namespace=&function=&status=&since=&until=&limit=&cursor=
```

A page of the finished activations of the tenant that the query selects,
newest first, as section 3.2 describes. Every parameter is optional:

| Param       | Notes |
|-------------|-------|
| `namespace` | Activations of functions of this namespace. |
| `function`  | Activations of functions of this name. With `namespace`, the list of that one function is read, which is the fastest. |
| `status`    | Activations with this status, such as `success`, `error` or `timeout`. |
| `since`     | Activations that started at or after this time, in UNIX millis. |
| `until`     | Activations that started before this time, in UNIX millis. |

A `since` or `until` that is not a number from 0 on is
`400 CS_VALIDATION_FAILED`.

An activation is listed once it finished, until its record expires
(`cs_control.limits.activation_ttl_seconds`): one whose caller waited from
the write that records it, queued work from the write of its log. A running
activation is not listed; read it by its ID. An item is the `Activation` of
section 1.8.1 without `result` and without the `stack` of its `error`, whose
`message` is cut to 1024 bytes. A page looks at no more than 1000
activations to find the ones the query selects.

Response `200` (`api.List[api.Activation]`):

```json
{
  "items": [
    { "activation_id": "3f1c...", "tenant": "t_abc123", "namespace": "payments", "function": "reconcile",
      "ref": { "function": "reconcile", "alias": "prod" }, "trigger": { "type": "api", "source": { "mode": "sync" } },
      "status": "success", "start_ms": 1731600000000, "end_ms": 1731600000012, "duration_ms": 12,
      "result_truncated": false, "resolved_version": 17 }
  ],
  "next_cursor": "djE6MDkyMjMzNzA..."
}
```

### 1.9 Schedules

Schedules let an operator drive a function on an interval or a cron
expression. There is no scheduler process: the control plane registers each
schedule as a rule on codeQ, codeQ's own cron puts a tick on the installation's
queue at every slot of the rule, and the invoker runs the function for each
tick. See [Schedule](Event-Sources-Schedule).

#### 1.9.1 Create schedule

```
POST /v1/tenants/{tenant}/namespaces/{namespace}/schedules
```

Required action: `cs:schedule:create`.

Request body (`CreateScheduleRequest`):

```json
{
  "name":           "reconcile_30s",
  "every_seconds":  30,
  "overlap_policy": "skip",
  "ref":            { "function": "reconcile", "alias": "prod" },
  "payload":        { "source": "schedule" },
  "kind":           "interval"
}
```

Cron form:

```json
{
  "name":           "nightly",
  "cron":           "0 3 * * *",
  "tz":             "America/Sao_Paulo",
  "jitter_ms":      5000,
  "overlap_policy": "skip",
  "ref":            { "function": "reconcile", "alias": "prod" }
}
```

Validation (enforced by `schedules.Validate`):

- `name` follows the rule of function names, `[a-z][a-z0-9_-]{2,63}`
  (spaces around it are dropped); any other name returns
  `400 CS_VALIDATION_NAME_INVALID`. A name is one segment of the path that
  deletes the resource, so a name with `/` or `%` is refused.
- `kind` is one of `interval` (default when `every_seconds` is set),
  `cron` (default when `cron` is set). `kind` and `cron`/`every_seconds`
  must agree; mixing `cron` with `every_seconds` returns
  `400 CS_VALIDATION_FAILED`.
- `every_seconds` (when interval) must be `1..86400`.
- `cron` (when cron) must parse with `internal/scheduler.ValidateCron`, and
  codeQ must accept it as well. codeQ does not accept `7` for Sunday; use `0`.
- `tz` must resolve via `time.LoadLocation` (default `UTC`).
- `jitter_ms` is `0..3_600_000`.
- `overlap_policy` is one of `skip` (default), `queue`, `parallel`.
- `ref.function` is the function name within the namespace; `ref.alias`
  is optional and validated against the alias pattern.

The handler first registers the rule on codeQ and then stores the record. An
interval schedule becomes the rule `@every <n>s`; a cron schedule passes its
expression and its timezone through. A rule that codeQ refuses returns
`400 CS_VALIDATION_FAILED` with codeQ's reason, and nothing is stored. When
the installation's codeQ API key lacks the scope `codeq:schedules:manage`, the
response is `503 CS_CODEQ_UNAVAILABLE` with a message that names the scope.
The first tick of a new schedule comes at the first slot of its rule, not at
creation. A name that is taken returns `409 CS_ALREADY_EXISTS` and leaves the
schedule that has it as it is: the update (section 1.9.5) changes a schedule.
The record is stored only while the name is free, so of schedules of one name
created at the same time, one is stored and the others get the `409`.

Response `201`: the persisted `ScheduleRecord` (the request shape plus
`tenant`, `namespace`, `enabled`, and `created_at_ms`).

#### 1.9.2 Delete schedule

```
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}
```

Required action: `cs:schedule:delete`.

Response `204 No Content`, without a body.

A schedule that does not exist returns `404 CS_NOT_FOUND`, and so does a
second delete of the same schedule. The record is removed first and the rule on codeQ after it. If codeQ cannot
be told at that moment, the call still succeeds: the next tick finds no record
and removes the rule, and so does the reconciliation that the control plane
runs once a minute.

#### 1.9.3 List schedules

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/schedules?limit=&cursor=
```

Required action: `cs:schedule:read`. A page of the schedules of the
namespace, by name, as section 3.2 describes. Each item is the
`ScheduleRecord` of section 1.9.1.

#### 1.9.4 Read schedule

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}
```

Required action: `cs:schedule:read`. Response `200`: the `ScheduleRecord`. A
schedule that does not exist is `404 CS_NOT_FOUND`, and a name that breaks
the rule of names `400 CS_VALIDATION_NAME_INVALID`.

#### 1.9.5 Update schedule

```
PUT /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}
```

Required action: `cs:schedule:update`.

Request body (`UpdateScheduleRequest`), the body of a create without the
name:

```json
{
  "cron":           "0 4 * * *",
  "tz":             "America/Sao_Paulo",
  "jitter_ms":      5000,
  "overlap_policy": "queue",
  "ref":            { "function": "reconcile", "alias": "prod" },
  "payload":        { "source": "schedule" }
}
```

The body replaces the rule of the schedule (`every_seconds` or `cron`, `tz`,
`jitter_ms` and `kind`), its `overlap_policy`, its `ref` and its `payload`,
validated as on create (section 1.9.1). It replaces them all: a field left
out takes its default, as on create, and is not kept from the schedule as it
was. The name, `created_at_ms` and `enabled` stay. A body with a field the
request does not have, `name` included, returns `400 CS_VALIDATION_FAILED`.

A schedule that does not exist returns `404 CS_NOT_FOUND`: a `PUT` never
creates one. The handler gives codeQ the new rule first, and a rule codeQ
refuses returns `400 CS_VALIDATION_FAILED` with codeQ's reason and changes
nothing. Then it stores the record, on the condition that the schedule is
still the one it read:

- A schedule that a `DELETE` removed meanwhile stays deleted. The `PUT`
  returns `404 CS_NOT_FOUND`, and the rule it gave codeQ is removed again.
- A schedule that another `PUT` changed meanwhile is read again, and the
  update is made on it. Of two `PUT`s at once the last one stored wins, on
  record and on codeQ.
- When the storage fails while the record is written, the `PUT` fails and
  leaves the rule it gave codeQ: the record may have been stored all the
  same. If it was not, the reconciliation puts the rule of the record back
  within a minute.

The ticks come by the new rule, the first at its next slot after the change:
the slot the old rule was waiting for is dropped. A `PUT` that leaves the
rule as it is, changing only the function, the payload, the jitter or the
overlap policy, does not move the next tick. A tick names the schedule and
nothing else, so one that is already on the queue runs the function and the
payload the schedule has when the tick is handled.

Response `200`: the `ScheduleRecord` as it is now. The change is audited as
`schedule.update`.

### 1.10 Cadence worker bindings

A `WorkerBinding` registers a Cadence domain/tasklist pair with the
Cadence poller (the `cadence` role of `cs-server`). An activity binding (the
default `kind`) maps the activity types of the task list to functions; a
workflow binding (`"kind": "workflow"`) maps its workflow types to workflow
functions, which the poller runs for each decision task. The binding also
names the codecs of activity payloads. See
[Cadence Integration](Event-Sources-Cadence-Activities) and
[Cadence Workflows](Event-Sources-Cadence-Workflows).

#### 1.10.1 Create worker binding

```
POST /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers
```

Required action: `cs:cadence:worker:create`. A name that is taken returns
`409 CS_ALREADY_EXISTS` and changes nothing; `PUT` (1.10.4) changes a
binding. Of bindings of one name created at the same time, one is stored.
The `domain` is one of the Cadence domains that the operator gives the
tenant in `cs_cadence_poller.tenant_domains`; another returns
`403 CS_AUTHZ_DENIED`, whose message names the domain, whether another
tenant has it or none does (see
[Domains](Event-Sources-Cadence-Activities#domains)).

Request body (`CreateWorkerBindingRequest`):

```json
{
  "name":         "payments-activities",
  "domain":       "payments",
  "tasklist":     "payments-activities",
  "worker_id":    "cs-payments-01",
  "kind":         "activity",
  "activity_map": {
    "SousInvokeActivity": { "function": "reconcile", "alias": "prod" }
  },
  "pollers":      { "activity": 8 },
  "limits":       { "max_inflight_tasks": 256 },
  "input_codec":  "json",
  "output_codec": "json",
  "enabled":      true
}
```

Validation (enforced by `ValidateWorker` in `internal/app/cadence`):

- `name` follows the rule of function names, `[a-z][a-z0-9_-]{2,63}`
  (spaces around it are dropped); any other name returns
  `400 CS_VALIDATION_NAME_INVALID`. A name is one segment of the path that
  deletes the resource, so a name with `/` or `%` is refused.
- `domain` is non-empty and `<= 128` chars.
- `tasklist` is non-empty and `<= 128` chars.
- `worker_id` is non-empty and `<= 128` chars. The poller names its polls
  by it.
- `kind` is `activity` (the default) or `workflow`.
- `activity_map` has at least one entry; each entry's `function` is
  non-empty and `<= 64` chars; each entry's `alias` is validated. A workflow
  binding keys it by workflow type.
- `pollers.activity` is `0..256` (defaults to 1 when zero). It is the number
  of long polls of the task list, of activity or decision tasks by kind.
- `limits.max_inflight_tasks` is `0..100000` (defaults to
  `cs_cadence_poller.limits.max_inflight_tasks_default` when zero).
- `input_codec` / `output_codec` are `json` (the default), `msgpack` or
  `raw`; any other name returns `400 CS_VALIDATION_UNSUPPORTED_CODEC`.
- `enabled` defaults to `true`; a binding with `false` is kept but not
  polled.

Response `201`: the persisted `WorkerBinding`, with its `kind` and codecs.

#### 1.10.2 List worker bindings

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers
```

Required action: `cs:cadence:worker:read`.

Query parameters: `limit` (1 to 500, 100 by default) and `cursor` (the
`next_cursor` of the page before). Any other limit, or a cursor the list did
not give, returns `400 CS_VALIDATION_FAILED`.

Response `200`: `{"items": [WorkerBinding, ...], "next_cursor": "..."}`, by
name; `next_cursor` is empty after the last page, and `items` is empty when
the namespace has no binding.

#### 1.10.3 Read worker binding

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}
```

Required action: `cs:cadence:worker:read`.

Response `200`: the `WorkerBinding`. A binding that does not exist returns
`404 CS_NOT_FOUND`.

#### 1.10.4 Update worker binding

```
PUT /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}
```

Required action: `cs:cadence:worker:update`.

The body is a `CreateWorkerBindingRequest`, validated as for a create; the
name of the path is the binding's, and a name in the body is ignored. The
settings of the body replace those of the binding: send `"enabled": false`
to pause it. Response `200`: the updated `WorkerBinding`. A binding that does
not exist returns `404 CS_NOT_FOUND`, and so does one that a `DELETE` removes
while it is updated: the binding stays deleted. A `domain` the tenant does
not own returns `403 CS_AUTHZ_DENIED`, as for a create, also for a binding
stored with it: such a binding is updated to a domain of its tenant, or
deleted.

#### 1.10.5 Delete worker binding

```
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}
```

Required action: `cs:cadence:worker:delete`.

Response `204`, without a body. A binding that does not exist returns
`404 CS_NOT_FOUND`.

### 1.11 codeQ subscription bindings

Subscription bindings turn a codeQ topic into a function trigger. The
control plane serves this API and stores the bindings; the consumers run in
the invoker. The invoker reconciles the set of enabled bindings on a refresh
interval (`cs_control.subscriptions.refresh_seconds`, 10 s by default) and,
for each binding, takes the messages of the topic and runs the bound function
once per matching message. The topic belongs to the tenant's own codeQ
queues, which are read with the token of the tenant's account (the secret
`codeq/worker`). A tenant without it has its subscriptions stored, and
nothing consumed.

The function is the worker of the topic: what it returns answers the codeQ
task. Whoever created the task reads, as its result, an object with
`activation_id`, `request_id`, `status`, `duration_ms`, `result`
(`statusCode`, `headers`, `body`) and `error`. A message that the binding's
`filter` rejects is answered `{"skipped":"filter"}`. A run that fails is
repeated when the retry policy allows it; see
[Retries and dead letters](Managing-Functions-Retries) and
[codeQ Topics](Event-Sources-codeQ-Topics).

| Operation | Method and path | Action | Success |
| --- | --- | --- | --- |
| Create | `POST .../subscriptions` | `cs:subscription:create` | `201` subscription |
| List | `GET .../subscriptions?limit=&cursor=` | `cs:subscription:read` | `200` page |
| Read | `GET .../subscriptions/{name}` | `cs:subscription:read` | `200` subscription |
| Update | `PUT .../subscriptions/{name}` | `cs:subscription:update` | `200` subscription |
| Enable | `POST .../subscriptions/{name}:enable` | `cs:subscription:update` | `200` subscription |
| Disable | `POST .../subscriptions/{name}:disable` | `cs:subscription:update` | `200` subscription |
| Delete | `DELETE .../subscriptions/{name}` | `cs:subscription:delete` | `204`, no body |

The paths start with `/v1/tenants/{tenant}/namespaces/{namespace}`. Every
change is audited, as `subscription.create`, `subscription.update`,
`subscription.enable`, `subscription.disable` or `subscription.delete`, with
the resource `subscription://{tenant}/{namespace}/{name}`.

The answer of every route but the list and the delete is the subscription
(`Subscription`):

```json
{
  "tenant":          "acme",
  "namespace":       "default",
  "name":            "order-placed-fanout",
  "topic":           "orders.placed",
  "filter":          "body.kind != \"ignored\"",
  "ref":             { "function": "fanout", "alias": "prod" },
  "mode":            "unordered",
  "max_concurrency": 8,
  "created_at_ms":   1730000000000,
  "enabled":         true
}
```

`ref` names the function the subscription runs, as in schedules. Before API
v1 was complete the field was called `function_ref`; a body that still uses
that name is refused with `400 CS_VALIDATION_FAILED`.

#### 1.11.1 Create subscription

```
POST /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions
```

Required action: `cs:subscription:create`.

Request body (`CreateSubscriptionRequest`):

```json
{
  "name":            "order-placed-fanout",
  "topic":           "orders.placed",
  "filter":          "body.kind != \"ignored\"",
  "ref":             { "function": "fanout", "alias": "prod" },
  "mode":            "unordered",
  "max_concurrency": 8
}
```

Validation:

- `name` follows the rule of function names, `[a-z][a-z0-9_-]{2,63}`
  (spaces around it are dropped); any other name returns
  `400 CS_VALIDATION_NAME_INVALID`. A name is one segment of the path that
  deletes the resource, so a name with `/` or `%` is refused.
- `topic` is non-empty and `<= 256` chars. Topics starting with `cs.` are
  reserved for the platform and return `400 CS_VALIDATION_FAILED`.
- A topic has at most one enabled subscription per tenant, because codeQ
  gives each message to one consumer. A second one returns
  `409 CS_ALREADY_EXISTS`. The storage claims the topic for the
  subscription in one conditional write, so of two subscriptions to one topic
  created at the same time, one is stored. Deleting a subscription, or moving
  it to another topic, frees its topic.
- `ref.function` is non-empty; `ref.alias`, when given, is a valid alias,
  and `ref.version` is not negative.
- `mode` is one of `ordered` (one message at a time in each invoker
  process) or `unordered` (up to `max_concurrency` messages at a time).
  Defaults to `ordered`. Neither mode guarantees a global order.
- `filter` is an expression parsed by `internal/codeq.ParseFilter`;
  an invalid filter returns `400 CS_VALIDATION_FAILED`.
- `max_concurrency` is bounded by the per-binding cap
  (`subscriptionMaxConcurrencyCap = 64`). Defaults to
  `cs_control.subscriptions.worker_pool_default` (4 when unset). An ordered
  subscription always has 1.
- Unknown fields are rejected with `400 CS_VALIDATION_FAILED`.

A name that a subscription of the namespace already has is
`409 CS_ALREADY_EXISTS`, and nothing changes: the update (section 1.11.4)
changes a subscription and keeps its state and time of creation. Of
subscriptions of one name created at the same time, one is stored, and the
topic each of the others asked for stays free.

Response `201`: the subscription.

#### 1.11.2 List subscriptions

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions?limit=100&cursor=
```

Required action: `cs:subscription:read`.

The subscriptions come in the order of their names, a page at a time.
`limit` is the most a page holds, from 1 to 500 (100 when not given).
`cursor` is the `next_cursor` of the page before, an opaque string; without
it the list starts at the first page. A `limit` or `cursor` that the list
cannot read returns `400 CS_VALIDATION_FAILED` naming the parameter.

Response `200` (`SubscriptionList`, which is `api.List[api.Subscription]`):

```json
{ "items": [ /* Subscription[] */ ], "next_cursor": "djE6b3JkZXJz" }
```

`next_cursor` is empty after the last page, and `items` is empty when the
namespace has no subscriptions.

#### 1.11.3 Read subscription

```
GET /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}
```

Required action: `cs:subscription:read`. Returns the subscription. A
subscription that does not exist returns `404 CS_NOT_FOUND`.

#### 1.11.4 Update subscription

```
PUT /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}
```

Required action: `cs:subscription:update`.

Request body (`UpdateSubscriptionRequest`):

```json
{
  "topic":           "orders.placed",
  "filter":          "",
  "ref":             { "function": "fanout-v2", "alias": "prod" },
  "mode":            "unordered",
  "max_concurrency": 4
}
```

The body replaces the topic, filter, mode, function and concurrency of the
subscription, validated as on create; a field left out takes its default
(no filter, `ordered`). The name, `created_at_ms` and `enabled` stay. A
subscription that does not exist returns `404 CS_NOT_FOUND`. A new topic is
claimed as on create: one that another enabled subscription consumes returns
`409 CS_ALREADY_EXISTS` and changes nothing, and the topic the
subscription leaves is free for others at once.

The record is written on the condition that the subscription is still the
one the update read. A subscription that a `DELETE` removed meanwhile stays
deleted: the update returns `404 CS_NOT_FOUND` and holds no topic. One that
another change crossed is read again, and the update is made on it. Only
when several changes of one subscription cross at the same time may a topic
that they claimed stay taken, for a minute at most. A `DELETE`, or an update
that moves the subscription, frees the topic it leaves only if the
subscription it removed or moved still holds it: a subscription of the same
name created again on that topic, or moved back to it, at the same moment
keeps the topic, and no other subscription can take it.

The invoker restarts the consumer with the new settings at its next
refresh. The consumer that stops answers the message in hand first, so a
message sent just before the update may still reach the old function.

Response `200`: the subscription as it is now.

#### 1.11.5 Enable and disable subscription

```
POST /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}:disable
POST /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}:enable
```

Required action: `cs:subscription:update`. Neither takes a body.

`:disable` sets `enabled` to false. The invoker stops the consumer at its
next refresh, after the message in hand is answered, and from then on the
function runs for no message; the messages wait on the topic. `:enable` sets
`enabled` to true, and the consumer starts at the next refresh and takes the
messages that waited.

A disabled subscription keeps its settings but not its topic: a minute after
it was disabled, another subscription may take the topic. `:enable` claims
the topic again, and returns `409 CS_ALREADY_EXISTS` and leaves the
subscription disabled when another one holds it. A subscription that is
already in the state asked for is answered as it is, with nothing written or
audited. A subscription that does not exist returns `404 CS_NOT_FOUND`, and
so does one that a `DELETE` removes while it is enabled or disabled: it stays
deleted.

Response `200`: the subscription as it is now.

#### 1.11.6 Delete subscription

```
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}
```

Required action: `cs:subscription:delete`.

Response `204`, with no body. The topic is freed, and the invoker stops the
consumer at its next refresh. A subscription that does not exist returns
`404 CS_NOT_FOUND`.

### 1.12 Egress policy

The per-tenant egress allowlist constrains runtime HTTP fetches. The shape
mirrors `internal/runtime/egress.Policy`; the wire definition lives in
`internal/domain/egress.go`. See [Security](Operators-Security) for semantics.

#### 1.12.1 Get egress policy

```
GET /v1/tenants/{tenant}/egress-policy
```

Required action: `cs:egress:policy:read`.

The answer is the policy that applies to the tenant's functions, with
`configured`, which says whether the tenant has a policy of its own.

Response `200` (configured tenant):

```json
{
  "allowed_hosts": ["api.partner.com", "*.example.com"],
  "allowed_cidrs": ["203.0.113.0/24"],
  "denied_hosts":  ["abuse.example.com"],
  "default_deny":  true,
  "updated_at_ms": 1731600000000,
  "configured":    true
}
```

Response `200` (tenant with no policy):

```json
{ "default_deny": false, "configured": false }
```

A tenant without a policy has no tenant-level limit: its functions reach the
hosts their manifests list in `http.allowHosts`, and the block of private
addresses still applies. The empty policy with `default_deny: false` limits
exactly that much, which is why it is the answer. To deny what a tenant did
not allow, put a policy with `default_deny: true`.

#### 1.12.2 Put egress policy

```
PUT /v1/tenants/{tenant}/egress-policy
```

Required action: `cs:egress:policy:write`.

Request body: the same shape as the GET response. The server sets
`updated_at_ms` and `configured` and ignores them in the request, so the
answer of a GET can be changed and put back. The response is the stored
policy, with `configured: true`. Validation rules (enforced by
`internal/runtime/egress.Validate`):

- Each `allowed_hosts` / `denied_hosts` entry is either a hostname or a
  leading-`*.` wildcard; mid-label wildcards (`foo.*.example.com`) and
  bare `*` are rejected.
- Each `allowed_cidrs` entry parses with `net.ParseCIDR` or as a bare
  IP literal.
- A host cannot appear in both `allowed_hosts` and `denied_hosts`.
- The private-IP block from the security model still applies at invoke
  time; CIDRs overlapping the blocked ranges parse successfully here
  but are rejected by the runtime when used.

Response `200`: the persisted policy, including the server-stamped
`updated_at_ms`.

### 1.13 Signing keys

Tenant-scoped Ed25519 keys verify the `X-CS-Signature` header at publish
time. The handlers live in `internal/roles/control/signing_keys.go`. Only the
public half is retained by the control plane; the private bytes are
returned exactly once on rotate.

#### 1.13.1 Rotate signing key

```
POST /v1/tenants/{tenant}/signing-keys/rotate
```

Required action: `cs:tenant:signing-key:rotate`.

The handler generates a fresh Ed25519 keypair, stores the public half as the
tenant's active key, and returns the private half once. From then on only the
new key signs publishes. The previous public key is kept, and the versions it
signed keep running until the tenant revokes it (section 1.13.3). The
rotation ignores an `Idempotency-Key`: its answer holds the private key, which
the control plane never stores, so each request makes a new key.

Response `200`:

```json
{
  "kid":           "kid_a1b2c3d4e5f6",
  "algorithm":     "ed25519",
  "public_key":    "<base64 32 bytes>",
  "private_key":   "<base64 64 bytes>",
  "created_at_ms": 1731600000000
}
```

The caller MUST persist `private_key` before discarding the response;
the control plane never returns the private bytes again.

#### 1.13.2 Get active signing key

```
GET /v1/tenants/{tenant}/signing-keys/active
```

Required action: `cs:tenant:signing-key:read`.

Response `200`:

```json
{
  "kid":           "kid_a1b2c3d4e5f6",
  "algorithm":     "ed25519",
  "public_key":    "<base64 32 bytes>",
  "created_at_ms": 1731600000000
}
```

Response `404 CS_SIGNATURE_KEY_NOT_FOUND` when the tenant has never
rotated. An active key that the tenant revoked carries `revoked_at_ms`, and
signs nothing until the tenant rotates.

#### 1.13.3 Revoke signing key

```
POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke
```

Required action: `cs:tenant:signing-key:revoke`.

Revokes the key `kid` of the tenant for good, whether it is the active key or
one a rotation replaced. A rotation keeps the replaced key so that the versions
it signed go on running; a key that leaked must not, and revoking it stops
them: every version it signed fails the verification the invoker runs before
it runs the code, with `CS_SIGNATURE_INVALID` (a caller that waits gets
`400 CS_SIGNATURE_INVALID`, and queued work fails with it), and a publish
signed with it is refused with `400 CS_SIGNATURE_INVALID`. A revoked active key
stays the active key, revoked, until the tenant rotates; publish those
versions again, signed with the new key. Revoking a revoked key changes
nothing and keeps the time of its first revocation. The first revocation emits
the audit event `tenant.signing_key.revoke`.

Response `200`: the public half of the key, with the time of its revocation.

```json
{
  "kid":           "kid_a1b2c3d4e5f6",
  "algorithm":     "ed25519",
  "public_key":    "<base64 32 bytes>",
  "created_at_ms": 1731600000000,
  "revoked_at_ms": 1731700000000
}
```

A key the tenant never had is `404 CS_NOT_FOUND`; a `kid` that is not 1 to 64
letters, digits, `-` and `_` is `400 CS_VALIDATION_FAILED`.

### 1.14 Audit history

```
GET /v1/tenants/{tenant}/audit
```

Returns a tenant's audit events, which `internal/audit.Recorder` keeps in
CefasDB, newest first, a page at a time as section 3.2 describes. Required
action: `cs:audit:read`.

Following `next_cursor` reaches every event the history keeps, which is
each one for `cs_control.limits.activation_ttl_seconds`: no event between
`since` and now is left out. A page looks at no more than
`plugins.audit.history_limit` stored events (default 1000) to find the ones
the filters select, so it can hold fewer than `limit` and still have a
`next_cursor`. A stored event that cannot be decoded is left out, and the
server logs it.

Query parameters:

| Param    | Type    | Default | Notes                                                |
|----------|---------|---------|------------------------------------------------------|
| `since`  | int64   | 0       | UNIX millis; events before it are not read. Anything but a number from 0 on is `400 CS_VALIDATION_FAILED`. |
| `actor`  | string  | (any)   | Filter by principal `sub`.                           |
| `action` | string  | (any)   | Filter by event `action` (e.g. `function.publish`).  |
| `limit`  | int     | 100     | 1 to 500, section 3.2.                               |
| `cursor` | string  | (none)  | The `next_cursor` of the page before, section 3.2.   |

Response `200` (`api.List[api.AuditEvent]`):

```json
{
  "items": [
    {
      "schema_version": "1",
      "event_id":   "evt_6f0c...",
      "ts":         "2024-11-14T16:00:00Z",
      "tenant":     "t_abc123",
      "actor":      "u_alice",
      "action":     "function.publish",
      "resource":   "fn://t_abc123/payments/reconcile@v17",
      "outcome":    "success",
      "request_id": "req_01h7c...",
      "detail":     { "sha256": "...", "alias": "prod" }
    }
  ],
  "next_cursor": "djE6MDkyMjMzNzA..."
}
```

This answer used to be `{"events": [...]}`: the latest `limit` matches,
oldest first, with the events between `since` and them left out, and an
invalid `since` or `limit` was ignored.

See [ledgerDB Audit](Enabled-Services-ledgerDB-Audit) for the persistence backend and
durability story.

### 1.15 Authentication

Two endpoints serve a client that logs in, such as `cs auth login` (see
[CLI](Developers-CLI)): the first says where to get a token, the second
says how the installation reads one. Neither is scoped to a tenant. The
handlers live in `internal/roles/control/auth.go`; the wire types are
`api.LoginInfo` and `api.Whoami`, in `api/auth.go`.

#### 1.15.1 Identity provider

```
GET /v1/auth/provider
```

Returns what a client needs to obtain a token that this installation
accepts. No authentication is required: everything in the answer is public,
and the issuer is written in every token.

Response `200` (the local stack):

```json
{
  "provider":  "tikti",
  "issuer":    "http://127.0.0.1:18081",
  "token_url": "http://127.0.0.1:18081/v1/oauth2/token",
  "audience":  "sous"
}
```

| Field       | Notes                                                        |
|-------------|--------------------------------------------------------------|
| `provider`  | The authentication driver, `plugins.authn.driver`.           |
| `issuer`    | `plugins.authn.tikti.issuer_url` without a trailing slash; the `iss` of the tokens the installation accepts. |
| `token_url` | `issuer` plus `/v1/oauth2/token`: where Tikti exchanges an API key for access tokens (OAuth 2.0 `client_credentials`). |
| `audience`  | `plugins.authn.tikti.audience`: the Tikti client the tokens must be issued for. |

#### 1.15.2 Who am I

```
GET /v1/auth/whoami
```

Returns how the installation reads the bearer token of the request: whose
it is, its tenant, and what it may do. A bearer token is required. Required
action: none — every token that the installation accepts gets an answer,
whatever its scopes. A client calls it to confirm that a login worked and
to learn the tenant of its token.

Response `200`:

```json
{
  "sub":        "apikey:ak_x7k2mqp4wnd5rtv3hjlc",
  "tenant":     "acme-dev",
  "roles":      ["cs:function:create", "cs:function:read"],
  "expires_at": 1797559819
}
```

| Field        | Notes                                                       |
|--------------|-------------------------------------------------------------|
| `sub`        | Subject of the token. For a token of a Tikti API key it is `apikey:<key id>`. |
| `tenant`     | Tenant of the token.                                        |
| `roles`      | The actions and roles the token grants; `[]` when it grants none. |
| `expires_at` | When the token expires, in UNIX seconds.                    |

Without a token that the installation accepts the response is `401` with
the error envelope of section 3.1: `CS_AUTHN_MISSING_TOKEN` when the
request carries no bearer token, `CS_AUTHN_INVALID_TOKEN` when the token is
not valid for this installation, and `CS_AUTHN_EXPIRED_TOKEN` when it has
expired. See [Tikti IAM](Enabled-Services-Tikti-IAM) for the checks.

---

## 2. HTTP gateway

The gateway is a single-route, admission-controlled invocation surface. It
listens on `cs_http_gateway.http.addr` (configurable) and exists so that
the control plane never sits on the hot path of customer requests. The
middleware stack:

1. `middleware.Recoverer`.
2. `observability.RequestIDMiddleware`.
3. `Metrics.Middleware("gateway")` — counts and times the request.
4. `authz.AuthnMiddleware(authnProvider)` — Tikti bearer validation.
5. `ownTenantMiddleware` — refuses callers of other tenants.
6. `rateLimitMiddleware(newRateLimiter(...))` — per-tenant token bucket.

The handler then authorizes the caller for the function, and applies
`idempotencyMiddleware(s.idemStore, 0, hold)` for `Idempotency-Key`
deduplication, where `hold` is the function's timeout plus
`idempotencyHoldGrace`.

### 2.1 Synchronous invoke

```
POST /v1/web/{tenant}/{namespace}/{function}/{ref}
POST /v1/web/{tenant}/{namespace}/{function}/{ref}/*
```

Triggers a synchronous invocation and returns the function's response.
The trailing path catch-all is preserved verbatim in the `event.rawPath`
field so handlers can implement path-based routing without a separate
router. Required action: `cs:function:invoke:http`. The version's
`config.authz.invoke_http_roles` must intersect with the principal's
role-set or the response is `403 CS_AUTHZ_ROLE_MISSING`.

Path parameters:

| Param        | Notes                                                     |
|--------------|-----------------------------------------------------------|
| `tenant`     | Must match the principal's tenant claim.                  |
| `namespace`  | Validated against the namespace pattern.                  |
| `function`   | Validated against the function pattern.                   |
| `ref`        | Either an alias (matches the alias pattern) or a positive integer version. Integers win when both parse. |

Request body: arbitrary bytes (up to
`cs_http_gateway.limits.max_body_bytes`, default 6 MiB). The body is
base64-encoded into the event envelope as `event.body`, with
`event.isBase64Encoded == true`.

Request headers honored by the gateway:

| Header                    | Effect                                                              |
|---------------------------|---------------------------------------------------------------------|
| `Authorization`           | Bearer token; required.                                             |
| `Idempotency-Key`         | `[A-Za-z0-9_-]{8,128}`; opts the request into dedup (see 2.2).       |
| `traceparent`             | Reaches the function in `event.headers` and as `ctx.trigger.source.traceparent`. |
| `X-CS-Parent-Activation`  | Set by the runtime egress shim on function-to-function calls to the hosts named in `cs_invoker_pool.parent_activation_hosts`; recorded as `trigger.source.parent_activation_id` so the activation tree wire correctly. |

Limit checks (defaults from `internal/limits`):

| Check                | Limit                                | Code                       |
|----------------------|--------------------------------------|----------------------------|
| Query string length  | `cs_http_gateway.limits.max_query_bytes` (default 16 KiB) | `CS_VALIDATION_FAILED`     |
| Headers size         | `cs_http_gateway.limits.max_header_bytes` (default 64 KiB) | `CS_VALIDATION_FAILED`     |
| Body size            | `cs_http_gateway.limits.max_body_bytes` (default 6 MiB)   | `CS_BODY_TOO_LARGE`        |
| Per-tenant RPS       | `cs_http_gateway.rate_limits.tenant_rps`                  | `CS_RATE_LIMITED` + `Retry-After` header |
| Per-function RPS     | `cs_http_gateway.rate_limits.function_rps` (default 0, none) | `CS_RATE_LIMITED` + `Retry-After` header |

The gateway resolves the version (`ResolveVersion(ref)`), reads the
version metadata to obtain the timeout and authz roles, and builds an
`InvocationRequest` whose deadline is the version's `timeout_ms` from now.
It hands the request straight to an invoker: a function call when the
`invoker` role is in the same process, `POST /internal/v1/invoke` on the
invoker's listener otherwise. Nothing is published to codeQ, and nobody polls
the database for a result. The invoker answers after the function returned
and the final state of the activation and its log were stored in one write.
The activation ID is deterministic when an
`Idempotency-Key` is supplied (a UUID v5 of caller, function, key and
request, see section 2.2) and a fresh UUID v4 otherwise.

The invoker admits the call or refuses it at once. When its own limit
(`cs_invoker_pool.workers.max_inflight`) is reached, the answer is
`429 CS_CONCURRENCY_LIMIT`. When the tenant already runs its share of
invocations (64 at once by default), the answer is
`429 CS_TENANT_INFLIGHT_LIMIT`. Both carry `Retry-After: 1`, and nothing ran,
so the client may repeat the request. The function's own `max_concurrency`
does not refuse a call: the call waits in line for the function until its
deadline, and only when the deadline comes first is it answered
`429 CS_CONCURRENCY_LIMIT`, without having run.

When the client disconnects, the function is interrupted and the activation
is recorded with the status `error`; the cs-js runtime records the error type
`Canceled`. A request that carries an `Idempotency-Key` is the exception: it
runs to its end and its answer is stored for the client that asks again
(section 2.2). A function that reaches its timeout ends with the status
`timeout` and the error type `Timeout`. Sous never retries a call through the
gateway.

Response: the function's `FunctionResponse` rendered as HTTP. The
gateway copies `result.headers` onto the response, writes
`result.statusCode`, and decodes `result.body` (base64 when
`isBase64Encoded == true`, raw bytes otherwise). Functions are expected
to follow the AWS Lambda HTTPv2 contract:

```json
{
  "statusCode":      200,
  "headers":         { "content-type": "application/json" },
  "body":            "{\"ok\": true}",
  "isBase64Encoded": false
}
```

The gateway adds `X-CS-Answer-From: function` to every answer that a
function returned, and replaces any value the function gave that header. Its
own errors never carry it, so a function's body that looks like the error
envelope is not taken for one of them.

Errors of the gateway surface as the `CS_*` envelope, without that header:

| Status | Code                           | When                                                        |
|--------|--------------------------------|-------------------------------------------------------------|
| 400    | `CS_VALIDATION_FAILED`         | Query/header oversize.                                      |
| 401    | `CS_AUTHN_MISSING_TOKEN`       | No bearer token.                                            |
| 401    | `CS_AUTHN_INVALID_TOKEN`       | The token is not valid for this installation.               |
| 401    | `CS_AUTHN_EXPIRED_TOKEN`       | The token has expired.                                      |
| 403    | `CS_AUTHZ_DENIED`              | Missing `cs:function:invoke:http`.                          |
| 403    | `CS_AUTHZ_ROLE_MISSING`        | The caller holds none of the version's `invoke_http_roles`. |
| 403    | `CS_AUTHZ_RESOURCE_MISMATCH`   | Principal tenant != URL tenant.                             |
| 404    | `CS_NOT_FOUND`                 | The function, the alias or the version of `ref` does not exist. |
| 409    | `CS_IDEMPOTENCY_CONFLICT`      | Key reused with a different body fingerprint, or the same request is still running; the latter carries `Retry-After: 1`. |
| 413    | `CS_BODY_TOO_LARGE`            | Body exceeds `max_body_bytes`.                              |
| 429    | `CS_RATE_LIMITED`              | Tenant token bucket empty; carries `Retry-After`.           |
| 429    | `CS_TENANT_INFLIGHT_LIMIT`     | The tenant's share of the invoker is in use; `Retry-After: 1`. |
| 429    | `CS_CONCURRENCY_LIMIT`         | The invoker is at `max_inflight`, or the function ran `max_concurrency` times until the deadline; `Retry-After: 1`. |
| 504    | `CS_RUNTIME_TIMEOUT`           | The function reached its timeout (status `timeout`). |
| 500    | `CS_RUNTIME_MEMORY_LIMIT`      | The function held more than its version's `memory_mb` (error type `MemoryLimitExceeded`). |
| 500    | `CS_RUNTIME_EXCEPTION`         | The function failed in any other way, or returned no result. |
| 503    | `CS_INVOKER_UNAVAILABLE`       | The gateway runs without the `invoker` role and could not reach the invoker at `cs_invoker_pool.url`, or the invoker could not start a process for the function. |
| 5xx    | `CS_STORAGE_*`                 | The activation could not be recorded; the caller gets the storage error, not the function's answer. |

See [HTTP](Event-Sources-HTTP) for the end-to-end flow.

### 2.2 Idempotency contract

When the request carries `Idempotency-Key` and the caller may invoke the
function, the gateway:

1. Validates the key against `^[A-Za-z0-9_-]{8,128}$`. Bad keys return
   `400 CS_VALIDATION_FAILED`.
2. Computes a SHA-256 fingerprint of the method, path, query string and body.
3. Starts the request under a record for the caller, namespace, function,
   ref and key in CefasDB, which all gateway replicas share. Different
   callers can use the same key. The start is one conditional write: of the
   requests with the key that arrive at once, at any replica, exactly one
   runs the function, and its run holds the record.
4. When the record holds an answer and the fingerprint is the same: replays
   the terminal response verbatim and stamps `X-CS-Idempotency-Replay: 1`.
5. When the fingerprint differs: returns `409 CS_IDEMPOTENCY_CONFLICT`
   without re-executing.
6. When another run of the same request holds the record: returns
   `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After: 1`, without running the
   function. Repeated after the run answered, the request gets that answer.
7. Otherwise: runs the request, captures the terminal status, headers, and
   body, and commits them when the function ran and the status is below 500.
   Only what the function answered is stored. A request that was refused
   before the function ran (`429`, `400`) gives the record up, so repeating
   it runs the function; so does a function that failed with a status of 500
   or above, whose activation keeps the outcome.

A run holds the record until its function's deadline plus 30 seconds
(`idempotencyHoldGrace`). A run whose outcome the gateway does not know, such
as one where the invoker did not answer (`503 CS_INVOKER_UNAVAILABLE`), keeps
holding it until then, and so does the run of a gateway that stopped: the
function may still run, and a retry before that time is told to come back.
After it, the retry runs under the same activation ID and the invoker answers
from the activation's record if the first run left one.

Records expire after `defaultIdempotencyTTL` (1 h), and never before the hold
of their run ends. Per-request correlation headers (`X-Request-Id`,
`X-CS-Idempotency-Replay`) are stripped from the cached headers before replay.

The record and the fingerprint also determine the `activation_id`, so a repeated
request always asks for the same activation. While that activation is stored,
the invoker answers with its result instead of running the function again. This
holds after the record expired, and also when the function failed. Use a new
key to run an identical request again.

A request with an `Idempotency-Key` is not interrupted when its client
disconnects. The function runs to its end and the answer is stored, so the
client that asks again with the same key gets the answer of that one run.

### 2.3 Health and metrics

```
GET /healthz
GET /readyz
GET /metrics
```

Same contract as the control plane: `/healthz` always returns
`200 {"status": "ok"}`; `/readyz` returns `200 {"status": "ready"}` only
when CefasDB and codeQ accept the installation's credentials; `/metrics`
serves the Prometheus exposition format, with the same measurements as every
other listener of the process. None of these endpoints require
authentication. The gateway also serves the OpenAPI document,
`GET /v1/openapi.json` and `GET /v1/openapi.yaml`, without a token, as
the control plane does.

---

## 3. Common contracts

### 3.1 Error envelope

Every error response across both surfaces shares this structure
(`api.ErrorEnvelope`):

```json
{
  "error": {
    "code":       "CS_VALIDATION_FAILED",
    "message":    "colour: is not a field of this request",
    "request_id": "req_01h7c...",
    "details":    [ { "field": "colour", "message": "is not a field of this request" } ]
  }
}
```

`details` is there when the request is invalid because of some of its
fields, and left out otherwise. Each names a field by its path in the
request (`name`, `config.timeout_ms`, `draft_id`, `Idempotency-Key`...) and
what is wrong with it. A body that is not JSON, a field the request does not
have, a value of the wrong type or out of range, and a name that breaks its
rule are answered this way. A JSON body larger than 32 MiB is
`413 CS_BODY_TOO_LARGE`; it is not read in part.

A few endpoints extend the envelope with structured fields when the code
is well-known. The current extensions are:

- `CS_WORKFLOW_NON_DETERMINISTIC` adds `error.violations[]` (see 1.4).

The status of an answer comes from the code of its error, never from the text
of a message: `StatusCode` in `internal/httpx/errors.go` maps each code to its
status, and the full catalogue is at
[Reference: Error Codes](Reference-Error-Codes). In brief:

| Status | When |
|--------|------|
| 400 | The request is invalid: `CS_VALIDATION_*`, `CS_SIGNATURE_MISSING`, `CS_SIGNATURE_INVALID`, `CS_RUNTIME_UNSUPPORTED`. |
| 401 | No token, or one the installation does not accept: `CS_AUTHN_*`. |
| 403 | The token may not do this: `CS_AUTHZ_*`, `CS_EGRESS_DENIED`. |
| 404 | `CS_NOT_FOUND`: a record the request names, or a path no route has. |
| 405 | `CS_METHOD_NOT_ALLOWED`: the routes of the path do not serve the method; `Allow` lists the ones they serve. |
| 409 | `CS_ALREADY_EXISTS`: another record holds the place of the one to create. `CS_IDEMPOTENCY_CONFLICT`: an `Idempotency-Key` used with another request, or in progress (with `Retry-After`). |
| 413 | `CS_BODY_TOO_LARGE`, `CS_BUNDLE_TOO_LARGE`. |
| 429 | A limit, with `Retry-After`: `CS_RATE_LIMITED`, `CS_TENANT_INFLIGHT_LIMIT`, `CS_CONCURRENCY_LIMIT`. |
| 500 | `CS_INTERNAL`, and the failures of storage, codeQ or a function that carry their own code. |
| 503 | Something Sous depends on is out of reach: `CS_STORAGE_UNAVAILABLE`, `CS_CODEQ_UNAVAILABLE`, `CS_IDENTITY_UNAVAILABLE`, `CS_INVOKER_UNAVAILABLE`, `CS_SECRET_UNAVAILABLE`. |
| 504 | `CS_RUNTIME_TIMEOUT`: a function a caller waits for did not end by its deadline. |

A delete answers `204 No Content`, without a body.

### 3.2 Pagination model

Every list of the control plane pages in one way: the functions and the
namespaces of section 1.2, the versions of section 1.4, the aliases of
section 1.6, the activations of section 1.8.4, the schedules of section 1.9
and the audit history of section 1.14.

- `limit` is the most items a page holds, 1 to 500, and 100 when it is
  absent. Any other value is `400 CS_VALIDATION_FAILED`.
- `cursor` is absent for the first page, and the `next_cursor` of the page
  before for the next ones. It is opaque: a client sends it back as it came.
  One that the list did not give, such as a cursor of another namespace, is
  `400 CS_VALIDATION_FAILED`.
- The answer is `api.List[T]`, `{"items": [...], "next_cursor": "..."}`.
  `items` is never `null`. `next_cursor` is empty after the last page.

Following the cursors walks every item once, in the order of the list. A
list that filters (activations, audit history) looks at a bounded number of
stored records for each page, so a page can hold fewer items than `limit`,
or none, and still have a `next_cursor`: a client follows the cursors until
one is empty. Items created while a client walks a list appear if they sort
after the cursor.

The activation log (section 1.8.2) keeps its own `cursor`, a line offset.

### 3.3 Idempotency headers

Every `POST` and `PUT` of the control plane, `:invoke` included, takes an
`Idempotency-Key` (`^[A-Za-z0-9_-]{8,128}$`), with the semantics of the
gateway (section 2.2), over the same records in CefasDB and the same
conditional start:

- The same request again with the key, by the same caller (the tenant of the
  path and the subject of the token) to the same method and path, gets the
  stored answer, marked with `X-CS-Idempotency-Replay: 1`, and nothing runs.
- Another request with the key (another body or query) is
  `409 CS_IDEMPOTENCY_CONFLICT`.
- The same request while the first one runs, at any replica, is
  `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After: 1`. A run holds its key for
  the write timeout of the server plus 30 seconds, and a synchronous `:invoke`
  for the longest a function may run besides.
- Only a successful answer (2xx) is stored, for 24 hours. Any other answer lets
  the key go, so that the request repeated with it runs again: an error says
  that nothing took effect, or that the request may be repeated.

An `:invoke` with a key runs as the activation the key names, as at the
gateway, so every attempt of one call is one activation: when the queue
refused an async attempt, its retry queues the same activation again, and the
invoker runs it once however many times it is delivered.

The rotation of a signing key ignores the key: its answer holds the private
key, which the control plane never stores. A key of the wrong form is
`400 CS_VALIDATION_FAILED`. Requests without a key run as before.

`X-Request-Id` is not an idempotency header. Both surfaces take the value a
client sends, or make one up, return it in the response header of the same
name and put it in the `request_id` of an error envelope. Send one to
correlate a request with the server's logs.

### 3.4 Versioning policy

The `/v1` prefix is the major version. The Sous platform treats `/v1` as
an additive contract: new fields may be appended to request and response
bodies; new endpoints may be added under the same prefix; new error codes
may appear; existing fields and codes will not be repurposed.
Backward-incompatible changes ship under a new prefix (`/v2`) with a
deprecation window for `/v1`. The migration playbook for operators is
[Operators: Migrations](Operators-Migrations). See [Roadmap](Reference-Roadmap)
for upcoming endpoint additions.

Schema-level evolution (manifest, invoke envelope, result envelope) is
governed by the JSON Schema documents at
[Reference: Schemas](Reference-Schemas) — every wire schema in this
document links to a canonical `$id`.

### 3.5 Related references

The endpoints documented here are consumed and produced by:

- [CLI](Developers-CLI) — the `cs` binary, the reference REST client.
- [Programming Model: Functions, lifecycle](Programming-Model-Functions#lifecycle-draft-version-alias) — the
  state transitions that lifecycle endpoints implement.
- [Programming Model: Functions, the activation](Programming-Model-Functions#the-activation-the-durable-record)
  — what happens after the gateway accepts an invoke.
- [HTTP](Event-Sources-HTTP) — sequence diagrams for the
  end-to-end synchronous path.
- [Schedule](Event-Sources-Schedule),
  [Cadence Activities](Event-Sources-Cadence-Activities),
  and [codeQ Topics](Event-Sources-codeQ-Topics) — the trigger surfaces whose
  bindings live behind the control-plane endpoints in 1.9–1.11.
- [Retries and dead letters](Managing-Functions-Retries) — what happens to
  queued work when a function fails.
- [Security](Operators-Security) — the signature and egress contracts at
  1.12–1.13.
- [Observability](Operators-Observability) — the request-ID, audit, and metrics
  contracts.
- [Capacity and Limits](Operators-Capacity-and-Limits) — the numeric ceilings
  applied at every endpoint.
- [Error Codes](Reference-Error-Codes) — the typed error catalogue.
