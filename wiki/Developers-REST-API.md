# Developers: REST API

Sous has two HTTP APIs, both JSON and both under `/v1`:

- The **control plane** publishes and manages functions, their triggers and their records. [Section 1](#1-control-plane) lists its routes.
- The **HTTP gateway** runs a function for each request it receives and returns the function's response. [Section 2](#2-http-gateway) describes it.

They are two roles of the same server, `cs-server`, each on its own port. Start with [Call the API](#call-the-api), then find your route in the [route index](#route-index). To call the API from Go, Python, TypeScript or another language with an SDK, see [Clients](Developers-Clients).

## Call the API

### Base URL

| API | Setting | Local stack |
|---|---|---|
| Control plane | `cs_control.http.addr` (default `:8080`) | `http://localhost:8080` |
| HTTP gateway | `cs_http_gateway.http.addr` | `http://localhost:8081` |

This request asks the control plane who you are. It is a good first call, because it needs a valid token and no permission:

```bash
curl -H "Authorization: Bearer $(cs auth token)" http://localhost:8080/v1/auth/whoami
```

### Authentication and permissions

Send `Authorization: Bearer <token>`, with an access token that Tikti issued. `cs auth token` prints the token of your session. A client gets its own as [section 1.15.1](#1151-identity-provider) shows.

These routes need no token: `/healthz`, `/readyz`, `/metrics`, `GET /v1/openapi.json`, `GET /v1/openapi.yaml`, `GET /v1/info` and `GET /v1/auth/provider`.

Every other route makes three checks, and any of them can fail:

| Check | Error |
|---|---|
| The token is present and valid | `401 CS_AUTHN_MISSING_TOKEN`, `401 CS_AUTHN_INVALID_TOKEN` or `401 CS_AUTHN_EXPIRED_TOKEN` |
| The token's tenant is the `{tenant}` of the path | `403 CS_AUTHZ_RESOURCE_MISMATCH` |
| The token grants the route's **action**, such as `cs:function:publish` | `403 CS_AUTHZ_DENIED` |

`GET /v1/auth/whoami` makes only the first check. The two routes that run a function also check the version's role allowlist. The entries below do not repeat these errors. [Tikti IAM](Enabled-Services-Tikti-IAM) explains tokens, tenants and actions.

### Names in paths

| Name | Pattern |
|---|---|
| `tenant` | `[a-z][a-z0-9-]{1,62}`, or `t_[a-z0-9]{6,32}` |
| `namespace` | `[a-z][a-z0-9_-]{2,63}` |
| `function`, `name` | `[a-z][a-z0-9_-]{2,63}` |
| `alias` | `[a-z][a-z0-9_-]{1,31}` |
| `version` | Positive int64 |
| `activation_id` | UUID, v4 or v5: see [section 1.8](#18-activations) |
| `draft_id` | `drf_` and 32 hex characters |

The tenant ID is the `tid` that the identity provider gives the tenant. The `t_` form is accepted for existing data.

A create refuses a name that breaks its pattern with `400 CS_VALIDATION_NAME_INVALID`.

### Errors, lists and retries

These rules hold for every route:

- **Errors** have one JSON envelope with a stable `code`. Branch on the code, not on the message. See [section 3.1](#31-error-envelope).
- **Lists** return pages. Follow `next_cursor` until it is empty. See [section 3.2](#32-pagination-model).
- **Safe retries:** send an `Idempotency-Key` with a `POST` or `PUT`, and repeating the request does not repeat its effect. See [section 3.3](#33-idempotency-headers) for the control plane and [section 2.2](#22-idempotency-contract) for the gateway.
- **Request IDs:** each response carries `X-Request-Id`. Quote it when you report a problem.

### Limits

| Limit | Applies to | Error |
|---|---|---|
| Request rate per tenant: `cs_http_gateway.rate_limits.tenant_rps` (default 200 per second) | The gateway and `:invoke` | `429 CS_RATE_LIMITED` |
| Request rate per function: `cs_http_gateway.rate_limits.function_rps` (default 0, no limit) | The gateway and `:invoke` | `429 CS_RATE_LIMITED` |
| Room to run the function | Synchronous calls | `429 CS_TENANT_INFLIGHT_LIMIT`, `429 CS_CONCURRENCY_LIMIT` |
| JSON body: 32 MiB | The control plane | `413 CS_BODY_TOO_LARGE` |
| Bundle size: `cs_control.limits.max_bundle_bytes` (default 16 MiB) | Draft upload, publish | `413 CS_BUNDLE_TOO_LARGE` |
| Request body: `cs_http_gateway.limits.max_body_bytes` (default 6 MiB) | The gateway | `413 CS_BODY_TOO_LARGE` |

Each `429` has a `Retry-After` header in whole seconds. The message of `CS_RATE_LIMITED` says which rate you exceeded: `tenant rate limit exceeded` or `function rate limit exceeded`. The control plane does not limit the rate of its other routes.

A result or a log over its limit is truncated and does not fail the call: see [section 1.8](#18-activations). [Capacity and Limits](Operators-Capacity-and-Limits) lists every limit.

### Machine-readable contract

Both APIs serve the OpenAPI document of this page, without a token: `GET /v1/openapi.json` and `GET /v1/openapi.yaml`. Its source is `api/openapi/openapi.yaml`.

The Go package `github.com/osvaldoandrade/sous/api` has the same contract as types: one for each request and response body, `api.ErrorCode` for the error codes and `api.List` for a page of a list. It depends on the standard library only.

## Route index

`{ns}` stands for `/v1/tenants/{tenant}/namespaces/{namespace}`, and `{fn}` for `{ns}/functions/{name}`.

| Method and path | Action | Section |
|---|---|---|
| **Functions** | | |
| `POST {ns}/functions` | `cs:function:create` | [1.2.1](#121-create-function) |
| `GET {fn}` | `cs:function:read` | [1.2.2](#122-read-function) |
| `DELETE {fn}` | `cs:function:delete` | [1.2.3](#123-delete-function) |
| `GET {ns}/functions` | `cs:function:read` | [1.2.4](#124-list-functions) |
| `GET /v1/tenants/{tenant}/namespaces` | `cs:function:read` | [1.2.5](#125-list-namespaces) |
| `PUT {fn}/draft` | `cs:function:draft:upload` | [1.3](#13-draft-upload) |
| `POST {fn}/versions` | `cs:function:publish` | [1.4](#14-publish-version) |
| `GET {fn}/versions` | `cs:function:read` | [1.4.1](#141-list-versions) |
| `GET {fn}/versions/{version}` | `cs:function:read` | [1.4.2](#142-read-a-version) |
| `GET {fn}/versions/{version}/sbom` | `cs:function:read` | [1.5](#15-sbom) |
| `PUT {fn}/aliases/{alias}` | `cs:function:alias:set` | [1.6.1](#161-set-alias) |
| `GET {fn}/aliases` | `cs:function:read` | [1.6.2](#162-list-aliases) |
| `GET {fn}/aliases/{alias}` | `cs:function:read` | [1.6.3](#163-read-alias) |
| `DELETE {fn}/aliases/{alias}` | `cs:function:alias:delete` | [1.6.4](#164-delete-alias) |
| **Runs** | | |
| `POST {fn}:invoke` | `cs:function:invoke:api` | [1.7](#17-invoke-control-plane-api) |
| `GET /v1/tenants/{tenant}/activations/{activation_id}` | `cs:activation:read` | [1.8.1](#181-get-activation) |
| `GET /v1/tenants/{tenant}/activations/{activation_id}/logs` | `cs:activation:read` | [1.8.2](#182-activation-logs) |
| `GET /v1/tenants/{tenant}/activations/{activation_id}/tree` | `cs:activation:read` | [1.8.3](#183-activation-tree) |
| `GET /v1/tenants/{tenant}/activations` | `cs:activation:read` | [1.8.4](#184-list-activations) |
| **Schedules** | | |
| `POST {ns}/schedules` | `cs:schedule:create` | [1.9.1](#191-create-schedule) |
| `DELETE {ns}/schedules/{name}` | `cs:schedule:delete` | [1.9.2](#192-delete-schedule) |
| `GET {ns}/schedules` | `cs:schedule:read` | [1.9.3](#193-list-schedules) |
| `GET {ns}/schedules/{name}` | `cs:schedule:read` | [1.9.4](#194-read-schedule) |
| `PUT {ns}/schedules/{name}` | `cs:schedule:update` | [1.9.5](#195-update-schedule) |
| **Cadence worker bindings** | | |
| `POST {ns}/cadence/workers` | `cs:cadence:worker:create` | [1.10.1](#1101-create-worker-binding) |
| `GET {ns}/cadence/workers` | `cs:cadence:worker:read` | [1.10.2](#1102-list-worker-bindings) |
| `GET {ns}/cadence/workers/{name}` | `cs:cadence:worker:read` | [1.10.3](#1103-read-worker-binding) |
| `PUT {ns}/cadence/workers/{name}` | `cs:cadence:worker:update` | [1.10.4](#1104-update-worker-binding) |
| `DELETE {ns}/cadence/workers/{name}` | `cs:cadence:worker:delete` | [1.10.5](#1105-delete-worker-binding) |
| **codeQ subscriptions** | | |
| `POST {ns}/subscriptions` | `cs:subscription:create` | [1.11.1](#1111-create-subscription) |
| `GET {ns}/subscriptions` | `cs:subscription:read` | [1.11.2](#1112-list-subscriptions) |
| `GET {ns}/subscriptions/{name}` | `cs:subscription:read` | [1.11.3](#1113-read-subscription) |
| `PUT {ns}/subscriptions/{name}` | `cs:subscription:update` | [1.11.4](#1114-update-subscription) |
| `POST {ns}/subscriptions/{name}:enable`, `POST {ns}/subscriptions/{name}:disable` | `cs:subscription:update` | [1.11.5](#1115-enable-and-disable-subscription) |
| `DELETE {ns}/subscriptions/{name}` | `cs:subscription:delete` | [1.11.6](#1116-delete-subscription) |
| **Tenant** | | |
| `GET /v1/tenants/{tenant}/egress-policy` | `cs:egress:policy:read` | [1.12.1](#1121-get-egress-policy) |
| `PUT /v1/tenants/{tenant}/egress-policy` | `cs:egress:policy:write` | [1.12.2](#1122-put-egress-policy) |
| `POST /v1/tenants/{tenant}/signing-keys/rotate` | `cs:tenant:signing-key:rotate` | [1.13.1](#1131-rotate-signing-key) |
| `GET /v1/tenants/{tenant}/signing-keys/active` | `cs:tenant:signing-key:read` | [1.13.2](#1132-get-active-signing-key) |
| `POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke` | `cs:tenant:signing-key:revoke` | [1.13.3](#1133-revoke-signing-key) |
| `GET /v1/tenants/{tenant}/audit` | `cs:audit:read` | [1.14](#114-audit-history) |
| **Server and login** | | |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | No token | [1.1](#11-health-and-metrics) |
| `GET /v1/info` | No token | [1.1.1](#111-server-information) |
| `GET /v1/auth/provider` | No token | [1.15.1](#1151-identity-provider) |
| `GET /v1/auth/whoami` | None, any valid token | [1.15.2](#1152-who-am-i) |
| **HTTP gateway** | | |
| Any method, `/v1/web/{tenant}/{namespace}/{function}/{ref}` and `/v1/web/{tenant}/{namespace}/{function}/{ref}/*` | `cs:function:invoke:http` | [2.1](#21-synchronous-invoke) |

---

## 1. Control plane

### 1.1 Health and metrics

```text
GET /healthz
GET /readyz
GET /metrics
```

None of these needs a token. Restrict them to the cluster network.

| Route | Response |
|---|---|
| `/healthz` | `200 {"status": "ok"}` while the process serves requests |
| `/readyz` | `200 {"status": "ready"}` when CefasDB and codeQ accept the installation's credentials, or an error envelope |
| `/metrics` | The measurements of the whole process, in the Prometheus format. Every port of a process serves the same ones, so scrape one port per process. With `server.metrics.addr`, only that listener does and this one answers `404`. See [Observability](Operators-Observability) |

Errors of `/readyz`:

| Status | Code | Cause |
|---|---|---|
| 503 | `CS_STORAGE_UNAVAILABLE` | CefasDB is not ready |
| 503 | `CS_CODEQ_UNAVAILABLE` | codeQ cannot be reached or is not ready |
| 409 | `CS_CODEQ_NOT_CONNECTED` | codeQ refused the credential |
| 503 | `CS_IDENTITY_UNAVAILABLE` | Tikti cannot issue the token for codeQ |

#### 1.1.1 Server information

```text
GET /v1/info
```

Returns the server's release, API version, limits and features. Read it before you send anything else, to adapt your client to the installation. It needs no token.

Response `200`:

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

| Field | Meaning |
|---|---|
| `version` | The server's release, or `devel` for a build that is not a release |
| `limits.max_bundle_bytes` | The largest bundle: `cs_control.limits.max_bundle_bytes` |
| `limits.max_request_body_bytes` | The largest JSON body the control plane reads |
| `limits.max_web_body_bytes` | The largest body the gateway passes to a function: `cs_http_gateway.limits.max_body_bytes` |
| `limits.max_timeout_ms`, `limits.max_memory_mb`, `limits.max_concurrency` | The highest values a version's configuration accepts |
| `limits.draft_ttl_seconds` | How long you can publish a draft after its upload |
| `features.runtimes` | The runtimes the server runs functions on |
| `features.cadence` | Whether `cs_cadence_poller.cadence.addr` is set |
| `features.signing_required` | `plugins.signing.required`: whether a publish needs a signature |

### 1.2 Functions

A **function** is a name in a namespace, with its runtime, entry file and handler. Its code is in its versions ([section 1.4](#14-publish-version)).

#### 1.2.1 Create function

```text
POST /v1/tenants/{tenant}/namespaces/{namespace}/functions
```

Action: `cs:function:create`.

Request body (`CreateFunctionRequest`):

```json
{
  "name": "reconcile",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default"
}
```

| Field | Default | Meaning |
|---|---|---|
| `name` | Required | The function's name |
| `runtime` | `cs-js` | `cs-js`, `cs-python` or `cs-wasm`. This route does not check the value; publish does |
| `entry` | `function.js` | The entry file. The default is the same for every runtime: send `function.py` for `cs-python` and `module.wasm` for `cs-wasm` |
| `handler` | `default` | Leave it as `default`, the only handler a manifest accepts |

Response `201`, or `200` when the same function already exists:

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

You can repeat a create safely: the same runtime, entry and handler return the existing record.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_NAME_INVALID` | The tenant, the namespace or `name` breaks its pattern |
| 409 | `CS_ALREADY_EXISTS` | The function exists with another runtime, entry or handler, or its delete has not finished |

#### 1.2.2 Read function

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}
```

Returns the function, its aliases and its latest version. Action: `cs:function:read`.

| Query parameter | Default | Meaning |
|---|---|---|
| `include_deleted` | `false` | `true` also returns a function whose delete has not finished, with `deleted_at_ms` set. Otherwise it is `404 CS_NOT_FOUND` |

Response `200` (`config` is shown empty here; [section 1.4](#14-publish-version) has its fields):

```json
{
  "function": { "tenant": "t_abc123", "namespace": "payments", "name": "reconcile", "runtime": "cs-js", "entry": "function.js", "handler": "default", "created_at_ms": 1731600000000, "deleted_at_ms": null },
  "aliases":  [ { "alias": "prod", "version": 17, "updated_at_ms": 1731600000000 } ],
  "latest_version": { "version": 17, "sha256": "9f...c1", "config": { }, "published_at_ms": 1731600000000 }
}
```

`latest_version` is `null` until you publish a version. A signed version also has `signature`, with `kid`, `algorithm`, `sig` (base64) and `signed_at_ms`.

#### 1.2.3 Delete function

```text
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}
```

Stops the function on every trigger, deletes what triggers it and frees its name. Action: `cs:function:delete`. Response: `204`, without a body.

The delete has three steps:

1. **Mark.** The function gets `deleted_at_ms`, and nothing runs it any more. A synchronous call gets `404 CS_NOT_FOUND`, and queued work fails without a retry.
2. **Remove its triggers.** This deletes its schedules and subscriptions, and removes its activities from worker bindings. A binding left without activities is deleted. A trigger that another request points at a different function at the same moment is kept.
3. **Remove its aliases, versions and drafts**, and then the function itself.

Things to know:

- **Other processes stop a moment later.** The process that answers the delete stops at once. Another `cs-server` process can still run the function for up to `server.invocation_reads.cache_ttl_ms` (default 1 second).
- **A failed delete can be repeated.** An error or a crash midway leaves the function marked. Delete it again to finish.
- **A new function of the same name starts empty**, without aliases or versions. A publish, draft upload or alias change that was still running for the old function does not reach it.
- **Version numbers are never reused.** The new function continues from the last number of the old one, so a number always names the same code.
- **Bundles and SBOMs stay stored** under their digests.
- **Audit:** the event `function.delete` lists the schedules and subscriptions removed and the worker bindings changed in its `detail`.

A function that does not exist, or whose delete finished, is `404 CS_NOT_FOUND`.

#### 1.2.4 List functions

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions?limit=&cursor=
```

Returns a [page](#32-pagination-model) of the namespace's functions, by name. Functions being deleted are left out. Action: `cs:function:read`.

Response `200`:

```json
{
  "items": [
    { "tenant": "t_abc123", "namespace": "payments", "name": "reconcile", "runtime": "cs-js",
      "entry": "function.js", "handler": "default", "created_at_ms": 1731600000000, "deleted_at_ms": null }
  ],
  "next_cursor": ""
}
```

If a create failed and the function is missing from the list, repeat the create: that completes it.

#### 1.2.5 List namespaces

```text
GET /v1/tenants/{tenant}/namespaces?limit=&cursor=
```

Returns a [page](#32-pagination-model) of the tenant's namespaces, by name. Action: `cs:function:read`.

You do not create a namespace. It exists while it holds at least one function that is not being deleted.

Response `200`:

```json
{ "items": [ { "name": "billing" }, { "name": "payments" } ], "next_cursor": "" }
```

### 1.3 Draft upload

```text
PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/draft
```

Uploads a function's files as a **draft**: a temporary bundle that you publish next. Action: `cs:function:draft:upload`.

Include `manifest.json` and the runtime's entry file. The manifest is checked when you publish, not here.

The `Content-Type` chooses the format of the body:

| `Content-Type` | Body |
|---|---|
| `application/json`, or none | `UploadDraftRequest`: `files` maps each relative path to the file's bytes in base64 |
| `application/gzip` or `application/x-gzip` | The files as a `.tar.gz`, such as `tar -C dir -czf bundle.tar.gz .` makes |
| `application/x-tar` | The files as a `.tar` |

JSON body:

```json
{
  "files": {
    "function.js":    "BASE64",
    "manifest.json":  "BASE64"
  }
}
```

Archive upload:

```bash
curl -X PUT -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/gzip" --data-binary @bundle.tar.gz \
  "http://localhost:8080/v1/tenants/$TENANT/namespaces/$NS/functions/$FN/draft"
```

In an archive, directories are skipped and a leading `./` is removed from each path. The same files give the same `sha256` in every format.

Response `200`:

```json
{
  "draft_id":      "drf_6f0c2b1e9a7d4c53b8e1f02a94d7c6b5",
  "sha256":        "9f...c1",
  "size_bytes":    1234,
  "expires_at_ms": 1731686400000
}
```

Pass `draft_id` to [publish](#14-publish-version). Each upload makes its own draft with its own expiry, also when uploads run at the same time.

Limits:

- **Size:** the bundle can have up to `cs_control.limits.max_bundle_bytes` (default 16 MiB). An archive body has the same limit, and so do its unpacked files. A JSON body can have the base64 size of that limit plus 1 MiB. The server stops reading at the limit.
- **Upload time:** `cs_control.http.read_timeout_ms` (default 10 s) plus the time the largest body takes at 128 KiB/s. That is about 2 minutes for a 16 MiB `.tar.gz` and 3 for its JSON.
- **Expiry:** you can publish a draft for `cs_control.limits.draft_ttl_seconds` (default 24 hours).

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | No files, content that is not base64, a body that is not gzip or tar, a path that appears twice, or an archive entry that is a link or a device |
| 404 | `CS_NOT_FOUND` | The function does not exist or is deleted, also when the delete comes during the upload |
| 413 | `CS_BUNDLE_TOO_LARGE` | The body or the bundle is over the limit |

### 1.4 Publish version

```text
POST /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions
```

Turns a draft into a **version**, which never changes, and can point an alias at it. Action: `cs:function:publish`.

The control plane checks the draft and its manifest, freezes the declared imports into the bundle under `deps/`, and verifies the signature. It then stores the bundle, a CycloneDX 1.5 [SBOM](#15-sbom) and the version, and moves the alias last.

Request body (`PublishVersionRequest`):

```json
{
  "draft_id": "drf_6f0c2b1e9a7d4c53b8e1f02a94d7c6b5",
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

| Field | When you leave it out | Meaning |
|---|---|---|
| `draft_id` | Required | The draft to publish |
| `alias` | No alias moves | The alias to point at the new version. It also requires the action `cs:function:alias:set` |
| `config.timeout_ms` | The manifest's `limits` | How long a run can take: 1 to 900000 |
| `config.memory_mb` | The manifest's `limits` | Memory of a run: 16 to 4096 |
| `config.max_concurrency` | The manifest's `limits` | Runs at the same time: 1 to 100 |
| `config.env` | None | Environment values for the function |
| `config.capabilities` | The manifest's | What the function can reach. It is always the manifest's: leave it out, or repeat it exactly. `{}` counts as another value |
| `config.authz` | Nobody can run the version | The roles that can run the version over HTTP and the API, by schedule and from Cadence |
| `config.secrets` | None | References to secrets: `NAME`, `NAME=provider/path` or `NAME=provider/path#json-field:key`. See [Security](Operators-Security) |
| `config.durability` | The manifest's, else `sync` | When the activation of a synchronous call is stored: `sync` before the response, `async` after it. See [Durability](Programming-Model-Functions#durability-of-activations) |
| `config.logs` | The manifest's, else `end` | When log lines are stored: `end` when the run ends, `live` also while it runs. See [Live logs](Programming-Model-Functions#live-logs) |
| `config.sampling` | The manifest's, else every activation is kept | Which activations are kept in full, when their trigger has no policy of its own |

`config.capabilities` also has `invoke` when the manifest lists functions to call, and `cadence` when it lists Cadence domains.

`config.sampling` uses snake case where the manifest uses camel case (`headPerMinute`, `tailOnError`, `tailOnSlowMs`). [Activation sampling](Operators-Observability#activation-sampling) explains the modes, which must be in lowercase:

| `mode` | Needs |
|---|---|
| `always` | Nothing |
| `head` | `head_per_minute` above 0 |
| `tail` | `tail_on_error`, or `tail_on_slow_ms` above 0 |
| `probabilistic` | `probability`, from 0 to 1 |

Response `201`, or `200` when the draft was already published:

```json
{
  "version":         17,
  "sha256":          "9f...c1",
  "published_at_ms": 1731600000000
}
```

`sha256` is the digest of the bundle with its imports. It equals the draft's when the manifest declares no imports.

**Sign the version.** Send `X-CS-Signature: <kid>:<signature>`, with the ID of the tenant's active key and a base64 Ed25519 signature. The signature covers the bundle's digest and the configuration as it is stored, with the values filled in from the manifest. The header is required when `plugins.signing.required` is `true`. By default it is optional, but a signature you send must verify. [The signed payload](Managing-Functions-Signing-and-SBOM#the-signed-payload) shows how to build one, and [section 1.13](#113-signing-keys) manages the keys.

**Repeat a publish.** You can repeat a publish with the same `draft_id` and body:

- After a failure, the repeat finishes under the same version number.
- After a success whose response you lost, the repeat returns `200` with the version it made. It changes nothing and does not move the alias again. This works for `cs_control.limits.draft_ttl_seconds` after the publish.
- The number of a publish that you abandon is not used, so version numbers can have gaps.

Errors:

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | A field is invalid or out of range. `details` names it, such as `config.timeout_ms`, `config.capabilities` or `config.sampling` |
| 400 | `CS_VALIDATION_FAILED` for `manifest.runtime` | The manifest's `runtime` (`cs-js` when absent) is not the function's. To change the runtime, create another function, or delete this one and create it again |
| 400 | `CS_VALIDATION_FAILED` | The draft expired |
| 400 | `CS_VALIDATION_MANIFEST_INVALID` | The manifest breaks a rule. The message names the field |
| 400 | `CS_SIGNATURE_MISSING` | A signature is required and there is none |
| 400 | `CS_SIGNATURE_INVALID` | The header is not `<kid>:<base64>`, the key is not the active one or was revoked, or the signature does not verify |
| 403 | `CS_AUTHZ_DENIED` | The request names an `alias` and the token lacks `cs:function:alias:set`; or the manifest names a Cadence domain that is not one of the tenant's (`cs_cadence_poller.tenant_domains`) |
| 404 | `CS_NOT_FOUND` | The function does not exist or is deleted, also when the delete comes during the publish; or the draft does not exist or is gone |
| 404 | `CS_SIGNATURE_KEY_NOT_FOUND` | You sent a signature and the tenant has no key yet |
| 409 | `CS_IDEMPOTENCY_CONFLICT` | The draft was already published with other code or configuration |
| 413 | `CS_BUNDLE_TOO_LARGE` | The bundle with its imports is over the limit |
| 422 | `CS_WORKFLOW_NON_DETERMINISTIC` | A workflow calls an API that breaks replay |

The last error applies to a manifest with `"kind": "workflow"` under `cadence`. The [determinism linter](Development-Tools-Determinism-Linter) rejects calls such as `Date.now`, `Math.random`, `setTimeout` and bare `fetch`. The envelope lists each call in `violations`:

```json
{
  "error": {
    "code":       "CS_WORKFLOW_NON_DETERMINISTIC",
    "message":    "workflow function contains 1 nondeterministic call(s); see violations[]",
    "request_id": "req_2f6c1f0e-54a5-4d0c-9d3f-0a7c1a1f6f0b",
    "violations": [
      { "file": "function.js", "line": 12, "column": 5, "pattern": "Date.now",
        "message": "Date.now() reads the wall clock; use cs.workflow.now() inside workflows." }
    ]
  }
}
```

#### 1.4.1 List versions

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions?limit=&cursor=
```

Returns a [page](#32-pagination-model) of the function's versions, by number, oldest first. Each item has the fields of `latest_version` in [section 1.2.2](#122-read-function). Action: `cs:function:read`.

A function that does not exist or is being deleted is `404 CS_NOT_FOUND`.

#### 1.4.2 Read a version

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}
```

Returns one version, with the fields of `latest_version` in [section 1.2.2](#122-read-function). Action: `cs:function:read`.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | `version` is not a number from 1 up |
| 404 | `CS_NOT_FOUND` | The version or the function does not exist, or the function is being deleted |

### 1.5 SBOM

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom
```

Returns the version's Software Bill of Materials, a CycloneDX 1.5 JSON document. Action: `cs:function:read`.

Response `200`, with `Content-Type: application/vnd.cyclonedx+json; version=1.5`. The document lists:

- the version and its runtime;
- every file of the draft, with its SHA-256;
- the bundle's digest, as the property `cs:bundle.sha256`.

It does not list resolved imports or the signing identity: the format has room for them, but publish does not fill them in. Repeating the same publish gives the same bytes. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | `version` is not a number from 1 up |
| 404 | `CS_NOT_FOUND` | The version does not exist, or has no SBOM (`sbom not found`). Publish a version that has none again to get one |

### 1.6 Aliases

An **alias** is a name, such as `prod` or `canary`, that points at one version. Callers use the alias, and you release or roll back by moving it.

#### 1.6.1 Set alias

```text
PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}
```

Points the alias at a published version, and creates the alias when it does not exist. Action: `cs:function:alias:set`.

Request body:

```json
{ "version": 17 }
```

Response `200`:

```json
{ "alias": "prod", "version": 17, "updated_at_ms": 1731600000000 }
```

The change is one write: readers see the old version or the new one.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_NAME_INVALID` | The alias breaks its pattern |
| 400 | `CS_VALIDATION_FAILED` | `version` is not positive |
| 404 | `CS_NOT_FOUND` | The function or the version does not exist, or the function is deleted, also during this request |

#### 1.6.2 List aliases

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases?limit=&cursor=
```

Returns a [page](#32-pagination-model) of the function's aliases, by name. Action: `cs:function:read`.

Response `200`:

```json
{
  "items": [
    { "alias": "canary", "version": 18, "updated_at_ms": 1731603600000 },
    { "alias": "prod",   "version": 17, "updated_at_ms": 1731600000000 }
  ],
  "next_cursor": ""
}
```

A function that does not exist or is being deleted is `404 CS_NOT_FOUND`.

#### 1.6.3 Read alias

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}
```

Returns the alias, as in the response of [section 1.6.1](#161-set-alias). Action: `cs:function:read`.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_NAME_INVALID` | The alias breaks its pattern |
| 404 | `CS_NOT_FOUND` | The alias or the function does not exist, or the function is being deleted |

#### 1.6.4 Delete alias

```text
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}
```

Deletes the alias and keeps the version. Action: `cs:function:alias:delete`. Response: `204`, without a body.

Everything that runs the function through the alias then fails as not found, until you set the alias again: calls, schedules, subscriptions and Cadence activities.

The errors are those of [section 1.6.3](#163-read-alias).

### 1.7 Invoke (control-plane API)

```text
POST /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke
```

Runs a function through the control plane. Use it for tools and administration, and for asynchronous calls. For application traffic, use the [gateway](#21-synchronous-invoke).

Action: `cs:function:invoke:api`. You also need one of the roles in the version's `config.authz.invoke_http_roles`.

Request body (`InvokeAPIRequest`):

```json
{
  "ref":   { "alias": "prod" },
  "mode":  "sync",
  "event": { "x": 1 }
}
```

| Field | Meaning |
|---|---|
| `ref` | The version to run: `alias` or `version`. `version` wins when you send both |
| `mode` | `sync` (default) waits for the result. `async` queues the call and returns at once. Upper or lower case |
| `event` | What the function receives, any JSON value |

**Synchronous call.** The control plane passes the call straight to an invoker, and nothing is queued. Response `200`:

```json
{
  "activation_id": "8c3f...",
  "status":        "success",
  "result":        { "statusCode": 200, "body": "ok" },
  "duration_ms":   12,
  "error":         null
}
```

- **A function that fails is still a `200`.** `status` is `error`, `result` is `null`, and `error` has the type and the message. A failure that the function chose can also have `code` and `retryable`: see [Host Contract](Reference-Host-Contract#errors).
- **A timeout is `504 CS_RUNTIME_TIMEOUT`.** The message names the activation. The deadline is the version's `timeout_ms`, counted from when the control plane accepted the call.
- **You can read the activation at once**, because it is stored before the response. The exception is a version with `"durability": "async"`: see [section 1.8](#18-activations).
- **If you disconnect, the function is interrupted** and the activation ends with the status `error`. In `cs-js` the error type is `Canceled`.
- **Sous never retries a synchronous call.**

**Asynchronous call.** Response `202`, with the header `Location: /v1/tenants/{tenant}/activations/8c3f...`:

```json
{ "activation_id": "8c3f...", "status": "queued" }
```

- **Read the outcome from the activation.** It is stored as `queued` before the response. To wait for the end, read `Location` with [`?wait=`](#181-get-activation).
- **Queued work waits for room.** When the tenant or the function is at its limit, the call goes back to the queue for a while. This does not use one of its retries.
- **A failed attempt is retried** when the installation's [retry policy](Managing-Functions-Retries) allows it. Each attempt is its own activation, a child of the first ([section 1.8.3](#183-activation-tree)).
- **If the function is deleted before the call runs**, the activation ends with the status `error` and the error type `CS_NOT_FOUND`.
- **If codeQ refuses the call**, the request fails. The `queued` record stays until it expires.

Errors:

| Status | Code | Cause | Mode |
|---|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | Another `mode`, or a `ref` with neither `alias` nor `version` | Both |
| 403 | `CS_AUTHZ_ROLE_MISSING` | You have none of the version's `invoke_http_roles` | Both |
| 404 | `CS_NOT_FOUND` | The function, the alias or the version does not exist | Both |
| 429 | `CS_RATE_LIMITED` | The tenant or the function is over its request rate | Both |
| 429 | `CS_TENANT_INFLIGHT_LIMIT` | The tenant already runs as many functions at once as its share of the invoker allows (64 by default). `Retry-After: 1` | Sync |
| 429 | `CS_CONCURRENCY_LIMIT` | The invoker is at `cs_invoker_pool.workers.max_inflight`, or the function stayed at its `max_concurrency` until this call's deadline. `Retry-After: 1` | Sync |
| 503 | `CS_INVOKER_UNAVAILABLE` | The control plane runs without the `invoker` role and cannot reach the invoker at `cs_invoker_pool.url`, or the invoker could not start a process for the function | Sync |
| 504 | `CS_RUNTIME_TIMEOUT` | The function did not end by its deadline | Sync |
| 5xx | `CS_STORAGE_*` | The activation could not be stored. You get this error instead of the function's result | Both |

After a `429`, nothing ran: you can repeat the request. After a `503 CS_INVOKER_UNAVAILABLE`, the function can have run, when the invoker received the call but its answer was lost. Send an `Idempotency-Key` to repeat such a call safely ([section 3.3](#33-idempotency-headers)).

The request rate uses the gateway's settings (`tenant_rps`, `function_rps`), in bursts of up to one second's worth of requests. Each control plane process counts on its own, apart from the gateway. Only callers of the tenant in the path count.

### 1.8 Activations

An **activation** is the record of one run of a function: its status, result and log. The path names only the tenant, because activation IDs are unique within it.

Action for all four routes: `cs:activation:read`.

| Status | Meaning |
|---|---|
| `queued` | An asynchronous API call that waits to run |
| `running` | Work that is running |
| `success`, `error`, `timeout` | Final states, which never change |

When you can read an activation depends on how it started:

| Work | When it is stored |
|---|---|
| Asynchronous API call | As `queued`, before the response. As `running` when it starts, and again when it ends |
| Tick of a schedule, message of a subscription | As `running` when it starts, and again when it ends |
| Synchronous call (HTTP, API), Cadence activity | Once, after the function returns and before the caller gets the response. Until then it is `404 CS_NOT_FOUND`, or `running` when the version's `logs` is `live` |
| Synchronous call to a version with `"durability": "async"` | After the response, usually within a few milliseconds |

> **Note:** With `"durability": "async"`, a read right after the response can return `404 CS_NOT_FOUND`, and the lists and logs may not show the run yet. The metric `cs_invoker_activation_lag_seconds` measures the delay. Calls with an `Idempotency-Key` and Cadence activities are always stored before the response.

A version's or trigger's [sampling policy](Operators-Observability#activation-sampling) can leave an activation out, or keep it without its result and log. Asynchronous API calls, calls with an `Idempotency-Key`, Cadence activities and work with a retry policy are always kept in full.

An activation ID is a UUID. A v5 ID is derived from the work, so the same work delivered again keeps its activation:

| Work | `activation_id` |
|---|---|
| `:invoke` or gateway request without `Idempotency-Key` | Random, UUID v4 |
| `:invoke` or gateway request with `Idempotency-Key` | UUID v5 of the caller, the function, the key and the request |
| Cadence activity task | UUID v5 of the tenant and the task token |
| Tick of a schedule | UUID v5 of the schedule and the tick |
| Message of a subscription | UUID v5 of the binding and the message |
| Second and later attempts of retried work | UUID v5 of the first attempt's ID and the attempt number |

#### 1.8.1 Get activation

```text
GET /v1/tenants/{tenant}/activations/{activation_id}
GET /v1/tenants/{tenant}/activations/{activation_id}?wait=30s
```

Returns the activation. With `wait`, it holds the response until the activation ends or the wait is over.

| Query parameter | Meaning |
|---|---|
| `wait` | A duration such as `30s` or `1m`, or a number of seconds. At most 60 seconds: a longer wait is cut |

Response `200`:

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
  "result":            { "statusCode": 200, "body": "ok" },
  "request_id":        "req_6f0c2b1e9a7d4c53b8e1f02a94d7c6b5",
  "resolved_version":  17,
  "root_activation_id": "8c3f..."
}
```

Fields that appear only when they have a value:

| Field | Meaning |
|---|---|
| `error` | Why the run failed: `type`, `message`, `stack`, and the `code` and `retryable` that the function chose |
| `parent_activation_id` | The activation that started this one |
| `sampling_decision` | Why a sampling policy kept or reduced the activation |

`request_id` belongs to the invocation. It is not the `X-Request-Id` of your request.

Notes on `wait`:

- The response is `200` also when the wait ends first. Look at `status`, and ask again if it is not final.
- An activation that is not stored, or that expired, is answered at once.
- Retried work ends its first activation with the first attempt. The later attempts are in the [tree](#183-activation-tree).
- The response comes as soon as the run ends when the invoker is in the same process. Otherwise the control plane checks again after 100 ms, then at growing intervals of up to 2 s.

A result over `cs_invoker_pool.limits.max_result_bytes` (default 256 KiB) is truncated. The response then has `"result_truncated": true` and the header `X-CS-Truncated: result`.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | `wait` is not a duration |
| 404 | `CS_NOT_FOUND` | No such activation, or it expired long ago |
| 410 | `CS_ACTIVATION_TTL_EXPIRED` | The record expired. It lives for `cs_control.limits.activation_ttl_seconds` (default 7 days), and this error lasts for three times that (21 days). After that it is a `404` |

#### 1.8.2 Activation logs

```text
GET /v1/tenants/{tenant}/activations/{activation_id}/logs
GET /v1/tenants/{tenant}/activations/{activation_id}/logs?format=ndjson&cursor=12&wait=30s
```

Returns a page of the activation's log, as JSON, NDJSON or Server-Sent Events.

| Query parameter | Default | Meaning |
|---|---|---|
| `cursor` | The start | The `next_cursor` of the page before. It is the offset of a line, not the cursor of [section 3.2](#32-pagination-model) |
| `limit` | 100 | Lines in a page, up to 500. A value out of range falls back to 100 |
| `format` | JSON | `ndjson` or `sse`. Wins over the `Accept` header |
| `wait` | None | Holds the response while the page has no line and the log is not complete. Same values as in [section 1.8.1](#181-get-activation) |

**When the lines appear.** The log is stored when the function ends, and until then it reads as empty. When the version's `logs` is [`live`](Programming-Model-Functions#live-logs), the lines written so far appear while the function runs. The offsets do not change when the run ends, so your cursor stays valid.

**JSON** (default). Response `200`:

```json
{
  "chunks":      ["[info] hello", "[info] world"],
  "cursor":      "2",
  "next_cursor": "",
  "truncated":   false
}
```

`next_cursor` is empty when the page has fewer lines than `limit`. `cursor` always has the offset after the page and exists for older clients. This format does not say whether the log is complete: to follow a log, use one of the next two.

**NDJSON** (`format=ndjson`, or `Accept: application/x-ndjson`). One JSON object per line: an entry for each log line, then a trailer:

```text
{"offset":0,"line":"[info] hello"}
{"offset":1,"line":"[error] Error: boom\n    at handler (function.js:3:9)"}
{"eof":true,"next_cursor":"2","truncated":false}
```

**Server-Sent Events** (`format=sse`, or `Accept: text/event-stream`). An `event: log` for each log line, then an `event: trailer`:

```text
event: log
data: {"offset":0,"line":"[info] hello"}

event: trailer
data: {"eof":false,"next_cursor":"1","truncated":false}
```

In both, `offset` is the number of the line in the log, from 0. Line breaks inside a log line are escaped, so one entry is always one line.

**Follow a log:**

1. Request a page with `format=ndjson` and `wait=30s`.
2. Print its lines.
3. If `eof` is `true`, stop. The log is complete and you have read all of it, or its run was lost and no more lines will come.
4. Otherwise ask again with `cursor` set to `next_cursor`. After a page without lines, read the activation to see whether it ended.

`cs logs --follow` and the `Follow` of the SDKs do this.

A log over `cs_invoker_pool.limits.max_log_bytes` (default 1 MiB) is cut. The response has `truncated: true` and the header `X-CS-Truncated: logs`, and the last line of the log is this JSON text:

```json
{"limit_bytes":1048576,"reason":"log_limit_exceeded","truncated":true}
```

A `wait` that is not a duration is `400 CS_VALIDATION_FAILED`.

#### 1.8.3 Activation tree

```text
GET /v1/tenants/{tenant}/activations/{activation_id}/tree
```

Returns the activation and the activations it started, and theirs. The children of an activation are:

- the functions it called with `cs.invoke`, with the `trigger_type` `invoke`;
- the functions it called over HTTP through the gateway, when `cs_invoker_pool.parent_activation_hosts` names the gateway;
- the later attempts of retried work, under the first attempt. The first attempt's ID is the one that an asynchronous caller gets.

Response `200`:

```json
{
  "activation_id": "8c3f...",
  "tree": {
    "activation_id":      "8c3f...",
    "root_activation_id": "8c3f...",
    "function":           "reconcile",
    "version":            17,
    "trigger_type":       "http",
    "status":             "success",
    "start_ms":           1731600000000,
    "duration_ms":        12,
    "children": [
      {
        "activation_id":        "b1d2...",
        "parent_activation_id": "8c3f...",
        "root_activation_id":   "8c3f...",
        "function":             "notify",
        "version":              3,
        "trigger_type":         "invoke",
        "status":               "success",
        "start_ms":             1731600000004,
        "duration_ms":          5
      }
    ]
  },
  "truncated": false,
  "max_depth": 10,
  "max_nodes": 1000
}
```

The tree stops at 10 levels below its root and at 1000 activations, and `truncated` is then `true`. An activation appears once. A child whose record expired appears with its IDs only, without `function` and `status`.

#### 1.8.4 List activations

```text
GET /v1/tenants/{tenant}/activations?namespace=&function=&status=&since=&until=&limit=&cursor=
```

Returns a [page](#32-pagination-model) of the tenant's finished activations, newest first. Every parameter is optional:

| Query parameter | Selects activations |
|---|---|
| `namespace` | Of functions in this namespace |
| `function` | Of functions with this name. Together with `namespace` it is the fastest query |
| `status` | With this status, such as `success`, `error` or `timeout` |
| `since` | That started at or after this time, in UNIX milliseconds |
| `until` | That started before this time, in UNIX milliseconds |

Response `200`:

```json
{
  "items": [
    { "activation_id": "3f1c...", "tenant": "t_abc123", "namespace": "payments", "function": "reconcile",
      "ref": { "function": "reconcile", "alias": "prod", "version": 17 }, "trigger": { "type": "api", "source": { "mode": "sync" } },
      "status": "success", "start_ms": 1731600000000, "end_ms": 1731600000012, "duration_ms": 12,
      "result_truncated": false, "resolved_version": 17 }
  ],
  "next_cursor": "djE6MDkyMjMzNzA..."
}
```

- An item leaves out `result` and the error's `stack`, and cuts the error's `message` to 1024 bytes. Read the activation by its ID to get them.
- Activations that are `queued` or `running` are not listed. Read them by ID.
- An activation is listed until its record expires (`cs_control.limits.activation_ttl_seconds`).
- A page examines at most 1000 activations, so it can be short, or empty, and still have a `next_cursor`.

A `since` or `until` that is not a number from 0 up is `400 CS_VALIDATION_FAILED`.

### 1.9 Schedules

A **schedule** runs a function at an interval or on a cron rule. The control plane registers it as a rule on codeQ, codeQ queues a tick at each slot, and the invoker runs the function for each tick. [Schedule](Event-Sources-Schedule) explains ticks, overlap and missed slots.

#### 1.9.1 Create schedule

```text
POST /v1/tenants/{tenant}/namespaces/{namespace}/schedules
```

Action: `cs:schedule:create`.

Request body (`CreateScheduleRequest`), for an interval:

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

For a cron rule:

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

| Field | Default | Rule |
|---|---|---|
| `name` | Required | `[a-z][a-z0-9_-]{2,63}`. Spaces around it are dropped |
| `kind` | `cron` when `cron` is set, else `interval` | `interval` or `cron`. Must agree with the rule you send |
| `every_seconds` | Required for an interval | 1 to 86400. You cannot send it together with `cron` |
| `cron` | Required for cron | A 5-field cron rule, which codeQ must accept too |
| `tz` | `UTC` | An IANA time zone |
| `jitter_ms` | `0` | 0 to 3600000 |
| `overlap_policy` | `skip` | `skip`, `queue` or `parallel` |
| `ref.function` | Required | A function in the same namespace |
| `ref.alias`, `ref.version` | | The version to run. The control plane checks their form, not that they exist |
| `payload` | None | The event the function receives, any JSON value |

Response `201` (`ScheduleRecord`): the fields of the request, with `tenant`, `namespace`, `enabled` and `created_at_ms`.

The first tick comes at the first slot of the rule, not when you create the schedule.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_NAME_INVALID` | The name breaks its pattern |
| 400 | `CS_VALIDATION_FAILED` | A field breaks its rule, or codeQ refuses the cron rule. The message has codeQ's reason, and nothing is stored |
| 409 | `CS_ALREADY_EXISTS` | The name is taken. The existing schedule does not change: use [update](#195-update-schedule) |
| 503 | `CS_CODEQ_UNAVAILABLE` | codeQ cannot be reached, or the installation's codeQ credential lacks the scope `codeq:schedules:manage`. The message then names the scope |

#### 1.9.2 Delete schedule

```text
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}
```

Deletes the schedule and stops its ticks. Action: `cs:schedule:delete`. Response: `204`, without a body.

The delete succeeds also when codeQ cannot be reached. The rule is then removed from codeQ at the next tick, or by the check that the control plane runs once a minute. No tick runs the function meanwhile.

A schedule that does not exist is `404 CS_NOT_FOUND`.

#### 1.9.3 List schedules

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/schedules?limit=&cursor=
```

Returns a [page](#32-pagination-model) of the namespace's schedules, by name. Each item is the `ScheduleRecord` of [section 1.9.1](#191-create-schedule). Action: `cs:schedule:read`.

#### 1.9.4 Read schedule

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}
```

Returns the `ScheduleRecord`. Action: `cs:schedule:read`.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_NAME_INVALID` | The name breaks its pattern |
| 404 | `CS_NOT_FOUND` | No such schedule |

#### 1.9.5 Update schedule

```text
PUT /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}
```

Replaces the schedule's rule, overlap policy, function and payload. Action: `cs:schedule:update`.

Request body (`UpdateScheduleRequest`): the body of a create, without `name`:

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

Send every field you want to keep. A field you leave out takes its default, not its old value. The name, `created_at_ms` and `enabled` do not change.

Response `200`: the `ScheduleRecord` as it is now.

When the change takes effect:

- **A new rule** drops the slot the old rule was waiting for. The next tick is the first slot of the new rule.
- **The same rule** with another function, payload, jitter or overlap policy does not move the next tick.
- **A tick already on the queue** runs the function and payload that the schedule has when the tick is handled.

When requests cross:

- If a `DELETE` removes the schedule meanwhile, it stays deleted and the update is `404 CS_NOT_FOUND`.
- Of two updates at once, the last one stored wins.
- If the storage fails during the update, read the schedule to see whether the change was stored. codeQ follows the stored schedule within a minute.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | A field breaks its rule, codeQ refuses the rule, or the body has an unknown field, `name` included. Nothing changes |
| 404 | `CS_NOT_FOUND` | No such schedule. `PUT` never creates one |

### 1.10 Cadence worker bindings

A **worker binding** connects a Cadence domain and task list to functions. The Cadence poller, the `cadence` role of `cs-server`, takes the tasks and runs the function that the binding names for each.

| `kind` | `activity_map` maps | See |
|---|---|---|
| `activity` (default) | Activity types to functions | [Cadence Activities](Event-Sources-Cadence-Activities) |
| `workflow` | Workflow types to workflow functions, which run for each decision task | [Cadence Workflows](Event-Sources-Cadence-Workflows) |

#### 1.10.1 Create worker binding

```text
POST /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers
```

Action: `cs:cadence:worker:create`.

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

| Field | Default | Rule |
|---|---|---|
| `name` | Required | `[a-z][a-z0-9_-]{2,63}`. Spaces around it are dropped |
| `domain` | Required | Up to 128 characters. One of the domains that the operator gives the tenant in `cs_cadence_poller.tenant_domains`: see [Domains](Event-Sources-Cadence-Activities#domains) |
| `tasklist` | Required | Up to 128 characters |
| `worker_id` | Required | Up to 128 characters. Names the poller's polls in Cadence |
| `kind` | `activity` | `activity` or `workflow` |
| `activity_map` | Required | At least one entry, keyed by activity or workflow type. `function` has up to 64 characters; `alias` and `version` choose the version |
| `pollers.activity` | 1 | 0 to 256, where 0 means 1. The number of long polls of the task list, for either kind |
| `limits.max_inflight_tasks` | `cs_cadence_poller.limits.max_inflight_tasks_default` | 0 to 100000, where 0 means the default |
| `input_codec`, `output_codec` | `json` | `json`, `msgpack` or `raw`: see [Codecs](Event-Sources-Cadence-Activities#codecs) |
| `enabled` | `true` | `false` keeps the binding but does not poll |

Response `201`: the `WorkerBinding`, with the fields of the request, `tenant` and `namespace`.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_NAME_INVALID` | The name breaks its pattern |
| 400 | `CS_VALIDATION_UNSUPPORTED_CODEC` | Unknown codec |
| 400 | `CS_VALIDATION_FAILED` | Another field breaks its rule |
| 403 | `CS_AUTHZ_DENIED` | The domain is not one of the tenant's. The message names the domain |
| 409 | `CS_ALREADY_EXISTS` | The name is taken. The existing binding does not change: use [update](#1104-update-worker-binding) |

#### 1.10.2 List worker bindings

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers?limit=&cursor=
```

Returns a [page](#32-pagination-model) of the namespace's worker bindings, by name. Action: `cs:cadence:worker:read`.

#### 1.10.3 Read worker binding

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}
```

Returns the `WorkerBinding`, or `404 CS_NOT_FOUND`. Action: `cs:cadence:worker:read`.

#### 1.10.4 Update worker binding

```text
PUT /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}
```

Replaces the binding's settings. Action: `cs:cadence:worker:update`.

The body is that of a [create](#1101-create-worker-binding), with the same rules. A `name` in the body is ignored. A field you leave out takes its default, so a body without `enabled` enables the binding. Send `"enabled": false` to pause it.

Response `200`: the `WorkerBinding` as it is now.

| Status | Code | Cause |
|---|---|---|
| 400 | As in a create | As in a create |
| 403 | `CS_AUTHZ_DENIED` | The domain in the body is not one of the tenant's, even if the binding already has it. Choose a domain of the tenant, or delete the binding |
| 404 | `CS_NOT_FOUND` | No such binding, or it was deleted during the update |

#### 1.10.5 Delete worker binding

```text
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}
```

Action: `cs:cadence:worker:delete`. Response: `204`, without a body. A binding that does not exist is `404 CS_NOT_FOUND`.

### 1.11 codeQ subscription bindings

A **subscription** runs a function once for each message of a codeQ topic. The topic is one of the tenant's own, and Sous reads it with the tenant's codeQ credential, the secret `codeq/credential`.

The control plane stores the subscription, and the invoker consumes the topic. The invoker reads changes every `cs_control.subscriptions.refresh_seconds` (default 10 s), so a create, update, disable or delete can take that long to act.

The function's outcome becomes the result of the codeQ task, which the producer can read:

- a run returns an object with `activation_id`, `request_id`, `status`, `duration_ms`, `result` (`statusCode`, `headers`, `body`) and `error`;
- a message that the `filter` rejects returns `{"skipped":"filter"}`;
- a run that fails is retried when the [retry policy](Managing-Functions-Retries) allows it.

[codeQ Topics](Event-Sources-codeQ-Topics) explains subscriptions in full.

Every route here except list and delete returns the `Subscription`:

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

#### 1.11.1 Create subscription

```text
POST /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions
```

Action: `cs:subscription:create`.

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

| Field | Default | Rule |
|---|---|---|
| `name` | Required | `[a-z][a-z0-9_-]{2,63}`. Spaces around it are dropped |
| `topic` | Required | Up to 256 characters. Topics that start with `cs.` are reserved for Sous |
| `filter` | None, every message matches | An expression that the message must match |
| `ref.function` | Required | A function in the same namespace |
| `ref.alias`, `ref.version` | | The version to run. The control plane checks their form, not that they exist |
| `mode` | `ordered` | `ordered` handles one message at a time in each invoker process. `unordered` handles up to `max_concurrency`. Neither guarantees a global order |
| `max_concurrency` | `cs_control.subscriptions.worker_pool_default` (default 4) | A value above 64 is lowered to 64. An `ordered` subscription always has 1 |

The field `function_ref` is not accepted. Use `ref`.

Response `201`: the subscription.

**One subscription per topic.** codeQ gives each message to one consumer, so a topic can have one enabled subscription in a tenant. Deleting a subscription, or moving it to another topic, frees the topic.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_NAME_INVALID` | The name breaks its pattern |
| 400 | `CS_VALIDATION_FAILED` | Another field breaks its rule, the filter does not parse, or the body has an unknown field |
| 409 | `CS_ALREADY_EXISTS` | The name is taken, or another subscription of the tenant has the topic. Nothing changes. To change a subscription, use [update](#1114-update-subscription) |

#### 1.11.2 List subscriptions

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions?limit=&cursor=
```

Returns a [page](#32-pagination-model) of the namespace's subscriptions, by name. Action: `cs:subscription:read`.

#### 1.11.3 Read subscription

```text
GET /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}
```

Returns the subscription, or `404 CS_NOT_FOUND`. Action: `cs:subscription:read`.

#### 1.11.4 Update subscription

```text
PUT /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}
```

Replaces the subscription's topic, filter, mode, function and concurrency. Action: `cs:subscription:update`.

Request body (`UpdateSubscriptionRequest`): the body of a create, without `name`:

```json
{
  "topic":           "orders.placed",
  "filter":          "",
  "ref":             { "function": "fanout-v2", "alias": "prod" },
  "mode":            "unordered",
  "max_concurrency": 4
}
```

A field you leave out takes its default, not its old value. The name, `created_at_ms` and `enabled` do not change.

Response `200`: the subscription as it is now.

- **The invoker applies the change at its next refresh.** It finishes the message in hand first, so a message sent right before the update can still reach the old function.
- **Moving to another topic** frees the old topic at once. If several changes of the subscription cross at the same moment, a topic can stay taken for up to a minute.
- **A crossing `DELETE` wins:** the subscription stays deleted and the update is `404 CS_NOT_FOUND`.

| Status | Code | Cause |
|---|---|---|
| 400 | As in a create | As in a create |
| 404 | `CS_NOT_FOUND` | No such subscription |
| 409 | `CS_ALREADY_EXISTS` | Another enabled subscription has the new topic. Nothing changes |

#### 1.11.5 Enable and disable subscription

```text
POST /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}:disable
POST /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}:enable
```

Pauses or resumes the subscription. Neither takes a body. Action: `cs:subscription:update`.

- **`:disable`** stops the consumer at the invoker's next refresh, after the message in hand. New messages wait on the topic.
- **`:enable`** starts the consumer at the next refresh. It takes the messages that waited.

Response `200`: the subscription as it is now. If it is already in that state, nothing changes and nothing is audited.

> **Note:** A disabled subscription does not keep its topic. A minute after you disable it, another subscription can take the topic.

| Status | Code | Cause |
|---|---|---|
| 404 | `CS_NOT_FOUND` | No such subscription, or it was deleted meanwhile |
| 409 | `CS_ALREADY_EXISTS` | `:enable` only: another subscription has the topic. This one stays disabled |

#### 1.11.6 Delete subscription

```text
DELETE /v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}
```

Deletes the subscription and frees its topic. The invoker stops the consumer at its next refresh. Action: `cs:subscription:delete`.

Response: `204`, without a body. A subscription that does not exist is `404 CS_NOT_FOUND`.

### 1.12 Egress policy

A tenant's **egress policy** limits the hosts and addresses that its functions can reach over HTTP. It applies on top of each function's manifest (`http.allowHosts`) and of the block of private addresses. [Security](Operators-Security#egress-allowlists) explains how the three combine.

#### 1.12.1 Get egress policy

```text
GET /v1/tenants/{tenant}/egress-policy
```

Returns the policy that applies to the tenant's functions. Action: `cs:egress:policy:read`.

Response `200`, for a tenant with a policy:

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

Response `200`, for a tenant without one:

```json
{ "default_deny": false, "configured": false }
```

| Field | Meaning |
|---|---|
| `allowed_hosts` | Hosts that functions can reach |
| `allowed_cidrs` | IP addresses and CIDR ranges that functions can reach |
| `denied_hosts` | Hosts that functions cannot reach. Checked before `allowed_hosts` |
| `default_deny` | `true` denies everything that is not allowed. `false` denies only `denied_hosts` |
| `updated_at_ms` | When the policy was last written. Set by the server |
| `configured` | Whether the tenant has a policy of its own. Set by the server |

Without a policy, nothing limits the tenant as a whole: its functions reach the hosts that their manifests list, except private addresses.

#### 1.12.2 Put egress policy

```text
PUT /v1/tenants/{tenant}/egress-policy
```

Replaces the tenant's policy. Action: `cs:egress:policy:write`.

The body has the shape of the `GET` response. The server ignores `updated_at_ms` and `configured`, so you can read the policy, edit it and send it back. Response `200`: the stored policy, with `"configured": true`.

Rules:

- A host is a name, or a wildcard that starts with `*.`. A bare `*` and a wildcard elsewhere, such as `foo.*.example.com`, are refused.
- `*.example.com` matches `api.example.com` and `v1.api.example.com`, but not `example.com`.
- An `allowed_cidrs` entry is a CIDR range or a single IP address.
- A host cannot be in both `allowed_hosts` and `denied_hosts`.
- A range that covers private addresses is accepted, but a function still cannot reach them.

A policy that breaks a rule is `400 CS_VALIDATION_FAILED`.

### 1.13 Signing keys

A tenant signs its versions with an Ed25519 key, and the control plane verifies the `X-CS-Signature` header of each [publish](#14-publish-version) against it. Sous keeps the public half only. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

#### 1.13.1 Rotate signing key

```text
POST /v1/tenants/{tenant}/signing-keys/rotate
```

Makes a new key pair and makes it the tenant's active key. The first rotation creates the tenant's first key. Action: `cs:tenant:signing-key:rotate`.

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

> **Warning:** Store `private_key` before you discard the response. The control plane does not keep it and cannot return it again.

- From now on, only the new key signs publishes.
- Versions signed with the old key keep running, until you [revoke](#1133-revoke-signing-key) it.
- This route ignores `Idempotency-Key`: each request makes a new key.

#### 1.13.2 Get active signing key

```text
GET /v1/tenants/{tenant}/signing-keys/active
```

Returns the public half of the active key. Action: `cs:tenant:signing-key:read`.

Response `200`:

```json
{
  "kid":           "kid_a1b2c3d4e5f6",
  "algorithm":     "ed25519",
  "public_key":    "<base64 32 bytes>",
  "created_at_ms": 1731600000000
}
```

If the active key was revoked, the response has `revoked_at_ms`. The tenant then cannot sign until it rotates.

A tenant that never rotated has no key: `404 CS_SIGNATURE_KEY_NOT_FOUND`.

#### 1.13.3 Revoke signing key

```text
POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke
```

Revokes a key permanently, whether it is active or replaced. Use it when a private key leaks. Action: `cs:tenant:signing-key:revoke`.

> **Warning:** Every version signed with the key stops running. Synchronous calls get `400 CS_SIGNATURE_INVALID`, and queued work fails with it.

A publish signed with the key is `400 CS_SIGNATURE_INVALID` too. To recover, rotate to a new key and publish those versions again, signed with it. A revoked active key stays active, revoked, until you rotate.

Response `200`:

```json
{
  "kid":           "kid_a1b2c3d4e5f6",
  "algorithm":     "ed25519",
  "public_key":    "<base64 32 bytes>",
  "created_at_ms": 1731600000000,
  "revoked_at_ms": 1731700000000
}
```

Revoking a key twice changes nothing and keeps the first `revoked_at_ms`.

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | `kid` is not 1 to 64 letters, digits, `-` and `_` |
| 404 | `CS_NOT_FOUND` | The tenant never had this key |

### 1.14 Audit history

```text
GET /v1/tenants/{tenant}/audit?since=&actor=&action=&limit=&cursor=
```

Returns a [page](#32-pagination-model) of the tenant's audit events, newest first. The control plane records one event for each change, after it stores the change. Action: `cs:audit:read`.

| Query parameter | Default | Meaning |
|---|---|---|
| `since` | 0 | Only events at or after this time, in UNIX milliseconds |
| `actor` | Any | Only events of this principal (`sub`) |
| `action` | Any | Only events with this action, such as `function.publish` |

Response `200`:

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
      "request_id": "req_2f6c1f0e-54a5-4d0c-9d3f-0a7c1a1f6f0b",
      "detail":     { "sha256": "9f...c1", "alias": "prod", "draft_id": "drf_6f0c2b1e9a7d4c53b8e1f02a94d7c6b5" }
    }
  ],
  "next_cursor": "djE6MDkyMjMzNzA..."
}
```

The actions, by resource:

| Resource | Actions |
|---|---|
| `fn://{tenant}/{namespace}/{name}`, with `/draft/{draft_id}`, `@v{version}` or `/alias/{alias}` where it applies | `function.create`, `function.delete`, `function.draft.upload`, `function.publish`, `function.alias.set`, `function.alias.delete` |
| `schedule://{tenant}/{namespace}/{name}` | `schedule.create`, `schedule.update`, `schedule.delete` |
| `cadence://{tenant}/{namespace}/{name}` | `cadence.worker.create`, `cadence.worker.update`, `cadence.worker.delete` |
| `subscription://{tenant}/{namespace}/{name}` | `subscription.create`, `subscription.update`, `subscription.enable`, `subscription.disable`, `subscription.delete` |
| `egress://{tenant}` | `egress.policy.write` |
| `tenant://{tenant}/signing-keys/{kid}` | `tenant.signing_key.rotate`, `tenant.signing_key.revoke` |

- The history keeps each event for `cs_control.limits.activation_ttl_seconds`.
- A page examines at most `plugins.audit.history_limit` events (default 1000), so it can be short and still have a `next_cursor`.
- An event that cannot be decoded is left out, and the server logs it.

A `since` that is not a number from 0 up is `400 CS_VALIDATION_FAILED`. For a permanent record of the events, see [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

### 1.15 Authentication

A client that logs in uses two routes: the first says where to get a token, the second confirms that the control plane accepts it. `cs auth login` does this ([CLI](Developers-CLI#logging-in)).

#### 1.15.1 Identity provider

```text
GET /v1/auth/provider
```

Returns what you need to get a token that this installation accepts. It needs no token, and everything in it is public.

Response `200` (local stack):

```json
{
  "provider":  "tikti",
  "issuer":    "http://127.0.0.1:18081",
  "token_url": "http://127.0.0.1:18081/v1/oauth2/token",
  "audience":  "sous"
}
```

| Field | Meaning |
|---|---|
| `provider` | The authentication driver, `plugins.authn.driver` |
| `issuer` | The `iss` of the tokens the installation accepts: `plugins.authn.tikti.issuer_url`, without a trailing slash |
| `token_url` | Where Tikti exchanges an API key for access tokens (OAuth 2.0 `client_credentials`): `issuer` and `/v1/oauth2/token` |
| `audience` | The Tikti client that the tokens must be issued for: `plugins.authn.tikti.audience` |

#### 1.15.2 Who am I

```text
GET /v1/auth/whoami
```

Returns how the installation reads your token: who you are, your tenant and what you can do. It needs a valid token and no action.

Response `200`:

```json
{
  "sub":        "apikey:ak_x7k2mqp4wnd5rtv3hjlc",
  "tenant":     "acme-dev",
  "roles":      ["cs:function:create", "cs:function:read"],
  "expires_at": 1797559819
}
```

| Field | Meaning |
|---|---|
| `sub` | The token's subject. For a Tikti API key it is `apikey:<key id>` |
| `tenant` | The token's tenant |
| `roles` | The actions and roles the token grants, or `[]` |
| `expires_at` | When the token expires, in UNIX **seconds** |

| Status | Code | Cause |
|---|---|---|
| 401 | `CS_AUTHN_MISSING_TOKEN` | The request has no bearer token |
| 401 | `CS_AUTHN_INVALID_TOKEN` | The token is not valid for this installation |
| 401 | `CS_AUTHN_EXPIRED_TOKEN` | The token expired |

---

## 2. HTTP gateway

The gateway turns an HTTP request into a run of a function, waits, and returns the function's response. [HTTP](Event-Sources-HTTP) explains this path from end to end.

### 2.1 Synchronous invoke

```text
<any method> /v1/web/{tenant}/{namespace}/{function}/{ref}
<any method> /v1/web/{tenant}/{namespace}/{function}/{ref}/*
```

Action: `cs:function:invoke:http`. You also need one of the roles in the version's `config.authz.invoke_http_roles`.

```bash
curl -X POST -H "Authorization: Bearer $(cs auth token)" \
  -H "Content-Type: application/json" -d '{"hello":"world"}' \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/dev
```

| Path parameter | Meaning |
|---|---|
| `tenant` | Your token's tenant |
| `namespace`, `function` | The function |
| `ref` | A version when it is a positive integer, otherwise an alias |
| `*` | Any further path. The function gets the whole path in `event.rawPath`, so it can route on it |

**The request.** The body can be any bytes. The function gets it in base64 as `event.body`, with `event.isBase64Encoded` set to `true`, and gets the other headers in `event.headers`, in lowercase. It never gets your `Authorization` header.

These headers have a meaning for the gateway:

| Header | Effect |
|---|---|
| `Authorization` | The bearer token. Required |
| `Idempotency-Key` | Runs the request once: see [section 2.2](#22-idempotency-contract) |
| `traceparent` | Also reaches the function as `ctx.trigger.source.traceparent` |
| `X-CS-Parent-Activation` | Links the call to the activation that made it. The runtime sets it when a function calls a host in `cs_invoker_pool.parent_activation_hosts`, and the [activation tree](#183-activation-tree) uses it |

**The response.** The function returns an object in the format of AWS Lambda HTTP API version 2.0:

```json
{
  "statusCode":      200,
  "headers":         { "content-type": "application/json" },
  "body":            "{\"ok\": true}",
  "isBase64Encoded": false
}
```

The gateway sends its status, headers and body, and decodes the body first when `isBase64Encoded` is `true`. It adds `X-CS-Answer-From: function`, over any value that the function set.

An error of the gateway itself has the [error envelope](#31-error-envelope) and never has `X-CS-Answer-From`. Check that header to tell a function's error from the gateway's.

**The run:**

- **Nothing is queued.** The gateway passes the call straight to an invoker, and the deadline is the version's `timeout_ms` from now.
- **The activation is stored before the response**, except for a version with `"durability": "async"` ([section 1.8](#18-activations)).
- **A function at its `max_concurrency` makes the call wait** until there is room or the deadline comes. The other limits refuse the call at once.
- **If you disconnect, the function is interrupted** and the activation ends with the status `error`. In `cs-js` the error type is `Canceled`. A request with an `Idempotency-Key` runs to its end instead.
- **Sous never retries a call through the gateway.**

Errors:

| Status | Code | Cause |
|---|---|---|
| 400 | `CS_VALIDATION_FAILED` | The query string is over `cs_http_gateway.limits.max_query_bytes` (default 16 KiB), the headers are over `cs_http_gateway.limits.max_header_bytes` (default 64 KiB), or the `Idempotency-Key` is malformed |
| 400 | `CS_SIGNATURE_INVALID` | The version's signature no longer verifies, for example because its key was revoked |
| 401 | `CS_AUTHN_MISSING_TOKEN`, `CS_AUTHN_INVALID_TOKEN`, `CS_AUTHN_EXPIRED_TOKEN` | No token, or one the installation does not accept |
| 403 | `CS_AUTHZ_RESOURCE_MISMATCH` | The path names another tenant |
| 403 | `CS_AUTHZ_DENIED` | The token lacks `cs:function:invoke:http` |
| 403 | `CS_AUTHZ_ROLE_MISSING` | You have none of the version's `invoke_http_roles` |
| 404 | `CS_NOT_FOUND` | The function, the alias or the version does not exist |
| 409 | `CS_IDEMPOTENCY_CONFLICT` | The key was used with another request, or the same request is still running. The latter has `Retry-After: 1` |
| 413 | `CS_BODY_TOO_LARGE` | The body is over `cs_http_gateway.limits.max_body_bytes` (default 6 MiB) |
| 429 | `CS_RATE_LIMITED` | The tenant or the function is over its request rate. Has `Retry-After` |
| 429 | `CS_TENANT_INFLIGHT_LIMIT` | The tenant uses its whole share of the invoker (64 runs at once by default). `Retry-After: 1` |
| 429 | `CS_CONCURRENCY_LIMIT` | The invoker is at `cs_invoker_pool.workers.max_inflight`, or the function stayed at its `max_concurrency` until the deadline. `Retry-After: 1` |
| 500 | `CS_RUNTIME_MEMORY_LIMIT` | The function used more than its `memory_mb` (error type `MemoryLimitExceeded`) |
| 500 | `CS_RUNTIME_EXCEPTION` | The function failed in another way, or returned nothing |
| 503 | `CS_INVOKER_UNAVAILABLE` | The gateway runs without the `invoker` role and cannot reach the invoker at `cs_invoker_pool.url`, or the invoker could not start a process for the function |
| 504 | `CS_RUNTIME_TIMEOUT` | The function did not end by its deadline. The activation has the status `timeout` and the error type `Timeout` |
| 5xx | `CS_STORAGE_*` | The activation could not be stored. You get this error instead of the function's response |

After a `429`, nothing ran: you can repeat the request.

### 2.2 Idempotency contract

Send an `Idempotency-Key` to make a request safe to repeat: the function runs once, and each repeat gets the response of that run.

```text
Idempotency-Key: order-1234-charge
```

The key has 8 to 128 letters, digits, `-` and `_` (`^[A-Za-z0-9_-]{8,128}$`). It belongs to the caller, the namespace, the function and the `ref`, so different callers can use the same key. All gateway replicas share the keys.

"The same request" means the same method, path, query string and body. Headers do not count.

| You send | You get |
|---|---|
| A new key | The function runs |
| The same request, after the first one ended | The stored response, with `X-CS-Idempotency-Replay: 1`. The function does not run |
| The same request, while the first one runs | `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After: 1`. Repeat it to get the response |
| Another request with the same key | `409 CS_IDEMPOTENCY_CONFLICT` |
| A malformed key | `400 CS_VALIDATION_FAILED` |

What is stored:

- **A function's response with a status below 500** is stored for 1 hour.
- **A request refused before the function ran**, such as a `429`, stores nothing. Repeat it with the same key and the function runs.
- **A function that failed, or returned 500 or above**, is not run again. The repeat gets the outcome from the activation, for as long as the activation is stored.

To run an identical request again, use a new key.

If a request with a key loses its connection or its gateway:

- The function is not interrupted when you disconnect. Ask again with the same key to get its response.
- If the outcome is unknown, because the gateway stopped or the invoker did not answer (`503 CS_INVOKER_UNAVAILABLE`), the key stays held until the function's deadline plus 30 seconds. Repeats get the `409` until then. A repeat after that uses the same activation, and gets its outcome if the first run stored one.

### 2.3 Health and metrics

```text
GET /healthz
GET /readyz
GET /metrics
GET /v1/openapi.json
GET /v1/openapi.yaml
```

These work as on the [control plane](#11-health-and-metrics), without a token, with one difference: the gateway's `/readyz` checks CefasDB only. The gateway does not use codeQ, so it stays ready when codeQ is down.

---

## 3. Common contracts

### 3.1 Error envelope

Every error of both APIs has this body:

```json
{
  "error": {
    "code":       "CS_VALIDATION_FAILED",
    "message":    "colour: is not a field of this request",
    "request_id": "req_2f6c1f0e-54a5-4d0c-9d3f-0a7c1a1f6f0b",
    "details":    [ { "field": "colour", "message": "is not a field of this request" } ]
  }
}
```

| Field | Meaning |
|---|---|
| `code` | Identifies the error. The HTTP status follows from it |
| `message` | Text for people. Do not parse it |
| `request_id` | The request's `X-Request-Id`. Left out of a `401` for a missing or refused token: read the response header there |
| `details` | The invalid fields, each with its path in the request, such as `config.timeout_ms` or `Idempotency-Key`. Only when the error is about specific fields |
| `violations` | Only for `CS_WORKFLOW_NON_DETERMINISTIC`: see [section 1.4](#14-publish-version) |

The control plane refuses a JSON body with a field that the request does not have. This catches misspelled names.

| Status | Codes |
|---|---|
| 400 | The request is invalid: `CS_VALIDATION_*`, `CS_SIGNATURE_MISSING`, `CS_SIGNATURE_INVALID`, `CS_RUNTIME_UNSUPPORTED` |
| 401 | No token, or one the installation does not accept: `CS_AUTHN_*` |
| 403 | You cannot do this: `CS_AUTHZ_*`, `CS_EGRESS_DENIED` |
| 404 | `CS_NOT_FOUND`: a record that the request names, or the path itself, does not exist. Also `CS_SIGNATURE_KEY_NOT_FOUND` and `CS_SECRET_NOT_FOUND` |
| 405 | `CS_METHOD_NOT_ALLOWED`: the path does not serve the method. The `Allow` header lists those it serves |
| 409 | `CS_ALREADY_EXISTS`: another record has the name or the topic. `CS_IDEMPOTENCY_CONFLICT`: a key or a draft was used for another request, or the first request is still running (with `Retry-After`). `CS_CODEQ_NOT_CONNECTED`: a codeQ credential is missing or refused |
| 410 | `CS_ACTIVATION_TTL_EXPIRED` |
| 413 | Too large: `CS_BODY_TOO_LARGE`, `CS_BUNDLE_TOO_LARGE` |
| 422 | The code cannot be published: `CS_WORKFLOW_NON_DETERMINISTIC`, `CS_IMPORT_NOT_FOUND` |
| 429 | A limit, with `Retry-After`: `CS_RATE_LIMITED`, `CS_TENANT_INFLIGHT_LIMIT`, `CS_CONCURRENCY_LIMIT` |
| 500 | `CS_INTERNAL`, and failures of the storage, codeQ or a function that have their own code |
| 503 | A service that Sous needs is out of reach: `CS_STORAGE_UNAVAILABLE`, `CS_CODEQ_UNAVAILABLE`, `CS_IDENTITY_UNAVAILABLE`, `CS_INVOKER_UNAVAILABLE`, `CS_SECRET_UNAVAILABLE` |
| 504 | `CS_RUNTIME_TIMEOUT`: the function did not end by its deadline |

The message of `CS_INTERNAL` does not say what failed. The server's log has the cause, under the same request ID. [Error Codes](Reference-Error-Codes) explains every code and what to do about it.

### 3.2 Pagination model

Every list of the control plane works the same way:

| Query parameter | Default | Meaning |
|---|---|---|
| `limit` | 100 | The most items in a page, 1 to 500 |
| `cursor` | None, the first page | The `next_cursor` of the page before |

The response is `{"items": [...], "next_cursor": "..."}`. To read a whole list, repeat the request with each `next_cursor` until it is empty.

- **Do not stop at a short or empty page.** The activation and audit lists examine a limited number of records for each page, so a page can have fewer items than `limit`, or none, and still have a `next_cursor`.
- **Treat the cursor as opaque.** Send it back as you received it, to the same list.
- `items` is never `null`.
- Each item appears once. An item created while you read appears if it sorts after your cursor.

An invalid `limit` or `cursor` is `400 CS_VALIDATION_FAILED`.

The [activation log](#182-activation-logs) is not one of these lists. It has its own `cursor`, a line offset.

### 3.3 Idempotency headers

Every `POST` and `PUT` of the control plane accepts an `Idempotency-Key`, except the [rotation of a signing key](#1131-rotate-signing-key), which ignores it. The key has the form and the behaviour of the gateway's ([section 2.2](#22-idempotency-contract)):

| You send | You get |
|---|---|
| The same request, after the first one succeeded | The stored response, with `X-CS-Idempotency-Replay: 1`. Nothing runs |
| The same request, while the first one runs | `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After: 1` |
| Another body or query with the same key | `409 CS_IDEMPOTENCY_CONFLICT` |
| A malformed key | `400 CS_VALIDATION_FAILED` |

What differs from the gateway:

- **Scope:** a key belongs to the tenant, the caller, the method and the path.
- **Only a success (2xx) is stored**, for 24 hours. After any error, repeat the request with the same key and it runs again.
- **Hold:** if the server stops during the request, the key stays held for the server's write timeout (`cs_control.http.write_timeout_ms`, default 30 s) plus 30 seconds. For `:invoke` add 15 minutes, the longest a function can run.

A repeated `:invoke` with a key uses the same activation, so the function runs once. This also holds for an asynchronous call that codeQ refused the first time.

**`X-Request-Id`** does not make a request idempotent. It correlates a request with the server's logs. Send your own value or let the server make one; both APIs return it in the response header of the same name.

### 3.4 Versioning policy

`/v1` only grows. Within it, new routes, fields and error codes can appear, and existing ones keep their meaning. Write clients that ignore response fields they do not know.

A change that breaks clients goes under a new prefix (`/v2`), with a deprecation period for `/v1`. See [Migrations](Operators-Migrations) and [Roadmap](Reference-Roadmap). The JSON Schemas of the manifest and of the invocation and its result are in [Schemas](Reference-Schemas).

### 3.5 Related references

- [CLI](Developers-CLI): the same operations from a terminal.
- [Clients](Developers-Clients): the SDKs for this API.
- [Functions](Programming-Model-Functions#lifecycle-draft-version-alias): drafts, versions, aliases and [activations](Programming-Model-Functions#the-activation-the-durable-record).
- [Retries](Managing-Functions-Retries): what happens to queued work when a function fails.
- [Error Codes](Reference-Error-Codes): every code, its cause and what to do.
