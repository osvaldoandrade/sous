# Sample App: HTTP Handler

This sample builds the smallest interesting SOUS function: a self-contained HTTP
handler that responds to incoming requests with JSON. The function is a "user
profile" endpoint. A `GET` returns a JSON object stored in KV under the
caller's tenant prefix; a `POST` writes the body back to the same key and
returns the stored representation. The whole example fits in one `function.js`
and one `manifest.json`, runs unchanged under the `cs fn test` runner (given an
event shaped like the gateway's, see [Test locally](#test-locally)), and
keeps every dependency inside the `cs-js` host so there is no external service
to provision before invoking it.

The scaffold for this template lives under
`internal/cli/templates/files/cs-js/http-handler/` and is produced on disk by `cs fn
init <name> --template http-handler` (see `cmd/cs-cli/main.go` for the
command). The walk-through below assumes the resulting directory contains
`function.js` and `manifest.json` and that the local stack from
[Get Started](Developers-Getting-Started) is already running.

## Handler

The handler is a single ESM module exporting `default`. The runtime resolves
the export, runs the request through it, and treats the returned object as a
FunctionResponse envelope. The handler branches on `event.requestContext.http.method`,
keys KV under `profile:<sub>` (declared in the manifest's `kv.prefixes`), and
returns a JSON body with the canonical `content-type` header. No external
libraries are imported; every primitive used here is provided by `cs-js` or
written out in the file. The gateway always hands the request body over in
base64 (`isBase64Encoded: true`), and the `goja` runtime has no `atob`, so
the handler carries a small decoder.

```javascript
// function.js
const B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

// The gateway sends the body in base64, and goja has no atob.
function decodeBase64(text) {
  let bits = 0, value = 0, bytes = ""
  for (const c of text.replace(/=+$/, "")) {
    value = (value << 6) | B64.indexOf(c)
    bits += 6
    if (bits >= 8) {
      bits -= 8
      bytes += String.fromCharCode((value >> bits) & 0xff)
    }
  }
  return decodeURIComponent(escape(bytes)) // UTF-8 bytes to text
}

export default async function handle(event, ctx) {
  const method = event.requestContext.http.method
  const key = "profile:" + ctx.principal.sub

  cs.log.info({
    activation_id: ctx.activation_id,
    method,
    key,
  })

  if (method === "GET") {
    const stored = cs.kv.get(key)
    if (!stored) {
      return {
        statusCode: 404,
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ error: "not_found", key }),
        isBase64Encoded: false,
      }
    }
    return {
      statusCode: 200,
      headers: { "content-type": "application/json" },
      body: JSON.stringify(stored),
      isBase64Encoded: false,
    }
  }

  if (method === "POST") {
    const raw = event.isBase64Encoded
      ? decodeBase64(event.body || "")
      : event.body || "{}"
    let profile
    try {
      profile = JSON.parse(raw)
    } catch (e) {
      return {
        statusCode: 400,
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ error: "invalid_json" }),
        isBase64Encoded: false,
      }
    }
    cs.kv.set(key, profile, { ttlSeconds: 3600 })
    return {
      statusCode: 200,
      headers: { "content-type": "application/json" },
      body: JSON.stringify(profile),
      isBase64Encoded: false,
    }
  }

  return {
    statusCode: 405,
    headers: { "content-type": "application/json", "allow": "GET, POST" },
    body: JSON.stringify({ error: "method_not_allowed" }),
    isBase64Encoded: false,
  }
}
```

Three properties of the handler are worth calling out before moving on. First,
the handler is synchronous in its KV access: `cs.kv.get` and `cs.kv.set` are
direct host calls, not promises; `cs.kv.get` returns `null` for a key that is
not set, and a stored object comes back as an object. Second, the response is never base64-encoded
because the body is already a UTF-8 JSON string; setting `isBase64Encoded:
false` lets the HTTP gateway pass the body through without re-decoding (see
[HTTP Invoke Path](Event-Sources-HTTP) for the round-trip rules). Third, the
handler never invents a request ID, never reads `Date.now()`, and never
depends on activation state surviving between calls; those properties make
the same code reusable from a scheduled trigger without modification.

## Manifest

The manifest is the only piece of policy that travels with the bundle. It
declares the runtime, the entry point, the limits, and the capability surface
the function is allowed to touch at runtime. The capability fields are
enforced by the runtime on every host call; the publish endpoint
additionally validates the manifest (schema name, runtime, entry, handler,
limits and capabilities, in `Manifest.Validate` of
`internal/domain/manifest.go`; the JSON Schema in `spec/cs.function.script.v1.json`
describes the same document) before the bundle is stored.

```json
{
  "name": "user-profile",
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": { "timeoutMs": 3000, "memoryMb": 64, "maxConcurrency": 1 },
  "capabilities": {
    "kv":    { "prefixes": ["profile:"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": [] },
    "http":  { "allowHosts": [], "timeoutMs": 1500 }
  }
}
```

A few details are load-bearing. The `kv.prefixes` array restricts the keys
the function may touch; an attempt to call `cs.kv.set("other:foo", ...)` from
this bundle is rejected by the host with `CS_RUNTIME_CAPABILITY_DENIED`. The
`http.allowHosts` array is empty because the handler does not need outbound
HTTP; an attempt to call `cs.http.fetch("https://example.com")` is denied
even when the host appears in tenant configuration, because the manifest
itself never asked for it. Roles are not part of the manifest; they are
attached at publish time and govern who is allowed to invoke, not what the
code is allowed to do.

## Publish

The publish step creates the function once, uploads the bundle as a draft,
then promotes the draft to an immutable version with the role allowlist that
gates HTTP invocations. The roles of a caller are the scopes and the `roles`
claim of its Tikti token, so the allowlist below names the action
`cs:function:invoke:http` that the tenant's API keys carry, as described in
[IAM with Tikti](Enabled-Services-Tikti-IAM); the gateway will refuse to
invoke the function if the caller's token does not include it.

```bash
./bin/cs fn create user-profile
./bin/cs fn draft upload user-profile --path .
./bin/cs fn publish user-profile \
  --draft <draft_id> \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http
./bin/cs fn alias set user-profile prod --version 1
```

After this completes, the gateway resolves `prod` to version `1` for every
request, and a `cs fn alias set user-profile prod --version 2` later swaps
traffic with no client change.

## Invoke

The HTTP gateway exposes the function at the canonical URL. With a Tikti
bearer token that carries `cs:function:invoke:http`, such as the token of
the CLI's session, the round trip looks like:

```bash
# Write a profile.
curl -sS -X POST \
  -H "Authorization: Bearer $(cs auth token)" \
  -H "Content-Type: application/json" \
  -d '{"name":"Ada Lovelace","email":"ada@example.com"}' \
  https://gw.example.com/v1/web/t_abc123/default/user-profile/prod

# Read it back.
curl -sS \
  -H "Authorization: Bearer $(cs auth token)" \
  https://gw.example.com/v1/web/t_abc123/default/user-profile/prod
```

The expected response for the read is:

```json
{
  "name": "Ada Lovelace",
  "email": "ada@example.com"
}
```

with `200 OK` and `content-type: application/json`. If the caller's token is
missing `cs:function:invoke:http`, the gateway returns `403`
`CS_AUTHZ_ROLE_MISSING`; if the key has not been written, the handler itself
returns `404` with `{"error":"not_found"}`.

## Test locally

`cs fn test` passes the event file as it is, so the file must look like what
the gateway builds: a `requestContext.http.method` and, for a `POST`, the
body in base64.

```bash
printf '{"requestContext":{"http":{"method":"POST"}},"isBase64Encoded":true,"body":"%s"}' \
  "$(printf '{"name":"Ada Lovelace"}' | base64)" > post.json
./bin/cs fn test --path . --event post.json
```

The run succeeds with the profile in `Result.body`. Its `cs.kv` lasts only
as long as the command, so a `GET` in a second `cs fn test` finds nothing and
answers `404`; `ctx.principal.sub` is `cli` locally.

## End-to-end flow

The sequence diagram below shows the full path on a `GET`: the client speaks
to the HTTP gateway, and the gateway resolves the alias and hands the
`InvocationRequest` straight to an invoker. That is a function call when the
gateway and the invoker run in one process, and `POST /internal/v1/invoke`
on the invoker's listener when they run apart. No queue is involved. The
invoker loads the bundle and runs the handler, the handler reads KV through
the host-bound `cs.kv` capability, the invoker records the activation and
its log in one durable write, and the gateway writes the function's result
back as the HTTP response.

```mermaid
sequenceDiagram
  participant C as Client
  participant G as HTTP gateway
  participant I as Invoker
  participant K as CefasDB

  C->>G: GET /v1/web/.../user-profile/prod
  G->>G: Validate Tikti token + invoke_http_roles
  G->>I: Invoke(InvocationRequest), no queue
  I->>I: Load bundle + enforce capabilities
  I->>K: cs.kv.get("profile:<sub>")
  K-->>I: stored value
  I->>K: Record the activation and its log (one write)
  I-->>G: InvocationResult
  G-->>C: 200 OK + JSON body
```

A `POST` follows the same shape with a `cs.kv.set` instead of a `cs.kv.get`;
both branches share the gateway path.

Some answers come from the platform and not from the handler. When the
invoker or the tenant already runs as many functions as it is allowed to,
the gateway answers `429` at once, with `Retry-After: 1`; the function did
not run, so the client may repeat the request. The function's own
`maxConcurrency`, which is `1` in this manifest, does not refuse at once:
concurrent callers wait in line for the function, and one whose deadline
comes while it waits gets `429 CS_CONCURRENCY_LIMIT`. When no invoker can
be reached, the gateway answers `503 CS_INVOKER_UNAVAILABLE`. A client that
disconnects before the answer interrupts the function, unless its request
carries an `Idempotency-Key`.

For the full endpoint contract, idempotency rules, and response mapping, see
[HTTP Invoke Path](Event-Sources-HTTP). For the broader cs-js authoring guide,
see [Creating Functions: JavaScript](Creating-Functions-JavaScript). For how
the gateway maps HTTP into the canonical event envelope, see
[Event Sources: HTTP](Event-Sources-HTTP).
