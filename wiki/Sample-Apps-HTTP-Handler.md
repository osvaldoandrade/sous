# Sample App: HTTP Handler

A small HTTP endpoint that stores a user profile. A `POST` saves the JSON you send, and a `GET` returns it. The profile is kept in `cs.kv`, the tenant's key-value store, under the caller's own key.

Use this sample to see how a function reads an HTTP request, stores data and returns status codes.

## Before you start

- Run the local stack and log in, as in [Getting Started](Developers-Getting-Started).
- Run every command from the root of the repository.

Create the directory from the HTTP template:

```bash
./bin/cs fn init user-profile --template http-handler
```

Then replace `function.js` and `manifest.json` in `user-profile/` with the files below.

## The function

```javascript
// function.js

// The gateway sends the body in base64: its text, as UTF-8.
function decodeBase64(text) {
  return new TextDecoder().decode(Uint8Array.fromBase64(text))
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

How it works:

- **The request.** `event` describes the HTTP request. The gateway always sends the body in base64 (`isBase64Encoded: true`), so the function decodes it before it parses the JSON.
- **The key.** `ctx.principal.sub` identifies the caller. Each caller reads and writes only their own profile.
- **The store.** `cs.kv.get` and `cs.kv.set` return at once, without a promise. `get` returns `null` for a key that is not set, and an object if you stored an object. `ttlSeconds: 3600` deletes the profile after an hour.
- **The response.** The body is text, so `isBase64Encoded` is `false` and the gateway sends it as it is.

The function needs an HTTP request: with another trigger, such as a schedule, the event has no `requestContext` and the function fails.

## The manifest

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

- `kv.prefixes` limits the function to keys that start with `profile:`. A call such as `cs.kv.set("other:foo", ...)` fails with `CS_RUNTIME_CAPABILITY_DENIED`.
- `http.allowHosts` is empty, so every `cs.http.fetch` is refused, whatever the tenant's own configuration allows.
- `maxConcurrency` is `1`: the version handles one request at a time, and others wait. Raise it for real traffic.

The manifest does not say who may call the function. You decide that when you publish. [Schemas](Reference-Schemas) lists every field and its limits.

## Test it on your machine

`cs fn test` passes the event file to the function as it is, so write one that looks like a request through the gateway:

```bash
printf '{"requestContext":{"http":{"method":"POST"}},"isBase64Encoded":true,"body":"%s"}' \
  "$(printf '{"name":"Ada Lovelace"}' | base64)" > user-profile/post.json
./bin/cs fn test user-profile --event user-profile/post.json \
  --stack .stack/run/sous.yaml --tenant acme-dev
```

The result has the status code `200` and the profile in its body.

`--stack` gives the function the storage of your local stack. Without it, the function has no `cs.kv`, and the run fails at `cs.kv.set` with a message that says so.

A `GET` in a second run finds the profile, for the hour that it is kept:

```bash
./bin/cs fn test user-profile --data '{"requestContext":{"http":{"method":"GET"}}}' \
  --stack .stack/run/sous.yaml --tenant acme-dev
```

In a local run `ctx.principal.sub` is `cli`, so the key is `profile:cli`.

## Publish it

```bash
./bin/cs fn create user-profile
./bin/cs publish user-profile user-profile \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http
./bin/cs alias set user-profile prod 1
```

`--invoke-http-roles` names who may call the version. A caller's roles are the scopes and the `roles` claim of its Tikti token. The tokens of your API key carry `cs:function:invoke:http`. See [Tikti IAM](Enabled-Services-Tikti-IAM).

The **alias** `prod` points at version 1. To release version 2 later, run `./bin/cs alias set user-profile prod 2`. Clients keep the same URL.

## Call it

```bash
# Write a profile.
curl -sS -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "Content-Type: application/json" \
  -d '{"name":"Ada Lovelace","email":"ada@example.com"}' \
  http://localhost:8081/v1/web/acme-dev/default/user-profile/prod

# Read it back.
curl -sS \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  http://localhost:8081/v1/web/acme-dev/default/user-profile/prod
```

Both calls return `200` with `content-type: application/json` and the profile, which has these fields:

```json
{
  "name": "Ada Lovelace",
  "email": "ada@example.com"
}
```

The function itself returns the other status codes of the endpoint:

| Status | Body | When |
|---|---|---|
| `400` | `{"error":"invalid_json"}` | The body of a `POST` is not JSON |
| `404` | `{"error":"not_found","key":"profile:..."}` | The caller has no profile, or it expired |
| `405` | `{"error":"method_not_allowed"}` | The method is not `GET` or `POST` |

Sous returns these, without running the function to its end:

| Response | When | What the client can do |
|---|---|---|
| `403 CS_AUTHZ_DENIED` | The token does not carry the action `cs:function:invoke:http` | Use a token that has it |
| `403 CS_AUTHZ_ROLE_MISSING` | The token has none of the roles in the version's `--invoke-http-roles` | Use a token that has one |
| `429`, with `Retry-After: 1` | The invoker or the tenant already runs as many functions as allowed. The function did not run | Repeat the request |
| `429 CS_CONCURRENCY_LIMIT` | The request waited for its turn, because of `maxConcurrency`, until its deadline passed | Repeat the request, or raise `maxConcurrency` |
| `503 CS_INVOKER_UNAVAILABLE` | The gateway cannot reach an invoker | Repeat the request later |

If a client disconnects before the response, Sous interrupts the function, unless the request has an `Idempotency-Key` header.

## What happens during a `GET`

```mermaid
sequenceDiagram
  participant C as Client
  participant G as HTTP gateway
  participant I as Invoker
  participant K as CefasDB

  C->>G: GET /v1/web/.../user-profile/prod
  G->>G: check the token and the roles
  G->>I: run the function (no queue)
  I->>I: load the code
  I->>K: cs.kv.get("profile:<sub>")
  K-->>I: stored profile
  I->>K: record the activation and its log
  I-->>G: result
  G-->>C: 200 and the profile
```

A `POST` follows the same path with `cs.kv.set`. When the gateway and the invoker run in separate processes, the gateway calls the invoker over HTTP, at `POST /internal/v1/invoke`.

## Next steps

- [HTTP](Event-Sources-HTTP): the full request event, the response rules and idempotency.
- [JavaScript](Creating-Functions-JavaScript): everything `cs-js` gives a function.
- [Promote Through Aliases](Tutorial-Promote-Through-Aliases): release a second version safely.
