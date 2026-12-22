# Developers: Clients

SOUS does not ship language-specific SDKs in v0.1. A search of the repository under `cmd/`, `internal/`, and the root tree turns up no `sdk/` or `clients/` directory, and the only client surface that lives outside the Go monorepo is the npm wrapper at `npm/cs/`, which is not a programmatic SDK at all but a thin installer for the prebuilt Go CLI binary. There is therefore no `@sous/client`, no `sous-python`, and no `sous-go` library — and there is no plan to publish one until tenants demonstrate concrete demand.

The two supported integration paths are deliberately narrow. The first is the `cs` CLI binary, written in Go (see `cmd/cs-cli`), distributed either by the shell installer at `install.sh` (`curl … | sh`) or by `npm install -g @osvaldoandrade/cs`. The CLI handles authentication against Tikti, local development, draft upload, publish, alias management, and invoke. The second path is raw HTTP against the documented REST surface in [REST API](Developers-REST-API), authenticated with a Tikti bearer token. Every operation the CLI performs is a thin wrapper over those HTTP calls, which means any HTTP client in any language is sufficient.

The decision to skip SDKs in v0.1 is intentional. The control-plane surface is small and stable — about thirty endpoints, all JSON over HTTPS — and the synchronous invoke answer is fixed as `InvokeResult` in the OpenAPI document. Both the control plane and the gateway serve an OpenAPI document of the API at `GET /v1/openapi.json` (and `/v1/openapi.yaml`), without a token, which a client generator can read; see [REST API](Developers-REST-API). The CLI is the ergonomic path for humans and agents; the REST API is the integration path for services. Generating idiomatic SDKs in three or four languages and keeping them in sync with the control plane is not a fight worth picking before there is a steady stream of clients asking for one. When that demand materializes, the OpenAPI document and the Go types of package `api` (`api/`), the v1 contract that tests keep equal, are what clients are built on.

## Calling SOUS from any language

Every endpoint accepts `application/json` and returns `application/json`. Authentication is `Authorization: Bearer <tikti_token>` on every call (see [IAM with Tikti](Enabled-Services-Tikti-IAM)). The base URL is the control plane's listener for lifecycle operations and the HTTP gateway's listener for HTTP invokes (ports 8080 and 8081 of `cs-server` by default); in many deployments both ride on the same fronting LB under different path prefixes.

Publish a new version of a previously-uploaded draft:

```bash
curl -sS -X POST "https://control.example.com/v1/tenants/t_abc123/namespaces/payments/functions/reconcile/versions" \
  -H "Authorization: Bearer $TIKTI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "draft_id": "drf_01H...",
    "config": {
      "timeout_ms": 3000,
      "memory_mb": 64,
      "max_concurrency": 1,
      "authz": { "invoke_http_roles": ["role:app"] }
    }
  }'
```

Invoke a function synchronously through the API path:

```bash
curl -sS -X POST "https://control.example.com/v1/tenants/t_abc123/namespaces/payments/functions/reconcile:invoke" \
  -H "Authorization: Bearer $TIKTI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "ref":  { "alias": "prod" },
    "mode": "sync",
    "event": { "order_id": "o_42" }
  }'
```

Invoke through the HTTP gateway, where the URL path itself routes to the function and the request body becomes the event payload:

```bash
curl -sS -X POST "https://gateway.example.com/v1/web/t_abc123/payments/reconcile/prod" \
  -H "Authorization: Bearer $TIKTI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{ "order_id": "o_42" }'
```

Read an activation record by id:

```bash
curl -sS "https://control.example.com/v1/tenants/t_abc123/activations/$ACTIVATION_ID" \
  -H "Authorization: Bearer $TIKTI_TOKEN"
```

These four shapes — publish, sync invoke (API), HTTP invoke (gateway), and activation read — are the working set for almost every integration. A version published without `authz.invoke_http_roles` refuses every caller of both invoke paths with `403 CS_AUTHZ_ROLE_MISSING`, so the publish above names the role the callers hold.

## Node.js

Node 18+ ships a global `fetch`, so no dependency is required. The example below publishes a draft and then invokes the resulting version through the HTTP gateway.

```javascript
const CONTROL = process.env.SOUS_CONTROL_URL;
const GATEWAY = process.env.SOUS_GATEWAY_URL;
const TOKEN   = process.env.TIKTI_TOKEN;

const headers = {
  "Authorization": `Bearer ${TOKEN}`,
  "Content-Type":  "application/json",
};

async function publish(tenant, ns, fn, draftId) {
  const res = await fetch(
    `${CONTROL}/v1/tenants/${tenant}/namespaces/${ns}/functions/${fn}/versions`,
    {
      method: "POST",
      headers,
      body: JSON.stringify({
        draft_id: draftId,
        config: {
          timeout_ms: 3000,
          memory_mb: 64,
          authz: { invoke_http_roles: ["role:app"] },
        },
      }),
    },
  );
  if (!res.ok) throw new Error(`publish failed: ${res.status} ${await res.text()}`);
  return res.json();
}

async function invokeHTTP(tenant, ns, fn, ref, payload) {
  const res = await fetch(
    `${GATEWAY}/v1/web/${tenant}/${ns}/${fn}/${ref}`,
    { method: "POST", headers, body: JSON.stringify(payload) },
  );
  // The body is whatever the function answered, with its statusCode.
  // A CS_* error envelope means the platform answered instead: see
  // "Result-failure vs internal-error" below.
  return { status: res.status, body: await res.text() };
}

const { version } = await publish("t_abc123", "payments", "reconcile", "drf_01H...");
const result = await invokeHTTP("t_abc123", "payments", "reconcile", version, { order_id: "o_42" });
console.log(result);
```

## Python

Python uses `requests`. The same two operations look like this:

```python
import os
import requests

CONTROL = os.environ["SOUS_CONTROL_URL"]
GATEWAY = os.environ["SOUS_GATEWAY_URL"]
TOKEN   = os.environ["TIKTI_TOKEN"]

HEADERS = {
    "Authorization": f"Bearer {TOKEN}",
    "Content-Type":  "application/json",
}

def publish(tenant: str, ns: str, fn: str, draft_id: str) -> dict:
    url = f"{CONTROL}/v1/tenants/{tenant}/namespaces/{ns}/functions/{fn}/versions"
    body = {
        "draft_id": draft_id,
        "config":   {
            "timeout_ms": 3000,
            "memory_mb": 64,
            "authz": {"invoke_http_roles": ["role:app"]},
        },
    }
    r = requests.post(url, json=body, headers=HEADERS, timeout=10)
    r.raise_for_status()
    return r.json()

def invoke_http(tenant: str, ns: str, fn: str, ref: str, event: dict) -> tuple:
    url = f"{GATEWAY}/v1/web/{tenant}/{ns}/{fn}/{ref}"
    r = requests.post(url, json=event, headers=HEADERS, timeout=10)
    # The body is whatever the function answered, with its statusCode. A
    # CS_* error envelope means the platform answered instead: see
    # "Result-failure vs internal-error" below.
    return r.status_code, r.text

if __name__ == "__main__":
    v = publish("t_abc123", "payments", "reconcile", "drf_01H...")
    out = invoke_http("t_abc123", "payments", "reconcile", str(v["version"]), {"order_id": "o_42"})
    print(out)
```

## Go

Go programs use the Go SDK, package `client` (`github.com/osvaldoandrade/sous/client`), whose source is in [`client/`](https://github.com/osvaldoandrade/sous/tree/main/client). It depends on the standard library and package `api` alone, and follows the design that every SDK of Sous shares, [`sdk/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md): the same options, tokens, errors, retries and lists, and a method for each operation of the OpenAPI document. Its godoc has the rest, with examples.

```bash
go get github.com/osvaldoandrade/sous/client
```

A client holds the control plane, the gateway, the tenant and the namespace of its calls, and where its token comes from. Its services group the calls by resource, and every call takes a context. The example below publishes the function in a directory, invokes it through the API and through the gateway, and reads the log of the activation.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/client"
)

func main() {
	// A Tikti API key of the tenant, exchanged for access tokens that are
	// renewed before they expire. The control plane names the token URL.
	tokens, err := client.NewAPIKeySource(os.Getenv("SOUS_API_KEY"), client.APIKeyOptions{
		BaseURL: os.Getenv("SOUS_CONTROL_URL"),
	})
	if err != nil {
		log.Fatal(err)
	}
	c, err := client.New(client.Options{
		BaseURL:     os.Getenv("SOUS_CONTROL_URL"),
		GatewayURL:  os.Getenv("SOUS_GATEWAY_URL"),
		Tenant:      "t_abc123",
		Namespace:   "payments",
		TokenSource: tokens,
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := run(ctx, c); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, c *client.Client) error {
	// Create the function when it is missing, upload ./reconcile (its
	// manifest.json and entry file), publish it, and point prod at it.
	deployed, err := c.Functions.Deploy(ctx, "./reconcile", client.DeployOptions{
		Alias:  "prod",
		Config: api.VersionConfig{Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"role:app"}}},
	})
	if err != nil {
		return err
	}
	fmt.Println("published version", deployed.Version.Version)

	// Through the API: a function that ran and failed is no error.
	result, err := c.Invocations.Sync(ctx, "reconcile", api.InvokeRef{Alias: "prod"}, map[string]any{"order_id": "o_42"})
	if err != nil {
		return err
	}
	fmt.Println(result.ActivationID, result.Status)

	// Through the gateway: the answer is the function's, whatever its status.
	resp, err := c.Invocations.HTTP(ctx, client.WebRequest{
		Function: "reconcile", Ref: "prod", Method: http.MethodPost, Path: "orders/o_42",
		Header: http.Header{"Content-Type": {"application/json"}},
		Body:   []byte(`{"paid":true}`),
	}, client.IdempotencyKey(client.NewIdempotencyKey()))
	if err != nil {
		return err
	}
	fmt.Println(resp.StatusCode, string(resp.Body))

	for line, err := range c.Logs.List(ctx, result.ActivationID, client.ListOptions{}) {
		if err != nil {
			return err
		}
		fmt.Println(line.Line)
	}
	return nil
}
```

What the client does for its caller:

- **Tokens.** `client.StaticToken` sends a token issued elsewhere. `client.NewAPIKeySource` exchanges a Tikti API key through `client_credentials` at the token URL, which it reads from `GET /v1/auth/provider` or is given, keeps the token, and renews it shortly before it expires; concurrent calls share one exchange. A call answered with `401` asks the source for a new token once, and is sent once more. A client may start without a tenant, call `c.Auth.Whoami`, and continue with `c.WithTenant(who.Tenant)`.
- **Errors.** Every answer outside 2xx is a `*client.APIError` with the status, the `CS_*` code, the message, the request ID, `Retry-After` and the fields at fault, read from the error envelope. `client.IsNotFound`, `client.IsConflict` and `client.ErrorCodeOf` read it. An answer that is not an envelope, such as the HTML of a proxy, is an `APIError` with the code `CS_INTERNAL`. A network failure stays the error of `net/http`, wrapped. On the gateway an error envelope is the platform's, such as `500 CS_RUNTIME_EXCEPTION`, and any other answer is the function's.
- **Retries.** A call is repeated only when repeating it cannot do its work twice: a call with `client.IdempotencyKey`, whatever its method; a `GET`, `PUT` or `DELETE` of the control plane; or a `GET` or `HEAD` through the gateway, since the function behind its other methods may not be idempotent. `c.SigningKeys.Rotate` is never repeated. A call is repeated after a network failure without an answer, and after `429` or `503` (through the gateway, only the gateway's own, in the error envelope), waiting for `Retry-After` or for an exponential backoff with jitter; never after `500` or `504`. `client.RetryPolicy` sets the number of attempts, 3 by default, and 1 turns retries off. Make the key once per operation, before its first attempt.
- **Lists.** Each list has `ListPage`, one page, and `List`, an `iter.Seq2` of every item, page after page. The log of an activation pages by line offsets: `c.Logs.ListPage` returns a page as the operation answers it, an `api.ActivationLogs`, and `c.Logs.List` yields its lines as `api.LogEntry`, each with its offset.
- **Waiting.** `c.Invocations.Async` queues a run and returns its activation; `c.Invocations.Wait` reads it with `?wait=` until it ends. `c.Logs.Follow` reads the log of a running activation as NDJSON and waits for more, until the log ends.
- **Deploys and signatures.** `c.Functions.Deploy` sends the configuration the version is stored with, every field explicit: the configuration of the options, with the limits it leaves at 0 and the capabilities it leaves out taken from the manifest, as the server takes them. An installation that requires signatures verifies a publish over that configuration and the bundle (see [the configuration digest](Managing-Functions-Signing-and-SBOM#the-configuration-digest)). `DeployOptions.Sign` is given exactly what the publish sends; `client.Ed25519Signer(kid, key)` signs it with the private key that `c.SigningKeys.Rotate` returned, or its 32-byte seed, and `client.SigningPayload` writes the bytes to sign for a signer of your own. A manifest that declares imports cannot be signed before its publish, which adds them to the bundle, so `Deploy` refuses to sign one, before it sends anything.
- **Paths.** Every name is escaped as one segment of the path, so a name holding `/`, `?`, `#` or `..` cannot reach another route.

## The npm wrapper

The package `@osvaldoandrade/cs` (source at `npm/cs/`) is not an SDK. It is a 200-line postinstall script (`npm/cs/scripts/postinstall.js`) that downloads the prebuilt Go CLI binary from the matching GitHub Release and drops it under `bin/cs-bin` in the package directory. The `bin` entry in `npm/cs/package.json` then makes `cs` resolvable on the user's `PATH`.

Install globally:

```bash
npm install -g @osvaldoandrade/cs
cs --help
```

Pin to a specific version (recommended for CI):

```bash
npm install -g @osvaldoandrade/cs@<version>   # a release, such as 1.2.3
```

The version in `npm/cs/package.json` is the source of truth: the postinstall script reads it, builds the GitHub Release tag as `v<version>`, and downloads `cs-<goos>-<goarch>[.exe]` along with `SHA256SUMS.txt`. The wrapper supports `linux`, `darwin`, and `windows` on `amd64` and `arm64`; any other host fails the postinstall step with a clear error. Two environment variables override the download source for forks or mirrors:

- `SOUS_GH_OWNER` (default `osvaldoandrade`)
- `SOUS_GH_REPO`  (default `sous`)

If the release repository is private, set `GITHUB_TOKEN` or `GH_TOKEN` so the postinstall download can authenticate against the GitHub API.

Common troubleshooting:

- `unsupported platform` or `unsupported arch` — the host is not in the matrix; fall back to building from source with `make build` in the monorepo, or use the shell installer `curl … | sh` from `install.sh`.
- `HTTP 404 for …/cs-<goos>-<goarch>` — the version pinned in `package.json` does not have a published release asset for the host's OS/arch combination. Pin a known-good version.
- `sha256 mismatch` — the download stream was corrupted or the release was retagged. Reinstall; if the error persists, the release is compromised and should be reported.

Installs that do not need the binary at all (for example, npm projects that pull `@osvaldoandrade/cs` only into a dev dependency tree on CI runners where the CLI will not actually run) can set `npm_config_ignore_scripts=true` to skip the postinstall.

## Authentication

Every HTTP call carries a Tikti bearer token in the `Authorization` header. The CLI obtains its token with `cs auth login`: it exchanges a Tikti API key of the tenant for an access token at Tikti's `/v1/oauth2/token` (OAuth 2.0 `client_credentials`), stores the key and the token in `credentials.json` of its profile, under the user's configuration directory (`$HOME/.config/sous/` on Linux), and replaces the token before it expires; `cs auth token` prints the current one. Programmatic clients should obtain a token from Tikti directly with the same OIDC flow they would use for any other Tikti-protected service; `GET /v1/auth/provider` on the control plane names the Tikti, the token endpoint and the audience that the installation accepts. Tokens are short-lived; long-running clients refresh on `CS_AUTHN_EXPIRED_TOKEN`.

The gateway validates the token on every request and then checks three things. The tenant in the URL must be the tenant of the token (`403 CS_AUTHZ_RESOURCE_MISMATCH` otherwise), so a client with a valid token for tenant A cannot invoke functions belonging to tenant B even if the URL targets them. The token must grant the action `cs:function:invoke:http` (`403 CS_AUTHZ_DENIED`). And the caller must hold one of the roles in the version's `authz.invoke_http_roles` (`403 CS_AUTHZ_ROLE_MISSING`).

The gateway does not pass the token on. The invocation it hands to the invoker carries the verified caller as the principal, its `sub` and `roles`, which the function reads as `ctx.principal`, and the `Authorization` header is left out of the `headers` of the event.

The full token lifecycle, action vocabulary, and resource model live in [IAM with Tikti](Enabled-Services-Tikti-IAM). Programmatic clients should read that page before integrating; the action names (`cs:function:invoke:http`, `cs:function:invoke:api`, `cs:activation:read`, etc.) drive every 403 the gateway emits.

## Idempotency and retries

The HTTP gateway, and every `POST` and `PUT` of the control plane (see [REST API](Developers-REST-API#33-idempotency-headers)), accept an `Idempotency-Key` request header for client-supplied idempotency keys. This section is about the gateway. The key must match `[A-Za-z0-9_-]{8,128}` (enforced in `internal/roles/gateway/idempotency_mw.go`). When present, the gateway:

1. fingerprints the request (method, path, query string and body) with SHA-256,
2. looks for a stored answer under the caller, the function reference and the key, and
3. derives a deterministic `activation_id` from both.

If the client repeats the same request with the same key, the gateway replays the cached response verbatim and stamps `X-CS-Idempotency-Replay: 1` so the client can distinguish a replay from a fresh execution. If the client sends a different request with the same key, the gateway returns `409 CS_IDEMPOTENCY_CONFLICT` without re-invoking — the protocol assumes the key uniquely identifies the request, not just the operation.

Only what the function answered is stored under the key. A request that was refused before the function ran, for example with `429` because the invoker was at a limit or with `503` because no invoker could be reached, is not stored, so repeating it with the same key runs the function. A request that carries a key is also not interrupted when its client disconnects: the function runs to its end and the answer is stored, so the client that asks again with the same key gets the answer of that one run. A request without a key is interrupted when its client goes away.

A retry strategy on top of that looks like exponential backoff with full jitter:

```python
import random, time

def with_retry(call, *, attempts=5, base=0.2, cap=5.0):
    key = generate_idempotency_key()  # stable across all retries of one logical op
    for i in range(attempts):
        try:
            return call(idempotency_key=key)
        except TransientError:
            if i == attempts - 1:
                raise
            sleep = min(cap, base * (2 ** i)) * random.random()
            time.sleep(sleep)
```

Two rules that prevent the common bugs:

- Generate the idempotency key once per logical operation, before the first attempt. Reusing a fresh key on every retry defeats the entire mechanism.
- Retry on `5xx` and on connection-level failures. Retry on `429` after the time its `Retry-After` header names: the request was refused for lack of room or for its rate, and the function did not run. Do not retry on any other `4xx`; those are client errors and a retry will produce the same response.

The gateways replay a stored answer for one hour. After that, the same request with the same key still gets the result of its first activation for as long as that activation is stored, without the replay header. To run an identical request again, use a new key.

## Result-failure vs internal-error

A clean separation between platform failures and function failures is the most important contract a client must internalize, and it does not match the HTTP status code one-for-one.

The two invoke paths report a function's failure differently.

The HTTP gateway answers with the function's own response when the function returned one: its `statusCode`, its headers and its body, whatever the status. A function that chooses `400` or `500` gets exactly that, with its own body. When the function failed instead, the gateway answers with a `CS_*` error envelope: `500 CS_RUNTIME_EXCEPTION` (it threw, or returned no valid result), `504 CS_RUNTIME_TIMEOUT` (it reached its timeout) or `500 CS_RUNTIME_MEMORY_LIMIT` (it held more than its memory). The body tells the two apart: a `{"error": {"code": "CS_..."}}` envelope came from the platform, anything else from the function.

The other `5xx` answers are infrastructure failures. The gateway or the control plane could not complete the request: CefasDB unreachable, no invoker reachable (`503 CS_INVOKER_UNAVAILABLE`), the write that records the activation failed, or, for an API call in async mode, the queue did not take the invocation. These are safe to retry with the same idempotency key: if the function finished in the meantime, the retry gets its result. After a `CS_RUNTIME_*` answer the function itself failed: a retry with the same key returns the same failure, and running the function again takes a new key.

The control plane's API invoke path (`POST …/functions/{name}:invoke`) answers a synchronous call that ran with `200` and an `InvocationResult`: `status` is `success` or `error`; on a failure `result` is `null` and `error` carries `{ type, message, stack }`. A function that reached its timeout is `504 CS_RUNTIME_TIMEOUT` instead, whose message names the activation. The shape is `InvokeResult` in the OpenAPI document, `api.InvokeResult` in Go. Do not retry a failure blindly: it is usually deterministic with respect to the input.

Concretely, a robust client distinguishes these buckets:

| Symptom                                                   | Bucket           | Action                                  |
| --------------------------------------------------------- | ---------------- | --------------------------------------- |
| Transport error; `5xx` with a `CS_*` code other than `CS_RUNTIME_*` | Infrastructure | Retry with idempotency key + backoff |
| `429` with `Retry-After`                                  | At a limit       | Nothing ran; wait, then repeat          |
| Other `4xx` with a `CS_*` envelope                        | Client error     | Fix the request; do not retry           |
| `500` or `504` with `CS_RUNTIME_*`; API `200` with `status` `error` | Function failure | Surface to caller; do not retry blindly |
| Gateway answer without a `CS_*` envelope, status `>= 400` | Function HTTP    | Surface to caller; treat like upstream  |
| Gateway answer without a `CS_*` envelope, status `< 400`; API `200` with `status` `success` | Success | Use the response |

Treating any non-2xx status as a platform failure is wrong, and so is treating any 2xx as success. Clients must inspect the body.
