# Developers: Clients

Sous has three client SDKs, in Go, TypeScript and Rust, and the `cs` CLI. All
four are built on the same contract, the v1 HTTP API: the OpenAPI document
`api/openapi/openapi.yaml`, and in Go the types of package `api`. The SDKs
follow one design, [`sdk/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md):
the same options, tokens, errors, retries, lists and names of methods, so that
what works in one works the same way in the others. A suite of scenarios runs
every operation through each SDK against the real stack to keep them so (see
[How the SDKs are kept alike](#how-the-sdks-are-kept-alike)).

Any other language calls the same API over HTTP (see
[Other languages](#other-languages)). The control plane and the gateway serve
the OpenAPI document at `GET /v1/openapi.json` (and `/v1/openapi.yaml`),
without a token, for client generators; see [REST API](Developers-REST-API).

## Choosing a client

| You write | Use |
|---|---|
| Go | the Go SDK, package `client` |
| TypeScript or JavaScript, on Node, Deno or Bun | the TypeScript SDK, `@osvaldoandrade/sous` |
| Rust | the Rust SDK, `sous-client` |
| shell scripts, CI jobs, a terminal | the `cs` CLI |
| any other language | the REST API over HTTP |

## Compatibility with API v1

| | Go | TypeScript | Rust | `cs` CLI |
|---|---|---|---|---|
| Package | `github.com/osvaldoandrade/sous/client` | `@osvaldoandrade/sous` on npm | `sous-client` on crates.io | `@osvaldoandrade/cs` on npm, or `install.sh` |
| Source | `client/` | `sdk/typescript` | `sdk/rust` | `cmd/cs-cli` |
| Runs on | Go, at the version of `go.mod` | Node 18 or later, Deno, Bun | stable Rust, async | Linux, macOS and Windows, on amd64 and arm64 |
| API | v1 | v1 | v1 | v1, through the Go SDK |
| Release | the tag of the server | the tag of the server | the tag of the server | the tag of the server |
| Operations | every one but three, below | every one but three | every one but three | those of its commands |
| Conformance runner | `go run ./sdk/conformance/cmd/conformance` | `npm --prefix sdk/typescript run conformance` | `cargo run --manifest-path sdk/rust/Cargo.toml --example conformance` | the stack tests of `test/stack` |

An SDK of a release speaks API v1 with any server whose `GET /v1/info` says
`"api_version": "v1"`: within v1 the API changes additively only, so an older
SDK keeps working with a newer server, and a newer SDK learns from
`GET /v1/info` the limits and features of the server it talks to.

Every operation of API v1 has a method in each SDK, and a scenario of the
conformance suite runs it through all three:

| Service | Operations of API v1 | Scenarios |
|---|---|---|
| Health, Info, Auth | `getHealth`, `getReadiness`, `getInfo`, `getLoginInfo`, `getWhoami` | `server-info`, `login-api-key`, `error-forbidden` |
| Namespaces | `listNamespaces` | `pagination` |
| Functions | `createFunction`, `listFunctions`, `getFunction`, `deleteFunction`, `uploadDraft`, and the helper `Deploy` | `deploy`, `deploy-name`, `publish-by-steps`, `pagination`, `error-conflict-function`, `error-not-found`, `error-too-large`, `cleanup-deletes` |
| Versions | `publishVersion`, `listVersions`, `getVersion`, `getVersionSBOM` | `publish-by-steps`, `deploy`, `versions-sbom` |
| Aliases | `setAlias`, `getAlias`, `listAliases`, `deleteAlias` | `alias-rollback`, `cleanup-deletes` |
| Invocations | `invokeFunction` (sync and async), `getActivation` with `?wait=`, and through the gateway `invokeWebGet`, `invokeWebPost`, `invokeWebPut`, `invokeWebPatch`, `invokeWebDelete`, `invokeWebPathGet`, `invokeWebPathPost`, `invokeWebPathPut`, `invokeWebPathPatch`, `invokeWebPathDelete` | `invoke-sync`, `invoke-async-wait`, `invoke-http`, `error-rate-limited` |
| Activations | `listActivations`, `getActivation`, `getActivationTree` | `invoke-sync`, `invoke-async-wait` |
| Logs | `getActivationLogs`: a page, every line, and followed | `logs`, `logs-live` |
| Schedules | `createSchedule`, `listSchedules`, `getSchedule`, `updateSchedule`, `deleteSchedule` | `schedules` |
| Cadence worker bindings | `createWorkerBinding`, `listWorkerBindings`, `getWorkerBinding`, `updateWorkerBinding`, `deleteWorkerBinding` | `workers` |
| codeQ subscriptions | `createSubscription`, `listSubscriptions`, `getSubscription`, `updateSubscription`, `deleteSubscription`, `enableSubscription`, `disableSubscription` | `subscriptions-lifecycle`, `error-conflict-subscription` |
| Egress policy | `getEgressPolicy`, `putEgressPolicy` | `egress` |
| Audit | `getAuditHistory` | `audit` |
| Signing keys | `rotateSigningKey`, `getActiveSigningKey`, `revokeSigningKey` | `signing-keys` |

The scenarios are in
[`sdk/conformance/scenarios`](https://github.com/osvaldoandrade/sous/tree/main/sdk/conformance/scenarios).
Three operations have no method, because they are no part of the client API:
`getMetrics`, the Prometheus text for scrapers, and `getOpenAPIJSON` and
`getOpenAPIYAML`, the document the SDKs are built from.

## What every SDK does

Each SDK has one client, which holds the control plane (`BaseURL`), the
gateway (`GatewayURL`), the tenant and the namespace of its calls and where its
token comes from; `WithTenant` and `WithNamespace` give a copy for another
one. Its services group the calls by resource: `Functions`, `Versions`,
`Aliases`, `Invocations`, `Activations`, `Logs`, `Schedules`, `Workers`,
`Subscriptions`, `Egress`, `Audit` and `SigningKeys`, besides `Health`, `Info`,
`Auth` and `Namespaces`. TypeScript spells them in camelCase
(`sous.functions.create`) and Rust in snake_case
(`client.functions().create(..)`).

- **Tokens.** A static token, or a Tikti API key of the tenant, exchanged
  through `client_credentials` at the token URL that `GET /v1/auth/provider`
  names, kept and renewed before it expires. The source of an API key also
  gives the token with when it expires (`AccessToken`, `accessToken`,
  `access_token`), for a program that stores it. A call answered `401` asks
  for a new token once and is sent once more; when no new token comes, the
  call fails with the error of the source.
- **Errors.** Every answer outside 2xx is one typed error with the status,
  the `CS_*` code, the message, the request ID, `Retry-After` and the fields
  at fault: `*client.APIError`, `SousApiError`, `Error::Api`. A function that
  ran and failed is no error: `Invocations.Sync` returns its activation.
- **Retries.** A call is repeated only when that cannot do its work twice: a
  call with an `Idempotency-Key`, a `GET`, `PUT` or `DELETE` of the control
  plane, or a `GET` or `HEAD` through the gateway; after an attempt that got
  no complete answer, `429` or `503`, never after `500` or `504`. Three
  attempts by default.
- **Lists.** Each list has `List`, every item page after page, and
  `ListPage`, one page with its `next_cursor`.

[`sdk/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md)
has the whole design, with the method of each operation.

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

- **Tokens.** `client.StaticToken` sends a token issued elsewhere. `client.NewAPIKeySource` exchanges a Tikti API key through `client_credentials` at the token URL, which it reads from `GET /v1/auth/provider` or is given, keeps the token, and renews it shortly before it expires; concurrent calls share one exchange. Its `AccessToken` gives the token with when it expires, the `expires_in` of its exchange, for a program that stores the token or shows how long it lasts, as `cs` does for a profile. A call answered with `401` asks the source for a new token once, and is sent once more; when the source cannot give one, the call fails with its error. A client may start without a tenant, call `c.Auth.Whoami`, and continue with `c.WithTenant(who.Tenant)`.
- **Errors.** Every answer outside 2xx is a `*client.APIError` with the status, the `CS_*` code, the message, the request ID, `Retry-After` and the fields at fault, read from the error envelope. `client.IsNotFound`, `client.IsConflict` and `client.ErrorCodeOf` read it. An answer that is not an envelope, such as the HTML of a proxy, is an `APIError` with the code `CS_INTERNAL`. A network failure stays the error of `net/http`, wrapped. On the gateway only the platform's own errors, such as `500 CS_RUNTIME_EXCEPTION`, are an `APIError`: an answer marked `X-CS-Answer-From: function` is the function's, whatever its body. An answer without the mark, as from an older gateway, is the platform's only with a status of 400 or more, a JSON content type and an error envelope whose code starts with `CS_`; an answer of the function never renews the token and is never sent again.
- **Retries.** A call is repeated only when repeating it cannot do its work twice: a call with `client.IdempotencyKey`, whatever its method; a `GET`, `PUT` or `DELETE` of the control plane; or a `GET` or `HEAD` through the gateway, since the function behind its other methods may not be idempotent. `c.SigningKeys.Rotate` is never repeated. A call is repeated after an attempt that got no complete answer, a network failure or a body that broke off, and after `429` or `503` (through the gateway, only the gateway's own), waiting for `Retry-After` or for an exponential backoff with jitter; never after `500` or `504`, nor after an answer longer than the 32 MiB the client reads. `client.RetryPolicy` sets the number of attempts, 3 by default and when 0, and 1 turns retries off. `client.RequestID` sends the `X-Request-Id` of a call. Make the key once per operation, before its first attempt.
- **Lists.** Each list has `ListPage`, one page, and `List`, an `iter.Seq2` of every item, page after page. The log of an activation pages by line offsets: `c.Logs.ListPage` returns a page as the operation answers it, an `api.ActivationLogs`, and `c.Logs.List` yields its lines as `api.LogEntry`, each with its offset.
- **Waiting.** `c.Invocations.Async` queues a run and returns its activation; `c.Invocations.Wait` reads it with `?wait=` until it ends, and `c.Activations.Get` with the option `client.Wait(d)` reads it once, held by the server while it runs, for `d` at most. `c.Logs.Follow` reads the log of a running activation as NDJSON and waits for more, until the log ends: each read is held by the server until there is a line, so the lines of a function whose log is live come as they are written.
- **Deploys and signatures.** `c.Functions.Deploy` deploys the function that `DeployOptions.Name` names, or else the `name` of the manifest, or else the base name of the directory. It sends the configuration the version is stored with, every field explicit: the configuration of the options, with the limits it leaves at 0 and the capabilities it leaves out taken from the manifest, as the server takes them, and names the alias of `DeployOptions.Alias` in the publish, which moves it with the version. `DeployOptions.RequestID` is sent with each of its requests. An installation that requires signatures verifies a publish over that configuration and the bundle (see [the configuration digest](Managing-Functions-Signing-and-SBOM#the-configuration-digest)). `DeployOptions.Sign` is given exactly what the publish sends; `client.Ed25519Signer(kid, key)` signs it with the private key that `c.SigningKeys.Rotate` returned, or its 32-byte seed, and `client.SigningPayload` writes the bytes to sign for a signer of your own. A manifest that declares imports cannot be signed before its publish, which adds them to the bundle, so `Deploy` refuses to sign one, before it sends anything.
- **Paths.** Every name is escaped as one segment of the path, so a name holding `/`, `?`, `#` or `..` cannot reach another route. A name that is empty, `.` or `..` is refused with `client.ErrInvalidArgument` before anything is sent, and so is such a segment in the path of `c.Invocations.HTTP`.

## TypeScript

The TypeScript SDK is the npm package `@osvaldoandrade/sous`, whose source is
in [`sdk/typescript`](https://github.com/osvaldoandrade/sous/tree/main/sdk/typescript). It is an ES module on the platform's own `fetch`, with
types generated from the OpenAPI document, and runs on Node 18 or later, Deno
and Bun.

```bash
npm install @osvaldoandrade/sous
```

Its methods have the names of the design in camelCase, such as
`sous.functions.deploy` and `sous.invocations.sync`; its lists are async
iterables that `for await` walks; and its errors are `SousApiError`, whose
`retryAfter` is in milliseconds. [Its README](https://github.com/osvaldoandrade/sous/tree/main/sdk/typescript#readme) shows a program end
to end.

## Rust

The Rust SDK is the crate `sous-client`, whose source is in [`sdk/rust`](https://github.com/osvaldoandrade/sous/tree/main/sdk/rust). It is
async, on `reqwest` with `rustls` and `serde`, and builds on stable Rust.

```bash
cargo add sous-client
```

A builder makes the client. Its methods have the names of the design in
snake_case, such as `client.functions().deploy(..)`; its lists are a
`Stream`; and its errors are `Error::Api { status, code, request_id,
retry_after, .. }`. [Its README](https://github.com/osvaldoandrade/sous/tree/main/sdk/rust#readme) shows a program end to end.

## The `cs` CLI

The `cs` CLI is a thin shell over the Go SDK: each command is a call of a
method, with the same tokens, errors and retries. It is the client for a
terminal, shell scripts and CI jobs. Install it with `install.sh` or the npm
wrapper below, log it in with a Tikti API key of the tenant, and see
[CLI](Developers-CLI) for its commands.

## Other languages

A language without an SDK calls the REST API over HTTP. Every endpoint accepts `application/json` and returns `application/json`. Authentication is `Authorization: Bearer <tikti_token>` on every call (see [IAM with Tikti](Enabled-Services-Tikti-IAM)). The base URL is the control plane's listener for lifecycle operations and the HTTP gateway's listener for HTTP invokes (ports 8080 and 8081 of `cs-server` by default); in many deployments both ride on the same fronting LB under different path prefixes.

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

### Python

In Python, with `requests`, the publish of a draft and an invocation of the version through the gateway look like this:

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
    # The body is whatever the function answered, with its statusCode, when
    # the header X-CS-Answer-From is "function". Otherwise the platform
    # answered: see "Result-failure vs internal-error" below.
    return r.status_code, r.text

if __name__ == "__main__":
    v = publish("t_abc123", "payments", "reconcile", "drf_01H...")
    out = invoke_http("t_abc123", "payments", "reconcile", str(v["version"]), {"order_id": "o_42"})
    print(out)
```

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

Every HTTP call carries a Tikti bearer token in the `Authorization` header. The CLI obtains its token with `cs auth login`: it exchanges a Tikti API key of the tenant for an access token at Tikti's `/v1/oauth2/token` (OAuth 2.0 `client_credentials`), stores the key and the token in `credentials.json` of its profile, under the user's configuration directory (`$HOME/.config/sous/` on Linux), and replaces the token before it expires; `cs auth token` prints the current one. The SDKs do the same with the token source of an API key. Other clients obtain a token from Tikti directly, with the same flow they would use for any other service that Tikti protects; `GET /v1/auth/provider` on the control plane names the Tikti, the token endpoint and the audience that the installation accepts. Tokens are short-lived; long-running clients refresh on `CS_AUTHN_EXPIRED_TOKEN`.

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

The HTTP gateway answers with the function's own response when the function returned one: its `statusCode`, its headers and its body, whatever the status. A function that chooses `400` or `500` gets exactly that, with its own body. When the function failed instead, the gateway answers with a `CS_*` error envelope: `500 CS_RUNTIME_EXCEPTION` (it threw, or returned no valid result), `504 CS_RUNTIME_TIMEOUT` (it reached its timeout) or `500 CS_RUNTIME_MEMORY_LIMIT` (it held more than its memory). The header `X-CS-Answer-From` tells the two apart: it is `function` on every answer that a function returned, and absent from the platform's errors. Do not decide by the body alone, since a function may answer with a `{"error": {"code": "CS_..."}}` envelope of its own. Only a gateway older than the header leaves the body as the one sign.

In the table below, a `CS_*` envelope or code means one of the platform's, without the mark.

The other `5xx` answers are infrastructure failures. The gateway or the control plane could not complete the request: CefasDB unreachable, no invoker reachable (`503 CS_INVOKER_UNAVAILABLE`), the write that records the activation failed, or, for an API call in async mode, the queue did not take the invocation. These are safe to retry with the same idempotency key: if the function finished in the meantime, the retry gets its result. After a `CS_RUNTIME_*` answer the function itself failed: a retry with the same key returns the same failure, and running the function again takes a new key.

The control plane's API invoke path (`POST …/functions/{name}:invoke`) answers a synchronous call that ran with `200` and an `InvocationResult`: `status` is `success` or `error`; on a failure `result` is `null` and `error` carries `{ type, message, stack }`. A function that reached its timeout is `504 CS_RUNTIME_TIMEOUT` instead, whose message names the activation. The shape is `InvokeResult` in the OpenAPI document, `api.InvokeResult` in Go. Do not retry a failure blindly: it is usually deterministic with respect to the input.

Concretely, a robust client distinguishes these buckets:

| Symptom                                                   | Bucket           | Action                                  |
| --------------------------------------------------------- | ---------------- | --------------------------------------- |
| Transport error; `5xx` with a `CS_*` code other than `CS_RUNTIME_*` | Infrastructure | Retry with idempotency key + backoff |
| `429` with `Retry-After`                                  | At a limit       | Nothing ran; wait, then repeat          |
| Other `4xx` with a `CS_*` envelope                        | Client error     | Fix the request; do not retry           |
| `500` or `504` with `CS_RUNTIME_*`; API `200` with `status` `error` | Function failure | Surface to caller; do not retry blindly |
| Gateway answer marked `X-CS-Answer-From: function`, status `>= 400` | Function HTTP    | Surface to caller; treat like upstream  |
| Gateway answer marked `X-CS-Answer-From: function`, status `< 400`; API `200` with `status` `success` | Success | Use the response |

Treating any non-2xx status as a platform failure is wrong, and so is treating any 2xx as success. Clients must inspect the mark on the gateway, and the body on the API.

## How the SDKs are kept alike

The conformance suite, [`sdk/conformance`](https://github.com/osvaldoandrade/sous/tree/main/sdk/conformance),
holds the three SDKs to one behaviour. Its scenarios are written once, in a
format no language owns, and name the methods of the design:
`functions.deploy`, `invocations.sync`, `logs.follow`. Each SDK has a runner, a
small interpreter of the format with a table from each method to a call of
the SDK. `make test-conformance` starts a Sous on the local stack and runs the
Go, TypeScript and Rust runners against it, one after the other, and CI runs
it on every change. A scenario expects results as they are on the wire, and
errors by their status, code and `Retry-After`. So the SDKs must agree on what
each call returns, which errors it surfaces, and which ones it retries. See
[`sdk/conformance/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/conformance/README.md)
for the format, and [CONTRIBUTING.md](https://github.com/osvaldoandrade/sous/blob/main/CONTRIBUTING.md#sdk-conformance)
for how to run it and add a scenario.
