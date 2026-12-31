# Developers: Clients

To call Sous from a program, use one of its three SDKs, in Go, TypeScript or Rust, or call the HTTP API from any other language. This page helps you choose one, shows how to use it, and explains what every client must handle: tokens, retries and errors.

## Choose a client

| You write | Use | Install |
|---|---|---|
| Go | The [Go SDK](#go) | `go get github.com/osvaldoandrade/sous/client` |
| TypeScript or JavaScript, on Node, Deno or Bun | The [TypeScript SDK](#typescript) | `npm install @osvaldoandrade/sous` |
| Rust | The [Rust SDK](#rust) | `cargo add sous-client` |
| Shell scripts, CI jobs | The [`cs` CLI](Developers-CLI) | [From npm](#install-the-cli-from-npm), or `install.sh` |
| Any other language | The [HTTP API](#call-the-http-api) | |

The SDKs call Sous from outside. What a function itself can use is in [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly).

## What every SDK does

The three SDKs have the same options, method names and behaviour. [`sdk/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md) is their full design, with the method of each operation.

**One client, grouped by service.** A client holds the control plane's URL (`BaseURL`), the gateway's URL (`GatewayURL`), the tenant, the namespace and the source of its token. `WithTenant` and `WithNamespace` return a copy for another tenant or namespace. Its services are `Functions`, `Versions`, `Aliases`, `Invocations`, `Activations`, `Logs`, `Schedules`, `Workers`, `Subscriptions`, `Egress`, `Audit`, `SigningKeys`, `Health`, `Info`, `Auth` and `Namespaces`.

| | Go | TypeScript | Rust |
|---|---|---|---|
| A call | `c.Functions.Create(..)` | `sous.functions.create(..)` | `client.functions().create(..)` |
| An API error | `*client.APIError` | `SousApiError` | `Error::Api` |
| A list | `iter.Seq2` | async iterable, for `for await` | `Stream` |

**Tokens.** Give the client a fixed token, or a Tikti API key of the tenant. With a key, the SDK gets access tokens from Tikti and renews them before they expire. When Sous answers `401`, it gets a new token and sends the call once more. If it cannot get one, the call fails with the token source's error.

**Errors.** Every answer outside `2xx` becomes one typed error, with the status, the `CS_*` code, the message, the request ID, `Retry-After` and the fields at fault. A function that ran and failed is not an error: `Invocations.Sync` returns its activation, with the status and the error.

**Retries.** The SDK sends a call again only when that cannot do the work twice:

| | |
|---|---|
| Calls it may repeat | Any call with an `Idempotency-Key`; a `GET`, `PUT` or `DELETE` of the control plane; a `GET` or `HEAD` through the gateway |
| Repeats after | A network failure, an incomplete answer, `429` or `503` |
| Never repeats after | `500` or `504`, or an answer longer than 32 MiB |
| Attempts | 3 in all, by default |
| Wait | `Retry-After` when the answer has it, or else exponential backoff with jitter |

`SigningKeys.Rotate` is never repeated.

**Lists.** `List` gives every item and reads the pages as it goes. `ListPage` gives one page and its `next_cursor`.

## Go

Package `client` depends only on the standard library and on package `api`, which holds the types of the API. Its source is in [`client/`](https://github.com/osvaldoandrade/sous/tree/main/client), and its godoc has more examples.

```bash
go get github.com/osvaldoandrade/sous/client
```

This program publishes the function in `./reconcile`, calls it through the API and through the gateway, and prints its log:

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

### Tokens

- `client.StaticToken` sends a token you already have.
- `client.NewAPIKeySource` exchanges a Tikti API key. It reads the token URL from the control plane, or from its `TokenURL` option. Concurrent calls share one exchange.
- Its `AccessToken` method returns the token with its expiry, for a program that stores the token.
- You can start without a tenant: call `c.Auth.Whoami`, then continue with `c.WithTenant(who.Tenant)`.

### Errors

- `client.IsNotFound`, `client.IsConflict` and `client.ErrorCodeOf` read a `*client.APIError`.
- An answer that is not an error envelope, such as a proxy's HTML page, becomes an `APIError` with the code `CS_INTERNAL`.
- A network failure stays the error of `net/http`, wrapped.
- Through the gateway, only the platform's own errors are an `APIError`. The function's answer is returned as it is, whatever its status, and is never a reason to retry. [Below](#tell-a-platform-error-from-a-functions-answer) is how to tell them apart.

### Retries

- `client.IdempotencyKey` makes any call safe to repeat. Create the key once per operation, before its first attempt.
- `client.RetryPolicy` sets the number of attempts: 0 means the default, 3, and 1 turns retries off.
- A `Retry-After` longer than the policy's longest wait, 30 seconds by default, is not waited for: the call returns the error.
- `client.RequestID` sends an `X-Request-Id` of your own.

### Wait for asynchronous work

| Call | What it does |
|---|---|
| `c.Invocations.Async` | Queues a run and returns its activation ID |
| `c.Invocations.Wait` | Waits until the activation ends and returns it |
| `c.Activations.Get` with `client.Wait(d)` | Reads the activation once. The server holds the answer while it runs, for at most `d` |
| `c.Logs.List`, `c.Logs.ListPage` | Reads the stored log: each line as an `api.LogEntry` with its offset, or one page as an `api.ActivationLogs` |
| `c.Logs.Follow` | Reads the log until the activation ends. The lines of a function with a [live log](Programming-Model-Functions#live-logs) come as it writes them |

### Deploy and sign

`c.Functions.Deploy` creates the function if it is missing, uploads the directory and publishes it.

- **Name.** `DeployOptions.Name`, or else the manifest's `name`, or else the directory's name.
- **Configuration.** Limits you leave at 0 and capabilities you leave out come from the manifest.
- **Alias.** The publish moves `DeployOptions.Alias` together with creating the version.
- **Request ID.** `DeployOptions.RequestID` goes with every request of the deploy.
- **Signature.** Set `DeployOptions.Sign` when the installation requires signatures. `client.Ed25519Signer(kid, key)` signs with the private key that `c.SigningKeys.Rotate` returned, or with its 32-byte seed. For a signer of your own, `client.SigningPayload` returns the bytes to sign. See [the configuration digest](Managing-Functions-Signing-and-SBOM#the-configuration-digest).
- **Limit.** A function whose manifest declares imports cannot be signed, because the publish adds them to the bundle. `Deploy` refuses it before it sends anything.

### Names in paths

The SDK escapes every name, so a name with `/`, `?`, `#` or `..` in it cannot reach another route. A name that is empty, `.` or `..` fails with `client.ErrInvalidArgument` before anything is sent. The same holds for each segment of the path in `c.Invocations.HTTP`.

## TypeScript

The package `@osvaldoandrade/sous` is an ES module that uses the platform's own `fetch`. It runs on Node 18 or later, Deno and Bun. Its types are generated from the OpenAPI document.

```bash
npm install @osvaldoandrade/sous
```

Methods are in camelCase, such as `sous.functions.deploy` and `sous.invocations.sync`. The error's `retryAfter` is in milliseconds. [Its README](https://github.com/osvaldoandrade/sous/tree/main/sdk/typescript#readme) shows a complete program, and the source is in [`sdk/typescript`](https://github.com/osvaldoandrade/sous/tree/main/sdk/typescript).

## Rust

The crate `sous-client` is async, on `reqwest` with `rustls` and `serde`. It needs Rust 1.85 or later and runs on Tokio.

```bash
cargo add sous-client
```

A builder makes the client. Methods are in snake_case, such as `client.functions().deploy(..)`. The error is `Error::Api { status, code, request_id, retry_after, .. }`. [Its README](https://github.com/osvaldoandrade/sous/tree/main/sdk/rust#readme) shows a complete program, and the source is in [`sdk/rust`](https://github.com/osvaldoandrade/sous/tree/main/sdk/rust).

## Call the HTTP API

Any language with an HTTP client can call Sous. Requests and answers are JSON, and every call carries `Authorization: Bearer <token>`.

There are two base URLs. The control plane manages functions and runs API calls, on port 8080 by default. The gateway serves HTTP calls to functions, on port 8081. An installation may put both behind one address.

To generate a client, get the OpenAPI document from `GET /v1/openapi.json` or `GET /v1/openapi.yaml`, on either of them. It needs no token. [REST API](Developers-REST-API) explains every route.

These four requests cover most integrations.

**Publish a draft** that you uploaded, as the next version:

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

`invoke_http_roles` names the role your callers have. Without it, both kinds of call below return `403 CS_AUTHZ_ROLE_MISSING` to everyone.

**Call a function through the API**, and wait for it:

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

**Call it through the gateway.** The URL names the function, and the function gets the whole HTTP request as its event, with your body in it:

```bash
curl -sS -X POST "https://gateway.example.com/v1/web/t_abc123/payments/reconcile/prod" \
  -H "Authorization: Bearer $TIKTI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{ "order_id": "o_42" }'
```

**Read an activation:**

```bash
curl -sS "https://control.example.com/v1/tenants/t_abc123/activations/$ACTIVATION_ID" \
  -H "Authorization: Bearer $TIKTI_TOKEN"
```

### Example in Python

Publish a draft and call the version through the gateway, with `requests`:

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
    # When the header X-CS-Answer-From is "function", the status and the body
    # are the function's. Otherwise the platform answered: see "Tell a
    # platform error from a function's answer" below.
    return r.status_code, r.text

if __name__ == "__main__":
    v = publish("t_abc123", "payments", "reconcile", "drf_01H...")
    out = invoke_http("t_abc123", "payments", "reconcile", str(v["version"]), {"order_id": "o_42"})
    print(out)
```

## Get a token

| Client | How it gets a token |
|---|---|
| The CLI | `cs auth login` once. `cs auth token` prints the current token |
| An SDK | From an API key, with its API key source |
| Your own client | From Tikti. `GET /v1/auth/provider` on the control plane names the Tikti, the token endpoint and the audience |

To exchange an API key yourself, use the OAuth 2.0 grant `client_credentials` at Tikti's `/v1/oauth2/token`. Tokens are short-lived: get a new one before yours expires, or when a call returns `CS_AUTHN_EXPIRED_TOKEN`.

The gateway checks each token and refuses a call with `403` when:

| Code | Cause |
|---|---|
| `CS_AUTHZ_RESOURCE_MISMATCH` | The URL names a tenant that is not the token's |
| `CS_AUTHZ_DENIED` | The token does not grant `cs:function:invoke:http` |
| `CS_AUTHZ_ROLE_MISSING` | The caller has none of the roles in the version's `authz.invoke_http_roles` |

The function never sees the token. It gets the verified caller, `sub` and `roles`, as `ctx.principal`, and the event's `headers` leave out `Authorization`.

[Tikti IAM](Enabled-Services-Tikti-IAM) lists the actions and describes API keys.

## Retry safely

If a connection breaks, you cannot know whether the function ran. Send an `Idempotency-Key` header, and you can repeat the request without running the function twice.

The rules, on the gateway:

- The key has 8 to 128 letters, digits, `_` or `-`.
- Create it once per operation, before the first attempt, and send the same key with every retry. A new key per attempt protects nothing.
- A key belongs to the caller and to the function reference. It stands for one request: the method, the path, the query string and the body.
- A request with a key runs to its end even if the client disconnects, so the retry finds its result. A request without a key is interrupted when its client goes away.

What a retry with the same key gets:

| The first request | The retry gets |
|---|---|
| Got the function's answer, with a status below 500 | The same answer, with the header `X-CS-Idempotency-Replay: 1`. The function does not run again |
| Got a function failure, or a status of 500 or above from the function | The same outcome, from the recorded activation. The function does not run again |
| Was refused before the function ran, for example with `429` | A normal run |
| Is still running | `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After: 1`. Ask again later for its answer |
| Got a platform error that leaves the outcome unknown, such as `503 CS_INVOKER_UNAVAILABLE` | The same `409` with `Retry-After`, until 30 seconds after the function's deadline. Then the recorded result, or a new run if there is none |
| Was a different request | `409 CS_IDEMPOTENCY_CONFLICT` without `Retry-After`. The function does not run. Use a new key |

The gateway replays a stored answer for one hour. After that, a retry still gets the result of the first activation while Sous keeps that activation, without the replay header. To run an identical request again, use a new key.

The control plane accepts the same header on its `POST` and `PUT` requests: see [REST API](Developers-REST-API#33-idempotency-headers).

### When to retry

- **Retry** after a broken connection, and after a `5xx` whose code is not `CS_RUNTIME_*`.
- **Retry after the time in `Retry-After`** on `429`, where nothing ran, and on a `409` that carries the header. The SDKs do not repeat a `409`: they return it as an error.
- **Do not retry** any other `4xx`. The request itself is wrong and will fail again.
- **Do not retry blindly** after a `CS_RUNTIME_*` code. The function failed, and usually fails again with the same input. To run it again on purpose, use a new key.

Wait longer after each attempt, with a random part. For example:

```python
import random, time, uuid

class TransientError(Exception):
    """Raised by call() for the answers to retry, listed above."""

def with_retry(call, *, attempts=5, base=0.2, cap=5.0):
    key = str(uuid.uuid4())  # one key for all attempts of one operation
    for i in range(attempts):
        try:
            return call(idempotency_key=key)
        except TransientError:
            if i == attempts - 1:
                raise
            sleep = min(cap, base * (2 ** i)) * random.random()
            time.sleep(sleep)
```

## Tell a platform error from a function's answer

The HTTP status alone does not tell you who failed. A function may return `500` on purpose, and the API returns `200` for a function that failed.

**On the gateway, read the header `X-CS-Answer-From`:**

- `function`: the status, the headers and the body are the function's, whatever the status.
- No header: the platform answered, with a `CS_*` error envelope. Three of its codes mean that the function failed:

| Response | The function |
|---|---|
| `500 CS_RUNTIME_EXCEPTION` | Threw an error, or returned no valid result |
| `504 CS_RUNTIME_TIMEOUT` | Reached its timeout |
| `500 CS_RUNTIME_MEMORY_LIMIT` | Used more than its memory |

Do not decide by the body alone, since a function can return an envelope that looks the same. Only a gateway older than this header leaves you nothing else to go by.

**On the API (`:invoke`), read `status` in the body.** A call that ran returns `200` with an `InvokeResult`. When `status` is `error`, `result` is `null` and `error` holds `type`, `message` and `stack`. A timeout is the exception: it returns `504 CS_RUNTIME_TIMEOUT`, and the message names the activation.

What to do with each answer:

| You got | It means | Do |
|---|---|---|
| No answer, or a `5xx` with a `CS_*` code other than `CS_RUNTIME_*` | The platform failed: for example storage, the invoker or the queue is unreachable | Retry with the same key, with backoff |
| `429` | No room, or over the rate. Nothing ran | Wait for `Retry-After`, then retry |
| `409 CS_IDEMPOTENCY_CONFLICT` with `Retry-After` | The first request with this key may still run | Wait, then retry with the same key |
| Another `4xx` with a `CS_*` code | The request is wrong | Fix it. Do not retry |
| `500` or `504` with `CS_RUNTIME_*`; or API `200` with `status` `error` | The function failed | Report it to your caller |
| Gateway answer with `X-CS-Answer-From: function`, status 400 or above | The function chose this answer | Treat it as the function's own error |
| Gateway answer with `X-CS-Answer-From: function`, status below 400; or API `200` with `status` `success` | Success | Use the answer |

## Compatibility with API v1

All clients speak API v1. An SDK works with any server whose `GET /v1/info` says `"api_version": "v1"`. Within v1 the API only grows, so an older SDK works with a newer server. A newer SDK can read the server's limits and features from `GET /v1/info`.

| | Go | TypeScript | Rust | `cs` CLI |
|---|---|---|---|---|
| Package | `github.com/osvaldoandrade/sous/client` | `@osvaldoandrade/sous` on npm | `sous-client` on crates.io | `@osvaldoandrade/cs` on npm, or `install.sh` |
| Source | `client/` | `sdk/typescript` | `sdk/rust` | `cmd/cs-cli` |
| Runs on | Go, at the version in `go.mod` | Node 18 or later, Deno, Bun | Rust 1.85 or later, async | Linux, macOS and Windows, on amd64 and arm64 |
| Release | The server's tag | The server's tag | The server's tag | The server's tag |
| Operations | All but three | All but three | All but three | Those of its commands |
| Conformance runner | `go run ./sdk/conformance/cmd/conformance` | `npm --prefix sdk/typescript run conformance` | `cargo run --manifest-path sdk/rust/Cargo.toml --example conformance` | The stack tests in `test/stack` |

The three operations without a method are not part of the client API: `getMetrics`, which is for Prometheus, and `getOpenAPIJSON` and `getOpenAPIYAML`, which return the document the SDKs are built from.

A shared [conformance suite](https://github.com/osvaldoandrade/sous/tree/main/sdk/conformance) keeps the SDKs alike. It runs the same scenarios through each SDK against a real Sous, and CI runs it on every change. The table lists the operations and the [scenarios](https://github.com/osvaldoandrade/sous/tree/main/sdk/conformance/scenarios) that cover them:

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

To run the suite, start the local stack and use `make test-conformance`. [`sdk/conformance/README.md`](https://github.com/osvaldoandrade/sous/blob/main/sdk/conformance/README.md) describes the scenario format, and [CONTRIBUTING.md](https://github.com/osvaldoandrade/sous/blob/main/CONTRIBUTING.md#sdk-conformance) how to add a scenario.

## Install the CLI from npm

The package `@osvaldoandrade/cs` is the `cs` CLI, not an SDK. When you install it, a script downloads the binary for your platform from the GitHub Release and checks its SHA-256.

```bash
npm install -g @osvaldoandrade/cs
cs --help
```

In CI, pin a version. The package version is the release: `1.2.3` downloads from the tag `v1.2.3`.

```bash
npm install -g @osvaldoandrade/cs@<version>
```

It needs Node 18 or later, on Linux, macOS or Windows, on amd64 or arm64. These environment variables change the download:

| Variable | Default | Meaning |
|---|---|---|
| `SOUS_GH_OWNER` | `osvaldoandrade` | Owner of the repository, for a fork or a mirror |
| `SOUS_GH_REPO` | `sous` | Name of the repository |
| `GITHUB_TOKEN` or `GH_TOKEN` | none | Token for a private repository. It is sent only to GitHub |
| `npm_config_ignore_scripts` | none | `true` skips the download, for an install that never runs `cs` |

If the install fails:

| Message | Cause | Fix |
|---|---|---|
| `unsupported platform` or `unsupported arch` | There is no binary for your machine | Build from source with `make build` or `install.sh` |
| `cannot download .../SHA256SUMS.txt (HTTP 404 ...)` | The package version has no release | Install a version that has one |
| `no checksum for cs-<os>-<arch>` | The release has no binary for your platform | Install another version, or build from source |
| `sha256 mismatch` | The download is damaged, or the release's files changed | Install again. If it happens again, do not use that release, and report it |

## Next steps

- [REST API](Developers-REST-API): every route, field and code.
- [HTTP](Event-Sources-HTTP): how the gateway handles a request.
- [Error Codes](Reference-Error-Codes): every `CS_*` code.
- [CLI](Developers-CLI): the same operations from a terminal.
