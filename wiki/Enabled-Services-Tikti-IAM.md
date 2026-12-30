# Enabled Services: Tikti IAM

Tikti is the identity provider Sous runs with. Every call to the control plane and to the HTTP gateway (the `control` and `gateway` roles of `cs-server`) carries `Authorization: Bearer <access token>`, and the token is an access token issued by Tikti for the Sous installation. Sous owns no credentials, passwords or token issuance: accounts, sign-in, sessions and key rotation are Tikti's.

Sous does not start without Tikti configured. There is no development driver, static token list or "skip auth" mode.

## What Sous verifies

Tikti signs access tokens with RS256 and publishes its public keys at `<issuer>/v1/.well-known/jwks.json`. The driver in `internal/plugins/authn/tikti/tikti.go` verifies each token locally, with no request to Tikti on the request path:

| Check | Rule |
| --- | --- |
| Algorithm | `RS256` only. The HS256 identity token returned by sign-in is not an access token and is refused. |
| Signature | Against the key named by the token's `kid` in Tikti's key set. |
| `iss` | Equals `plugins.authn.tikti.issuer_url`. |
| `aud` | Contains `plugins.authn.tikti.audience`, the Tikti client of this Sous installation. |
| `exp`, `nbf` | Checked with 30 seconds of clock tolerance. A token without `exp` is refused. |
| `tid` | Present and a valid tenant id. A token without a tenant cannot act on any tenant. |

The key set is cached (`jwks_cache_seconds`, default 300). A token that names a key the cache does not hold triggers one refresh, at most every five seconds, so Tikti can rotate keys without a restart and forged tokens cannot be used to flood it. If the keys have never been obtained and Tikti is unreachable, the request is answered `503 CS_IDENTITY_UNAVAILABLE`; once keys are cached, an outage during a refresh keeps serving the keys already known.

Because verification is local, a token stays valid until it expires even if the session is revoked in Tikti in the meantime. Tikti issues the access token of a user for one hour by default, and the tokens of an API key for ten minutes; installations that need faster revocation issue shorter tokens.

## The principal

| Principal field | Source |
| --- | --- |
| Subject | `sub`, or `email` when `sub` is empty |
| Tenant | `tid` |
| Roles | every entry of `scope`, plus the entries of `roles` when Tikti emits tenant roles |

Tikti's global `role` claim (`ADMIN`, `COMPANY_ADMIN`, ...) is not used. It describes the user inside Tikti, not what the user may do in Sous.

A tenant id is the identity provider's `tid`: `^[a-z][a-z0-9-]{1,62}$`, the format Tikti and codeQ share. The older Sous-only form `t_` followed by 6 to 32 lowercase letters or digits is still accepted for existing data.

## Authorization

An action is granted when the principal holds a scope with the action's name. The actions are scopes of the Sous client in Tikti, for example `cs:function:create`, `cs:function:publish`, `cs:function:invoke:http` and `cs:activation:read`. A principal acts only on the tenant in its token: a request for another tenant is answered `403 CS_AUTHZ_RESOURCE_MISMATCH` whatever its scopes.

A scope named `role:admin` grants every action inside the tenant. Give it only to operators.

Each route names its action, and the [REST API](Developers-REST-API) gives the action of every route. An installation grants a new action by adding it to the default scopes of its `sous` client and to the roles and API keys that should hold it; Tikti does not add it to them by itself. The actions on subscriptions are `cs:subscription:create`, `cs:subscription:read`, `cs:subscription:delete` and `cs:subscription:update`; the last, for changing, enabling and disabling a subscription, is new with the complete subscription API, and a principal that only holds the others is refused those routes with `403 CS_AUTHZ_DENIED`. The actions on schedules are `cs:schedule:create`, `cs:schedule:read`, `cs:schedule:delete` and `cs:schedule:update`; the last, for changing a schedule with `PUT`, came with that route, and is granted and refused in the same way.

A published version also lists the roles allowed to invoke it (`--invoke-http-roles` and the other `--invoke-*-roles` flags); those are matched against the same scopes and tenant roles.

## Configuration

```yaml
plugins:
  authn:
    driver: tikti
    tikti:
      issuer_url: https://tikti.example.com   # must equal the token's iss
      audience: sous                          # the Sous client in Tikti
      # jwks_url: defaults to <issuer_url>/v1/.well-known/jwks.json
      # jwks_cache_seconds: 300
```

`issuer_url` and `audience` are required; a configuration without them is rejected at startup. The settings `introspection_url`, `cache_ttl_seconds` and `api_key` belonged to an earlier integration that called Tikti on every request. They are still parsed so older files load, and are ignored.

## Setting up the client in Tikti

An installation needs, in the tenant: an ACTIVE client whose id is the audience (`sous`) and whose default scopes are the Sous actions its users may perform. On an empty Tikti, `tikti-bootstrap` creates the tenant, an administrator, a role holding the scopes and that client in one step (`TIKTI_BOOTSTRAP_AUDIENCE`, `TIKTI_BOOTSTRAP_SCOPES`). A user obtains an access token by signing in (`POST /v1/accounts/signIn`) and exchanging the identity token for the `sous` audience (`POST /v1/accounts/token/exchange`).

A client that `tikti-bootstrap` created serves this exchange, but it does not accept API keys. An installation whose users log in with `cs auth login` creates the client as the next section describes.

## API keys for the CLI

`cs auth login` logs in with a Tikti API key of the tenant and exchanges it for access tokens; [Developers CLI](Developers-CLI#logging-in) describes the command. This section is the Tikti side of that login, as of Tikti v0.2.146, the release pinned in `hack/stack/versions.env`. The local stack makes the two calls shown below against that release, and `make test-stack` logs in with the resulting key. Tikti must run with `iam.apiKeys.enabled: true`.

Tikti issues an API key only for a client of the tenant that is active and lists `client_credentials` in `allowedGrantTypes`, and the scopes of a key cannot exceed the `defaultScopes` of that client. The `sous` client of the tenant is therefore created through Tikti's admin API as a `SERVICE` client with two grants, `client_credentials` for API keys and `token_exchange` for the tokens of users, and with the Sous actions as `defaultScopes`:

```
POST /v1/admin/tenants/{tenant}/clients

{"clientId": "sous", "type": "SERVICE",
 "allowedGrantTypes": ["client_credentials", "token_exchange"],
 "defaultScopes": ["cs:function:create", "cs:function:read", ...]}
```

`tikti-bootstrap` cannot create this client. It creates its audience client as `PUBLIC` with `token_exchange` only, which is why that client does not accept API keys. Running the bootstrap again for the same audience writes the client back to that shape, and Tikti has no route to change a client. The local stack therefore runs `tikti-bootstrap` for the audience `tikti`, to create the tenant and its administrator, and creates the `sous` client with the call above.

An administrator of the tenant then creates the key:

```
POST /v1/admin/tenants/{tenant}/api-keys

{"name": "alice-laptop", "audience": "sous",
 "scopes": ["cs:function:create", "cs:function:read"], "ttlDays": 365}
```

The answer carries the key in the field `credential` and shows it only this once. `cs auth login` keeps it in `credentials.json`, readable by the user alone, or in the keychain of the system with `--credential-store keychain` ([CLI](Developers-CLI#the-credential-in-the-system-keychain)). `scopes` are the actions the key grants. Both calls need Tikti's installation key in the `X-API-Key` header and the access token of an administrator in `Authorization: Bearer`. The function `api_key` in `hack/stack/stack.sh` makes both calls for the local stack.

The CLI exchanges the key at `<issuer_url>/v1/oauth2/token` with the OAuth 2.0 `client_credentials` grant. A token of a key carries `sub` = `apikey:<key id>`, `tid` = the tenant of the key, `aud` = `sous` and `scope` = the scopes of the key, so Sous reads it like any other access token: the subject is the key and the roles are its scopes. Such a token lasts ten minutes by default. The CLI asks for a new one when the current one has less than a minute left, so a login lasts as long as the key; `ttlDays` sets how long that is.

An administrator can revoke a key before that. The source of Tikti v0.2.146 registers `DELETE /v1/admin/tenants/{tenant}/api-keys/{key id}` for it; the local stack and its tests do not call this route. `cs auth whoami` shows the key id after `apikey:`. Because Sous verifies tokens locally, a token issued before the revocation stays valid until it expires. Tikti refuses the next renewal, so the CLI's session ends within ten minutes.

## Between the processes of an installation

When the invoker runs in a process of its own (`cs-server --roles invoker`), the processes with the other roles send it the invocations their callers wait for, on `POST /internal/v1/invoke` of the invoker's listener. That endpoint is only for the processes of the installation, and they recognize each other with Tikti as well. No extra secret or setting is involved.

Every process of an installation is configured with the installation's API key for codeQ (`plugins.messaging.codeq.credential`), a key of the tenant that is reserved for the installation. The sender shows an access token of that key. The invoker accepts a bearer token when it is signed by the configured Tikti, has not expired, and carries the same tenant (`tid`) and the same audience as the invoker's own token of that key. The code is in `internal/invoke/installation.go`.

A user's access token for Sous has another audience and another tenant, a tenant's own codeQ key has another tenant, and the token with which the invoker's consumers work on codeQ has another audience, `codeq-worker`, so all three are refused. The check grants nothing new: whoever holds a token of the installation's key can already put invocations for any tenant on the installation's queue. See [codeQ](Enabled-Services-codeQ) for how that key is created.

## Local stack

`make stack-up` builds the Tikti release pinned in `hack/stack/versions.env`, starts it with its Redis and with API keys enabled, and creates the development tenant `acme-dev` with its `sous` client, a development user and an API key. The key is written to `.stack/run/sous-acme-dev.credential`. It carries the same 26 actions as the development user: every action except `cs:tenant:signing-key:rotate` and `cs:tenant:signing-key:revoke`. Tikti takes the actions when the stack is created, so a stack created before an action was added lacks it until `make stack-reset` and `make stack-up` create it again. Start the server in one terminal:

```bash
make stack-up && make build && make stack-config
./bin/cs-server --config .stack/run/sous.yaml
```

With the server running, the CLI logs in with the key from another terminal:

```bash
./bin/cs auth login --api-url http://localhost:8080 --credential-file .stack/run/sous-acme-dev.credential
```

`make stack-token` prints an access token of the development user, which is useful with `curl`; after a login, `$(./bin/cs auth token)` does the same for the key. `make stack-reset` stops the stack and deletes its state in `.stack/run`. A stack that an older version of `hack/stack/stack.sh` created has a `sous` client that does not accept API keys and must be reset once; `make stack-up` says so when that is the case.

`make test-stack` runs the tests in `test/stack/` against the running services. `test/stack/cli_test.go` drives this whole path with the real `cs` binary: the login with the key, the function lifecycle, the renewal of an expired token and the logout.

## Failure modes

| Symptom | Cause |
| --- | --- |
| `401 CS_AUTHN_INVALID_TOKEN` "unsupported token algorithm" | The identity token was sent instead of the access token. |
| `401 CS_AUTHN_INVALID_TOKEN` "not issued for this audience" | The token was exchanged for another client, or the API key was created for another audience; use the Sous audience. |
| `401 CS_AUTHN_INVALID_TOKEN` "not issued by the configured Tikti" | `issuer_url` differs from Tikti's `issuerBaseUrl`. |
| `401 CS_AUTHN_EXPIRED_TOKEN` | Obtain a new access token. A CLI session with an API key does this on its own. |
| `cs auth login` or a later command: `Tikti refused the API key` | The key is mistyped, expired or revoked, or belongs to another Tikti. |
| `403 CS_AUTHZ_DENIED` | The client's scopes do not include the action. |
| `403 CS_AUTHZ_RESOURCE_MISMATCH` | The URL names a tenant other than the token's `tid`. |
| `503 CS_IDENTITY_UNAVAILABLE` | Tikti's key set could not be fetched and none is cached. |
| `503 CS_INVOKER_UNAVAILABLE` "the invoker refused this process" | The invoker did not accept the token of the process that called it. The two processes are not configured with the same installation key for codeQ, or not with the same Tikti. |
