# Enabled Services: Tikti IAM

Tikti is the identity provider Sous runs with. Every call to the control plane (`cs-control`) and to the HTTP gateway (`cs-http-gateway`) carries `Authorization: Bearer <access token>`, and the token is an access token issued by Tikti for the Sous installation. Sous owns no credentials, passwords or token issuance: accounts, sign-in, sessions and key rotation are Tikti's.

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

Because verification is local, a token stays valid until it expires even if the session is revoked in Tikti in the meantime. Tikti issues access tokens for one hour by default; installations that need faster revocation issue shorter tokens.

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

## Local stack

`make stack-up` builds the Tikti release pinned in `hack/stack/versions.env`, starts it with its Redis, and bootstraps a development tenant with the `sous` client. `make stack-token` prints an access token for it, and `make test-stack` runs the tests in `test/stack/` against the running service:

```bash
make stack-up
./bin/cs auth login --tenant acme-dev --token "$(make -s stack-token)" --api-url http://localhost:8080
```

## Failure modes

| Symptom | Cause |
| --- | --- |
| `401 CS_AUTHN_INVALID_TOKEN` "unsupported token algorithm" | The identity token was sent instead of the access token. |
| `401 CS_AUTHN_INVALID_TOKEN` "not issued for this audience" | The token was exchanged for another client; exchange it for the Sous audience. |
| `401 CS_AUTHN_INVALID_TOKEN` "not issued by the configured Tikti" | `issuer_url` differs from Tikti's `issuerBaseUrl`. |
| `401 CS_AUTHN_EXPIRED_TOKEN` | Obtain a new access token. |
| `403 CS_AUTHZ_DENIED` | The client's scopes do not include the action. |
| `403 CS_AUTHZ_RESOURCE_MISMATCH` | The URL names a tenant other than the token's `tid`. |
| `503 CS_IDENTITY_UNAVAILABLE` | Tikti's key set could not be fetched and none is cached. |
