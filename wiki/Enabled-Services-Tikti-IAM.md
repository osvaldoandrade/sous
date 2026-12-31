# Enabled Services: Tikti IAM

Tikti is the identity provider of Sous. It owns accounts, sign-in, API keys and key rotation. Sous stores no passwords and issues no tokens.

Every call to the control plane and to the HTTP gateway carries an access token that Tikti issued for your Sous installation:

```text
Authorization: Bearer <access token>
```

Sous does not start without Tikti configured. There is no mode without authentication, not even for development.

To set it up:

1. [Configure Sous](#configure-sous) with Tikti's address and an audience.
2. [Create the `sous` client](#1-create-the-sous-client) in each tenant.
3. [Create API keys](#2-create-a-key) for the people and programs that call Sous.

On your own machine, `make stack-up` does all of this. See [Local stack](#local-stack).

## Configure Sous

```yaml
plugins:
  authn:
    driver: tikti
    tikti:
      issuer_url: https://tikti.example.com
      audience: sous
```

| Setting | Default | Meaning |
| --- | --- | --- |
| `issuer_url` | None, required | Tikti's base URL. It must equal the `iss` of the tokens. |
| `audience` | None, required | The Tikti client that tokens for this installation are issued to. |
| `jwks_url` | `<issuer_url>/v1/.well-known/jwks.json` | Where Tikti publishes its signing keys. |
| `jwks_cache_seconds` | `300` | How long Sous keeps the signing keys before it reads them again. |

Sous accepts the settings `introspection_url`, `cache_ttl_seconds` and `api_key` in this section and ignores them.

## API keys for the CLI

`cs auth login` logs in with a Tikti API key and exchanges it for access tokens. Creating a key takes two calls to Tikti's admin API: one for the client, once for each tenant, and one for each key.

Before you start:

- Tikti runs with `iam.apiKeys.enabled: true`.
- You have Tikti's installation key and the access token of an administrator of the tenant.

These steps match the Tikti release in `hack/stack/versions.env`.

### 1. Create the `sous` client

The client's `defaultScopes` are the most that any key of the tenant can grant. This example grants every action except the two that change signing keys:

```bash
BASE=https://tikti.example.com/v1/admin/tenants/$TENANT
SCOPES='["cs:function:create","cs:function:read","cs:function:delete","cs:function:draft:upload","cs:function:publish",
"cs:function:alias:set","cs:function:alias:delete","cs:function:invoke:api","cs:function:invoke:http",
"cs:activation:read","cs:audit:read","cs:egress:policy:read","cs:egress:policy:write",
"cs:schedule:create","cs:schedule:read","cs:schedule:update","cs:schedule:delete",
"cs:subscription:create","cs:subscription:read","cs:subscription:update","cs:subscription:delete",
"cs:cadence:worker:create","cs:cadence:worker:read","cs:cadence:worker:update","cs:cadence:worker:delete",
"cs:tenant:signing-key:read"]'

curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"clientId\":\"sous\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\",\"token_exchange\"],\"defaultScopes\":$SCOPES}"
```

`client_credentials` is the grant for API keys, and `token_exchange` the one for users who sign in.

> **Note:** Tikti has no route to change a client. Choose the scopes with care: a key cannot have a scope that its client lacks.

### 2. Create a key

```bash
curl -X POST "$BASE/api-keys" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"alice-laptop","audience":"sous","scopes":["cs:function:create","cs:function:read"],"ttlDays":365}'
```

`scopes` are the actions the key grants, and `ttlDays` is how long it lasts. The response has the key in `credential`. Tikti shows it only once.

### 3. Log in

```bash
cs auth login --api-url https://sous.example.com --credential-file key.txt
cs auth whoami
```

`cs auth whoami` shows the key's ID, after `apikey:`, with its tenant and its actions. The CLI keeps the key in `credentials.json`, which only you can read, or [in the system keychain](Developers-CLI#the-credential-in-the-system-keychain) with `--credential-store keychain`. [CLI](Developers-CLI#logging-in) describes the login in full.

### How a key becomes a token

The CLI exchanges the key at `<issuer_url>/v1/oauth2/token` with the OAuth 2.0 `client_credentials` grant. The token has these claims:

| Claim | Value |
| --- | --- |
| `sub` | `apikey:<key id>` |
| `tid` | The key's tenant |
| `aud` | `sous` |
| `scope` | The key's scopes |

A token lasts ten minutes by default. The CLI replaces it when it has less than a minute left, so a login lasts as long as the key.

### Revoke a key

Call `DELETE /v1/admin/tenants/{tenant}/api-keys/{key id}` on Tikti. Tikti then refuses to renew the token. A token issued before stays valid until it expires, so the session ends within ten minutes.

### Do not create the client with `tikti-bootstrap`

On an empty Tikti, `tikti-bootstrap` creates a tenant, an administrator, a role with the scopes and a client in one step (`TIKTI_BOOTSTRAP_AUDIENCE`, `TIKTI_BOOTSTRAP_SCOPES`). Its client is of type `PUBLIC` with the grant `token_exchange` only, so it does not accept API keys.

Use it for the tenant and its administrator, with another audience such as `tikti`, and create the `sous` client with the call above. Running it for the audience `sous` writes the client back to a form that refuses API keys.

## Tokens for users who sign in

A user can also get an access token without an API key:

1. Sign in: `POST /v1/accounts/signIn` returns an identity token.
2. Exchange it for the audience `sous`: `POST /v1/accounts/token/exchange` returns the access token, which lasts one hour by default.

Send the access token to Sous. Sous refuses the identity token.

## Authorization

A call must pass two checks:

1. **Tenant.** The tenant in the URL must be the token's tenant. Otherwise the call returns `403 CS_AUTHZ_RESOURCE_MISMATCH`, whatever the token's scopes.
2. **Action.** The token must have a scope with the name of the route's action, for example `cs:function:publish`. Otherwise the call returns `403 CS_AUTHZ_DENIED`.

The [REST API](Developers-REST-API) names the action of every route.

> **Warning:** The scope `role:admin` grants every action in the tenant. Give it only to operators.

**Invoking a function** has one more check. Each version lists the roles that may invoke it (`--invoke-http-roles` and the other `--invoke-*-roles` flags). Sous compares that list with the token's scopes and tenant roles.

**When a Sous release adds an action,** no existing key has it. Add it to the `sous` client's default scopes, and to the roles and API keys that need it.

### Who the caller is

Sous reads the principal from the token:

| Principal | Claim |
| --- | --- |
| Subject | `sub`, or `email` when `sub` is empty |
| Tenant | `tid` |
| Roles | Every entry of `scope`, plus the entries of `roles` when Tikti sends tenant roles |

Sous ignores Tikti's global `role` claim (`ADMIN`, `COMPANY_ADMIN` and so on). It describes the user inside Tikti, not in Sous.

A tenant ID matches `^[a-z][a-z0-9-]{1,62}$`, the format that Tikti and codeQ share. Sous also accepts `t_` followed by 6 to 32 lowercase letters or digits.

## What Sous verifies

Sous verifies each token itself, without a request to Tikti:

| Check | Rule |
| --- | --- |
| Algorithm | `RS256` only |
| Signature | Made with the key that the token's `kid` names in Tikti's key set |
| `iss` | Equals `issuer_url` |
| `aud` | Contains `audience` |
| `exp`, `nbf` | Checked with 30 seconds of tolerance for clocks. A token without `exp` is refused |
| `tid` | Present, and a valid tenant ID |

This has three consequences:

- **Revocation is not immediate.** A token stays valid until it expires, even if its session or key is revoked. For faster revocation, have Tikti issue shorter tokens.
- **Tikti can rotate its signing keys without a restart of Sous.** A token with an unknown `kid` makes Sous read the key set again, at most once every five seconds.
- **Sous survives a short outage of Tikti.** While Tikti is unreachable, Sous keeps using the keys it has. Without any, calls fail with `503 CS_IDENTITY_UNAVAILABLE`.

## Between the processes of an installation

When the invoker runs in its own process (`cs-server --roles invoker`), the other processes send it synchronous calls on `POST /internal/v1/invoke`. They authenticate with Tikti too, and you configure nothing extra:

- Every process has the installation's API key for codeQ (`plugins.messaging.codeq.credential`). The sender presents an access token of that key.
- The invoker accepts the token if the configured Tikti signed it, it has not expired, and its tenant and audience equal those of the invoker's own token.

A user's token has another tenant and audience, and a tenant's codeQ key has another tenant, so the invoker refuses both. [codeQ](Enabled-Services-codeQ#creating-the-credentials) explains how to create the installation's key.

## Local stack

`make stack-up` starts Tikti with API keys enabled. It creates the development tenant `acme-dev` with its `sous` client, a user and an API key.

1. Start the stack and the server:

   ```bash
   make stack-up && make build && make stack-config
   ./bin/cs-server --config .stack/run/sous.yaml
   ```

2. Log in from another terminal:

   ```bash
   ./bin/cs auth login --api-url http://localhost:8080 --credential-file .stack/run/sous-acme-dev.credential
   ```

The key and the user have 26 actions: all except `cs:tenant:signing-key:rotate` and `cs:tenant:signing-key:revoke`.

| Command | What it does |
| --- | --- |
| `make stack-token` | Prints an access token of the development user, for `curl` |
| `./bin/cs auth token` | Prints an access token of your login |
| `make stack-reset` | Stops the stack and deletes its state in `.stack/run` |
| `make test-stack` | Runs the tests in `test/stack/` against the running services, including the login |

A stack keeps the actions it was created with. If a newer Sous has an action that your stack lacks, or `make stack-up` says that Tikti gave no API key for the `sous` client, run `make stack-reset` and then `make stack-up`.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `401 CS_AUTHN_INVALID_TOKEN` "unsupported token algorithm" | The identity token was sent instead of the access token | Exchange it for an access token |
| `401 CS_AUTHN_INVALID_TOKEN` "not issued for this audience" | The token or the API key was created for another client | Use the audience of the Sous installation |
| `401 CS_AUTHN_INVALID_TOKEN` "not issued by the configured Tikti" | `issuer_url` differs from Tikti's `issuerBaseUrl` | Make them equal |
| `401 CS_AUTHN_INVALID_TOKEN` "signed with an unknown key" | Another Tikti signed the token, or Sous failed to read the key set less than five seconds ago | Repeat the call after a few seconds. If it still fails, check which Tikti issued the token |
| `401 CS_AUTHN_EXPIRED_TOKEN` | The token expired | Get a new one. A CLI session with an API key does this by itself |
| `Tikti refused the API key` from `cs` | The key is mistyped, expired or revoked, or belongs to another Tikti | Log in with a valid key |
| `403 CS_AUTHZ_DENIED` | The token does not have the action | Use a key that has it |
| `403 CS_AUTHZ_RESOURCE_MISMATCH` | The URL names a tenant other than the token's | Use the token's tenant |
| `503 CS_IDENTITY_UNAVAILABLE` | Sous could not read Tikti's key set and has no key cached | Check that Sous reaches Tikti |
| `503 CS_INVOKER_UNAVAILABLE` "the invoker refused this process" | The two processes have different installation keys for codeQ, or a different Tikti | Give both the same configuration |

## Next steps

- [CLI](Developers-CLI#logging-in): log in, and keep profiles for several installations.
- [REST API](Developers-REST-API): the action of every route.
- [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities): choose who can invoke a version.
- [codeQ](Enabled-Services-codeQ) and [CefasDB](Enabled-Services-CefasDB): the other API keys of an installation.
