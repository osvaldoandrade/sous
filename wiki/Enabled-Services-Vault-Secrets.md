# Enabled Services: Vault Secrets

A function often needs credentials: an API key, a database password. Sous keeps them out of the function's code. A version lists the names of its secrets, the invoker reads their values from HashiCorp Vault before each run, and the function reads them with `cs.env.get(name)`.

This page covers both sides: how to use a secret in a function, and how to connect Sous to Vault.

## Use a secret in a function

This example gives the function `billing` of the tenant `acme` a Stripe key.

1. Read the secret in the function:

   ```js
   export default async function handle(event, ctx) {
     const key = cs.env.get("STRIPE_KEY");
     if (key === null) {
       throw new Error("STRIPE_KEY not configured");
     }
     // use key
   }
   ```

2. Test it on your machine with a test value. `cs fn test` does not read the function's secrets from Vault; `--env` supplies them:

   ```bash
   cs fn test . --env STRIPE_KEY=sk_test_xxx
   ```

3. Ask your operator to store the value in Vault, at `secret/data/sous/acme/stripe_key`. See [Where secrets live in Vault](#where-secrets-live-in-vault).

4. Publish the version and declare the secret as `NAME=path`:

   ```bash
   cs publish billing . --alias prod --secret STRIPE_KEY=stripe_key
   ```

   Repeat `--secret` for more. `cs fn deploy` has the same flag. In the API, the list is `config.secrets` of the publish request.

The declaration is part of the version. To read another path or field, publish a new version. To change a value, change it in Vault: the next run reads it.

## Declare a secret

A declaration has three forms:

| Declaration | Name in the function | What Sous reads |
| --- | --- | --- |
| `DB_PASSWORD` | `DB_PASSWORD` | The entry `DB_PASSWORD` |
| `DB_PASSWORD=payments/db` | `DB_PASSWORD` | The entry `payments/db` |
| `DB_PASSWORD=payments/db#json-field:password` | `DB_PASSWORD` | The field `password` of the entry `payments/db` |

Without `#json-field:`, the value depends on the entry in Vault:

- **One field:** the function gets the value of that field, whatever its name.
- **Several fields:** the function gets all of them as one compact JSON string. Use `#json-field:<key>` to select one.

The control plane checks declarations at publish. It rejects an empty name and a path with `..`, `.`, an empty segment or a backslash. It does not check the part after `#`, or that the secret exists: those errors appear when the function runs.

### Example: several secrets

Two entries in Vault:

```text
secret/data/sous/t_acme/stripe       -> { "api_key": "sk_live_...", "webhook_secret": "whsec_..." }
secret/data/sous/t_acme/payments-db  -> { "value": "p@ssw0rd" }
```

The publish request declares three secrets:

```json
{
  "config": {
    "secrets": [
      "STRIPE_KEY=stripe#json-field:api_key",
      "STRIPE_WEBHOOK=stripe#json-field:webhook_secret",
      "DB_PASSWORD=payments-db"
    ]
  }
}
```

`STRIPE_KEY` and `STRIPE_WEBHOOK` each read one field of `stripe`. `DB_PASSWORD` reads the only field of `payments-db`.

## Read a secret

| Runtime | Value | Names | Undeclared name |
| --- | --- | --- | --- |
| `cs-js` | `cs.env.get(name)` | `cs.env.list()` | `null` |
| `cs-python` | `cs.env.get(name)` | `cs.env.list()` | `None` |
| `cs-wasm` | The import `cs_env_get` | The import `cs_env_list`, as a JSON array | The status `1` |

See [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python#host-calls-the-module-cs) and [WebAssembly](Creating-Functions-WebAssembly#secrets).

- **Only declared names are readable.** Nothing checks the names in your code at publish, so a misspelled name shows up as `null` at run time.
- **An empty secret is not a missing one.** `""` means that the secret is declared and empty.
- **There are no optional secrets.** If one declared secret cannot be read, the function does not run.
- **Reads are free.** The invoker reads every value before your code starts. `cs.env.get` reads memory, and the values do not change during a run.
- **Secrets are not in the process environment.** Only `cs.env` has them.

## What Sous protects

Sous does not store secret values in the bundle, the database, the queue or audit events. The invoker holds them in memory for the run and passes them to the function's process over a pipe.

If a function writes a secret to its log, or fails with one in its error, Sous replaces the value with `[redacted]` in the log lines and in the error's message and stack. This applies in every runtime, in both isolation modes and under `cs fn test`. It has limits:

- Values shorter than 4 characters are not replaced.
- Only the exact value is found, or the value escaped as a JSON string. A part of it or its base64 form is not.
- The function's result is not changed.

> **Warning:** A function can still give a secret away, for example in its result or in a request it sends. Return and send only what the caller may see.

[Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) shows how secrets fit with what else a function may reach.

## Connect Sous to Vault

Sous reads Vault's KV v2 HTTP API with a static token.

1. Create a token whose policy allows `read` on `secret/data/sous/*` and nothing else. Sous uses this one token for every tenant.

2. Configure the driver:

   ```yaml
   plugins:
     secrets:
       driver: vault
       vault:
         addr: https://vault.internal:8200
         token: ""
         token_env: VAULT_TOKEN
         kv_mount: secret
         namespace: ""
         timeout_ms: 2000
   ```

3. Put the token in the variable `VAULT_TOKEN` of every Sous process, whatever its roles. All of them build the driver, because the tenants' codeQ keys (`codeq/credential`) are read through it too.

4. Start the processes, and call a function that reads a secret.

| Setting | Default | Meaning |
| --- | --- | --- |
| `addr` | None, required | Vault's base URL. The server does not start without it: `plugins.secrets.vault.addr is required`. |
| `token` | Empty | The token itself. Leave it empty and use `token_env`, so that the file holds no secret. |
| `token_env` | `VAULT_TOKEN` | The environment variable that holds the token when `token` is empty. |
| `kv_mount` | `secret` | The KV v2 mount. |
| `namespace` | Empty | The Vault Enterprise namespace, sent as `X-Vault-Namespace`. |
| `timeout_ms` | `2000` | The limit for reading one secret. |

[Configuration Reference](Operators-Configuration-Reference) lists every setting.

What the driver does not support:

- **AppRole, Kubernetes auth and token renewal.** The process reads the token once, at start. Replace a short-lived token and restart the processes before it expires.
- **KV v1.** Every read of a v1 mount returns 404. If every secret fails with `CS_SECRET_NOT_FOUND` after you change the mount, check its version.
- **Response wrapping.** The driver expects a plain KV v2 response.
- **Responses over 1 MiB.**
- **Retries.** A failed read fails the run at once. See [When a secret cannot be read](#when-a-secret-cannot-be-read).

## Where secrets live in Vault

Each tenant has its own subtree:

```text
<kv_mount>/data/sous/<tenant>/<path>
```

Sous adds the tenant of the run to the path. The declaration `STRIPE_KEY=stripe_key` therefore reads:

| Tenant | Path |
| --- | --- |
| `t_acme` | `secret/data/sous/t_acme/stripe_key` |
| `t_widgets` | `secret/data/sous/t_widgets/stripe_key` |

A function cannot reach another tenant's secrets, because its declaration never names the tenant and cannot contain `..`. Vault does not enforce this separation, since one token reads every tenant's subtree. Keep the token's policy to `secret/data/sous/*`, so that a leaked token reaches no other secrets.

One path has a meaning for Sous: `codeq/credential` holds the API key that connects the tenant to its [codeQ](Enabled-Services-codeQ#where-each-key-goes) queues.

## When a secret cannot be read

The invoker reads the declared secrets before it runs the function. If one fails, the function does not run.

| Cause | Code | HTTP status |
| --- | --- | --- |
| Vault is unreachable, slow, or returns an unexpected status | `CS_SECRET_UNAVAILABLE` | 503 |
| Vault returns 401 or 403: the token expired, or its policy does not allow the read | `CS_SECRET_UNAVAILABLE`, with the status in the message | 503 |
| The process started without a token (`vault token is empty`) | `CS_SECRET_UNAVAILABLE` | 503 |
| The entry does not exist or is empty. The message has the declared path | `CS_SECRET_NOT_FOUND` | 404 |
| The entry has no such field, or the part after `#` is not `json-field:<key>` | `CS_SECRET_NOT_FOUND` | 404 |
| The declaration is not valid. Publishing already rejects this | `CS_VALIDATION_FAILED` | 400 |

Alert on `CS_SECRET_UNAVAILABLE` for outages of Vault, and on `CS_SECRET_NOT_FOUND` for missing configuration. [Error Codes](Reference-Error-Codes) lists every code.

What the caller sees:

- **A synchronous call** returns the error. The caller can repeat it.
- **Queued work** (an asynchronous API call, a schedule tick, a subscription message) goes back to its queue and is tried again after growing waits. This does not use an attempt of the retry policy, but it uses one of the queue's [deliveries](Enabled-Services-codeQ#delivery-limits).

## Capacity and latency

Sous does not cache secret values. Each run makes one Vault request for each declared secret, one after another, even when two declarations read the same entry.

- **Size Vault** for the rate at which functions with secrets run, multiplied by their secrets.
- **Reading takes time from the function.** The function's timeout starts before the secrets are read.
- **The worst case adds up.** With ten secrets and a `timeout_ms` of 2000, reading can take about 20 seconds. If Vault is slow, declare fewer secrets or give the version a longer timeout.
- **A caller that disconnects** from a synchronous call cancels the read in progress.

## Rotate a secret

Write the new value to the same path in Vault. Running functions keep the value they started with, and every run that starts later reads the new one. No restart or publish is needed.

- **To undo a rotation,** write the previous value back. KV v2 keeps the history.
- **To rotate several values together,** keep them as fields of one entry and select each with `#json-field:<key>`. Two entries cannot be written at once, so a run could read one new and one old value.

Rotating Sous's own Vault token is different: put the new token in place and restart every Sous process before you revoke the old one. Until a process restarts, its reads fail once the old token stops working. [Administrative Operations](Operators-Administrative-Operations) has the procedure.

## Audit

Sous records no event when it reads a secret. To answer "who can read what" and "what was read":

- **What a version may read** is in its `config.secrets`. Publishing it is an [audited](Enabled-Services-ledgerDB-Audit) change.
- **What was read and when** is in Vault's own audit device, for the token Sous uses.

## The memory driver

The memory driver reads secrets from the configuration file. It is the default when `plugins.secrets.driver` is not set, so that a local installation and the tests run without Vault.

```yaml
plugins:
  secrets:
    driver: memory
    memory:
      seed:
        t_acme/DB_PASSWORD: hunter2
        t_acme/stripe_key: sk_test_xxx
        t_acme/api-key: secret-for-acme
```

A key is `<tenant>/<path>`, like the Vault path without `<kv_mount>/data/sous/`. A key without a tenant is never read. For a declaration with `#json-field:`, the value must be a JSON object as a string. The same declarations then work with both drivers.

> **Warning:** Use the memory driver only for development. It keeps secrets in plaintext in the configuration, where everyone who can read the file can read them.

## Add a driver

A driver implements the `Provider` interface in `internal/plugins/secrets/secrets.go`:

| Method | Contract |
| --- | --- |
| `Get(ctx, tenant, ref)` | Returns the value of one secret. It must build the path with `secrets.TenantPath`, apply the format and stop when `ctx` ends |
| `Close()` | Releases what the driver holds when the server stops |

Put it in its own package under `internal/plugins/secrets/`, with a `NewFromConfig` constructor. Then add its name to `newSecrets` in `cmd/cs-server/plugins.go` and `cmd/cs-cli/stack.go`, and to the settings and validation in `internal/config/plugins.go`.

## Next steps

- [Security](Operators-Security): what Sous protects and what it does not.
- [Administrative Operations](Operators-Administrative-Operations): rotate the Vault token.
- [codeQ](Enabled-Services-codeQ#creating-the-credentials): create the keys that go to `codeq/credential`.
