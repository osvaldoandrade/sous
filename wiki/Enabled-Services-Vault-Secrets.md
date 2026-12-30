# Enabled Services: Vault Secrets

Sous functions frequently need credentials — API keys, database passwords, third-party tokens — that should never appear in source code or bundles. The secrets subsystem solves this by resolving secret values at activation time through a pluggable driver, with the canonical production driver being HashiCorp Vault's KV v2 backend. Functions stay declarative: the version's configuration names what the code needs, the platform fetches the bytes, and the runtime hands them to user code through a single host binding.

A version declares the secret names it needs in the `config.secrets` of its publish request (`VersionConfig.Secrets`; `cs publish --secret NAME=provider/path` and `cs fn deploy --secret` send it). Before the function runs, the invoker fetches every declared value from Vault, on every activation, without a cache, and never persists it; a cs-js function reads them as `cs.env.get("NAME")`, a cs-wasm module through the import `cs_env_get`. cs-python functions do not receive secrets. Each entry in the list is parsed by `internal/plugins/secrets.ParseRef` so the wire format can carry an optional path and an optional field selector without changing the schema. The driver chain (memory or vault) is selected once at process start from `plugins.secrets.driver` in cluster config and shared across every invocation handled by the invoker.

Secrets are not stored in the bundle, not in the database, and not in audit events. They flow only through a context-scoped map injected by the invoker (the `invoker` role of `cs-server`) via `runtime.WithEnv`, which the runtime reads in-memory when user code calls `cs.env.get(name)`. The same context disappears when the activation completes, so no path on the codeQ envelope, on the DLQ, or on the activation log carries secret bytes. Operators rotate values directly in Vault; functions pick up the new bytes on their next activation.

## Driver model

`internal/plugins/secrets/` defines the `Provider` interface. Every driver implements `Get(ctx, tenant, ref) (string, error)` and `Close() error`, and each driver registers itself with the plugin registry from its package `init()` so cluster config can select it by name without a compile-time wire-up. The interface intentionally takes a `tenant` argument and a `SecretRef` describing what the function asked for: drivers that support per-tenant isolation use the tenant; drivers that do not (such as the dev-only memory driver) document the gap explicitly.

In v0.1, two drivers ship:

- `memory` — secrets configured in YAML as `plugins.secrets.memory.seed`. Intended for local development and tests. It serves lookups out of an in-process map whose keys are tenant-qualified (`{tenant}/{path}`), so it applies the same per-tenant scoping as the Vault driver.
- `vault` — production driver that speaks HashiCorp Vault's KV v2 HTTP API. It reads values on demand for each activation and never caches them on disk.

The driver is selected via `plugins.secrets.driver` in cluster config; when the key is absent the server falls back to `memory` with an empty seed so a fresh install can boot without a Vault dependency. Switching to Vault is a config-only operation — no rebuild, no code change in functions that were authored against the memory driver, because both drivers honour the same `SecretRef` semantics. The driver code lives under `internal/plugins/secrets/memory/` and `internal/plugins/secrets/vault/`.

The `SecretRef` shape itself is wire-friendly so declarations stay readable. `ParseRef` accepts three forms:

- `"DB_PASSWORD"` — name and path coincide; the driver looks up `DB_PASSWORD` verbatim.
- `"DB_PASSWORD=payments/db"` — name and provider path differ; the function still reads `cs.env.get("DB_PASSWORD")` but the driver looks up `payments/db`.
- `"DB_PASSWORD=payments/db#json-field:password"` — the driver fetches `payments/db`, parses the response as JSON, and returns the `password` field.

The format suffix lets one Vault entry feed multiple env vars without leaking the JSON wrapper into user code. `internal/plugins/secrets/secrets.go` carries the parser and the `ExtractValue` helper that each driver applies before handing the value back to the invoker.

Drivers are expected to be stateless past the connection or pool they hold. The Vault driver embeds a single `http.Client` so all invoker goroutines share one connection pool; the memory driver guards its seed map with a `sync.RWMutex` so concurrent activations can read in parallel. Anything heavier than that — long-lived sessions, lease renewers, background refresh loops — belongs in `Close()`, which the server calls on shutdown so a clean stop drains every driver uniformly.

The driver also honours the invocation's `context.Context`. The invoker passes the context of the invocation to the driver. For an invocation whose caller waits, that context ends when the caller goes away, so a secret read in progress is cancelled with it; every read is also bounded by `timeout_ms`. The Vault driver wires that context into `http.NewRequestWithContext`, which means a slow Vault response cooperates with cancellation rather than burning CPU on a doomed read. Drivers that ignore the context — for example, by issuing blocking calls into a non-cancellation-aware library — would violate the activation deadline contract. Nothing checks this at startup; the interface comment in `secrets.go` documents the requirement.

Future drivers (AWS Secrets Manager, Google Secret Manager, on-disk encrypted files) plug into the same registry. Each implementation lives under its own subpackage with a `NewFromConfig` constructor and a registry-side `init()` registration, mirroring the pattern that `memory` and `vault` already use. Adding a new driver is intended to be a self-contained change with no edits to the invoker or to runtime host bindings; the abstraction boundary is the `Provider` interface and nothing more.

## Vault driver configuration

The Vault driver is configured under `plugins.secrets.vault` in cluster YAML. Every field has a documented default so a minimal cluster only needs to set the address and the auth token:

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

The fields:

- `addr` is the base URL of the Vault cluster. The driver trims trailing slashes and rejects empty values at startup with `plugins.secrets.vault.addr is required` so a misconfigured deployment fails fast.
- `token` is a static auth token. Production deployments are encouraged to leave this empty and supply the token through the environment so the YAML stays sealed; the driver reads from the env variable named by `token_env` (default `VAULT_TOKEN`) when the static value is blank.
- `token_env` selects the environment variable name. Defaults to `VAULT_TOKEN` to match upstream Vault tooling.
- `kv_mount` is the KV v2 mount path. Defaults to `secret`, matching Vault's stock mount. The driver rewrites `SecretRef.Path` to `<kv_mount>/data/<path>` before issuing the request, because KV v2 stores versioned secret bytes under the `data/` subpath.
- `namespace` is the optional Vault Enterprise namespace, forwarded as the `X-Vault-Namespace` header on every request. Open-source Vault clusters leave this empty.
- `timeout_ms` is the per-request timeout in milliseconds. Defaults to 2000 (2s). It bounds a single secret read, not the whole activation; the activation's deadline does not shorten a read, but a caller that goes away cancels it.

The driver authenticates only with this static token (`internal/plugins/secrets/vault/vault.go`). Lease renewal, AppRole and Kubernetes auth are not implemented. Operators that need richer auth modes today should rotate the static token frequently and wire that rotation through whichever secret distribution mechanism the cluster already trusts. See [Configuration Reference](Operators-Configuration-Reference) for the full field table.

The driver builds the request URL by joining `addr`, the literal `v1` segment, the configured mount, the literal `data` segment, and the per-request path. URL parsing happens once per request through `net/url.Parse`, so a mount or path with embedded slashes round-trips correctly without manual escaping. The driver issues a single `GET` against the resulting URL with three headers: `X-Vault-Token` for auth, `Accept: application/json` for content negotiation, and `X-Vault-Namespace` when the namespace field is set. Response bodies are read through `io.LimitReader` capped at 1 MiB so a hostile or misconfigured Vault cannot exhaust invoker memory by returning an arbitrarily large payload.

Status code handling is deliberately narrow. `200 OK` parses the KV v2 envelope and returns either the single field shortcut or the JSON-encoded data map, depending on `SecretRef.Format`. `404 Not Found` surfaces `CS_SECRET_NOT_FOUND`. `401` and `403` surface `CS_SECRET_UNAVAILABLE` with a message naming the status code so operators can distinguish "wrong token" from "wrong policy" without scraping driver logs. Any other status code surfaces `CS_SECRET_UNAVAILABLE` with the observed code. The driver does not retry on its own. A caller that waits gets the `503` and may repeat the request, and work that came from a queue goes back to it and is delivered again later, so a second retry layer in the driver would just multiply tail latency on a sustained Vault outage.

Operators running Vault Enterprise typically also enable response wrapping, which returns a single-use token in place of the raw secret. Response wrapping is not implemented in the v0.1 driver; the driver expects an unwrapped KV v2 response. Tenants that need wrapping should disable it on the policy that scopes the Sous platform token, since unwrapping a wrapped response from the invoker would require a second round-trip and the trade-off does not pay off when the platform token itself is the trust boundary. Tenants on open-source Vault can ignore this section entirely.

The driver does not currently negotiate the KV v2 mount version with Vault. The configured `kv_mount` is assumed to be KV v2; pointing it at a KV v1 mount fails at request time with a 404 because the `data/` subpath does not exist on v1. The operator is expected to provision the mount correctly during cluster setup; the driver does not auto-detect. Documenting this here so the failure is easy to diagnose: "404 on every secret right after switching mounts" almost always means the mount is KV v1, not v2.

## Path scheme

The canonical production layout scopes each tenant to its own KV v2 subtree:

```
secret/data/sous/{tenant}/{secret_name}
```

The driver substitutes the tenant at lookup time so a function can declare a logical secret reference without baking the tenant identifier into the declaration. Concretely, the declaration `STRIPE_KEY=stripe_key` resolves under tenant `t_acme` to `secret/data/sous/t_acme/stripe_key`, and under tenant `t_widgets` to `secret/data/sous/t_widgets/stripe_key`. A function cannot read another tenant's secret even when the logical name is identical, because the path the driver issues to Vault carries the activation's tenant ID. Cross-tenant reads collapse to a Vault 404 and surface as `CS_SECRET_NOT_FOUND` at the runtime.

Tenant scoping is enforced at two layers. The driver builds the request path from the activation tenant rather than from the declaration alone, so a function author who tries to escape their subtree by writing `..` or `/sous/other` into it still hits the resolved tenant prefix. Operator policies on the Vault side close the loop: the platform token Sous uses to read secrets should grant `read` only on `secret/data/sous/*` with a templated path so even a leaked Sous token cannot reach unrelated KV mounts.

The memory driver follows the same scheme without the `sous/` root: the declaration `API_KEY=api-key` resolves under tenant `t_acme` to the seed key `t_acme/api-key`. There is no fallback to an unqualified seed key, so a seed must name the tenant that owns each secret. Both drivers build the path with `secrets.TenantPath` in `internal/plugins/secrets/secrets.go`, which rejects references containing `..`, empty segments or backslashes; the control plane applies the same check at publish time.

The KV v2 envelope returned by Vault wraps the actual data map under `data.data`, with an outer `data.metadata` block carrying the version number, creation timestamp, and destroyed flag. The driver unwraps the inner map so user code sees a flat `name → string` mapping. When the entry contains exactly one field and the declaration has no format hint, the driver returns that field's value as a string — this matches Vault's idiomatic single-string secret encoding (`{"value": "..."}`), which is what most KV entries look like in practice. When the entry contains multiple fields and no format hint, the driver returns the whole map re-serialised as compact JSON so the function still receives a usable value rather than an empty string; declarations should use `#json-field:<key>` to pick a specific field in that case.

The format selector is processed in the driver rather than in user code so the wire format from driver to runtime stays a single string. This keeps `cs.env.get(name)` typed as "string or null" and avoids leaking JSON parsing into every function that wants one credential out of a multi-field entry. The cost is that the format selector is fixed when the version is published; a function cannot ask for a different field at runtime without republishing. That trade-off is intentional — the version's configuration is the audit surface, and runtime-flexible field selection would defeat the declarative-allowlist guarantee from the capability gating section below.

A worked example clarifies the layout. Suppose a payments function under tenant `t_acme` needs Stripe API credentials and a database password. The Vault layout might look like:

```
secret/data/sous/t_acme/stripe       -> { "api_key": "sk_live_...", "webhook_secret": "whsec_..." }
secret/data/sous/t_acme/payments-db  -> { "value": "p@ssw0rd" }
```

The publish request of the version declares three secret references:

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

At activation start, the invoker resolves each reference. `STRIPE_KEY` and `STRIPE_WEBHOOK` both hit `secret/data/sous/t_acme/stripe`; the driver fetches that path once for each of them and extracts one field each time. `DB_PASSWORD` hits `secret/data/sous/t_acme/payments-db`; the single-field shortcut returns the value of `value` directly without a format suffix. User code reads three credentials through `cs.env.get(name)` without ever knowing which paths backed which name.

## Capability gating

A function may only read secrets it has declared. The `VersionConfig.Secrets` field of the published version (`internal/domain/function.go`) is the allowlist: it lists each entry in the wire form parsed by `ParseRef`. The invoker walks the list at activation start, asks the configured driver to resolve each entry, and stamps the resulting `{name → value}` map onto the runtime context via `runtime.WithEnv`. The map only contains the names that appeared in the list; reads for any other name resolve to `null`.

A function that calls `cs.env.get("UNDECLARED_KEY")` does not throw; it receives `null`, which lets author code distinguish "unconfigured" from "empty string" without crashing. Declared names that fail to resolve at activation start — Vault unreachable, path missing, malformed format — fail the activation before user code runs, so user code never observes a half-injected env. The result is the principle of least authority: the runtime cannot leak a value the version did not name, and the activation cannot start with a partial env.

The declarative list also gives the publish path a static check surface. Reviewers and tooling can read the version's configuration, see exactly which credentials a function will request, and audit the bundle without running it. See [Functions: roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities) for how secrets fit into the broader capability model.

The platform also keeps the env channel side-stepped from the codeQ envelope on purpose. `runtime.WithEnv` (`internal/runtime/env.go`) stamps the resolved map onto the activation context immediately before `Runner.Execute`; the map never appears on `api.InvocationRequest`, which is the wire type that travels to the invoker: directly for a caller that waits, and through codeQ for the work that nobody waits for. The result is that an inspector watching the codeQ topic never sees the resolved bytes, and a poisoned DLQ entry replayed weeks later still carries no secret material. The runtime takes a shallow copy of the env map when WithEnv runs so a misbehaving caller cannot mutate the map after the runtime started reading from it — important when the same map is shared across goroutines for one activation, as future runtime concurrency features may require.

A common operational mistake is granting the platform token broader policy than this subtree. Policies should grant `read` on `secret/data/sous/{{identity.entity.aliases...name}}/*` using Vault's templated policies, or — when templates are not feasible — `read` on `secret/data/sous/*` and rely on Sous to scope by the resolved tenant. The narrower the policy, the smaller the blast radius if the platform token leaks. Either policy still produces a working cluster, but only the templated form gives Vault a second line of defence if Sous itself has a bug in tenant resolution.

## cs.env.get(name)

The cs-js runtime exposes secrets to user code through the `cs.env` global, not through the `ctx` argument. The host binding is wired in `internal/runtime/runner.go` `bindEnv`, which pulls the per-activation env map out of the context stamped with `runtime.WithEnv`: by the invoker, or, when the function runs in a function process of its own, by that process with the values the invoker sent it over its pipe. The values are in no process environment:

```js
export default async function handle(event, ctx) {
  const key = cs.env.get("STRIPE_KEY");
  if (key === null) {
    throw new Error("STRIPE_KEY not configured");
  }
  // use key
}
```

No call reaches the driver: the invoker resolved every declared secret before user code started, and every call reads an in-process map scoped to the activation. The map is read-only by convention: a copy is taken in `WithEnv` so a misbehaving caller cannot mutate the env after the runtime started reading from it. `cs.env.list()` returns the declared names (not the values) so a function can introspect which secrets it received without leaking material into a result body. See [JavaScript](Creating-Functions-JavaScript) for the full host binding contract.

Missing names resolve to `null` rather than throwing. This is a deliberate three-state design: `null` means "declared but unset" or "not declared", `""` means "declared and explicitly empty", and a non-empty string carries the resolved value. Function authors typically guard on `null` before using a credential so a missing secret turns into a controlled application error rather than an opaque runtime crash. Nothing checks `cs.env.get` calls against the declared list at publish time, so a misspelled name is found only when it returns `null`.

The runtime never logs the env map. Console logging goes through `internal/runtime/runner.go`'s log collector, which caps line length and total bytes; the env binding lives on a separate `cs.env` object and the collector has no path that reaches into it. A function that writes a secret to its log does not leak it to whoever reads the activation: before the activation is recorded, and before a caller that waits is answered, the invoker replaces every value of the version's secrets by `[redacted]` in the log lines and in the message and stack of the error (`redactSecrets` in `internal/roles/invoker/executor.go`). It also finds a value written as a JSON string, with its characters escaped. The replacement has limits: values shorter than 4 characters are not looked for, only the exact value is found (not its base64, not a part of it), and the result the function returns is its answer to its caller and is not touched. It applies in every runtime and in both isolation modes, but not under `cs fn test`, where no invoker runs. The contract is "the platform does not leak; user code is responsible for not handing out what it asked for."

A cs-wasm module reads the same secrets through two imports of `env` (`internal/runtime/wasm/host_env.go`): `cs_env_get` answers the value of a name, or the status `1` for a name the version does not have, and `cs_env_list` the names as a JSON array; see [Creating Functions: WebAssembly](Creating-Functions-WebAssembly#secrets). cs-python has no such binding. The invoker resolves a version's secrets whatever its runtime, but a cs-python function gets only the event and a `ctx` dictionary on its standard input, and its interpreter runs with an environment scrubbed down to `PATH` and a scratch directory (`internal/runtime/python/runner.go`). Declaring secrets on a cs-python version only makes its activations depend on Vault.

## Caching

There is no cache of secret values. The invoker's `resolveSecrets` (`internal/roles/invoker/executor.go`) asks the driver for every declared reference at the start of every activation, one after another, builds the env map, and hands it to the runtime through the context. Every `cs.env.get(name)` call inside the activation reads from that map, so reads are free for the function however often it calls them, and an activation keeps the values it started with.

The cost is one Vault request per declared reference per activation, also when two references name the same path, as in the worked example above. In exchange a value rotated in Vault is seen by the next activation that starts, and a failed read is never remembered. Size Vault, and the platform token's request limits, for the invocation rate of the functions that declare secrets.

## Audit

Secret material does not appear in activation logs. The runtime's log collector strips nothing, because secrets are not iterated through stdout/stderr unless user code chooses to write them; when it does, the invoker replaces each value of the version's secrets by `[redacted]` in the log and the error before they are stored, within the limits described under [cs.env.get(name)](#csenvgetname).

Secret reads are not audited. The audit stream records control-plane mutations only (see [Security](Operators-Security#audit) and [ledgerDB Audit](Enabled-Services-ledgerDB-Audit)); the invoker emits no audit event when it resolves a secret. What a version may read is visible in its configuration, `VersionConfig.Secrets`, and the publish of that version is an audited mutation. Vault's own audit device records every read the platform token makes, with its path and time, and is the place to answer "which credentials were read during incident X".

## Memory driver (dev)

The memory driver serves lookups from a hard-coded YAML map and is the default when no driver is selected. Configuration:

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

A seed key is the tenant, a slash, and the resolved `SecretRef.Path` (see [Path scheme](#path-scheme)); a key without the tenant is never read. The same secret declarations therefore work against memory and Vault, with the seed laid out like the production subtree without its `sous/` root.

**This driver is dev-only.** It writes secret material into cluster YAML, which is a config file checked into source control by every operational baseline this project recommends. Running it in production puts plaintext credentials into the same blob that every operator with cluster-read access already has. It exists so that a local installation and the tests can run without Vault.

The memory driver also exposes a `Set(path, value)` method that is not reachable from YAML — it exists for the invoker tests in `internal/roles/invoker` to stamp fixtures without poking at unexported fields. Production code never calls it, but its existence in the public Go API is documented to discourage accidental adoption. Operators looking at the memory driver as an option should treat YAML-seeded secrets and runtime-set secrets as equally unsafe outside development.

Switching from memory to Vault is the cluster-readiness checkpoint that separates a development installation from a production deployment. The capability gating and the path scheme are designed so the only thing that changes between dev and prod is the driver name — every secret declaration and every `cs.env.get` call keeps working unchanged. That property is worth protecting; resist the temptation to seed memory-driver values for "just one production tenant".

## Failure modes

Every failure during secret resolution short-circuits the activation before user code runs, so a function never observes a partial env. The platform maps each failure to a `CS_*` code defined in `internal/errors/errors.go`:

- **Vault unreachable** — transport error, DNS failure, or 5xx response. The driver surfaces `CS_SECRET_UNAVAILABLE` (HTTP 503). A caller that waits gets that answer and may repeat the request; the function did not run.
- **Vault auth failure** — 401 or 403 from Vault, typically because the token expired or the policy was revoked. The activation returns `CS_SECRET_UNAVAILABLE`, and so does every later one: the driver read the token once, when the process started, and does not read `token_env` again. A process that started without any token answers `CS_SECRET_UNAVAILABLE` ("vault token is empty") for every secret. Lease renewal is not implemented, so operators that use short-lived tokens must put a new one in place and restart the processes before the old one expires.
- **Secret not found** — Vault returns 404, or the entry exists but the `json-field:<key>` selector points at a missing field. The driver surfaces `CS_SECRET_NOT_FOUND` (HTTP 404). The error message names the path as declared (`secret not found: <path>`) so the operator can fix the missing entry without grepping logs.
- **Secret reference invalid** — `ParseRef` rejects an empty name or malformed entry. The invoker surfaces `CS_VALIDATION_FAILED`. This is a publish-time bug; the function should not have made it to invocation. The control-plane validation pass at publish time catches most of these earlier.
- **Driver not configured** — does not happen in `cs-server`, which refuses to start when the configured driver cannot be built (for example `plugins.secrets.vault.addr is required`). An invoker built without a driver, as in tests, surfaces `CS_SECRET_UNAVAILABLE` with the message "secrets provider not configured".

See [Error Codes](Reference-Error-Codes) for the full code table and the HTTP status mapping. The `CSSecretNotFound` / `CSSecretUnavailable` split is deliberate so a health probe can distinguish "Vault is down" from "this secret is missing"; an SLO that fires on `CS_SECRET_UNAVAILABLE` flags infrastructure outages, while an SLO that fires on `CS_SECRET_NOT_FOUND` flags configuration drift.

Each failure reaches a caller that waits as the standard CS error envelope with the status of its code, so a synchronous HTTP invoke caller sees the code. Work that nobody waits for (an asynchronous API call, a tick of a schedule, a message of a subscription) has no caller to answer: its message goes back to its queue and is delivered again after waits that grow, without using up an attempt of the retry policy. Function authors who want to handle missing secrets gracefully — for example, falling back to an unauthenticated mode in development — can either drop the secret from the version's configuration entirely or use `cs.env.get(name)` and check for `null` after the activation starts, because "optional secrets" are not a feature.

The pre-execution failure window is bounded by `timeout_ms` per secret, and the secrets are read one after another. With ten declared secrets and a 2-second timeout, the worst case is roughly 20 seconds of secret resolution before user code starts. A read that does not finish in time, or that is cut short because the caller went away, fails the activation with `CS_SECRET_UNAVAILABLE`. The function's own deadline is set before the secrets are read, so the time they take is time the function does not have; declare fewer secrets, or give the version a longer timeout, when Vault is slow.

## Rotation strategy

Operators rotate secrets in Vault directly. Running activations continue to use the value they resolved at activation start; every activation that starts afterwards reads the new value, since nothing is cached.

Cross-link to [Operators: Administrative Operations](Operators-Administrative-Operations) for the rotation runbook, which covers writing the new version to Vault and verifying it through a probe function. The runbook also documents the emergency revoke path — flipping the Vault policy to deny reads until a leaked credential has been audited.

KV v2 keeps version history server-side, so a rotation that introduces a regression can be rolled back by writing the previous version's bytes back to the same path. Functions that need atomic multi-secret rotation should put both values under one entry and read them with `#json-field:<key>`, because writing two paths is not atomic from the consumer's perspective and a function reading mid-rotation might see one new value and one old value. The runbook covers both patterns.

Rotating the platform's Vault token (the credential Sous uses to authenticate to Vault, not the per-tenant secrets) is a different operation. It requires updating the env variable named by `token_env` and restarting every process of the server. Each of them builds the driver, whatever its roles, because the tenants' codeQ credentials (`codeq/credential` and `codeq/worker`) are read through it as well, and the driver loads the token once at construction time. The operator's checklist for that rotation also lives in the administrative operations runbook; doing it in the wrong order leaves the invokers unable to read any secrets until the restart completes, which manifests as a wave of `CS_SECRET_UNAVAILABLE` for every secret-dependent activation.
