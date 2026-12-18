# Operators: Migrations

Sous follows a strict versioning discipline so an operator can roll a cluster forward, roll it back, or run a mixed-version fleet during a release without losing data or breaking tenants. The discipline rests on three commitments: every public surface carries a version field, every breaking change ships behind an additive transition, and every release is testable against the parity harness before it goes out. This page covers what each surface guarantees, how additive changes coexist with the prior shape, what is reversible in a rollback, and what is not.

## Release versioning

Sous follows semantic versioning at the release level. The version applies to the platform binaries jointly — `cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-scheduler`, and `cs-cadence-poller` ship from the same monorepo and carry the same tag. Operators pin all five binaries to the same release; running mixed versions is supported only for the rollout window of a single minor release.

- **Major** (`v2.0.0`) — a breaking change is removed (a deprecated field disappears, a schema-version bump becomes mandatory, an error code is renamed). Operators upgrade only after every tenant has migrated off the deprecated surface.
- **Minor** (`v1.4.0`) — additive features land. New configuration knobs are introduced with safe defaults; new error codes appear; new metric series are emitted. Existing tenants observe no change unless they opt in.
- **Patch** (`v1.4.3`) — bug fixes only. The patch level never changes a schema, a wire format, or a metric label.

Deprecated surfaces remain functional for at least one minor release after the deprecation note lands in the release notes. The release notes name the replacement and the target removal release. The pre-deprecation cycle gives tenants and operators a window long enough to plan a migration without scheduling pressure.

## CefasDB replaces KVRocks

Sous no longer uses KVRocks. Its state is in [CefasDB](Enabled-Services-CefasDB), and the same credential mechanism that opens codeQ opens the database.

**Nothing is carried over.** There is no tool that copies a KVRocks installation, so plan the upgrade as a new installation:

1. Set up CefasDB and its credential.
2. Start the new Sous next to the old one, with its own platform tenant in codeQ, and publish every function again from its source.
3. Create aliases, schedules, bindings, egress policies and signing keys again. Functions that keep data with `cs.kv` have to write it again.
4. Move the traffic, and stop the old installation.

**Configuration.** Replace `plugins.persistence.kvrocks` and the top-level `kvrocks:` block with `plugins.persistence.cefasdb`. The driver `kvrocks` is refused at start. `CS_KVROCKS_ADDR` and `CS_KVROCKS_PASSWORD` are gone; `CS_CEFASDB_ADDR` and `CS_CEFASDB_CREDENTIAL` take their place.

**Error codes.** `CS_KVROCKS_UNAVAILABLE`, `CS_KVROCKS_READ_FAILED`, `CS_KVROCKS_WRITE_FAILED` and `CS_KVROCKS_CAS_FAILED` are now `CS_STORAGE_UNAVAILABLE`, `CS_STORAGE_READ_FAILED`, `CS_STORAGE_WRITE_FAILED` and `CS_STORAGE_CAS_FAILED`. HTTP statuses are the same.

**Publishing.** A publish that fails halfway can be repeated with the same draft and finishes under the same version number. Repeating it with other code or configuration answers `409 CS_IDEMPOTENCY_CONFLICT`. A number whose publish is abandoned is skipped, so versions can have gaps.

**Idempotency keys.** The gateway keeps the answers to requests with an `Idempotency-Key` in the database. They used to be in the memory of one gateway, so a repeated request was recognized only by the replica that answered the first one, and only until it restarted.

**Limits.** `max_result_bytes` can be at most 512 KiB and `max_log_bytes` at most 3 MiB. A service refuses to start above that.

## Records and upgrades

Records are JSON documents. A release that adds an optional field writes it with the next change of the record, and readers ignore fields they do not know. Release notes say when a change needs more than that.

## Tenant isolation hardening

One release closes several ways a function could reach outside its own tenant. The fixes change observable behaviour, so an operator upgrading an existing installation must check each item below. None of them is behind a flag: the previous behaviour was the defect.

**Function KV is stored per tenant.** Each tenant has its own key space for `cs.kv`. Before, the key went to the store verbatim, so two tenants using the same prefix shared data and a function could address platform records. `cs.kv.get` on a key that does not exist now returns `null` on the server, as it always did under `cs fn test`; it used to throw.

**The `cs.` topic namespace is reserved.** A manifest that lists a `publishTopics` entry starting with `cs.` is rejected, and `cs.codeq.publish` refuses such a topic at run time even when the manifest uses a wildcard. The invoker also refuses the invoke and dead-letter topics configured under `plugins.messaging.codeq.topics`, whatever their names. The envelope tenant of a published message is the invoking tenant; a `tenant` field in the payload no longer overrides it.

**Functions no longer receive the caller's access token.** The gateway used to copy the `Authorization` header into `event.headers`, so the author of a function could act as anyone who called it. The header now stays in the gateway. A function that needs to know its caller reads `ctx.principal`; one that calls another service uses its own credential from a secret.

**Stored answers need the same authorization as the function.** For a request with an `Idempotency-Key`, the gateway used to look for a stored answer before it checked whether the caller may invoke the function. A caller of another tenant who knew the key and the body got the answer, and could also claim keys in the tenant's name. Callers are now authorized first, also before a request counts against the tenant's rate limit. Keys belong to the caller who sent them, and the method, the path and the query are part of the request that a key identifies: reusing a key with another one of these answers `409 CS_IDEMPOTENCY_CONFLICT`.

**Secrets resolve inside the tenant subtree.** The Vault driver reads `{kv_mount}/data/sous/{tenant}/{path}` and the memory driver reads the seed key `{tenant}/{path}`. Secrets stored at other paths must be moved or re-seeded. See [Vault Secrets](Enabled-Services-Vault-Secrets).

**A principal without a tenant is refused.** `cs-control` and `cs-http-gateway` used to skip the tenant check when the identity provider returned no tenant, which let such a token act on every tenant. They now answer `403 CS_AUTHZ_RESOURCE_MISMATCH`. Make sure the identity provider returns a tenant for every caller.

**Outbound HTTP is checked on the connection.** `cs.http.fetch` now refuses link-local addresses (including the cloud metadata endpoint), carrier-grade NAT and reserved ranges in addition to loopback and private ranges, checks the address at connection time rather than only before resolving, applies the allowlist to every redirect target, follows at most five redirects, ignores `HTTP_PROXY`-style environment proxies and fails a response body larger than 16 MiB. The cs-wasm runtime applies the tenant egress policy too.

**An unreadable egress policy denies all egress.** A tenant policy that exists but cannot be read or compiled used to be treated as "no policy". It now blocks outbound calls for that activation until the policy is readable again.

**Bundle file paths must stay inside the bundle.** Absolute paths, `.`/`..` segments and backslashes are rejected when a bundle is built and when it is unpacked.

## The CLI logs in with a Tikti API key

`cs auth login` used to store whatever token it was given and check nothing. It now takes a Tikti API key of the tenant, asks `cs-control` where Tikti is and whether it accepts the token, and renews the token while the key is valid. See [Developers: CLI](Developers-CLI#cs-auth-login).

1. In Tikti, give each tenant a `sous` client that accepts API keys, and create a key for every person or job that uses the CLI, as described in [Tikti IAM](Enabled-Services-Tikti-IAM#api-keys-for-the-cli). A `sous` client created by `tikti-bootstrap` does not accept API keys and cannot be changed.
2. Make sure `plugins.authn.tikti.issuer_url` is an address that the users of the CLI reach: `cs-control` now hands it to them.
3. Log each CLI in again with `cs auth login --credential-file <file>`.

What changes for users and scripts:

- **`--token` and `CS_TOKEN` still log in**, with a token issued elsewhere, but the token is now checked against `cs-control`, so a login without a running control plane fails. `--tenant` is optional and only checks the tenant of the token.
- **`cs auth whoami` prints other lines**, read from the control plane: `subject:`, `tenant:`, `api_url:`, `login:` and `roles:`. Scripts that parsed `tenant=... api_url=... token_prefix=...` need the new form.
- **Flags are accepted after the name** in every command. They used to be ignored there without a word, so a script with `cs fn create <name> --namespace <ns>` acted on the `default` namespace and now acts on `<ns>`.
- **A session stored by an earlier version keeps working** until its token expires.

The local stack needs `make stack-reset` once, for the reason in step 1.

## codeQ replaces the Kafka transport

Sous no longer speaks the Kafka protocol. Asynchronous work runs on codeQ over HTTP, authenticated by Tikti. There is no compatibility mode, and messages still on Kafka are not carried over, so drain `cs.invoke` before the upgrade.

1. Install codeQ and create the credentials as described in [Enabled Services: codeQ](Enabled-Services-codeQ).
2. Replace the settings. Removed: `brokers`, `producer_token`, `worker_token`, `topics.results` and `topics.dlq_results` under `plugins.messaging.codeq`, the top-level `codeq:` block, and the variables `CS_CODEQ_BROKERS`, `CS_CODEQ_PRODUCER_TOKEN` and `CS_CODEQ_WORKER_TOKEN`. Required: `base_url` and `credential` or `credential_file`. With the Helm chart, create the Secret named in `codeqCredentialSecret`.
3. Store a codeQ credential for every tenant whose functions publish messages or that has subscriptions. Without it those calls fail with `CS_CODEQ_NOT_CONNECTED`.

What changes for tenants:

- **A topic belongs to its tenant.** Messages used to share one broker, and a subscription received every message of its topic, whoever published it. Now a function publishes to its own tenant's queue and a subscription reads only that queue.
- **Subscriptions to `cs.` topics are refused.** Existing ones stop consuming. Delete them.
- **A topic has one subscription per tenant.** Creating a second one is refused. Existing duplicates split the messages between them, so delete all but one.
- **`group_id` is gone** from the subscription API. A request that sends it is refused.
- **Nothing else can write to `cs.invoke`.** Services that produced invocations directly must publish to a tenant topic with a subscription, or call the invoke API.

Anything that read results from `cs.results` has to read the activation from the API instead.

## codeQ message schema

Message envelopes carry a `schema` field, `cs.envelope.v1`. The schema is additive: fields can appear, never disappear within a major.

Two patterns coexist during a rollout:

- **Old producer / new consumer.** The new consumer tolerates the old shape because every field added in the newer release is optional. Operators upgrade consumers (`cs-invoker-pool`) before producers (`cs-http-gateway`, `cs-control`).
- **New producer / old consumer.** The old consumer ignores unknown fields. Operators who must run a new producer against an old consumer (an unsupported configuration in production, but inevitable during a partial rollback) verify that no required field was added; release notes flag the rare cases where a new producer cannot talk to the previous minor's consumer.

Two messages of different schema versions can sit on the same codeQ topic during the rollout window. The platform never relies on a global flag-day cutover; consumers handle the version difference transparently. See [codeQ Topics](Event-Sources-codeQ-Topics) for the envelope shape.

## Manifest and trigger schemas

Function manifests carry `manifest_schema` strings like `cs.function.script.v1`. The control plane writes only the latest schema; the invoker executes bundles whose manifest schema is listed in its configuration. Unknown schemas refuse to execute with `CS_VALIDATION_FAILED` at publish time and `CS_RUNTIME_VALIDATION_FAILED` at invoke time. The schema list is forwarded-compatible: a `v1` invoker accepts a `v1`-marked manifest produced by a future control plane only when every required field at `v1` is still present.

Trigger records (`http`, `schedule`, `cadence`, `codeq`) carry their own `schema_version`. The most recent additive change introduced the `sampling` block (E7.02). Old triggers without `sampling` continue to record every activation; new triggers with a `sampling` block flow through the per-mode `Decider`. Operators do not need to rewrite existing triggers when the platform adds a sampling field; the missing block is treated as `mode: always`.

## Rollback rules

Sous separates reversible operations from irreversible ones explicitly.

**Always reversible.**

- **Alias updates.** `PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}` swaps the version an alias points at atomically. A rollback is a second `PUT` against the previous version. Old versions are immutable and remain executable.
- **Deployment image rollback.** Operators pin the previous image digest in `deploy/helm/code-sous/values.yaml` and re-apply. This does not work across the change from KVRocks to CefasDB.
- **Configuration rollback.** A YAML change rolls back by reverting the ConfigMap and restarting the affected deployment. No persisted state remembers the previous configuration.
- **Trigger updates.** A trigger update is itself a control-plane mutation; the audit history says who changed what.

**Irreversible (or hard to reverse).**

- **Signing-key rotation.** Rotating a tenant's signing key invalidates every signature produced by the old private key. Old signed versions verify against the new key only if it happens to produce them (a freshly generated keypair never does). Operators re-publish affected versions under the new key; the previous key cannot be recovered.
- **Function deletion.** A deleted function cannot be created again under its name. Its versions and bundles stay in the database.
- **DLQ drain.** Envelopes drained from a DLQ topic without acknowledgement are gone. Operators that need a re-attempt copy the envelopes off the DLQ before draining.

A rollback that crosses a major release is unsupported. Operators that need to roll back across a major restore from a backup taken before the major upgrade ran.

## Pre-release testing

Every release passes through three gates before it cuts.

The **parity harness** under `internal/runtime/parity/` runs every public runtime contract against `cs-js`, `cs-wasm`, and `cs-python`. A new release lands only when the parity matrix is green: the same input on the same manifest produces the same output and the same observable side effects across every runtime. The harness covers `cs.kv.*`, `cs.codeq.publish`, `cs.http.fetch`, `cs.env.get`, and the trigger envelopes.

The **contract tests** (introduced by E1.01) pin the wire shape of every cross-service exchange: REST API request/response pairs, codeQ envelopes.

The **stack tests** run the real Sous binaries against a real Tikti, CefasDB and codeQ. They publish, invoke, promote and roll back a function, kill every service in between, and check that nothing stored or queued is lost. The storage driver is tested the same way, with the database killed while it writes.

Operators preparing a custom build run the three suites in CI before any cluster picks up the new image:

```bash
go test ./internal/runtime/parity/...
go test ./internal/api/...
make stack-up && make test-stack
```

A clean run is a necessary condition for a deploy, not a sufficient one — the burn-rate alerts in production are the ultimate gate.

## Cross-references

- [Operators Configuration Reference](Operators-Configuration-Reference) — the YAML knobs whose defaults change between releases.
- [Operators Runbooks](Operators-Runbooks) — rollback procedures keyed off symptoms.
- [Operators Observability](Operators-Observability) — the signals that confirm a rollout did not regress an SLO.
- [Signing and SBOM](Managing-Functions-Signing-and-SBOM) — the canonical payload and key lifecycle behind irreversible key rotation.
- [codeQ Topics](Event-Sources-codeQ-Topics) — the envelope and its schema.
- `internal/runtime/parity/` — the parity harness.
