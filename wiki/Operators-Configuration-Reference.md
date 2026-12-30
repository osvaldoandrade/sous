# Operators: Configuration Reference

Sous is one server binary, `cs-server`, that reads exactly one YAML file at start-up. The path is supplied with the `--config` flag (default `config.yaml`) and the file is parsed into `config.Config`, defined in `internal/config/config.go` with a type and a file for each section next to it. The YAML is the source of truth, apart from the few variables listed under [Environment variable overrides](#environment-variable-overrides), and operators distribute it through ConfigMaps, sealed secrets, or whatever pipeline they already use for declarative configuration.

The schema is split into two halves. The `plugins.*` section selects the drivers that every role shares — authentication, persistence, messaging, secrets, audit, signing — and the per-role sections (`cs_control`, `cs_http_gateway`, `cs_invoker_pool`, `cs_cadence_poller`) tune the behaviour of one role of the server. The file is validated as a whole whatever roles a process has, so `cs_control.http.addr`, `cs_http_gateway.http.addr` and `cs_invoker_pool.http.addr` are required in every file, and the same YAML file is deployed to every process without per-pod templating. `cs_cadence_poller.http.addr` may be left out: a file without it gets `:8084`. The legacy top-level `tikti:` block and the `cs_scheduler` section are still parsed so older files load, but nothing uses them.

## Command line

```sh
cs-server --config <file> [--roles <list>]
```

`--roles` names the jobs the process does, separated by commas:

| Role | Job | Listens on |
| --- | --- | --- |
| `control` | The control-plane API | `cs_control.http.addr` |
| `gateway` | The HTTP gateway | `cs_http_gateway.http.addr` |
| `invoker` | Runs functions | `cs_invoker_pool.http.addr` |
| `cadence` | Polls Cadence | `cs_cadence_poller.http.addr`, `:8084` when left out |

The default is `control,gateway,invoker`: a whole installation in one process. `cadence` starts only when it is named. A name the server does not know is refused before anything starts. A process without the `invoker` role needs `cs_invoker_pool.url` and refuses to start without it. Each listener serves `/healthz`, `/readyz` and `/metrics`.

The canonical example lives at `config.example.yaml` in the repository root. The walkthrough below follows it block by block.

## Top-level identity

```yaml
cluster_name: cs-prod-1
environment: prod
```

`cluster_name` and `environment` are free-form strings stamped onto outbound audit events and structured log records. They do not feed any routing decision but make multi-cluster log aggregation trivial. Operators set `cluster_name` to a stable identifier that survives blue/green swaps and `environment` to one of the deployment tiers in use (`dev`, `staging`, `prod`).

## server

```yaml
server:
  shutdown_grace_ms: 10000
  metrics:
    function_labels: false
  tracing:
    endpoint: ""
    insecure: false
    sample_ratio: 1
    tenant_topics: false
  invocation_reads:
    cache_entries: 10000
    cache_ttl_ms: 1000
    attempt_timeout_ms: 300
    attempts: 2
```

- `shutdown_grace_ms` — how long the requests in flight get to finish when the process is told to stop, for every role of the process; the server takes no new requests meanwhile and closes those still open when it runs out. A synchronous invocation may run for its version's whole `timeout_ms` (up to 15 minutes), so an installation that serves long synchronous functions sets this to the longest of them, and keeps Kubernetes' `terminationGracePeriodSeconds` above it (the Helm chart sets 30000 and 40). After the roles stopped, a process with the invoker role takes up to 5 seconds more to write the activations it holds for functions with `durability: async`, which the grace period must also cover. Default `10000`. A negative value fails the load of the file.
- `metrics.function_labels` — when `true`, `cs_invocations_total` and `cs_invocation_duration_seconds` carry the `namespace` and the `function` of each invocation besides its `tenant`, one series per function, which grows with the functions of the installation without bound. Default `false`: the series are by tenant, trigger, runtime and outcome. See [Cardinality](Operators-Observability#cardinality).
- `tracing` — traces of the requests and invocations, with OpenTelemetry, exported over OTLP/gRPC. See [Tracing](Operators-Observability#tracing).
  - `endpoint` — `host:port` of the OTLP/gRPC receiver, with no scheme. Empty or left out, the process traces nothing, and neither reads nor sends the W3C trace context. A value that is not `host:port` fails the load of the file.
  - `insecure` — `true` sends the spans without TLS, as to a collector beside the process. Default `false`.
  - `sample_ratio` — the share of the traces that begin in the process that are kept, from 0 to 1; a trace a caller began is kept when the caller kept it. Default `1`. A value outside `[0, 1]` fails the load of the file.
  - `tenant_topics` — `true` puts the `traceparent` of an invocation, and nothing else of its trace context, on the messages it publishes to its tenant's topics, and has the invocations of subscriptions link to the one their message carries. Whoever reads those topics then sees it. Only processes with the `invoker` role use it, and it does nothing without `endpoint`. Default `false`. See [Topics of tenants](Operators-Observability#topics-of-tenants).
- `invocation_reads` — how the roles of a process read what an invocation names from CefasDB: the function, the version its alias points at, the record of the version, the signing key of a signed version and the egress policy of the tenant. The bundle is cached apart, by `cs_invoker_pool.cache`.
  - `cache_entries` — how many records of each kind the process keeps in memory for the invocations that follow, from 0 to 1000000. Default `10000`; `0` keeps none, and every invocation reads them all.
  - `cache_ttl_ms` — how long a record that can change is trusted after it was read: that a function is live, where an alias points, a signature that verified, the egress policy of a tenant. A version never changes and is kept until it is pushed out. A change made through the process itself (a delete, an alias set or deleted, a publish that moves an alias, an egress policy put, a key rotated or revoked) is seen by its invocations at once; one made through another process within this time, which bounds how long a function deleted elsewhere may still run here. At most 60000; left out or `0`, `1000`.
  - `attempt_timeout_ms`, `attempts` — how long one attempt of a read may take, and how many attempts are made, before the invocation fails with `503 CS_STORAGE_UNAVAILABLE`. At most 30000 and 10; left out or `0`, `300` and `2`. The bundle and the calls of the control plane keep the timeouts and attempts of `plugins.persistence.cefasdb`.

## plugins.authn

```yaml
plugins:
  authn:
    driver: tikti
    tikti:
      issuer_url: https://tikti.example.com
      audience: sous
      jwks_cache_seconds: 300
      api_key_file: /run/secrets/tikti-api-key
```

`plugins.authn.driver` selects the authentication backend. The shipped driver is `tikti`, which verifies access tokens issued by a [Tikti IAM](Enabled-Services-Tikti-IAM) installation against its published signing keys. Sous does not start without it.

- `tikti.issuer_url` — base URL of the Tikti installation. Required; it must equal the `iss` claim of the access tokens. The control plane gives it to clients in `GET /v1/auth/provider`, and `cs auth login` exchanges its API key at `<issuer_url>/v1/oauth2/token`, so it has to be an address that users reach. When Sous itself reaches Tikti by another address, set `tikti.jwks_url`, the two `token_url` settings below and `plugins.messaging.codeq.worker.accounts_url` to that address.
- `tikti.audience` — the Tikti client that tokens for this Sous installation are issued to. Required; it must appear in the `aud` claim.
- `tikti.jwks_url` — where the signing keys are fetched. Default `<issuer_url>/v1/.well-known/jwks.json`.
- `tikti.jwks_cache_seconds` — how long the key set is cached. Default `300`.
- `tikti.api_key` — the API key of the Tikti installation, the one Tikti itself is configured with. Tikti asks it of whoever signs an account in or exchanges a sign-in for a token, which is how the consumers of codeQ get their tokens (see `codeq.worker` under [plugins.messaging](#pluginsmessaging)). Only a process with the `invoker` role uses it, and it does not start without it; the other roles need not have it. The variable `CS_TIKTI_API_KEY` sets it.
- `tikti.api_key_file` — file that holds that key. It is read again at every sign-in. Set one of the two, not both: the consumers of a process that has both get no token.
- `tikti.introspection_url`, `tikti.cache_ttl_seconds` — ignored; they belonged to an earlier integration and are parsed only so older files load.

## plugins.persistence

```yaml
plugins:
  persistence:
    driver: cefasdb
    cefasdb:
      addr: 127.0.0.1:18083
      credential_file: .stack/run/cefasdb.credential
      table_prefix: sous
      timeout_ms: 3000
      tls:
        enabled: false
        ca_file: ""
```

`plugins.persistence.driver` selects the database. The shipped driver is `cefasdb`. Sous does not start without it. [CefasDB](Enabled-Services-CefasDB) describes how to run it and how to create the credential.

- `cefasdb.addr` — host and port of CefasDB's gRPC listener. Required. The variable `CS_CEFASDB_ADDR` overrides it.
- `cefasdb.credential`, `cefasdb.credential_file` — a Tikti API key of the tenant reserved for the installation, with the scopes of its tables. One of the two is required. The variable `CS_CEFASDB_CREDENTIAL` sets `credential`.
- `cefasdb.token_url` — Tikti's token endpoint. Default `<plugins.authn.tikti.issuer_url>/v1/oauth2/token`.
- `cefasdb.table_prefix` — start of the table names; lower-case letters, digits and `_`. Installations that share a CefasDB need different prefixes. Default `sous`.
- `cefasdb.timeout_ms` — how long one attempt of a call may take. A call is tried up to four times while CefasDB does not answer. Default `3000`.
- `cefasdb.tls.enabled` — connect with TLS. Default `false`.
- `cefasdb.tls.ca_file` — PEM file with the authorities to trust instead of the system's.

## plugins.messaging

```yaml
plugins:
  messaging:
    driver: codeq
    codeq:
      base_url: https://codeq.example.com
      worker_stream_addr: codeq.example.com:9091
      producer_stream_addr: codeq.example.com:9092
      credential_file: /run/secrets/codeq
      worker:
        account_file: /run/secrets/codeq-worker
```

`plugins.messaging.driver` selects the queue behind the work nobody waits for: API calls in `async` mode, the ticks of schedules and the messages of subscriptions. Calls whose caller waits do not use it. The shipped driver is `codeq`, which talks to codeQ with codeQ's own Go clients and needs the codeQ they are of, the version in `go.mod`. [Enabled Services: codeQ](Enabled-Services-codeQ) explains how to create the credentials and how tenants connect their own queues.

- `codeq.base_url`: address of the HTTP API of the codeQ installation. Required. An address without a scheme is taken as `http://`. The variable `CS_CODEQ_BASE_URL` overrides it.
- `codeq.worker_stream_addr`: codeQ's gRPC stream for workers (its `workerStreamAddr`), as `host:port`. The consumers take their tasks from it. Left out, they use the HTTP API at `base_url`.
- `codeq.producer_stream_addr`: codeQ's gRPC stream for producers (its `producerStreamAddr`), as `host:port`. The tasks of the installation's own queues are created over it. Left out, they are created over the HTTP API, as what functions publish to the topics of their tenant always is. Both streams are encrypted when `base_url` is an `https` URL, with the certificate authorities of the system, and in plaintext otherwise.
- `codeq.credential`: Tikti API key of the tenant reserved for this installation's own queues. Required, here or through the next setting. The variable `CS_CODEQ_CREDENTIAL` overrides it. With its token Sous creates tasks and keeps the schedules. The key needs the scope `codeq:schedules:manage`, because Sous keeps the schedules of all tenants on these queues; without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope. A key that has `codeq:admin` instead works too. A tenant's own codeQ key needs neither, only one scope of its client, whichever, because Tikti issues no token without one. A token of the installation's key is also how the processes of an installation recognize each other when the invoker runs apart (see `cs_invoker_pool.url`).
- `codeq.credential_file`: file that holds that key. Read at start. Setting both `credential` and `credential_file` is an error.
- `codeq.token_url`: Tikti's token endpoint, where API keys are exchanged for access tokens. Default `<plugins.authn.tikti.issuer_url>/v1/oauth2/token`.
- `codeq.worker.account`: the account with which the consumers of the installation's queues sign in to Tikti: its e-mail address and its password, as `address:password`. codeQ lets a token work on tasks only when it lists their commands, and Tikti writes that list only into the token it exchanges for the sign-in of an account, for the audience `codeq-worker`. The account belongs to the tenant of the key above. Only a process with the `invoker` role uses it, and it does not start without it and without `plugins.authn.tikti.api_key`; the other roles need not have either. The variable `CS_CODEQ_WORKER_ACCOUNT` sets it. A tenant's own account is in its secret `codeq/worker`.
- `codeq.worker.account_file`: file that holds that account. It is read again at every sign-in, so a changed password needs no restart. Set one of the two, not both: the consumers of a process that has both get no token.
- `codeq.worker.accounts_url`: Tikti's accounts API, where an account signs in (`/signInWithPassword`) and exchanges the sign-in (`/token/exchange`). Default `<plugins.authn.tikti.issuer_url>/v1/accounts`.
- `codeq.topics.invoke`: topic of the invocations nobody waits for (API calls in `async` mode). Default `cs.invoke`.
- `codeq.topics.schedule`: topic where codeQ puts the ticks of schedules. Default `cs.schedule`.
- `codeq.topics.dlq_invoke`: topic of the dead-letter envelopes of queued work that failed for good. Default `cs.dlq.invoke`.

## plugins.secrets

```yaml
plugins:
  secrets:
    driver: memory
    memory:
      seed: {}
    vault:
      addr: ""
      token: ""
      token_env: VAULT_TOKEN
      kv_mount: secret
      namespace: ""
      timeout_ms: 2000
```

`plugins.secrets.driver` selects the secret-provider plugin that the invoker uses to resolve `VersionConfig.Secrets` before a function runs. Two drivers ship in tree:

- `memory` — reads from the seed map below. Suitable for local development and integration tests. Tenants in production are expected to switch to `vault`.
- `vault` — speaks HashiCorp Vault KV v2 over plain HTTP through the standard library, with no Vault SDK dependency.

`memory.seed` is a flat `<tenant>/<path>` → `<value>` map. A `VersionConfig.Secrets` entry like `"STRIPE_KEY=payments/stripe_key"` of a function of tenant `acme` looks up `seed["acme/payments/stripe_key"]` and exposes the result to user code as `cs.env.get("STRIPE_KEY")` in cs-js and `cs_env_get` in cs-wasm (cs-python functions do not receive secrets). The entries `<tenant>/codeq/credential` and `<tenant>/codeq/worker` connect the tenant's codeQ queues: the API key with which its functions publish, and the account, as `address:password`, with which its subscriptions consume.

Vault-specific settings:

- `vault.addr` — base URL of the Vault cluster, including scheme and port. Required when `driver == "vault"`.
- `vault.token` — static authentication token, the only Vault auth method the driver supports (no AppRole, no Kubernetes auth, no lease renewal). Leaving this empty is the recommended posture; the driver reads `token_env` instead so the YAML can stay sealed. Either way the token is read once, when the process starts.
- `vault.token_env` — name of the environment variable the driver consults when `token` is blank. Default `VAULT_TOKEN`.
- `vault.kv_mount` — name of the KV v2 mount. The driver reads `<kv_mount>/data/sous/<tenant>/<path>` for a `SecretRef.Path`.
- `vault.namespace` — Vault Enterprise namespace forwarded as `X-Vault-Namespace`. Leave blank for OSS Vault.
- `vault.timeout_ms` — per-request HTTP timeout, default `2000`. The activation's deadline does not shorten a lookup; a caller that goes away does cancel it.

The injection contract and redaction guarantees are covered in [Operators Security](Operators-Security) and [Vault Secrets](Enabled-Services-Vault-Secrets).

## plugins.audit

```yaml
plugins:
  audit:
    sink: stdout
    topic_prefix: cs.audit
    webhook_url: ""
    hmac_secret: ""
    history_limit: 1000
```

`plugins.audit` configures the control-plane audit stream. Every successful mutation in the control plane produces a JSON event after the persistence write commits.

- `sink` — selects the delivery target. One of:
  - `stdout` — one JSON line per event on the stdout of the process with the `control` role. Best for development and any deployment that already aggregates pod logs.
  - `codeq` — publishes each event as an `AuditEvent` envelope on `<topic_prefix>.<tenant>`, on the installation's own queues.
  - `webhook` — POSTs each event to `webhook_url` with an HMAC-SHA256 signature in `X-CS-Audit-Signature`. Compatible with Splunk HEC, Datadog logs, and any SIEM that accepts signed JSON.
- `topic_prefix` — codeQ topic prefix when `sink == codeq`. The effective topic per event is `<topic_prefix>.<tenant>`. Default `cs.audit`.
- `webhook_url` — POST target when `sink == webhook`. The request body is the canonical event JSON.
- `hmac_secret` — symmetric key used to sign webhook payloads. The signature is `hex(hmac_sha256(secret, body))`.
- `history_limit` — how many stored events a page of `GET /v1/tenants/{tenant}/audit` looks at, at most, to find the ones its filters select. Default `1000`. It bounds the work of one request; the cursor of the page reaches the older events, which stay until `cs_control.limits.activation_ttl_seconds`.

The full event schema and the replay endpoint are documented in [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

## plugins.signing

```yaml
plugins:
  signing:
    required: false
```

`plugins.signing.required` controls publish-time enforcement of the Ed25519 signature scheme described in [Signing and SBOM](Managing-Functions-Signing-and-SBOM). The default `false` keeps the pre-E5.02 contract: signatures are recorded when supplied but not required. Operators flip the knob to `true` once every active tenant has rotated a signing key; subsequent unsigned publishes then fail with `CS_SIGNATURE_MISSING`. The invoker verifies the signature of a signed version again when it runs it, regardless of this flag, so versions published in the unsigned window keep running unchanged while signed versions are guarded forever.

## Legacy top-level block

```yaml
tikti: { ... }
```

The top-level `tikti:` block belonged to an earlier integration. It is parsed so older files load. Its `api_key` is taken as `plugins.authn.tikti.api_key` when that is not set; nothing else of it is used. A top-level `kvrocks:` or `codeq:` block is ignored, and so is `cs_scheduler` (see [cs_scheduler](#cs_scheduler)).

## cs_control

```yaml
cs_control:
  http:
    addr: :8080
    read_timeout_ms: 10000
    write_timeout_ms: 30000
    idle_timeout_ms: 60000
  limits:
    max_bundle_bytes: 16777216
    draft_ttl_seconds: 86400
    activation_ttl_seconds: 604800
  subscriptions:
    worker_pool_default: 4
    refresh_seconds: 10
  publish:
    imports:
      allowed_mirrors: []
      max_bytes_per_import: 4194304
      timeout_ms: 10000
```

`cs_control` tunes the `control` role, which exposes the REST API.

- `http.addr` — listen address for the HTTP server. Required. The standard pattern is `:8080` so the role can be reached from any pod IP.
- `http.read_timeout_ms` — how long the server takes to read a request, its body included. Default `10000`.
- `http.write_timeout_ms` — how long the server takes from the end of a request's headers to the end of its answer. A synchronous `:invoke` counts it from the deadline of its invocation instead, which is the version's `timeout_ms` after the call, so a function may use its whole timeout (up to 15 minutes) and its answer still gets this long to be written. Default `30000`.
- `http.idle_timeout_ms` — how long a kept-alive connection waits for its next request. Default `60000`.
- `limits.max_bundle_bytes` — hard cap on the size of an uploaded function bundle, enforced by `PUT .../draft`. Bundles above this size fail with `413 CS_BUNDLE_TOO_LARGE`. Default `16777216` (16 MiB).
- `limits.draft_ttl_seconds` — lifetime of an uploaded draft. Drafts that expire become unresolvable; the publish handler refuses to promote them. Default `86400` (24 hours).
- `limits.activation_ttl_seconds` — lifetime of activation records and their logs. Reading a finished activation past this point returns `410 CS_ACTIVATION_TTL_EXPIRED` for three more lifetimes, and "not found" after that. Default `604800` (7 days).
- `subscriptions.worker_pool_default` — default worker-pool size used when a `SubscriptionBinding` omits `max_concurrency`. Only consumed for unordered bindings; ordered bindings always run a single goroutine. Default `4`.
- `subscriptions.refresh_seconds` — interval at which the invoker re-reads the persisted binding set and reconciles its consumers. The setting kept its place under `cs_control`, but it is the `invoker` role that reads it, because the subscription consumers run there. New bindings start consuming on the next refresh; deletions stop their consumer, and a change of topic, mode, filter, `max_concurrency` or function restarts it with the new settings once the old consumer has answered the message in hand. Default `10`.
- `publish.imports.allowed_mirrors` — list of hostnames the publish-time import resolver may fetch from. Each entry is a bare hostname (no scheme, no port), matched case-insensitively. Empty by default, which disables all remote fetching; only `path:` imports already in the uploaded bundle resolve.
- `publish.imports.max_bytes_per_import` — per-import byte cap. The bundle-wide `max_bundle_bytes` still caps the frozen bundle as a whole. Default `4194304` (4 MiB).
- `publish.imports.timeout_ms` — per-import HTTP fetch timeout. Default `10000`.

## cs_http_gateway

```yaml
cs_http_gateway:
  http:
    addr: :8081
    read_timeout_ms: 15000
    write_timeout_ms: 60000
    idle_timeout_ms: 60000
  limits:
    max_body_bytes: 6291456
    max_header_bytes: 65536
    max_query_bytes: 16384
  rate_limits:
    tenant_rps: 200
    function_rps: 0
```

`cs_http_gateway` tunes the `gateway` role, the HTTP-invoke ingress.

- `http.addr` — listen address. Required. Standard pattern `:8081`.
- `http.read_timeout_ms` — how long the server takes to read a request, its body included. Default `15000`.
- `http.write_timeout_ms` — how long the server takes from the end of a request's headers to the end of its answer. An invocation on `/v1/web/...` counts it from its deadline instead, so a function may use its whole timeout (up to 15 minutes) and its answer still gets this long to be written. Default `60000`.
- `http.idle_timeout_ms` — how long a kept-alive connection waits for its next request. Default `60000`.
- `limits.max_body_bytes` — maximum request body size on `/v1/web/{tenant}/...`. Requests above the cap fail with `413 CS_BODY_TOO_LARGE`. Default `6291456` (6 MiB).
- `limits.max_header_bytes` — total header bytes per request. Above the cap, `400 CS_VALIDATION_FAILED`. Default `65536` (64 KiB).
- `limits.max_query_bytes` — combined query-string size per request. Above the cap, `400 CS_VALIDATION_FAILED`. Default `16384` (16 KiB).
- `rate_limits.tenant_rps` — steady-state per-tenant token-bucket rate enforced in-process per replica. When the bucket empties the gateway returns `429 CS_RATE_LIMITED` with a `Retry-After` header. Default `200`.
- `rate_limits.function_rps` — steady-state token-bucket rate of each function of a tenant, on top of `tenant_rps`, enforced in-process per replica on the same routes. A function over it gets `429 CS_RATE_LIMITED` with a `Retry-After` header and the message `function rate limit exceeded`, while the other functions of its tenant go on: its refused requests do not count against `tenant_rps`. A function is named by its tenant, namespace and name, whatever alias or version a call names. Default `0`, which sets no rate per function.

The burst of a tenant's bucket equals `tenant_rps`, and that of a function's bucket `function_rps`; there is no separate setting for them. The gateway has no timeout setting of its own for the invocation: a call waits for the invoker until the deadline of the invocation, which is the version's timeout, and 15 seconds more for the invoker to record the outcome and answer. A load balancer or proxy in front of the gateway or the control plane must allow a request as long: the longest `timeout_ms` of the functions it serves plus that margin. See [Operators Capacity and Limits](Operators-Capacity-and-Limits) for the throughput model.

## cs_invoker_pool

```yaml
cs_invoker_pool:
  http:
    addr: :8082
  # url: http://cs-invoker-pool:8082
  parent_activation_hosts: []
  workers:
    threads: 32
    max_inflight: 2048
  isolation:
    mode: process
    spare: 4
    spare_min: 1
    keep: 32
    python: namespaces
  cache:
    bundles_max: 1000
    bytes_max: 536870912
    code_bytes_max: 134217728
  limits:
    max_result_bytes: 262144
    max_error_bytes: 65536
    max_log_bytes: 1048576
    invoke_depth: 8
    python_scratch_mb: 64
  retry:
    max_attempts: 1
    base_ms: 500
    max_ms: 30000
    jitter_pct: 20
    retryable_errors:
      - CS_RUNTIME_TIMEOUT
      - CS_RUNTIME_DEPENDENCY_ERROR
      - CS_RATE_LIMITED
      - Timeout
    dlq_topic: ""
```

`cs_invoker_pool` tunes the `invoker` role, which runs the functions.

- `http.addr` — listen address of the invoker. Required. Besides `/healthz`, `/readyz` and `/metrics` it serves `POST /internal/v1/invoke`, where the other processes of the installation send the invocations whose callers wait. Standard pattern `:8082`.
- `url` — where the processes without the `invoker` role reach the ones that have it: `http://host:port` of the invoker's `http.addr`, or of a load balancer in front of several, for example `http://cs-invoker-pool:8082`. It must be an `http` or `https` URL. Not needed when every role runs in one process, which is the default of `cs-server`; required in a process without the `invoker` role, which refuses to start without it. The invoker accepts a call only with a Tikti token of the installation's own codeQ key (`plugins.messaging.codeq.credential`), so no further secret or setting is needed.
- `parent_activation_hosts` — the host names under which functions reach this installation's HTTP gateway, for example `sous.example.com`: names only, without scheme, port or path, compared without regard to case. A `cs.http.fetch` (cs-js or cs-wasm) to one of them carries `X-CS-Parent-Activation` with the calling activation, which the gateway records as `parent_activation_id` and `GET /v1/tenants/{tenant}/activations/{id}/tree` follows. A request to any other host never carries the header, also after a redirect and also when the function set it itself, so that third parties do not learn the activations of a tenant. Empty, the default, sends the header nowhere. Another value fails the load of the file.
- `workers.threads` — the number of consumers of `cs.invoke` in one process. Each takes one message at a time. The ticks of schedules have consumers of their own, as many as `threads` and at most 4. The example sets `32`; a missing value means `1`.
- `workers.max_inflight` — how many invocations one process holds a place for at once, counting both the calls whose callers wait and the queued work. A caller that waits is refused at once with `429 CS_CONCURRENCY_LIMIT` when no place is free; queued work waits for one. The example sets `2048`; a missing value means `1`. The tenant's share is separate: 64 at once per tenant in one process (`internal/limits.DefaultTenantMaxInflight`), changed at process start with `CS_INVOKER_TENANT_INFLIGHT`. A waiting caller above it is refused with `429 CS_TENANT_INFLIGHT_LIMIT`. Both answers carry `Retry-After: 1`. With `isolation.mode: process`, every place in use is a function process: size `max_inflight` to the memory of the machine (see [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function)).
- `isolation.mode` — where the code of functions runs. `process`: every function runs in a process of its own, which the invoker starts from its own program; nothing else has to be installed. A process runs one version of one function of one tenant and nothing else, it is held to the function's memory (`memory_mb`) and processor time as far as its runtime allows, and when it breaks or is ended only its invocation fails. `none`: functions run inside the invoker process; there is no hand-over to a process, a cs-js function has no memory limit, and a function that fills the memory of the process takes the invoker, and everything else it runs, with it. `none` is for installations that run only code they trust. A file without the setting means `process`, and `none` on Windows, where process isolation is not available. Any other value fails the load of the file. With `process`, the server does not start when it cannot start a function process, which is always the case on Windows.
- `isolation.spare` — how many fresh function processes wait ready, at the most, for functions that have none of their own. The invoker keeps as many ready as invocations took fresh processes (spare or started on demand) in the busiest second of the last minute, from `spare_min` to `spare`: a burst of such functions finds the next burst like it ready, and a minute without one ends the spares beyond `spare_min`. An invocation that finds none ready starts one, which takes a few milliseconds more and is counted in `cs_invoker_function_processes_total{start="on_demand"}`. Default `4`; a missing value or one below `1` means the default; a value above `256` fails the load of the file. Used only with `mode: process`.
- `isolation.spare_min` — how many fresh function processes wait ready however few were taken lately. Default `1`, or `spare` when that is less; `0` keeps none ready while no invocation needs one, so that the first one after a quiet minute starts its own; a value below `0` or above `spare` fails the load of the file. Used only with `mode: process`.
- `isolation.keep` — how many processes that ran a function are kept, in all, for the next invocation of the same version of that function. A kept process waits up to one minute and runs at most 1000 invocations; neither is configurable. Default `32`; `0` keeps none, so that every invocation runs in a process that nothing ran in before, at the cost of starting one each time; a value below `0` or above `4096` fails the load of the file. Used only with `mode: process`.
- `isolation.python` — how cs-python interpreters run. `namespaces`: each interpreter runs in Linux namespaces of its own, as an unprivileged user that sees only its scratch directory and what `python3` needs, with no network; where the system or the container's policy refuses the namespaces, a cs-python function fails with `IsolationUnavailable` instead of running unisolated. The invoker tries one interpreter so as it starts, on Linux, and says what it found in its log, in the last line of its `/readyz` and in `cs_python_isolation_available` (see [Security](Operators-Security#the-runtimes) and [cs-python and its namespaces](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces)). `none`: each interpreter runs as the user of the server, which the server warns of at start, for installations that run only code they trust; it also warns when that user is root. A file without the setting means `namespaces`; any other value fails the load of the file. Systems other than Linux have no such namespaces, and run every interpreter as the user of the server.
- `cache.bundles_max`, `cache.bytes_max` — bounds of the invoker's bundle cache: how many bundles it keeps and how many bytes they may be together. Bundles are cached by their SHA-256, so an entry never goes stale; when a bound is passed, the bundle used longest ago is dropped. A bundle is verified against its digest when it is read from storage. A missing or zero value for either turns the cache off, and every invocation reads its bundle from the database.
- `cache.code_bytes_max` — how much memory the compiled code of functions may take in one process, in bytes. The runtimes compile the code of a function once, the files of a cs-js function into goja programs and a cs-wasm module through wazero, and keep it for the next invocations, named by the SHA-256 digest of the code, so an entry never goes stale; when the bound is passed, the code used longest ago is dropped, and compiled again when it runs again. Every invocation still runs the compiled code in a goja runtime or a wazero instance of its own, so nothing of one invocation reaches the next. The size of an entry is estimated from the size of its code: eight times the source of a cs-js file, about what it takes compiled, and four times a cs-wasm module, about what it takes compiled and its bytes, which the runtime keeps to find the module again without hashing them. With `isolation.mode: process` each function process has this bound for the code of its own function; with `none` the invoker has it for all functions. Default `134217728` (128 MiB); a missing or zero value means the default, and a value below `0` fails the load of the file.
- `limits.max_result_bytes` — maximum size of the result a function returns, encoded as JSON as it is stored. The end of a longer body is cut until the result fits, and the answer carries `X-CS-Truncated`. Default `262144` (256 KiB), at most `524288`.
- `limits.max_error_bytes` — maximum size of the error payload. Above the cap the error is truncated and `X-CS-Truncated: error` is stamped on the response. Default `65536` (64 KiB).
- `limits.invoke_depth` — how many calls of `cs.invoke` deep a chain of functions may go from its first function: a function that an HTTP request, a schedule or any other trigger started is at depth 0, the function it calls at depth 1, and so on. The call that would go deeper fails with `CS_INVOKE_DEPTH_EXCEEDED` and runs nothing, so that functions that call each other, A to B to A, end. Default `8`; a missing value or `0` means the default; a value below `0` or above `32` fails the load of the file. See [Calling another function](Reference-Host-Contract#calling-another-function).
- `limits.max_log_bytes` — cumulative per-activation log byte cap. What exceeds it is dropped, and the log ends with the line `{"truncated": true, "reason": "log_limit_exceeded", "limit_bytes": N}`. Default `1048576` (1 MiB), at most `3145728`.
- `limits.python_scratch_mb` — how many megabytes the scratch directory of a cs-python interpreter may hold besides the files of its bundle. The scratch directory is the interpreter's working directory and its `/tmp`, and an interpreter that a function process keeps takes it, with what its function left there, to the next invocation of the same version. With `isolation.python: namespaces`, on Linux, the directory is a tmpfs of the interpreter's own, as large as the files of the bundle and this quota, with room for one file or directory for every 16 KiB of it (4,096 with the default): a write past either fails in the function with `OSError` (`ENOSPC`), and what functions write there is memory of the invoker's container, not of its disk, which the `memory_mb` of the function does not count (see [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function)). An interpreter that is not isolated, with `isolation.python: none` or on a system other than Linux, writes to a directory of the host, where nothing holds one invocation to the quota: the function process measures the directory after each answer and does not keep an interpreter that left more than the quota there, so that its directory goes with it. In both cases no file grows beyond the quota (`EFBIG`). The quota is the invoker's, the same for every function. Default `64`; a missing value or `0` means the default; a value below `0` or above `65536` fails the load of the file, so that a value given in bytes is not taken for megabytes.
- `retry.max_attempts` — how often, at most, the work nobody waits for runs: API calls in `async` mode, ticks of schedules and messages of subscriptions. `1`, the default, disables retry; the most is `10`, and a value outside `0` to `10` fails the load of the file. Callers that wait (HTTP, synchronous API calls, Cadence activities) are never retried by Sous.
- `retry.base_ms` — the wait after the first failed attempt, in milliseconds. It doubles with each further attempt. Default `500`.
- `retry.max_ms` — cap on the wait. Default `30000`.
- `retry.jitter_pct` — how far, in percent, a wait is moved at random, either way. Default `20`. codeQ counts in whole seconds, so no wait is shorter than one second.
- `retry.retryable_errors` — the failures that are repeated. A failure is named by the error type the runtime reported (`Timeout`, `Exception`, `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed`, ...) or by the code of its status (`CS_RUNTIME_TIMEOUT` for status `timeout`, `CS_RUNTIME_EXCEPTION` for status `error`, whatever the error type). `CS_RUNTIME_MEMORY_LIMIT` is not one of these names; a policy names a memory failure `MemoryLimitExceeded`. The default list, shown above, repeats timeouts and nothing else.
- `retry.dlq_topic` — the topic for the dead-letter envelopes of work that failed for good. Empty means `plugins.messaging.codeq.topics.dlq_invoke`, which is `cs.dlq.invoke` by default.

How attempts, waits and dead letters work is described in [Retries and dead letters](Managing-Functions-Retries). The limits of a function, and what each isolation mode enforces, are described in [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function).

## cs_scheduler

```yaml
cs_scheduler:
  tick_ms: 1000
  max_catchup_ticks: 60
  leader_election:
    enabled: true
    lease_name: cs-scheduler
```

The `cs_scheduler` section is ignored. Sous has no scheduler of its own any more: codeQ's cron produces the ticks of schedules, the control plane registers and reconciles the rules, and the invoker runs the ticks. A file that still has `tick_ms`, `max_catchup_ticks` or `leader_election` loads, and the values change nothing; remove the section at the next edit. What schedules need instead is the scope `codeq:schedules:manage` on the installation's codeQ API key and, if the default does not suit, `plugins.messaging.codeq.topics.schedule`. See [Schedule](Event-Sources-Schedule) and [Migrations](Operators-Migrations).

## cs_cadence_poller

```yaml
cs_cadence_poller:
  cadence:
    addr: localhost:7833
    # identity: sous-1
    # tls:
    #   enabled: true
    #   ca_file: /etc/cadence/ca.pem
    #   cert_file: /etc/cadence/client.pem
    #   key_file: /etc/cadence/client.key
    #   server_name: cadence-frontend
  # tenant_domains:
  #   acme: [orders, billing]
  http:
    addr: :8084
  refresh_seconds: 10
  heartbeat:
    max_per_second: 2
  limits:
    max_inflight_tasks_default: 256
```

`cs_cadence_poller` says how the processes of an installation reach Cadence, and tunes the `cadence` role, the Cadence poller. The role starts only when `--roles` names it. Sous speaks the gRPC API of the Cadence frontend (`uber.cadence.api.v1`) directly; see [Cadence Activities](Event-Sources-Cadence-Activities#how-sous-reaches-cadence).

- `cadence.addr` — `host:port` of the gRPC API of the Cadence frontend. A host without a port uses `7833`. The variable `CS_CADENCE_ADDR` overrides it. Empty means the installation has no Cadence: the `cadence` role then refuses to start, a heartbeat of a function fails with `CS_CADENCE_HEARTBEAT_FAILED`, and a call of a function to the workflow API of Cadence (`cs.cadence.startWorkflow` and the calls beside it) with `CS_CADENCE_UNAVAILABLE`. The poller needs it to take and answer tasks, and the invoker to record the heartbeats of the activities it runs and to serve the calls of functions to Cadence, so every process with either role needs it. `cs fn test --stack` with this file reaches the same Cadence for the calls of the function it runs. The Helm chart leaves it empty and the poller out; an installation with Cadence sets it once in the chart's values, and every Deployment gets it.
- `cadence.identity` — how the process names itself to Cadence in its answers and heartbeats. Default `sous@<hostname>`. Polls carry the `worker_id` of their binding instead.
- `cadence.tls.enabled` — connect with TLS. Without it the connection is plain gRPC.
- `cadence.tls.ca_file` — PEM file of the authorities the frontend's certificate must come from. Empty means those of the system.
- `cadence.tls.cert_file`, `cadence.tls.key_file` — client certificate and key, for a frontend that asks for one. Both or neither; one without the other fails the load of the file.
- `cadence.tls.server_name` — the name the frontend's certificate must have, when it is not the host of `addr`.
- `tenant_domains` — the Cadence domains of each tenant, by tenant: `acme: [orders, billing]`. Cadence knows no tenants: a domain is what it keeps apart, so a tenant uses only the domains it is given here. A domain belongs to one tenant at most: a domain given to two tenants, or twice to one, and a tenant or a domain without a name, fail the load of the file. A tenant left out uses none, so an installation with Cadence lists every tenant that binds workers or whose functions call Cadence. The control plane refuses a worker binding of another domain with `403 CS_AUTHZ_DENIED`, and the poller does not poll a stored one, which it logs and counts in `cs_cadence_bindings_unowned` (see [Domains](Event-Sources-Cadence-Activities#domains)). The control plane also refuses, with `403 CS_AUTHZ_DENIED`, the publish of a version whose manifest names in `capabilities.cadence.domains` a domain that is not one of its tenant's, and the invoker refuses, with `CS_RUNTIME_CAPABILITY_DENIED`, every call of a function to a domain that is not, or is no longer, one of its tenant's. A process reads the setting when it starts. With the Helm chart it goes in `.Values.config` like the rest of the section; the local stack gives `acme-dev` the domain `sous-test` and `admin-dev` the domain `sous-admin-test`.
- `http.addr` — listen address of the poller, where it serves `/healthz`, `/readyz` and `/metrics`. A file that leaves it out, or leaves it empty, gets `:8084`, the port the role had while its address could not be set, so an installation that sets nothing keeps it. A process without the `cadence` role does not listen there.
- `refresh_seconds` — how often the poller re-reads the worker bindings and reconciles its long polls: it starts those of new or re-enabled bindings, restarts those of changed ones, and stops those of deleted or disabled ones. The example sets `10`; a missing value or one below `1` means one second.
- `heartbeat.max_per_second` — how many heartbeats of one activity go to Cadence each second, at most. A heartbeat that comes sooner after the last one sent is not sent, and gets the answer the last one got. The example sets `2`; a missing value or one below `1` means `1`. See [Heartbeats](Event-Sources-Cadence-Activities#heartbeats).
- `limits.max_inflight_tasks_default` — the `limits.max_inflight_tasks` that the control plane gives a binding created or changed without one: how many of its tasks, activities or decision tasks, one poller process has in flight at once. The example sets `256`; a missing value leaves such bindings at `0`, which the poller runs as `1`.
- `tenant_domains` — the Cadence domains of each tenant, as `tenant: [domain, ...]`. A domain belongs to one tenant at most: a file that gives one to two tenants does not load. Cadence knows no tenants, so a workflow of a tenant may name a domain other than its run's, to start a child or to signal or cancel another run, only when it is one of these; a tenant left out names none. See [Cadence Workflows](Event-Sources-Cadence-Workflows#domains).

## Activation sampling

Activation sampling is not a YAML knob: it is a policy of a function, declared as `sampling` in its manifest or given as `config.sampling` when a version is published, and the invoker applies it to the activations of that version. The block shape, validation rules, the invocations whose records are kept in full whatever the policy says, and the retention impact are documented in [Operators Observability](Operators-Observability#activation-sampling).

```json
"sampling": { "mode": "tail", "tailOnError": true, "tailOnSlowMs": 250 }
```

## Environment variable overrides

Sous deliberately keeps the YAML as the main configuration surface. The environment variables it reads are:

- `CS_CLUSTER_NAME`, `CS_ENVIRONMENT` — override `cluster_name` and `environment`.
- `CS_CEFASDB_ADDR`, `CS_CEFASDB_CREDENTIAL` — override `plugins.persistence.cefasdb.addr` and `credential`.
- `CS_CODEQ_BASE_URL`, `CS_CODEQ_CREDENTIAL` — override `plugins.messaging.codeq.base_url` and `credential`.
- `CS_CODEQ_WORKER_ACCOUNT` — overrides `plugins.messaging.codeq.worker.account`.
- `CS_TIKTI_API_KEY` — overrides `plugins.authn.tikti.api_key`.
- `CS_CADENCE_ADDR` — overrides `cs_cadence_poller.cadence.addr`.
- `CS_INVOKER_TENANT_INFLIGHT` — how many invocations of one tenant an invoker process runs at once, instead of the default `64`. Read at the start of a process with the `invoker` role. There is no YAML key for it.
- `VAULT_TOKEN` — read by the `vault` secrets driver when `plugins.secrets.vault.token` is blank.

`SOUS_FUNCTION_PROCESS` is not a setting. The invoker sets it to `1` in the environment of the function processes it starts, and a `cs-server` that finds it set runs one function for an invoker instead of starting as a server. Do not set it: a `cs-server` started with it does not become a server. It finds no invoker on the other end, says so on stderr and exits.

No other field documented above accepts an environment-variable override; operators that need per-environment differences template the YAML at deployment time.

## Cross-references

- [Operators Capacity and Limits](Operators-Capacity-and-Limits) — how each limit knob maps to a throughput ceiling.
- [Operators Observability](Operators-Observability) — what a process emits to Prometheus.
- [Operators Security](Operators-Security) — the threat model the defaults enforce.
- [Operators Runbooks](Operators-Runbooks) — incident playbooks keyed off configuration thresholds.
- [Deployment Kubernetes](Operators-Deployment-Kubernetes) — Helm values that compose into the YAML file.
- `internal/config` — the Go types backing every field above: `Config` in `config.go`, and a file for each section (`server.go`, `plugins.go`, `control.go`, `gateway.go`, `invoker.go`, `cadence.go`) with its defaults and its checks.
- `config.example.yaml` — the example file rendered at the repository root.
