# Operators: Configuration Reference

`cs-server` reads one YAML file when it starts. This page lists every setting in that file, the command-line flags and the environment variables.

## How to read this page

Each section below is one block of the file. It shows the block as an example, then a table with one row per setting.

- **Default** is what the server uses when the file leaves the setting out. `config.example.yaml`, at the root of the repository, sets some settings to other values; those rows show both.
- **Required** means the server does not start without the setting.
- "The load fails" means the server prints the reason and exits before any role starts.
- Durations and sizes carry their unit in the name: `_ms`, `_seconds`, `_bytes`, `_mb`.

The file has these parts:

| Part | What it sets |
| --- | --- |
| `cluster_name`, `environment` | The name of the installation |
| `server` | What every role of a process shares: shutdown, metrics, tracing, reads |
| `plugins.*` | The services Sous uses: identity, database, queue, secrets, audit, signing |
| `cs_control` | The control plane: the REST API |
| `cs_http_gateway` | The HTTP gateway |
| `cs_invoker_pool` | The invoker, which runs functions |
| `cs_cadence_poller` | The connection to Cadence, and the Cadence poller |

Things to know before you edit the file:

- **Use the same file for every process.** The whole file is checked, whatever roles the process has.
- **A change needs a restart.** A process reads the file only when it starts.
- **Unknown keys are ignored.** A misspelled setting causes no error, and its default applies.

### Settings every file needs

These settings have no default. The rest of the file is optional.

```yaml
cluster_name: cs-prod-1
environment: prod
plugins:
  authn:
    tikti:
      issuer_url: https://tikti.example.com
      audience: sous
  persistence:
    cefasdb:
      addr: cefasdb.example.com:9090
      credential_file: /run/secrets/cefasdb
  messaging:
    codeq:
      base_url: https://codeq.example.com
      credential_file: /run/secrets/codeq
cs_control:
  http:
    addr: :8080
  limits:
    max_bundle_bytes: 16777216
    draft_ttl_seconds: 86400
    activation_ttl_seconds: 604800
cs_http_gateway:
  http:
    addr: :8081
cs_invoker_pool:
  http:
    addr: :8082
  workers:
    threads: 32
    max_inflight: 2048
```

The two `workers` settings are not required, but set them: each defaults to `1`, so an invoker without them runs one invocation at a time.

## Command line

```bash
cs-server --config <file> [--roles <list>]
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--config` | `config.yaml` | Path of the YAML file |
| `--roles` | `control,gateway,invoker` | The roles of this process, separated by commas |
| `--version` | | Prints the version and exits |

| Role | What it does | Listens on |
| --- | --- | --- |
| `control` | Serves the control-plane API | `cs_control.http.addr` |
| `gateway` | Serves the HTTP gateway | `cs_http_gateway.http.addr` |
| `invoker` | Runs functions | `cs_invoker_pool.http.addr` |
| `cadence` | Polls Cadence | `cs_cadence_poller.http.addr`, by default `:8084` |

- The default roles are a whole installation in one process. `cadence` starts only when you name it.
- The server does not start with a role name it does not know.
- A process without the `invoker` role needs [`cs_invoker_pool.url`](#cs_invoker_pool) and does not start without it.
- Each listener serves `/healthz`, `/readyz` and `/metrics`. With [`server.metrics.addr`](#server), `/metrics` moves to a listener of its own.

## Top-level identity

```yaml
cluster_name: cs-prod-1
environment: prod
```

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `cluster_name` | string | Required | Name of the installation. Trace spans carry it as `cs.cluster` |
| `environment` | string | Required | Deployment tier, such as `dev`, `staging` or `prod`. Trace spans carry it as `deployment.environment.name` |

Both are free text and change no behaviour. Logs, metrics and audit events do not carry them, so add such labels in your log collector and in Prometheus.

## server

```yaml
server:
  shutdown_grace_ms: 10000
  metrics:
    addr: ""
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

These settings apply to every role of a process.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `shutdown_grace_ms` | integer | `10000` | How long requests in flight may take to finish after the process is told to stop. A negative value fails the load |
| `metrics.addr` | string | empty | A listener that serves only `/metrics`, such as `:9090`. The listeners of the roles then answer `404` there. Empty: every listener serves it. Processes on one host need different addresses |
| `metrics.function_labels` | boolean | `false` | Adds `namespace` and `function` to `cs_invocations_total` and `cs_invocation_duration_seconds`. The number of series then grows with your functions. See [Cardinality](Operators-Observability#cardinality) |

### Shutdown

When the process is told to stop, it accepts no new requests. It closes the ones still open when `shutdown_grace_ms` runs out. A second signal ends the process at once.

A synchronous call may run for its version's whole `timeout_ms`, up to 15 minutes. If you serve long synchronous functions, set `shutdown_grace_ms` to the longest timeout.

After the roles stop, a process with the `invoker` role takes up to 5 more seconds to write the activations it holds for functions with `durability: async`. On Kubernetes, `terminationGracePeriodSeconds` must cover both. The Helm chart sets `shutdown_grace_ms: 30000` and `terminationGracePeriodSeconds: 40`.

### server.tracing

Tracing sends OpenTelemetry spans over OTLP/gRPC. [Tracing](Operators-Observability#tracing) explains what a trace holds.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `endpoint` | string | empty | `host:port` of the OTLP/gRPC receiver, without a scheme. Empty turns tracing off: the process neither reads nor sends the W3C trace context. Any other form fails the load |
| `insecure` | boolean | `false` | Sends spans without TLS, for example to a collector beside the process |
| `sample_ratio` | number | `1` | Share of the traces that begin in this process to keep, from `0` to `1`. A trace that a caller began is kept when the caller kept it. A value outside the range fails the load |
| `tenant_topics` | boolean | `false` | Adds the invocation's `traceparent` to the messages it publishes to its tenant's topics, and links subscription invocations to it. Everyone who reads those topics sees it. Used by processes with the `invoker` role, and only with an `endpoint`. See [Topics of tenants](Operators-Observability#topics-of-tenants) |

### server.invocation_reads

To run a function, a process reads several records from CefasDB: the function, the alias, the version, the signing key of a signed version and the tenant's egress policy. These settings control how it caches and reads them. The bundle has its own cache, `cs_invoker_pool.cache`.

| Setting | Type | Default | Range | Meaning |
| --- | --- | --- | --- | --- |
| `cache_entries` | integer | `10000` | `0` to `1000000` | Records of each kind to keep in memory. `0` turns these caches off, and every invocation reads all the records |
| `cache_ttl_ms` | integer | `1000` | up to `60000` | How long to trust a cached record that can change |
| `attempt_timeout_ms` | integer | `300` | up to `30000` | How long one attempt of a read may take |
| `attempts` | integer | `2` | up to `10` | Attempts before the invocation fails with `503 CS_STORAGE_UNAVAILABLE` |

A value outside its range fails the load. For the last three, `0` means the default.

- **Records that can change** are whether a function exists, where an alias points, a verified signature and a tenant's egress policy. A version never changes, so it stays cached until the cache needs the space.
- **Changes through the same process** are visible at once: deleting a function, setting or deleting an alias, publishing with an alias, changing an egress policy, rotating or revoking a key.
- **Changes through another process** are visible within `cache_ttl_ms`. A function deleted elsewhere may still run here for that long.

Bundle reads and control-plane calls use the timeouts of `plugins.persistence.cefasdb` instead.

## plugins.authn

```yaml
plugins:
  authn:
    driver: tikti
    tikti:
      issuer_url: https://tikti.example.com
      audience: sous
      jwks_cache_seconds: 300
```

Sous verifies access tokens with the public signing keys of a [Tikti IAM](Enabled-Services-Tikti-IAM) installation.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `driver` | string | `tikti` | The only driver |
| `tikti.issuer_url` | string | Required | Base URL of Tikti. Must equal the `iss` claim of the access tokens |
| `tikti.audience` | string | Required | The Tikti client that tokens for this installation are issued to. Must be in the `aud` claim |
| `tikti.jwks_url` | string | `<issuer_url>/v1/.well-known/jwks.json` | Where to fetch the signing keys |
| `tikti.jwks_cache_seconds` | integer | `300` | How long to cache the signing keys |
| `tikti.introspection_url`, `tikti.cache_ttl_seconds`, `tikti.api_key` | | | Ignored. Accepted so that older files load |

Your users must be able to reach `issuer_url`. The control plane returns it from `GET /v1/auth/provider`, and `cs auth login` exchanges its API key at `<issuer_url>/v1/oauth2/token`.

If Sous itself reaches Tikti at another address, set that address in `tikti.jwks_url`, `plugins.persistence.cefasdb.token_url` and `plugins.messaging.codeq.token_url`.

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

Sous keeps its state in CefasDB. [CefasDB](Enabled-Services-CefasDB) explains how to run it and create the credential.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `driver` | string | `cefasdb` | The only driver |
| `cefasdb.addr` | string | Required | `host:port` of CefasDB's gRPC listener. `CS_CEFASDB_ADDR` overrides it |
| `cefasdb.credential` | string | Required, here or in a file | Tikti API key of the tenant reserved for this installation, with the scopes of its tables. `CS_CEFASDB_CREDENTIAL` overrides it |
| `cefasdb.credential_file` | string | | File that holds the key instead. Setting both is an error |
| `cefasdb.token_url` | string | `<plugins.authn.tikti.issuer_url>/v1/oauth2/token` | Tikti's token endpoint |
| `cefasdb.table_prefix` | string | `sous` | Start of the table names: a lower-case letter, then up to 31 lower-case letters, digits or `_`. Installations that share a CefasDB need different prefixes |
| `cefasdb.timeout_ms` | integer | `3000` | How long one attempt of a call may take. Sous tries a call up to four times while CefasDB does not answer |
| `cefasdb.tls.enabled` | boolean | `false` | Connects with TLS |
| `cefasdb.tls.ca_file` | string | the system's authorities | PEM file of the certificate authorities to trust instead |

> **Warning:** The access token travels with every call to CefasDB. Turn TLS on unless CefasDB runs on the same host.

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
```

codeQ holds the queued work: asynchronous API calls, schedule ticks and subscription messages. Synchronous calls do not use it. Run the codeQ version that `go.mod` names, because Sous uses that version's Go clients. [codeQ](Enabled-Services-codeQ) explains how to create the credentials and how tenants connect their own queues.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `driver` | string | `codeq` | The only driver |
| `codeq.base_url` | string | Required | Address of codeQ's HTTP API. Without a scheme, `http://` is assumed. `CS_CODEQ_BASE_URL` overrides it |
| `codeq.worker_stream_addr` | string | uses `base_url` | `host:port` of codeQ's gRPC stream for workers (its `workerStreamAddr`). Consumers receive their tasks from it |
| `codeq.producer_stream_addr` | string | uses `base_url` | `host:port` of codeQ's gRPC stream for producers (its `producerStreamAddr`). Sous creates the tasks of its own queues over it |
| `codeq.credential` | string | Required, here or in a file | Tikti API key of the tenant reserved for this installation's own queues. `CS_CODEQ_CREDENTIAL` overrides it |
| `codeq.credential_file` | string | | File that holds the key instead, read at start. Setting both is an error |
| `codeq.token_url` | string | `<plugins.authn.tikti.issuer_url>/v1/oauth2/token` | Tikti's token endpoint, where API keys are exchanged for access tokens |
| `codeq.topics.invoke` | string | `cs.invoke` | Topic of asynchronous API calls |
| `codeq.topics.schedule` | string | `cs.schedule` | Topic where codeQ puts schedule ticks |
| `codeq.topics.dlq_invoke` | string | `cs.dlq.invoke` | Topic for the dead-letter envelopes of queued work that failed permanently |

**Streams.** Both streams use TLS, with the system's certificate authorities, when `base_url` is an `https` URL. Otherwise they are plaintext. What functions publish to their tenant's topics always goes over the HTTP API.

**Scopes of the key.** The installation's key needs:

- `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`, to work on tasks. `codeq:admin` does not replace these four.
- `codeq:schedules:manage`, because Sous keeps every tenant's schedules on these queues. `codeq:admin` works in its place. Without either, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope.

A tenant's own codeQ key needs only the first four. See [What the scopes open](Enabled-Services-codeQ#what-the-scopes-open).

The processes of an installation also use this key to recognize each other when the invoker runs apart (`cs_invoker_pool.url`).

> **Warning:** Keep everyone else out of the tenant reserved for the installation. Its members could queue invocations for every tenant.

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

This driver supplies the secrets that a version declares. The invoker looks them up before the function runs.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `driver` | string | `memory` | `memory` reads the `seed` map: use it for development and tests. `vault` reads HashiCorp Vault KV v2: use it in production |
| `memory.seed` | map | empty | `<tenant>/<path>` to value |
| `vault.addr` | string | Required with `vault` | Base URL of Vault, with scheme and port |
| `vault.token` | string | empty | Static Vault token. Leave it empty to keep the token out of the file |
| `vault.token_env` | string | `VAULT_TOKEN` | Environment variable to read when `vault.token` is empty |
| `vault.kv_mount` | string | `secret` | Name of the KV v2 mount. The driver reads `<kv_mount>/data/sous/<tenant>/<path>` |
| `vault.namespace` | string | empty | Vault Enterprise namespace, sent as `X-Vault-Namespace`. Leave it empty for open-source Vault |
| `vault.timeout_ms` | integer | `2000` | Timeout of each request to Vault. The activation's deadline does not shorten it, but a caller that disconnects cancels the request |

- **How a function gets a secret.** A function of tenant `acme` declares `STRIPE_KEY=payments/stripe_key`. The `memory` driver looks up `seed["acme/payments/stripe_key"]`. The function reads it with `cs.env.get("STRIPE_KEY")` in cs-js and cs-python, and with `cs_env_get` in cs-wasm.
- **codeQ credentials of tenants.** The entry `<tenant>/codeq/credential` connects that tenant's codeQ queues.
- **Vault authentication.** Only a static token works: no AppRole, no Kubernetes auth and no lease renewal. The process reads the token once, at start.

See [Vault Secrets](Enabled-Services-Vault-Secrets) and [Security](Operators-Security).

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

After each successful change, the control plane sends a JSON event to the audit sink.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `sink` | string | `stdout` | Where events go: `stdout`, `codeq` or `webhook` |
| `topic_prefix` | string | `cs.audit` | For `codeq`: events go to the topic `<topic_prefix>.<tenant>` |
| `webhook_url` | string | Required with `webhook` | Where to send events with `POST`. The body is the event's JSON |
| `hmac_secret` | string | empty | For `webhook`: the key that signs each body. Empty sends events unsigned |
| `history_limit` | integer | `1000` | How many stored events one page of `GET /v1/tenants/{tenant}/audit` examines at most to find those its filters select. The page's cursor reaches older events |

| Sink | What it does |
| --- | --- |
| `stdout` | Writes one JSON line per event to the standard output of the process with the `control` role |
| `codeq` | Publishes each event as an `AuditEvent` envelope on the installation's own queues |
| `webhook` | Posts each event with the header `X-CS-Audit-Signature`, which is `hex(hmac_sha256(secret, body))` |

Stored events expire after `cs_control.limits.activation_ttl_seconds`. [ledgerDB Audit](Enabled-Services-ledgerDB-Audit) documents the event schema and the history endpoint.

## plugins.signing

```yaml
plugins:
  signing:
    required: false
```

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `required` | boolean | `false` | `true` rejects an unsigned publish with `CS_SIGNATURE_MISSING`. `false` accepts it, and records a signature when there is one |

Set it to `true` once every active tenant has a signing key. Versions published unsigned before that keep running. Whatever this setting says, the invoker verifies the signature of a signed version when it runs it. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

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

### Listener

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `http.addr` | string | Required | Listen address, usually `:8080` |
| `http.read_timeout_ms` | integer | `10000` | How long reading a request may take, body included |
| `http.write_timeout_ms` | integer | `30000` | Time from the end of the request's headers to the end of the response |
| `http.idle_timeout_ms` | integer | `60000` | How long a kept-alive connection waits for its next request |

A negative timeout fails the load. For a synchronous `:invoke`, the write timeout starts at the invocation's deadline. The function can therefore use its whole `timeout_ms`, up to 15 minutes.

### Limits and lifetimes

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `limits.max_bundle_bytes` | integer | Required (example: `16777216`, 16 MiB) | Largest function bundle. A larger one fails with `413 CS_BUNDLE_TOO_LARGE` |
| `limits.draft_ttl_seconds` | integer | Required (example: `86400`, 24 hours) | How long you can publish a draft after uploading it |
| `limits.activation_ttl_seconds` | integer | Required (example: `604800`, 7 days) | How long activations and their logs are kept |

Each must be above `0`. Reading an expired activation returns `410 CS_ACTIVATION_TTL_EXPIRED` for three more lifetimes, and "not found" after that.

### Subscriptions

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `subscriptions.worker_pool_default` | integer | `4` | `max_concurrency` of an unordered subscription that sets none. An ordered one always handles one message at a time |
| `subscriptions.refresh_seconds` | integer | `10` | How often the invoker reads the stored subscriptions again and adjusts its consumers |

The `invoker` role reads `refresh_seconds`, although the setting is under `cs_control`. At each refresh:

- a new subscription starts consuming;
- a deleted one stops;
- one whose topic, mode, filter, `max_concurrency` or function changed restarts, after its old consumer has finished the message in hand.

### Imports at publish

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `publish.imports.allowed_mirrors` | list | empty | Hosts from which a publish may fetch imports: names only, without scheme or port, in any case. Empty turns remote fetching off, so only `path:` imports in the bundle work |
| `publish.imports.max_bytes_per_import` | integer | `4194304` (4 MiB) | Largest single import. `max_bundle_bytes` still limits the whole bundle |
| `publish.imports.timeout_ms` | integer | `10000` | Timeout of each fetch |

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

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `http.addr` | string | Required | Listen address, usually `:8081` |
| `http.read_timeout_ms` | integer | `15000` | How long reading a request may take, body included |
| `http.write_timeout_ms` | integer | `60000` | Time from the end of the request's headers to the end of the response. For a call on `/v1/web/...` it starts at the invocation's deadline |
| `http.idle_timeout_ms` | integer | `60000` | How long a kept-alive connection waits for its next request |
| `limits.max_body_bytes` | integer | `6291456` (6 MiB) | Largest request body. Above it: `413 CS_BODY_TOO_LARGE` |
| `limits.max_header_bytes` | integer | `65536` (64 KiB) | Largest total of request headers. Above it: `400 CS_VALIDATION_FAILED` |
| `limits.max_query_bytes` | integer | `16384` (16 KiB) | Longest query string. Above it: `400 CS_VALIDATION_FAILED` |
| `rate_limits.tenant_rps` | integer | `200` | Requests per second of each tenant |
| `rate_limits.function_rps` | integer | `0` (no limit) | Requests per second of each function, on top of `tenant_rps` |

A negative timeout fails the load.

### Rate limits

- **Where they apply.** To the gateway's `/v1/web/...` routes and to the control plane's `:invoke` route. Each role of each process counts on its own, so the total rate grows with the number of replicas.
- **Bursts.** A burst may be as large as the rate. There is no separate setting.
- **Over the limit.** The response is `429 CS_RATE_LIMITED` with a `Retry-After` header. The message is `tenant rate limit exceeded` or `function rate limit exceeded`.
- **One busy function.** Requests refused by `function_rps` do not count against `tenant_rps`, so the tenant's other functions keep working. All aliases and versions of a function share one limit.

### Timeouts of load balancers

The gateway has no setting for the length of an invocation. A call waits until the invocation's deadline, which is the version's timeout, plus 15 seconds for the invoker to record the outcome and respond.

Any load balancer or proxy in front of the gateway or the control plane must allow that long: the longest `timeout_ms` it serves, plus 15 seconds. See [Capacity and Limits](Operators-Capacity-and-Limits).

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

### Addresses

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `http.addr` | string | Required | Listen address, usually `:8082`. Besides the probes and metrics it serves `POST /internal/v1/invoke`, where the installation's other processes send synchronous calls |
| `url` | string | empty | Where processes without the `invoker` role reach the invoker: `http://host:port` of its `http.addr`, or of a load balancer in front of several. Required in those processes. Must be an `http` or `https` URL |
| `parent_activation_hosts` | list | empty | Host names under which functions reach this installation's gateway, such as `sous.example.com`: without scheme, port or path, in any case. Another form fails the load |

**How the invoker trusts a call.** It accepts a call only with a Tikti token of the installation's own codeQ key (`plugins.messaging.codeq.credential`). You need no other secret.

**What `parent_activation_hosts` does.** A `cs.http.fetch` to one of these hosts carries `X-CS-Parent-Activation` with the calling activation. The gateway records it as `parent_activation_id`, which links the two in the [activation tree](Operators-Observability#tracing). Requests to other hosts never carry the header, even after a redirect or when the function sets it. That keeps a tenant's activation IDs from third parties.

### Workers

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workers.threads` | integer | `1` (example: `32`) | How many messages of `cs.invoke` one process handles at once. Schedule ticks have their own handlers: as many as `threads`, up to 4 |
| `workers.max_inflight` | integer | `1` (example: `2048`) | How many invocations one process runs at once, synchronous and queued together |

What happens when there is no room:

| Limit reached | Synchronous call | Queued work |
| --- | --- | --- |
| `max_inflight` | `429 CS_CONCURRENCY_LIMIT` with `Retry-After: 1` | Returns to its queue and comes again later |
| The tenant's share, 64 invocations at once in one process | `429 CS_TENANT_INFLIGHT_LIMIT` with `Retry-After: 1` | Returns to its queue and comes again later |

Change the tenant's share with the environment variable `CS_INVOKER_TENANT_INFLIGHT`.

With `isolation.mode: process`, every running invocation is a process. Size `max_inflight` to the machine's memory: see [Sizing](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function).

### Isolation

| Setting | Type | Default | Range | Meaning |
| --- | --- | --- | --- | --- |
| `isolation.mode` | string | `process`; `none` on Windows | `process`, `none` | Whether each function runs in its own process or inside the invoker |
| `isolation.spare` | integer | `4` | up to `256` | Most fresh processes kept ready for functions that have none. Below `1` means the default |
| `isolation.spare_min` | integer | `1`, or `spare` if that is less | `0` to `spare` | Fewest fresh processes kept ready |
| `isolation.keep` | integer | `32` | `0` to `4096` | Most used processes kept for the next call of the same version, across all functions |
| `isolation.python` | string | `namespaces` | `namespaces`, `none` | How cs-python interpreters are isolated |

A value outside its range fails the load. `spare`, `spare_min` and `keep` apply only to `mode: process`.

**`mode: process`.** The invoker starts the processes from its own program, so you install nothing else. A process runs one version of one function of one tenant. It is held to the function's memory (`memory_mb`) and processor time, as far as the runtime allows. If it breaks, only its invocation fails. The server does not start if it cannot start a function process, which is always the case on Windows.

**`mode: none`.** Functions run inside the invoker.

> **Warning:** Use `mode: none` only if you trust all the code you run. A cs-js function then has no memory limit, and a function that fills the memory takes down the invoker and everything it runs.

**Spare processes.** The invoker keeps as many ready as invocations needed in the busiest second of the last minute, between `spare_min` and `spare`. An invocation that finds none starts one, which takes a few more milliseconds and counts in `cs_invoker_function_processes_total{start="on_demand"}`. With `spare_min: 0`, the first such call after a quiet minute starts its own.

**Kept processes.** A kept process waits up to one minute and runs at most 1000 invocations. You cannot change either number. With `keep: 0`, every invocation runs in a process that ran nothing before, and pays for starting one.

**`python: namespaces`.** On Linux, each interpreter runs in its own namespaces as an unprivileged user. It sees only its scratch directory and what `python3` needs, and has no network.

- If the system or the container's policy refuses the namespaces, cs-python functions fail with `IsolationUnavailable`. They do not run unisolated.
- The invoker tests this at start. The result is in its log, in the last line of its `/readyz` and in the metric `cs_python_isolation_available`.
- Systems other than Linux have no such namespaces. There, every interpreter runs as the server's user.

**`python: none`.** Each interpreter runs as the server's user. Use it only if you trust all the code you run. The server logs a warning at start, and another if that user is root.

See [Security: the runtimes](Operators-Security#the-runtimes) and [cs-python and its namespaces](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces).

### Caches

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `cache.bundles_max` | integer | `0`, cache off (example: `1000`) | Most bundles the invoker keeps in memory |
| `cache.bytes_max` | integer | `0`, cache off (example: `536870912`, 512 MiB) | Most bytes those bundles may take together |
| `cache.code_bytes_max` | integer | `134217728` (128 MiB) | Memory one process may use for compiled code. `0` means the default; a negative value fails the load |

**Bundles.** Set both bounds: if either is missing or `0`, every invocation reads its bundle from the database. Bundles are cached by their SHA-256, so an entry never goes stale. When a bound is passed, the least recently used bundle goes first.

**Compiled code.** cs-js and cs-wasm compile a function once and keep the result for later invocations. Each invocation still runs in its own `goja` runtime or `wazero` instance, so nothing passes from one to the next. The least recently used code goes first and is compiled again when needed.

- The size of an entry is an estimate: eight times the source of a cs-js file, or four times a cs-wasm module.
- With `isolation.mode: process`, each function process has this bound for its own function. With `none`, the invoker has it for all functions.

### Limits

| Setting | Type | Default | Range | Meaning |
| --- | --- | --- | --- | --- |
| `limits.max_result_bytes` | integer | `262144` (256 KiB) | up to `524288` | Largest result, measured as stored JSON. The end of a longer body is cut, and the response carries `X-CS-Truncated` |
| `limits.max_error_bytes` | integer | `65536` (64 KiB) | | Largest error message. The end of a longer one is cut |
| `limits.max_log_bytes` | integer | `1048576` (1 MiB) | up to `3145728` | Largest log of one activation. The rest is dropped, and the log ends with `{"truncated": true, "reason": "log_limit_exceeded", "limit_bytes": N}` |
| `limits.invoke_depth` | integer | `8` | up to `32` | How deep a chain of `cs.invoke` calls may go |
| `limits.python_scratch_mb` | integer | `64` | up to `65536` | Megabytes a cs-python scratch directory may hold besides the bundle's files |

For every one of these, `0` means the default. The server does not start with a value above its range. A negative `invoke_depth` or `python_scratch_mb` also fails the load.

**`invoke_depth`.** The function that a trigger starts is at depth 0, the one it calls is at depth 1, and so on. A call that would go deeper fails with `CS_INVOKE_DEPTH_EXCEEDED` and runs nothing. This ends functions that call each other in a loop. See [Calling another function](Reference-Host-Contract#calling-another-function).

**`python_scratch_mb`.** The scratch directory is the interpreter's working directory and its `/tmp`. A kept interpreter carries the directory, with what its function left there, to the next invocation of the same version. The quota is the same for every function.

| | Isolated (`python: namespaces` on Linux) | Not isolated |
| --- | --- | --- |
| Where the files are | In memory, on the interpreter's own tmpfs | In a directory on the host |
| Size | The bundle's files plus the quota | No limit during one invocation |
| Number of files | One file or directory for every 16 KiB of quota: 4,096 by default | No limit |
| Past the quota | The write fails with `OSError` (`ENOSPC`) | After each response, the function process measures the directory. An interpreter over the quota is not kept, and its directory is deleted |

In both cases, no single file can grow beyond the quota (`EFBIG`). Isolated scratch files use the memory of the invoker's container, and the function's `memory_mb` does not count them. Include them when you [size the invoker](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function).

[Limits of a running function](Operators-Capacity-and-Limits#limits-of-a-running-function) describes what each isolation mode enforces.

### Retry

These settings apply to queued work: asynchronous API calls, schedule ticks and subscription messages. Sous never retries a synchronous call or a Cadence activity.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `retry.max_attempts` | integer | `1`, no retry | Most times the work runs, the first included. A value outside `0` to `10` fails the load; `0` means `1` |
| `retry.base_ms` | integer | `500` | Wait after the first failed attempt. It doubles with each further attempt |
| `retry.max_ms` | integer | `30000` | Longest wait |
| `retry.jitter_pct` | integer | `0`, no jitter (example: `20`) | How far to move a wait at random, in percent, either way. From `0` to `100` |
| `retry.retryable_errors` | list | the four in the example above | The failures to retry |
| `retry.dlq_topic` | string | `plugins.messaging.codeq.topics.dlq_invoke` | Topic for the dead-letter envelopes of work that failed permanently |

- **Shortest wait.** codeQ counts in whole seconds, so no wait is shorter than one second.
- **Naming a failure.** Use the error type that the runtime reports (`Timeout`, `Exception`, `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed` and others). You can also use the code of the status: `CS_RUNTIME_TIMEOUT` for status `timeout`, `CS_RUNTIME_EXCEPTION` for status `error` with any error type.
- **Memory failures.** Write `MemoryLimitExceeded`. `CS_RUNTIME_MEMORY_LIMIT` does not match.
- **The default list** retries timeouts and nothing else.
- **Never retried.** Some codes, such as validation errors, are not retried even if you list them.

See [Retries and dead letters](Managing-Functions-Retries).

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

This section sets how the installation reaches Cadence, and tunes the Cadence poller (the `cadence` role). Without Cadence, leave `cadence.addr` empty. [How Sous reaches Cadence](Event-Sources-Cadence-Activities#how-sous-reaches-cadence) describes the connection.

| Setting | Type | Default | Meaning |
| --- | --- | --- | --- |
| `cadence.addr` | string | empty, no Cadence | `host:port` of the Cadence frontend's gRPC API (`uber.cadence.api.v1`). Without a port, `7833`. `CS_CADENCE_ADDR` overrides it |
| `cadence.identity` | string | `sous@<hostname>` | How the process names itself to Cadence in responses and heartbeats. Polls carry their binding's `worker_id` instead |
| `cadence.tls.enabled` | boolean | `false` | Connects with TLS. Otherwise the connection is plain gRPC |
| `cadence.tls.ca_file` | string | the system's authorities | PEM file of the certificate authorities to trust |
| `cadence.tls.cert_file`, `cadence.tls.key_file` | string | empty | Client certificate and key, if the frontend asks for them. One without the other fails the load |
| `cadence.tls.server_name` | string | the host of `addr` | The name the frontend's certificate must have |
| `tenant_domains` | map | empty | The Cadence domains of each tenant |
| `http.addr` | string | `:8084` | Where the `cadence` role serves `/healthz`, `/readyz` and `/metrics` |
| `refresh_seconds` | integer | `1` (example: `10`) | How often the poller reads the worker bindings again. It then starts, restarts or stops their polls to match |
| `heartbeat.max_per_second` | integer | `1` (example: `2`) | Most heartbeats of one activity sent to Cadence each second. An earlier one is not sent, and gets the previous response. See [Heartbeats](Event-Sources-Cadence-Activities#heartbeats) |
| `limits.max_inflight_tasks_default` | integer | `0`, which runs as `1` (example: `256`) | `limits.max_inflight_tasks` of a binding created or changed without one: how many of its tasks one poller process has in flight |

### Who needs the Cadence address

Set `cadence.addr` for every process with the `cadence` or `invoker` role. The poller takes and completes tasks. The invoker records heartbeats and serves the calls that functions make to Cadence. `cs fn test --stack` with this file reaches the same Cadence.

When `cadence.addr` is empty:

- the `cadence` role does not start;
- a function's heartbeat fails with `CS_CADENCE_HEARTBEAT_FAILED`;
- `cs.cadence.startWorkflow` and the calls beside it fail with `CS_CADENCE_UNAVAILABLE`.

The Helm chart leaves the address empty and the poller out. Set the address once in the chart's values, and every Deployment gets it.

### Domains of tenants

Cadence does not know Sous tenants; it separates work only by domain. `tenant_domains` says which domains each tenant may use:

```yaml
cs_cadence_poller:
  tenant_domains:
    acme: [orders, billing]
```

A domain belongs to one tenant at most. The load fails if a domain appears twice, or if a tenant or a domain has no name. A tenant you leave out has no domains, so list every tenant that binds workers or whose functions call Cadence.

| Use of a domain the tenant does not own | Result |
| --- | --- |
| Creating or changing a worker binding | `403 CS_AUTHZ_DENIED` |
| Publishing a version whose manifest names it in `capabilities.cadence.domains` | `403 CS_AUTHZ_DENIED` |
| A stored worker binding | The poller does not poll it, logs it and counts it in `cs_cadence_bindings_unowned` |
| A function's call to Cadence | `CS_RUNTIME_CAPABILITY_DENIED` |
| A workflow that starts a child in it, or signals or cancels a run in it | The call fails. The domain of the workflow's own run is always allowed. See [Cadence Workflows](Event-Sources-Cadence-Workflows#domains) |

With the Helm chart, the setting goes in `.Values.config` like the rest of the section. The local stack gives `acme-dev` the domain `sous-test` and `admin-dev` the domain `sous-admin-test`. See [Domains](Event-Sources-Cadence-Activities#domains).

## Activation sampling

Sampling is not in this file. Each function sets its own, as `sampling` in its manifest or `config.sampling` when you publish a version:

```json
"sampling": { "mode": "tail", "tailOnError": true, "tailOnSlowMs": 250 }
```

[Observability](Operators-Observability#activation-sampling) describes the modes and rules.

## Environment variable overrides

These variables replace a setting of the file:

| Variable | Setting |
| --- | --- |
| `CS_CLUSTER_NAME` | `cluster_name` |
| `CS_ENVIRONMENT` | `environment` |
| `CS_CEFASDB_ADDR` | `plugins.persistence.cefasdb.addr` |
| `CS_CEFASDB_CREDENTIAL` | `plugins.persistence.cefasdb.credential` |
| `CS_CODEQ_BASE_URL` | `plugins.messaging.codeq.base_url` |
| `CS_CODEQ_CREDENTIAL` | `plugins.messaging.codeq.credential` |
| `CS_CADENCE_ADDR` | `cs_cadence_poller.cadence.addr` |

A credential variable does not replace `credential_file`. If the file sets `credential_file`, remove it, or the server fails because both are set.

Two variables have no direct equivalent in the file:

| Variable | Default | Meaning |
| --- | --- | --- |
| `CS_INVOKER_TENANT_INFLIGHT` | `64` | How many invocations of one tenant an invoker process runs at once. Read at start. A value that is not a positive number means the default |
| `VAULT_TOKEN` | | The Vault token, when `plugins.secrets.vault.token` is empty. `vault.token_env` can name another variable |

No other setting has a variable. If your environments need different values, generate the file for each when you deploy.

> **Note:** Do not set `SOUS_FUNCTION_PROCESS`. The invoker sets it to `1` for the function processes it starts. A `cs-server` that you start with it does not become a server: it finds no invoker, prints an error and exits.

## Settings that do nothing

Sous still accepts these, so that older files load. Remove them when you next edit the file.

| Setting | What to use |
| --- | --- |
| `tikti` at the top level | `plugins.authn.tikti` |
| `kvrocks` at the top level | `plugins.persistence.cefasdb` |
| `codeq` at the top level | `plugins.messaging.codeq` |
| `cs_scheduler`, with `tick_ms`, `max_catchup_ticks` and `leader_election` | Nothing: codeQ produces the schedule ticks. Schedules need the scope `codeq:schedules:manage` on the installation's codeQ key, and `plugins.messaging.codeq.topics.schedule` if the default topic does not suit you |
| `CS_TIKTI_INTROSPECTION_URL`, `CS_TIKTI_API_KEY` and `CS_TIKTI_CACHE_TTL_SECONDS` in the environment | `plugins.authn.tikti` |

See [Schedule](Event-Sources-Schedule) and [Migrations](Operators-Migrations).

## Next steps

- [Capacity and Limits](Operators-Capacity-and-Limits): how the limits translate into throughput.
- [Observability](Operators-Observability): what a process reports about itself.
- [Security](Operators-Security): what the defaults protect.
- [Deployment: Kubernetes](Operators-Deployment-Kubernetes): the Helm values that become this file.
- [Runbooks](Operators-Runbooks): what to do when a limit is reached.

In the repository, `internal/config` holds the Go types, defaults and checks behind every setting.
