# Enabled Services: codeQ

[codeQ](https://github.com/osvaldoandrade/codeq) is the task queue behind everything asynchronous in Sous: invocations waiting for an executor, messages that functions publish, and the subscriptions that turn messages into invocations. Sous does not start serving without it: `/readyz` of every service fails while codeQ is unreachable or refuses the installation's credential.

This page is for the operator who connects the two. [codeQ Topics](Event-Sources-codeQ-Topics) describes the messages.

## Two kinds of queue

codeQ takes the tenant of a request only from its access token. Sous uses that to keep two kinds of queue apart:

| Queue | Whose credential reaches it | What it carries |
| --- | --- | --- |
| Platform queues | The installation's | `cs.invoke`, `cs.dlq.invoke`, `cs.audit.<tenant>`, `cs.cadence.heartbeat` |
| Tenant queues | The tenant's own | Topics the tenant's functions publish to and subscribe to |

The platform queues live in a Tikti tenant reserved for the installation, for example `sous-platform`. **Nobody else may belong to that tenant.** Whoever can write to `cs.invoke` can ask Sous to run any function of any tenant.

The tenant queues are the tenant's regular codeQ queues. Its own services can produce to and consume from the same topics with their own credentials. No call in Sous can cross from one kind to the other: a topic that starts with `cs.` is refused to functions and to subscriptions, and a tenant without a credential gets `CS_CODEQ_NOT_CONNECTED`, never the installation's access.

## Setting up codeQ

Sous is developed and tested against the codeQ release pinned in `hack/stack/versions.env`. codeQ has to trust the same Tikti as Sous:

```yaml
env: prod
identityJwksUrl: https://tikti.example.com/v1/.well-known/jwks.json
identityIssuer: https://tikti.example.com
identityAudience: codeq-producer
workerJwksUrl: https://tikti.example.com/v1/.well-known/jwks.json
workerIssuer: https://tikti.example.com
workerAudience: codeq-worker
allowProducerAsWorker: true
```

`allowProducerAsWorker` is required. Tikti does not issue API-key tokens for the `codeq-worker` audience, so Sous consumes with the same token it publishes with. codeQ still limits that token to its own tenant, but inside a tenant every holder of a producer token can also consume.

Set `fsyncOnCommit` if an accepted invocation must survive a machine crash. codeQ v0.5.14 reads its storage settings as JSON from a variable, and does not load them from YAML:

```bash
PERSISTENCE_CONFIG='{"path":"/var/lib/codeq/data","fsyncOnCommit":true}'
```

`env: prod` matters: with `env: dev`, codeQ lets a request choose its own role in a header.

## Creating the credentials

Sous authenticates with Tikti API keys (the OAuth 2.0 `client_credentials` grant). Tikti needs `iam.apiKeys.enabled: true`.

Each tenant, the platform's included, needs a client for the codeQ audience and a key for it. The caller must be an administrator of that tenant (`code-admin:identity:write`):

```bash
BASE=https://tikti.example.com/v1/admin/tenants/$TENANT
SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:abandon","codeq:result"]'

curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"clientId\":\"codeq-producer\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\"],\"defaultScopes\":$SCOPES}"

curl -X POST "$BASE/api-keys" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"sous\",\"audience\":\"codeq-producer\",\"scopes\":$SCOPES,\"ttlDays\":90}"
```

The second answer carries the key in `credential`, once. Do not add the scope `codeq:publish`: codeQ reserves it for workload-bound tokens and refuses any other token that has it.

Where each key goes:

- **The platform's key** goes to the Sous configuration, as `plugins.messaging.codeq.credential_file` or the variable `CS_CODEQ_CREDENTIAL`.
- **A tenant's key** goes to that tenant's secret `codeq/credential`. With the Vault driver that is `{kv_mount}/data/sous/{tenant}/codeq/credential`. Sous checks that the key really belongs to the tenant before using it.

A tenant that neither publishes nor subscribes needs no key. Its functions can still be invoked.

To rotate a key, call Tikti's `rotate` on it and store the new value. The old one keeps working during Tikti's overlap period. A tenant's key is read again when its access token is renewed, about every eight minutes with Tikti's defaults; the platform's key is read at start.

## Configuration

```yaml
plugins:
  messaging:
    driver: codeq
    codeq:
      base_url: https://codeq.example.com
      credential_file: /run/secrets/codeq
```

[Configuration Reference](Operators-Configuration-Reference) lists every field.

## Delivery

- **At least once.** An executor leases an invocation for 60 seconds and renews the lease while the function runs. If the executor dies, the lease runs out and another executor takes the invocation.
- **One result per activation.** An invocation that is delivered again after it finished is answered with the stored result. The function does not run again.
- **Idempotent publishing.** The codeQ task ID of an invocation is its `request_id`, so a publish that is repeated after a network error does not create a second invocation.
- **Failures stay local.** A message whose handling fails goes back to its queue and the consumer continues with the next one. It waits 1 s, 4 s, 16 s and so on, up to five minutes. codeQ dead-letters an invocation after ten deliveries, about 25 minutes, so an outage of the storage does not lose queued work. Messages on a tenant's queue follow codeQ's `maxAttemptsDefault`. codeQ counts a delivery and its return separately, so its default of five means three deliveries.
- **Nobody waiting, nothing run.** A synchronous call or a Cadence activity that is still queued at its deadline is answered as a timeout and the function does not run, because its caller was already told that it failed. Asynchronous calls, schedules and subscriptions run however late.
- **Outages are waited out.** When codeQ is down, consumers retry with increasing pauses of up to ten seconds, publishing fails with `503 CS_CODEQ_UNAVAILABLE`, and everything resumes without a restart.

codeQ checks for new work four times per second on behalf of each waiting consumer. An idle queue therefore adds up to 250 ms before an invocation starts.

## Capacity

The number of invocations one executor runs at a time is `cs_invoker_pool.workers.threads`. Each thread keeps one request to codeQ open while it waits. Add executors to drain the queue faster; there is nothing to configure in codeQ when their number changes.

codeQ v0.5.14 keeps finished tasks, with payload and result, for 24 hours. Size its disk for that, and treat it as a place where the bodies of requests are stored.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `/readyz` answers `CS_CODEQ_UNAVAILABLE` and names `allowProducerAsWorker` | codeQ accepts the token to publish but not to consume. Set the option. |
| `/readyz` answers `CS_CODEQ_NOT_CONNECTED` | Tikti refused the platform's key: wrong, expired or revoked. |
| `/readyz` answers `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong. |
| A function fails with `CS_CODEQ_NOT_CONNECTED` | The tenant has no `codeq/credential` secret, or stored a key of another tenant. |
| A subscription never fires | Look for `cannot consume topic` in the cs-control log; it is written once per cause. Without it, check the filter: messages that do not match are consumed and dropped. |
| The same task is logged as `returned to the queue` several times | Its handling keeps failing. After the last delivery it is in codeQ's dead-letter queue of that topic. |

## Local development

`make stack-up` builds the pinned Tikti and codeQ from source, runs them, and creates a platform tenant and two development tenants with their credentials. `make stack-config` prints the path of a Sous configuration that uses them, and `make test-stack` runs the tests of this integration against them.
