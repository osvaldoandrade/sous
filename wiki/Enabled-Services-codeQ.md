# Enabled Services: codeQ

[codeQ](https://github.com/osvaldoandrade/codeq) is the task queue behind all asynchronous work in Sous: asynchronous API calls, schedule ticks, messages that functions publish, and subscriptions. This page is for the operator who installs codeQ and connects Sous to it. To publish messages or subscribe a function to a topic, see [codeQ Topics](Event-Sources-codeQ-Topics).

Synchronous calls (the HTTP gateway, a synchronous API call, a Cadence activity) do not use codeQ. They go straight to an invoker and keep working while codeQ is down.

To connect the two:

1. [Set up codeQ](#setting-up-codeq) so that it trusts the same Tikti as Sous.
2. [Create the credentials](#creating-the-credentials): one API key for the installation, and one for each tenant that publishes or subscribes.
3. [Configure Sous](#configure-sous) with the addresses and the installation's key.

## Two kinds of queue

codeQ reads the tenant of a request from its access token and from nowhere else. Sous uses this to keep two kinds of queue apart:

| Queue | Credential that reaches it | What it carries |
| --- | --- | --- |
| Platform queues | The installation's | `cs.invoke`, `cs.schedule`, `cs.dlq.invoke`, `cs.audit.<tenant>` |
| Tenant queues | The tenant's own | Topics that the tenant's functions publish to and subscribe to |

Three platform topics carry work:

| Topic | Setting | What it carries |
| --- | --- | --- |
| `cs.invoke` | `plugins.messaging.codeq.topics.invoke` | Asynchronous API calls (`"mode":"async"`) |
| `cs.schedule` | `plugins.messaging.codeq.topics.schedule` | Schedule ticks, which codeQ's cron produces |
| `cs.dlq.invoke` | `plugins.messaging.codeq.topics.dlq_invoke` | A copy of the work that failed permanently |

There is no topic for results. The outcome of queued work is stored as the result of its codeQ task.

**The platform tenant.** The platform queues live in a Tikti tenant reserved for the installation, for example `sous-platform`.

> **Warning:** Nobody else may belong to the platform tenant. Whoever can write to `cs.invoke` can make Sous run any function of any tenant. The installation's key also identifies the Sous processes to each other: see [Tikti IAM](Enabled-Services-Tikti-IAM).

**The tenant queues.** These are the tenant's regular codeQ queues. The tenant's other services can produce to and consume from the same topics with their own credentials.

**No crossing.** Functions and subscriptions cannot use a topic that starts with `cs.`. A tenant without a credential gets `CS_CODEQ_NOT_CONNECTED`; Sous never falls back to the installation's credential.

## Setting up codeQ

Configure codeQ to trust the Tikti that Sous uses:

```yaml
env: prod
identityJwksUrl: https://tikti.example.com/v1/.well-known/jwks.json
identityIssuer: https://tikti.example.com
identityAudience: codeq-producer
workerJwksUrl: https://tikti.example.com/v1/.well-known/jwks.json
workerIssuer: https://tikti.example.com
workerAudience: codeq-worker
workerStreamAddr: ":9091"
producerStreamAddr: ":9092"
webhookHmacSecret: "<random-secret>"
limits:
  maxBodyBytes: 34603008
```

Check the file before you start the server. This command opens no port and no store:

```bash
CODEQ_CONFIG_PATH=./codeq.yaml codeq-server --validate
```

It prints the resulting configuration, or every error in it. codeQ does not start with a key it does not know, such as a misspelled one or one that a release removed.

What the settings do:

- **`env: prod`** makes codeQ refuse to start without the issuer it checks worker tokens against, and without `webhookHmacSecret`. Sous does not use codeQ's webhooks, but codeQ requires the secret.
- **`workerStreamAddr` and `producerStreamAddr`** open codeQ's gRPC streams. They are optional: without them Sous uses the HTTP API. See [Configure Sous](#configure-sous).
- **`limits.maxBodyBytes`** is the largest body codeQ accepts for a task or its result. See [Body size](#body-size).

Two settings must not be there:

- **`allowProducerAsWorker`**: codeQ removed it and does not start with it.
- **`devAllowRoleHeader`**: with it, a request whose token names no role takes a role from a header.

### Durability

Set `fsyncOnCommit` if an accepted invocation must survive a machine crash. codeQ reads its storage settings from the key `persistenceConfig` of its file, or as JSON from a variable:

```bash
PERSISTENCE_CONFIG='{"path":"/var/lib/codeq/data","fsyncOnCommit":true}'
```

### Body size

The event of an asynchronous call, the payload a function publishes and a function's result each travel in one body. codeQ's default limit is 1 MiB. Set `limits.maxBodyBytes` to the largest of the three that your tenants send, plus a little for the envelope that Sous adds.

- The value above covers the 32 MiB that the control plane accepts in a request.
- A codeQ cluster (Raft) accepts at most 16 MiB.
- Keep the limit above `cs_invoker_pool.limits.max_result_bytes` and `max_error_bytes` together. The defaults satisfy this. codeQ does not store a larger result.
- An event or payload over the limit fails with `500 CS_CODEQ_PUBLISH_FAILED` and codeQ's message.

### Which codeQ

Run the codeQ version that `go.mod` names for `github.com/osvaldoandrade/codeq`. `hack/stack/versions.env` repeats it as `CODEQ_REF` for the local stacks, and a test keeps the two equal.

| codeQ | Supported |
| --- | --- |
| The version in `go.mod` | Yes. Sous is built with its Go clients and tested against it. |
| An older version | No. The clients expect a server of their own release. Some older servers also refuse Sous's consumers, because they require the claim `eventTypes`, which the token of a Tikti API key does not have. |

## Creating the credentials

Sous authenticates to codeQ with Tikti API keys (the OAuth 2.0 `client_credentials` grant). Tikti must run with `iam.apiKeys.enabled: true`.

You need one key for the platform tenant, and one for each tenant whose functions publish or subscribe. A tenant that does neither needs no key: its functions can still be invoked.

For each of these tenants, create a client for the codeQ audience and a key for that client. You must be an administrator of the tenant (`code-admin:identity:write`).

1. Set the variables. `TENANT` is the tenant, `TIKTI_API_KEY` is Tikti's installation key and `ADMIN_TOKEN` is your access token:

   ```bash
   BASE=https://tikti.example.com/v1/admin/tenants/$TENANT
   SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:result"]'
   ```

   For the platform tenant, use the scopes in [The platform's key](#the-platforms-key).

2. Create the client:

   ```bash
   curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H 'Content-Type: application/json' \
     -d "{\"clientId\":\"codeq-producer\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\"],\"defaultScopes\":$SCOPES}"
   ```

3. Create the key:

   ```bash
   curl -X POST "$BASE/api-keys" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H 'Content-Type: application/json' \
     -d "{\"name\":\"sous\",\"audience\":\"codeq-producer\",\"scopes\":$SCOPES,\"ttlDays\":90}"
   ```

   The response has the key in `credential`. Tikti shows it only once.

4. Store the key [where Sous reads it](#where-each-key-goes).

### What the scopes open

Sous needs four worker scopes to consume tasks. Creating a task needs no scope.

| Scope | What Sous does with it |
| --- | --- |
| `codeq:claim` | Claims tasks |
| `codeq:heartbeat` | Renews their leases |
| `codeq:nack` | Returns a task to its queue, with a delivery counted (`nack`) or without (`defer`) |
| `codeq:result` | Completes or fails a task |

A token with a worker scope and without the claim `eventTypes` can claim any topic of its tenant that is not reserved. Tokens of Tikti API keys are of this kind. Each Sous consumer claims only the topic it consumes.

Watch for these cases:

- **A key without the worker scopes can publish but not consume.** The invoker logs `cannot consume topic ... retrying:` with codeQ's reason, `the token has no worker scope`. Messages wait on the topic.
- **`codeq:admin` does not replace the worker scopes.** It covers the schedules, but its token cannot work on tasks.
- **Do not add `codeq:publish`.** codeQ reserves it for workload-bound tokens and refuses any other token that has it.
- **Topics that start with `cf-` are reserved by codeQ.** A subscription to one is never consumed, and the invoker logs the same line.

### The platform's key

The platform's key needs one more scope, `codeq:schedules:manage`, because Sous keeps the schedules of all tenants on the platform queues. Put it in both the client's `defaultScopes` and the key's `scopes`:

```bash
SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:result","codeq:schedules:manage"]'
```

The scope opens the schedules of the key's tenant and no other administrative route. Without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope. Tenant keys do not need it.

A key that has `codeq:admin` and the worker scopes also works, but it opens every administrative route of the platform tenant. Replace it if you can. Tikti cannot change a client and limits a key to its client's scopes, so a client created without `codeq:schedules:manage` cannot issue the narrower key.

### Where each key goes

| Key | Where Sous reads it | When |
| --- | --- | --- |
| The platform's | `plugins.messaging.codeq.credential_file`, or the variable `CS_CODEQ_CREDENTIAL` | At start |
| A tenant's | The tenant's secret `codeq/credential`. With Vault: `{kv_mount}/data/sous/{tenant}/codeq/credential` | Each time Sous renews the tenant's access token, about every eight minutes with Tikti's defaults |

Sous checks that a tenant's key belongs to that tenant before it uses it.

To rotate a key, call Tikti's `rotate` on it and store the new value. The old value keeps working during Tikti's overlap period. The steps are in [codeQ credential rotation](Operators-Administrative-Operations#codeq-credential-rotation).

## Configure Sous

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

| Setting | Effect |
| --- | --- |
| `base_url` | codeQ's HTTP API. Messages that functions publish to tenant topics always use it. |
| `worker_stream_addr` | Consumers receive their tasks over this gRPC stream. Without it, they use `base_url`. |
| `producer_stream_addr` | Sous creates the tasks of the platform queues over this gRPC stream. Without it, it uses `base_url`. |

The streams use TLS, with the system's certificate authorities, when `base_url` is an `https` URL. Otherwise they are in plaintext. [Configuration Reference](Operators-Configuration-Reference) lists every field.

Check the connection with `/readyz`:

- On the control plane and the Cadence poller, it fails while codeQ is unreachable or refuses the installation's credential.
- On the gateway and the invoker, it does not depend on codeQ, because synchronous calls do not.

## Schedules

codeQ's cron produces the ticks of schedules. Sous has no scheduler process. It manages the rules on codeQ (`/v1/codeq/admin/schedules`) with the installation's credential.

| When you | Sous |
| --- | --- |
| Create a schedule | Registers the rule on codeQ, then stores the record. If codeQ refuses the rule, the call returns `400 CS_VALIDATION_FAILED` and nothing is stored. |
| Update a schedule | Does the same with the new rule. If the rule changed, the next tick comes at the first slot of the new rule. If not, the next tick stays where it was. |
| Delete a schedule | Removes the record, then the rule. |

- **Rules.** An interval schedule becomes `@every <n>s`. A cron schedule keeps its five-field expression and its time zone.
- **Names.** A rule is named `cs-` plus a digest of the tenant, the namespace and the schedule's name. Sous leaves rules with other names alone.
- **Ticks.** At every slot codeQ puts one message on `cs.schedule`. It contains only the schedule's identity. The invoker reads the record when it takes the tick, so the tick runs the schedule as it is at that moment.
- **Repair.** Once a minute the control plane compares the rules with the records. It creates or corrects missing and outdated rules, and removes the ones without a record.
- **Outages.** Ticks produced while Sous is down wait on the queue and run when it returns.

[Schedule](Event-Sources-Schedule) describes what this means for a function.

## Subscriptions

A subscription makes a function the worker of a topic on the tenant's own queues. The control plane stores it, and the invoker consumes the topic with the tenant's key.

- **Consumers.** Every invoker process runs one consumer for each enabled subscription. It runs the function for each task and stores the outcome as the task's result, which the task's producer can read from codeQ.
- **Changes apply at the next refresh.** Invokers read the subscriptions at start and then every `cs_control.subscriptions.refresh_seconds` (default 10). A changed topic, filter, mode, function or concurrency restarts the consumer. Disabling or deleting stops it, and enabling starts it again.
- **A clean hand-over.** A consumer that stops finishes the task in hand. Tasks it received but had not started go back without a delivery counted. Within a process, the new consumer starts only after the old one has finished.
- **While disabled,** the messages wait on the tenant's queue. They run when you enable the subscription again, or when another subscription takes the topic. Another one can take it a minute after the first was disabled.
- **One subscription per topic.** codeQ gives each task to one worker, so Sous refuses a second enabled subscription to a topic. It records this in its own storage: a worker outside Sous that claims the same topic shares its tasks with the subscription.

[codeQ Topics](Event-Sources-codeQ-Topics#changing-disabling-and-deleting-a-subscription) shows the calls.

## Delivery

### Guarantees

- **At least once.** An invoker leases a message for 60 seconds and renews the lease while the function runs. A function that runs longer than the lease still runs once. If the invoker dies, the lease expires and another invoker takes the message.
- **One result per activation.** If a message is delivered again after its work finished, Sous returns the stored outcome and does not run the function.
- **Idempotent publishing.** The codeQ task ID of an asynchronous call is its `request_id`. Publishing it again after a network error does not create a second invocation.

After an expired lease codeQ waits before it delivers the message again. The wait is random: up to ten seconds after the first delivery, and up to twice as long after each later one, with a maximum of fifteen minutes. codeQ's `backoffPolicy`, `backoffBaseSeconds` and `backoffMaxSeconds` change it.

### What happens to a task

| Outcome | What Sous tells codeQ | Counts as a delivery | Counts as a retry attempt |
| --- | --- | --- | --- |
| The function succeeded | Completes the task with the result | Yes | Yes |
| The function failed and the [retry policy](Managing-Functions-Retries) allows another attempt | Returns the task with the policy's wait. codeQ counts in whole seconds, one at least | Yes | Yes |
| The function failed permanently | Fails the task with the result and a reason. The task becomes a dead letter | Yes | Yes |
| Storage or another service did not respond, so the message could not be handled | Returns the task. The waits are 1 s, 4 s, 16 s and so on, up to five minutes | Yes | No |
| The invoker, the tenant's share or the function's `max_concurrency` had no room | Returns the task with `defer`. The waits start at about a second and double up to five minutes | No | No |
| A task on `cs.invoke` or `cs.schedule` is not a valid Sous message | Fails the task at once | Yes | No |

### Delivery limits

- **Platform queues:** codeQ moves a message to the dead letters after 20 deliveries. This leaves room for a retry policy's attempts (at most ten) and for a storage outage of half an hour or more.
- **Tenant queues:** codeQ's `maxAttemptsDefault` applies, which is 5 unless you change it or the task's producer sets another number. It also limits a subscription's retries.
- **Returns without room:** codeQ allows 1000 per task (`maxDeferralsDefault`), which is more than three days of waiting. After that, each return counts as a delivery.

### Work that finds no room

A task that finds no room goes back to its queue, and the consumer takes the next one. No consumer holds a task that it cannot run. Two effects follow:

- A later message of a topic can run before one that went back.
- A message that went back runs when its wait is over, not as soon as there is room. A free place goes to whoever asks next: a synchronous call or a returning task.

### Dead letters

codeQ keeps every failed task as a dead letter of its topic (`state=dlq` when you list a queue's tasks). This includes tasks that failed because the function failed, so an alert on dead letters also counts function failures.

An administrator of the tenant on codeQ can requeue a dead letter. [Retries](Managing-Functions-Retries#a-dead-letter-that-is-requeued-on-codeq) describes what Sous does with it.

### When codeQ is down

- Consumers keep trying, with pauses of up to five seconds. Running functions continue, and their results reach codeQ when it returns.
- A publish is tried for up to fifteen seconds, then fails with `503 CS_CODEQ_UNAVAILABLE`.
- Everything resumes without a restart.

The log shows the start of an outage (`workerclient: no tasks can be claimed, the worker keeps trying`) and its end (`workerclient: tasks can be claimed again`), under the service `codeq`.

### When Sous stops

Consumers take no new messages. Messages that no handler had started go back without a delivery counted. Running functions finish and their results are stored.

## Capacity

Each invoker process runs these consumers:

| Consumer | Handlers per process |
| --- | --- |
| `cs.invoke` | `cs_invoker_pool.workers.threads` |
| `cs.schedule` | At most 4 |
| Each enabled subscription | 1, or its `max_concurrency` when it is unordered |

- **Shared limit.** Queued work and synchronous calls share `cs_invoker_pool.workers.max_inflight`.
- **Connections.** With the worker stream, a consumer keeps one connection however many handlers it has. Without it, each free handler keeps one HTTP request open. In both cases a waiting consumer receives new work at once.
- **Scaling.** Add invoker processes to drain the queues faster. codeQ needs no change.
- **Disk.** codeQ keeps a finished task, with its payload and result, for a day, and a dead letter for 14 days, unless the topic's policy says otherwise. Size its disk for that, and protect it as a place that stores request bodies.
- **Full disk.** codeQ refuses new tasks while its data volume is more than 80% full (`storage.admissionMaxUsedFraction`). Publishing then fails with `503 CS_CODEQ_UNAVAILABLE`. Work already queued continues.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| The invoker logs `cannot consume topic ... retrying:` with `forbidden`, and the topic's queued work does not run | The key of the topic's owner has no worker scope. The owner is the installation for `cs.invoke` and `cs.schedule`, and the tenant for a subscription | Issue a key with `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`. `codeq:admin` does not replace them. See [What the scopes open](#what-the-scopes-open) |
| The same log line for a topic that starts with `cf-` | codeQ reserves these names | Use another topic name |
| The same log line, with keys that have the scopes | codeQ is older than the version in `go.mod` and requires `eventTypes` | Run the [supported version](#which-codeq) |
| `/readyz` returns `CS_CODEQ_UNAVAILABLE` and says that codeQ does not accept the installation's credential | codeQ does not trust the Tikti that issued the token, or expects another audience | Correct `identityIssuer` and `identityAudience` in codeQ |
| `/readyz` returns `CS_CODEQ_NOT_CONNECTED` | Tikti refused the platform's key: it is wrong, expired or revoked | Issue a new key and restart Sous |
| `/readyz` returns `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong | Check Tikti and the setting |
| codeQ does not start and names `allowProducerAsWorker` | codeQ removed the setting | Delete the line |
| codeQ does not start and says `webhookHmacSecret is required in prod` | `env: prod` needs the secret | Set `webhookHmacSecret` |
| A function fails with `CS_CODEQ_NOT_CONNECTED` | The tenant has no `codeq/credential` secret, or it holds another tenant's key | Store a key of that tenant |
| Creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and names `codeq:schedules:manage` | The installation's key has neither that scope nor `codeq:admin` | Create a client and a key that have it |
| Creating a schedule fails with `400 CS_VALIDATION_FAILED` and codeQ's message | codeQ refused the rule, for example `invalid cron: expected exactly 5 fields, found 6` | Correct the rule |
| An asynchronous call or a publish fails with `500 CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: the request body is over the limit` | The event or payload is larger than codeQ's `limits.maxBodyBytes` | Raise the limit on codeQ, or send less |
| A publish fails with `CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: invalid 'command'` | The topic name is not valid | Use 1 to 200 characters from `A-Z a-z 0-9 . _ : @ + -`, starting with a letter or a digit |
| A message that waited days for room is a dead letter | It went back more than 1000 times, and each further return counted as a delivery | Give its tenant or its function more room |
| A subscription never runs its function | The topic is not consumed, the subscription is disabled, or the filter does not match | Look for `cannot consume topic` in the invoker's log. Check `"enabled"` with `GET .../subscriptions/{name}`, and allow one refresh after a change. A message that does not match the filter completes with `{"skipped":"filter"}` |
| The same task is logged as `returned to the queue` several times | It cannot be handled for a reason outside the function, such as storage that does not respond | Fix the cause named in the log line. After the last delivery the task is a dead letter of its topic |

## Local development

`make stack-up` builds the pinned Tikti and codeQ from source and runs them. It also creates the platform tenant and the development tenants, with their keys. `make stack-config` writes a Sous configuration that uses all of it and prints its path.

- **Ports.** The worker stream listens on 18085 and the producer stream on 18086. Change them with `SOUS_STACK_CODEQ_WORKER_PORT` and `SOUS_STACK_CODEQ_PRODUCER_PORT`.
- **Version.** `GET /version` on codeQ returns the version and the commit it was built from.
- **Administrator key.** The platform tenant has a second key with `codeq:admin`, which the tests use as an operator's key.
- **Older stacks.** If codeQ stops with an error about its data format, run `make stack-reset`, then `make stack-up`. This deletes the stack's data.

Two sets of tests cover the integration:

| Tests | What they run against | Command |
| --- | --- | --- |
| `internal/plugins/messaging/codeq` | A codeQ inside the test process, of the version in `go.mod` | `make test` |
| `test/stack` | The real `cs-server` and the running stack | `make test-stack` |

## Next steps

- [codeQ Topics](Event-Sources-codeQ-Topics): publish messages and subscribe functions.
- [Retries](Managing-Functions-Retries): choose what happens when queued work fails.
- [Vault Secrets](Enabled-Services-Vault-Secrets): store the tenants' codeQ keys.
- [Capacity and Limits](Operators-Capacity-and-Limits): size the invokers.
