# Enabled Services: codeQ

[codeQ](https://github.com/osvaldoandrade/codeq) is the task queue behind everything asynchronous in Sous: invocations that nobody waits for, the ticks of schedules, messages that functions publish, and the subscriptions that turn messages into invocations. An invocation whose caller waits (the HTTP gateway, a synchronous API call, a Cadence activity) does not pass through codeQ: it goes straight to an invoker. `/readyz` of the control plane and of the Cadence poller fails while codeQ is unreachable or refuses the installation's credential. That of the gateway and of the invoker does not: the calls whose callers wait go on while codeQ is down, and only what needs the queue fails, each call with its own error.

This page is for the operator who connects the two. [codeQ Topics](Event-Sources-codeQ-Topics) describes the messages.

## Two kinds of queue

codeQ takes the tenant of a request only from its access token. Sous uses that to keep two kinds of queue apart:

| Queue | Whose credential reaches it | What it carries |
| --- | --- | --- |
| Platform queues | The installation's | `cs.invoke`, `cs.schedule`, `cs.dlq.invoke`, `cs.audit.<tenant>` |
| Tenant queues | The tenant's own | Topics the tenant's functions publish to and subscribe to |

The platform topics that carry work are three:

| Topic | Setting | What it carries |
| --- | --- | --- |
| `cs.invoke` | `plugins.messaging.codeq.topics.invoke` | Invocations that nobody waits for: API calls with `"mode":"async"` |
| `cs.schedule` | `plugins.messaging.codeq.topics.schedule` | The ticks of schedules, which codeQ's own cron produces |
| `cs.dlq.invoke` | `plugins.messaging.codeq.topics.dlq_invoke` | Dead letters: work that failed for good |

There is no topic for results. A synchronous caller gets its answer from the invoker directly, and the outcome of queued work is the answer of its codeQ task.

The platform queues live in a Tikti tenant reserved for the installation, for example `sous-platform`. **Nobody else may belong to that tenant.** Whoever can write to `cs.invoke` can ask Sous to run any function of any tenant. A token of the installation's key is also how the processes of one installation recognize each other when the invoker runs apart from the other roles (see [Tikti IAM](Enabled-Services-Tikti-IAM)).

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

Each tenant, the platform's included, needs a client for the codeQ audience and a key for it. The caller must be an administrator of that tenant (`code-admin:identity:write`). For a tenant that runs functions:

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

The platform's key needs one scope more, `codeq:admin`, in the client's `defaultScopes` and in the key's `scopes`:

```bash
SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:abandon","codeq:result","codeq:admin"]'
```

Sous keeps the schedules of all tenants on its own queues, and codeQ lets only administrators of a tenant manage that tenant's schedules. Without the scope, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names it. The tenants' own keys do not need it.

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

## Schedules

Sous has no scheduler of its own. The ticks of a schedule are produced by codeQ's cron, which Sous manages through `PUT`, `GET` and `DELETE` on `/v1/codeq/admin/schedules`, with the installation's credential and on the installation's tenant.

- Creating a schedule in Sous first registers its rule on codeQ and then stores the record. A rule that codeQ refuses is answered `400 CS_VALIDATION_FAILED` and nothing is stored. Updating a schedule does the same with the new rule, which replaces the old one on codeQ: when the rule changed, the next tick comes at the first slot of the new rule, and when it did not, the next tick stays where it was. Deleting a schedule removes the record and then the rule.
- An interval schedule becomes the rule `@every <n>s`. A cron schedule passes its five-field expression and its timezone through.
- The name of a rule on codeQ is `cs-` followed by a digest of the tenant, the namespace and the schedule's name. Rules with other names are not Sous's and are left alone.
- At every slot codeQ puts one message on `cs.schedule`. The message names the schedule and nothing else; the invoker reads the schedule's record when it takes the tick, so a schedule that changed in between runs as it is now.
- The control plane compares the rules on codeQ with the schedule records once a minute. It creates or corrects the rule of every record and removes the rules that have no record. This is also what gives the schedules of an installation that had the old scheduler their rules on codeQ.

Ticks produced while Sous is down wait on the queue and run when it is back. [Schedule](Event-Sources-Schedule) describes what this means for a function.

## Subscriptions

A subscription makes a function the worker of a topic on the tenant's own queues. The control plane only stores it; the invoker does the work with codeQ, with the tenant's key:

- Every invoker process lists the subscriptions when it starts and then every `cs_control.subscriptions.refresh_seconds` (10 seconds by default), and runs a consumer for each enabled one. A consumer claims the tasks of the topic like any codeQ worker, runs the function for each, and answers the task with the function's outcome, which is what the producer of the task reads back.
- What is done to a subscription through the API reaches codeQ at the next refresh. A changed topic, filter, mode, function or concurrency restarts the consumer with the new settings; `:disable` and a delete stop it; `:enable` starts it again. A consumer that stops waits for the claim it made, up to two seconds, since a task that codeQ leased to a claim nobody reads would wait for its lease of a minute to run out. It answers the task in hand first, so the old and the new consumer never hold tasks of the topic at once.
- While a subscription is disabled, nothing claims its topic for it, and the tasks wait on the tenant's queue as codeQ keeps any unclaimed task. They run when the subscription is enabled again, or when another subscription takes the topic, which it may a minute after the first was disabled.
- A topic has one subscription at most, because codeQ gives each task to one worker. Sous keeps the claim of the topic in its storage, not in codeQ, and holds it while the subscription is enabled; a worker outside Sous that claims the same topic shares its tasks with the subscription.

[codeQ Topics](Event-Sources-codeQ-Topics#changing-disabling-and-deleting-a-subscription) shows the calls.

## Delivery

- **At least once.** An invoker leases a message for 60 seconds and renews the lease while the function runs, so a function that runs longer than the lease still runs once. If the invoker dies, the lease runs out and another invoker takes the message.
- **One result per activation.** A message that is delivered again after its work finished runs nothing: it is answered with the stored outcome.
- **The outcome answers the task.** Work that succeeded completes its codeQ task with the function's result, and work that failed for good fails the task with that result and a reason. For a subscription this is what the producer of the message reads back from codeQ.
- **Idempotent publishing.** The codeQ task ID of an invocation is its `request_id`, so a publish that is repeated after a network error does not create a second invocation.
- **Retries use deliveries.** A failed attempt that the retry policy repeats returns the message to codeQ with the wait of the policy, and codeQ, not an invoker, holds it meanwhile. codeQ counts waits in whole seconds, with a minimum of one. See [Retries and dead letters](Managing-Functions-Retries).
- **Failures that are not the function's stay local.** A message that could not be handled because the storage or codeQ did not answer goes back to its queue, and the consumer continues with the next one. It waits 1 s, 4 s, 16 s and so on, up to five minutes. Such deliveries do not count as attempts of the retry policy. codeQ dead-letters a platform message after fifty deliveries, which leaves room for the attempts of a retry policy, at most ten, for an outage of the storage of half an hour or more, and for an hour or more of waiting for room in the invoker. Messages on a tenant's queue follow codeQ's `maxAttemptsDefault`. codeQ counts a delivery and its return separately, so its default of five means three deliveries, and that bounds the retries of a subscription as well.
- **Work without room goes back.** Work from the installation's queues (`cs.invoke`, `cs.schedule`) that finds no room — its tenant runs its share of the invoker, or its function runs `max_concurrency` times — goes back to the queue at once for a wait that grows from about a second, doubling with each delivery up to five minutes, and the consumer takes the next message, of any tenant. Nothing ran, so this is not an attempt of the retry policy. Work from a subscription waits for room in the subscription's own consumer instead, holding no place in the invoker. codeQ counts each return as a delivery.
- **Callers that wait are not queued.** A synchronous call or a Cadence activity never reaches codeQ. A message for such a caller that an earlier version of Sous left on `cs.invoke` is answered as failed without running the function, because its caller gave up long ago; see [Migrations](Operators-Migrations).
- **Outages are waited out.** When codeQ is down, consumers retry with increasing pauses of up to ten seconds, publishing fails with `503 CS_CODEQ_UNAVAILABLE`, and everything resumes without a restart.
- **Stopping finishes the message in hand.** When the server is asked to stop, its consumers take no new messages and the one in hand runs to its end and is settled.

codeQ checks for new work four times per second on behalf of each waiting consumer. An idle queue therefore adds up to 250 ms before queued work starts. Synchronous invocations do not wait on it.

## Capacity

The number of queued invocations one invoker process takes at a time is `cs_invoker_pool.workers.threads`. Each thread keeps one request to codeQ open while it waits. The ticks of schedules have consumers of their own, at most four per process, and every enabled subscription has, in each invoker process, one consumer, or as many as its `max_concurrency` when it is unordered. Queued work shares the limit `cs_invoker_pool.workers.max_inflight` with the synchronous invocations; it waits for a place in the invoker instead of being refused. It does not wait for its tenant's share or its function's `max_concurrency`: without room there, it goes back to the queue, or waits in a subscription's own consumer, so that the consumers keep serving the other tenants. Add invoker processes to drain the queues faster; there is nothing to configure in codeQ when their number changes.

codeQ v0.5.14 keeps finished tasks, with payload and result, for 24 hours. Size its disk for that, and treat it as a place where the bodies of requests are stored.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `/readyz` answers `CS_CODEQ_UNAVAILABLE` and names `allowProducerAsWorker` | codeQ accepts the token to publish but not to consume. Set the option. |
| `/readyz` answers `CS_CODEQ_NOT_CONNECTED` | Tikti refused the platform's key: wrong, expired or revoked. |
| `/readyz` answers `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong. |
| A function fails with `CS_CODEQ_NOT_CONNECTED` | The tenant has no `codeq/credential` secret, or stored a key of another tenant. |
| Creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and names `codeq:admin` | The installation's key lacks the scope. Create a client and a key that have it. |
| Creating a schedule fails with `400 CS_VALIDATION_FAILED` and codeQ's message | codeQ refused the rule. It does not accept `7` for Sunday, for example; use `0`. |
| A subscription never fires | Check that it is enabled: `GET .../subscriptions/{name}` answers `"enabled": false` after `:disable`, and a change waits for the invoker's next refresh. Subscriptions are consumed by the invoker. Look for `cannot consume topic` in the log of the process that has the `invoker` role; it is written once per cause. Without it, check the filter: a message that does not match is answered `{"skipped":"filter"}` and the function does not run. |
| The same task is logged as `returned to the queue` several times | Its handling keeps failing for a reason that is not the function's, such as storage that does not answer. After the last delivery it is in codeQ's dead-letter queue of that topic. |

## Local development

`make stack-up` builds the pinned Tikti and codeQ from source, runs them, and creates a platform tenant and two development tenants with their credentials. The platform's key is created with `codeq:admin`; a local stack that was created before schedules moved to codeQ has a key without it and needs `make stack-reset` followed by `make stack-up`. `make stack-config` prints the path of a Sous configuration that uses them, and `make test-stack` runs the tests of this integration against them:

- `internal/plugins/messaging/codeq` drives the codeQ driver directly: publishing and consuming, isolation of the tenants' queues, redelivery, leases and their renewal, attempts, and the schedules' rules and ticks.
- `test/stack` runs the real `cs-server` against the stack. `TestASubscriptionFollowsItsChangesOnTheRealQueue` has a function publish to a topic and a subscription run another function for each message, then moves the subscription to a third function, disables it so that no more runs happen while the message waits, and enables it again. `TestAFunctionAnswersTheTaskOfAnotherProducer` puts a task on the tenant's queue with codeQ's own API and reads the function's result back from codeQ. `TestAsynchronousWorkSurvivesKilledServices` covers asynchronous invocations, a message from one function to another and a schedule while the services are killed, `TestAScheduleTicksAcrossARestart` the ticks of the time Sous was down, and `TestAScheduleFollowsItsUpdateOnTheRealQueue` a schedule that a `PUT` moves to another rule and another function.

The token of the development user carries every action that the stack lists in `hack/stack/stack.sh`. Tikti takes them when the stack is created, so after an action is added, such as `cs:subscription:update` or `cs:schedule:update`, an existing stack needs `make stack-reset` and `make stack-up`.
