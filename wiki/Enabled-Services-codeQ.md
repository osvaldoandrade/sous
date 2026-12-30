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

Sous is developed and tested against the codeQ release pinned in `hack/stack/versions.env`, v0.6.0. It needs codeQ v0.6: an older codeQ counts deliveries differently and cannot take a task back without counting it, and a later one does not let Sous consume (see [Which codeQ](#which-codeq)). codeQ has to trust the same Tikti as Sous:

```yaml
env: prod
identityJwksUrl: https://tikti.example.com/v1/.well-known/jwks.json
identityIssuer: https://tikti.example.com
identityAudience: codeq-producer
workerJwksUrl: https://tikti.example.com/v1/.well-known/jwks.json
workerIssuer: https://tikti.example.com
workerAudience: codeq-worker
allowProducerAsWorker: true
limits:
  maxBodyBytes: 34603008
```

`allowProducerAsWorker` is required. A token of a Tikti API key is a producer's: Tikti issues none for the `codeq-worker` audience, and none with the claim `eventTypes`, by which codeQ lets a token work on tasks. So Sous consumes with the same token it publishes with. codeQ still limits that token to its own tenant, but inside a tenant every holder of a producer token can also consume, whatever worker scopes its token has. codeQ v0.6 logs at every start that the setting is deprecated; that warning is expected.

`limits.maxBodyBytes` is the largest body codeQ takes for a task or for its result, 1 MiB unless it is set. The event of an asynchronous invocation, the payload a function publishes and the result of a function all travel in such a body, so set it to the largest of them your tenants send, and a little more for what Sous writes around it. The value above covers the 32 MiB that the control plane reads of a request. A codeQ cluster (Raft) takes at most 16 MiB. A task over the limit is refused with `payload_too_large`: the invocation or the publish fails with `500 CS_CODEQ_PUBLISH_FAILED` and codeQ's words. Keep the limit above `cs_invoker_pool.limits.max_result_bytes` and `max_error_bytes` together as well, as it is with their defaults: codeQ does not store a result that is larger.

Set `fsyncOnCommit` if an accepted invocation must survive a machine crash. codeQ takes its storage settings as the key `persistenceConfig` of its file, or as JSON in a variable:

```bash
PERSISTENCE_CONFIG='{"path":"/var/lib/codeq/data","fsyncOnCommit":true}'
```

`env: prod` matters: codeQ then does not start without the issuer and the audience it checks tokens against. Leave `devAllowRoleHeader` unset: with it, a request whose token names no role takes one from a header.

codeQ v0.6 does not start with a configuration it does not fully understand, such as a misspelled key. `codeq-server --validate` checks a file and the environment without starting anything.

### Which codeQ

| codeQ | Sous |
| --- | --- |
| Before v0.6.0 | Not supported. It counts two attempts for a delivery that comes back, so a task of Sous would get half its deliveries, and it has no `defer`: work without room would stay leased until its lease ran out. The invoker logs `codeQ cannot take a task back uncounted, as it does from v0.6.0 on`. |
| v0.6 | Supported, with `allowProducerAsWorker`. |
| v0.7.0 and later | Not usable yet. codeQ v0.7.0 removed `allowProducerAsWorker`, and since then lets a token claim, answer or return a task only if the token names the commands it may claim in the claim `eventTypes`. Tikti issues that claim for a user's session and for a Kubernetes workload, and not for an API key, which is how Sous and its tenants authenticate. `/readyz` of the control plane then answers `CS_CODEQ_UNAVAILABLE` with codeQ's words, `the token has no eventTypes`, and nothing is consumed. |

Do not upgrade codeQ past v0.6 until Tikti issues API keys whose tokens carry `eventTypes`.

## Creating the credentials

Sous authenticates with Tikti API keys (the OAuth 2.0 `client_credentials` grant). Tikti needs `iam.apiKeys.enabled: true`.

Each tenant, the platform's included, needs a client for the codeQ audience and a key for it. The caller must be an administrator of that tenant (`code-admin:identity:write`). For a tenant that runs functions:

```bash
BASE=https://tikti.example.com/v1/admin/tenants/$TENANT
SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:result"]'

curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"clientId\":\"codeq-producer\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\"],\"defaultScopes\":$SCOPES}"

curl -X POST "$BASE/api-keys" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"sous\",\"audience\":\"codeq-producer\",\"scopes\":$SCOPES,\"ttlDays\":90}"
```

The second answer carries the key in `credential`, once. Do not add the scope `codeq:publish`: codeQ reserves it for workload-bound tokens and refuses any other token that has it.

The four scopes are what Sous does as a worker: it claims tasks, renews their leases, gives them back (`codeq:nack` opens both the return that counts as a delivery and `defer`, which does not) and answers them. Creating a task needs no scope. With `allowProducerAsWorker` codeQ does not check the worker scopes of a producer's token; the keys carry them all the same, because they are what a release of codeQ without that setting goes by.

The platform's key needs one scope more, `codeq:schedules:manage`, in the client's `defaultScopes` and in the key's `scopes`:

```bash
SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:result","codeq:schedules:manage"]'
```

Sous keeps the schedules of all tenants on its own queues. The scope opens the schedules of the key's tenant, and no other route that codeQ leaves to administrators: the key cannot list queues, requeue or delete tasks, or change topics. Without the scope, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names it. The tenants' own keys do not need it.

A key that was issued with `codeq:admin`, as Sous asked for before codeQ had a scope for schedules alone, keeps working: `codeq:admin` includes the schedules. It also opens every other administrative route of the installation's tenant, so replace it when you can. Tikti keeps a client as it was created and caps the scopes of a key at those of its client, so a client created with `codeq:admin` and without `codeq:schedules:manage` cannot issue the narrower key; until Tikti can change a client, such an installation keeps the key it has. A key issued with `codeq:abandon`, which Sous no longer asks for because it never abandons a task, keeps working too.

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
- The control plane compares the rules on codeQ with the schedule records once a minute. It creates or corrects the rule of every record and removes the rules that have no record. A rule that is registered with other deliveries for its ticks than the 20 of now counts as one to correct. This is also what gives the schedules of an installation that had the old scheduler their rules on codeQ.

Ticks produced while Sous is down wait on the queue and run when it is back. [Schedule](Event-Sources-Schedule) describes what this means for a function.

## Subscriptions

A subscription makes a function the worker of a topic on the tenant's own queues. The control plane only stores it; the invoker does the work with codeQ, with the tenant's key:

- Every invoker process lists the subscriptions when it starts and then every `cs_control.subscriptions.refresh_seconds` (10 seconds by default), and runs a consumer for each enabled one. A consumer claims the tasks of the topic like any codeQ worker, runs the function for each, and answers the task with the function's outcome, which is what the producer of the task reads back.
- What is done to a subscription through the API reaches codeQ at the next refresh. A changed topic, filter, mode, function or concurrency restarts the consumer with the new settings; `:disable` and a delete stop it; `:enable` starts it again. A consumer that stops waits for the claim it made, up to two seconds: codeQ takes back a task it leased to a caller that hung up, but not one whose answer was already on its way, and that task would wait for its lease of a minute to run out and lose a delivery. It answers the task in hand first, so the old and the new consumer never hold tasks of the topic at once.
- While a subscription is disabled, nothing claims its topic for it, and the tasks wait on the tenant's queue as codeQ keeps any unclaimed task. They run when the subscription is enabled again, or when another subscription takes the topic, which it may a minute after the first was disabled.
- A topic has one subscription at most, because codeQ gives each task to one worker. Sous keeps the claim of the topic in its storage, not in codeQ, and holds it while the subscription is enabled; a worker outside Sous that claims the same topic shares its tasks with the subscription.

[codeQ Topics](Event-Sources-codeQ-Topics#changing-disabling-and-deleting-a-subscription) shows the calls.

## Delivery

- **At least once.** An invoker leases a message for 60 seconds and renews the lease while the function runs, so a function that runs longer than the lease still runs once. If the invoker dies, the lease runs out and another invoker takes the message. codeQ makes a message whose lease ran out wait before it hands it out again, for a time it draws at random: up to ten seconds after a first delivery, and twice as long after each later one, up to fifteen minutes, with its own settings (`backoffPolicy`, `backoffBaseSeconds`, `backoffMaxSeconds`).
- **One result per activation.** A message that is delivered again after its work finished runs nothing: it is answered with the stored outcome.
- **The outcome answers the task.** Work that succeeded completes its codeQ task with the function's result, and work that failed for good fails the task with that result and a reason. For a subscription this is what the producer of the message reads back from codeQ.
- **A failed task is a dead letter on codeQ.** codeQ keeps every task that ended as failed among the dead letters of its topic (`state=dlq` in its list of a queue's tasks), also the ones that Sous answered as failed because their function failed for good, on the installation's topics and on a tenant's. An alert on the dead letters of a topic therefore counts the failures of functions too. An administrator of the tenant on codeQ can requeue a dead letter; what Sous does with it is in [Retries and dead letters](Managing-Functions-Retries#a-dead-letter-that-is-requeued-on-codeq).
- **Idempotent publishing.** The codeQ task ID of an invocation is its `request_id`, so a publish that is repeated after a network error does not create a second invocation.
- **Retries use deliveries.** A failed attempt that the retry policy repeats returns the message to codeQ with the wait of the policy, and codeQ, not an invoker, holds it meanwhile. codeQ counts waits in whole seconds, with a minimum of one. See [Retries and dead letters](Managing-Functions-Retries).
- **Failures that are not the function's stay local.** A message that could not be handled because the storage or codeQ did not answer goes back to its queue, and the consumer continues with the next one. It waits 1 s, 4 s, 16 s and so on, up to five minutes. Such deliveries do not count as attempts of the retry policy. codeQ dead-letters a platform message after twenty deliveries, which leaves room for the attempts of a retry policy, at most ten, and for an outage of the storage of half an hour or more. Messages on a tenant's queue follow codeQ's `maxAttemptsDefault`, five deliveries unless codeQ is set otherwise or the producer of the task says so, and that bounds the retries of a subscription as well.
- **Work without room goes back, and uses no delivery.** Work from the installation's queues (`cs.invoke`, `cs.schedule`) that finds no room — its tenant runs its share of the invoker, or its function runs `max_concurrency` times — goes back to the queue at once for a wait that grows from about a second, doubling every time the work goes back, up to five minutes, and the consumer takes the next message, of any tenant. Nothing ran, so this is neither an attempt of the retry policy nor a delivery: Sous gives the task back with codeQ's `defer`, and the task comes again with the number of the delivery it had. codeQ lets a task come back this way a thousand times (`maxDeferralsDefault`), which with these waits is more than three days of waiting for room; after that it counts each return as a delivery, and the invoker logs it. Work from a subscription waits for room in the subscription's own consumer instead, holding no place in the invoker: that consumer has no other work to take, and the message runs within a second of the room it waits for.
- **Callers that wait are not queued.** A synchronous call or a Cadence activity never reaches codeQ. A message for such a caller that an earlier version of Sous left on `cs.invoke` is answered as failed without running the function, because its caller gave up long ago; see [Migrations](Operators-Migrations).
- **Outages are waited out.** When codeQ is down, consumers retry with increasing pauses of up to ten seconds, publishing fails with `503 CS_CODEQ_UNAVAILABLE`, and everything resumes without a restart.
- **Stopping finishes the message in hand.** When the server is asked to stop, its consumers take no new messages and the one in hand runs to its end and is settled.

A consumer that waits for work has a request open with codeQ, which answers it as soon as a task arrives, so an idle queue adds no wait of its own before queued work starts. Each waiting consumer asks again every two seconds. Synchronous invocations do not pass through codeQ at all.

## Capacity

The number of queued invocations one invoker process takes at a time is `cs_invoker_pool.workers.threads`. Each thread keeps one request to codeQ open while it waits. The ticks of schedules have consumers of their own, at most four per process, and every enabled subscription has, in each invoker process, one consumer, or as many as its `max_concurrency` when it is unordered. Queued work shares the limit `cs_invoker_pool.workers.max_inflight` with the synchronous invocations; it waits for a place in the invoker instead of being refused. It does not wait for its tenant's share or its function's `max_concurrency`: without room there, it goes back to the queue, or waits in a subscription's own consumer, so that the consumers keep serving the other tenants. Add invoker processes to drain the queues faster; there is nothing to configure in codeQ when their number changes.

codeQ v0.6 keeps finished tasks, the dead letters among them, with payload and result, for about a day. Size its disk for that, and treat it as a place where the bodies of requests are stored. It refuses new tasks while its data volume is more than four fifths full (`storage.admissionMaxUsedFraction`); publishing then fails with `503 CS_CODEQ_UNAVAILABLE` until there is room, and the work already queued goes on.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `/readyz` answers `CS_CODEQ_UNAVAILABLE` and names `allowProducerAsWorker` | codeQ accepts the token to publish but not to consume; its own words, such as `the token has no eventTypes`, are in the message. On codeQ v0.6, set the option. codeQ v0.7.0 and later have no such option and cannot be used yet: see [Which codeQ](#which-codeq). |
| `/readyz` answers `CS_CODEQ_NOT_CONNECTED` | Tikti refused the platform's key: wrong, expired or revoked. |
| `/readyz` answers `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong. |
| A function fails with `CS_CODEQ_NOT_CONNECTED` | The tenant has no `codeq/credential` secret, or stored a key of another tenant. |
| Creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and names `codeq:schedules:manage` | The installation's key has neither that scope nor `codeq:admin`. Create a client and a key that have it. |
| An asynchronous invocation or a function's publish fails with `500 CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: the request body is over the limit` | The event or the payload is larger than codeQ's `limits.maxBodyBytes`. Raise the limit on codeQ, or send less. |
| A function's publish fails with `CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: invalid 'command'` | codeQ takes new tasks only under a topic of 1 to 200 characters from `A-Z a-z 0-9 . _ : @ + -` that starts with a letter or a digit. |
| The invoker logs `cannot settle task ...: codeQ cannot take a task back uncounted, as it does from v0.6.0 on` | codeQ is older than v0.6.0. Work without room then stays leased until its lease runs out. Upgrade codeQ. |
| The invoker logs that a task `went back for want of room more often than codeQ lets it go uncounted` | The task waited for room through all the returns codeQ allows it, a thousand unless `maxDeferralsDefault` or the task says otherwise. Each further return counts as a delivery, and after the last one the task is a dead letter. Give its tenant or its function more room. |
| Creating a schedule fails with `400 CS_VALIDATION_FAILED` and codeQ's message | codeQ refused the rule. It does not accept `7` for Sunday, for example; use `0`. |
| A subscription never fires | Check that it is enabled: `GET .../subscriptions/{name}` answers `"enabled": false` after `:disable`, and a change waits for the invoker's next refresh. Subscriptions are consumed by the invoker. Look for `cannot consume topic` in the log of the process that has the `invoker` role; it is written once per cause. Without it, check the filter: a message that does not match is answered `{"skipped":"filter"}` and the function does not run. |
| The same task is logged as `returned to the queue` several times | Its handling keeps failing for a reason that is not the function's, such as storage that does not answer. After the last delivery it is in codeQ's dead-letter queue of that topic. |

## Local development

`make stack-up` builds the pinned Tikti and codeQ from source, runs them, and creates a platform tenant and two development tenants with their credentials. The platform's key is created with `codeq:schedules:manage`, and a second key of the platform's tenant with `codeq:admin`, which the tests use as an operator's and as the key of an installation that still has that scope. A local stack that was created before Sous moved to codeQ v0.6 has a client that allows neither key, and needs `make stack-reset` followed by `make stack-up`. `make stack-config` prints the path of a Sous configuration that uses them, and `make test-stack` runs the tests of this integration against them:

- `internal/plugins/messaging/codeq` drives the codeQ driver directly: publishing and consuming, isolation of the tenants' queues, redelivery, leases and their renewal, how codeQ counts deliveries (`TestStackAttemptsCountDeliveries`) and the returns it does not count (`TestStackAMessageGivenBackForWantOfRoomUsesNoDelivery`), what the installation's key may and may not do (`TestStackTheInstallationsKeyIsNoAdministrator`), and the schedules' rules and ticks.
- `test/stack` runs the real `cs-server` against the stack. `TestASubscriptionFollowsItsChangesOnTheRealQueue` has a function publish to a topic and a subscription run another function for each message, then moves the subscription to a third function, disables it so that no more runs happen while the message waits, and enables it again. `TestAFunctionAnswersTheTaskOfAnotherProducer` puts a task on the tenant's queue with codeQ's own API and reads the function's result back from codeQ. `TestQueuedWorkWithoutRoomDoesNotUseUpADelivery` queues two invocations of a function that runs one at a time and reads from codeQ that the one that went back was delivered once, and `TestARequeuedDeadLetterIsAnsweredFromItsRecord` requeues the dead letter of a failed invocation on codeQ and checks that the function does not run again. `TestAsynchronousWorkSurvivesKilledServices` covers asynchronous invocations, a message from one function to another and a schedule while the services are killed, `TestAScheduleTicksAcrossARestart` the ticks of the time Sous was down, and `TestAScheduleFollowsItsUpdateOnTheRealQueue` a schedule that a `PUT` moves to another rule and another function.

The token of the development user carries every action that the stack lists in `hack/stack/stack.sh`. Tikti takes them when the stack is created, so after an action is added, such as `cs:subscription:update` or `cs:schedule:update`, an existing stack needs `make stack-reset` and `make stack-up`.
