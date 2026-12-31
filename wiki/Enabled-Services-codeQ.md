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

Sous talks to codeQ with codeQ's own Go clients: `pkg/producerclient` creates the tasks, `pkg/workerclient` works on them, and `pkg/adminclient` keeps the schedules and asks codeQ who the installation is, which is what `/readyz` goes by. Sous needs the codeQ these clients are of: the version of `github.com/osvaldoandrade/codeq` in `go.mod`, which `hack/stack/versions.env` repeats as `CODEQ_REF` for the stacks to build. A test keeps the two the same (see [Which codeQ](#which-codeq)). codeQ has to trust the same Tikti as Sous:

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
limits:
  maxBodyBytes: 34603008
```

Do not set `allowProducerAsWorker`. codeQ removed it in v0.7.0 and does not start with a configuration that has it. It let every token that creates tasks work on them too, which is how Sous consumed on codeQ v0.6.

`workerStreamAddr` and `producerStreamAddr` open codeQ's gRPC streams. Sous uses them when its own configuration names them (`plugins.messaging.codeq.worker_stream_addr` and `producer_stream_addr`): its consumers take their tasks from the worker stream, and the tasks of the installation's queues are created over the producer stream. Without them the clients do the same work over the HTTP API at `base_url`. What functions publish to the topics of their tenant always goes over the HTTP API, so that a tenant costs no connection of its own. The streams are encrypted when `base_url` is an `https` URL, with the certificate authorities of the system, and in plaintext otherwise.

`limits.maxBodyBytes` is the largest body codeQ takes for a task or for its result, 1 MiB unless it is set. The event of an asynchronous invocation, the payload a function publishes and the result of a function all travel in such a body, so set it to the largest of them your tenants send, and a little more for what Sous writes around it. The value above covers the 32 MiB that the control plane reads of a request. A codeQ cluster (Raft) takes at most 16 MiB. A task over the limit is refused with `payload_too_large`: the invocation or the publish fails with `500 CS_CODEQ_PUBLISH_FAILED` and codeQ's words. Keep the limit above `cs_invoker_pool.limits.max_result_bytes` and `max_error_bytes` together as well, as it is with their defaults: codeQ does not store a result that is larger.

Set `fsyncOnCommit` if an accepted invocation must survive a machine crash. codeQ takes its storage settings as the key `persistenceConfig` of its file, or as JSON in a variable:

```bash
PERSISTENCE_CONFIG='{"path":"/var/lib/codeq/data","fsyncOnCommit":true}'
```

`env: prod` matters: codeQ then does not start without the issuer and the audience it checks tokens against. Leave `devAllowRoleHeader` unset: with it, a request whose token names no role takes one from a header.

codeQ does not start with a configuration it does not fully understand, such as a misspelled key or a setting that a release removed. `codeq-server --validate` checks a file and the environment without starting anything.

### Which codeQ

| codeQ | Sous |
| --- | --- |
| The version in `go.mod` | Supported. It is the one Sous is built with and tested on, and the one the stacks of this repository run. |
| An older one, v0.6 included | Not supported. codeQ's clients talk to a server of their own release and have no way around what an older one lacks. A codeQ from v0.7.0 up to the release candidates before the version in `go.mod` also refuses the consumers of Sous: it lets a token work on tasks only when the token has the claim `eventTypes`, which the token of an API key does not have. |

`TestTheStacksBuildTheCodeQOfTheClients` in `internal/plugins/messaging/codeq` holds `CODEQ_REF` of `hack/stack/versions.env` to the version in `go.mod`: a tag as it is, a commit whole.

## Creating the credentials

Sous authenticates with Tikti API keys (the OAuth 2.0 `client_credentials` grant). Tikti needs `iam.apiKeys.enabled: true`. With the token of one key Sous creates the tasks of an owner's queues, works on them and, for the installation, keeps the schedules.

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

The four scopes are what Sous does as a worker: it claims tasks, renews their leases, gives them back (`codeq:nack` opens both the return that counts as a delivery and `defer`, which does not) and answers them. Creating a task needs no scope.

### What the scopes open

codeQ lets a token that names a worker scope work on tasks. Which tasks, the claim `eventTypes` of the token says, when the token has it: the commands it lists and no other. The token of a Tikti API key has no such claim, so it may claim any command of its tenant that is not reserved, and names the commands in each claim. Sous does: a consumer claims the one topic it consumes.

Three things follow for the keys:

- **A key without the worker scopes creates tasks and does not consume.** codeQ answers its consumer `403 forbidden`, and the invoker logs `cannot consume topic ... retrying:` with codeQ's words, `the token has no worker scope`, once for each cause. The publishes of the tenant's functions go on, and the messages wait on the topic.
- **`codeq:admin` does not stand in for a worker scope.** It includes the schedules, and a key that has it alone keeps them, but its token works on no task: the key has to name the worker scopes.
- **codeQ reserves the commands that start with `cf-`.** A token without `eventTypes` does not claim them, so a subscription to a topic of such a name is not consumed, with the same line in the log.

### The platform's key

The platform's key needs one scope more, `codeq:schedules:manage`, in the client's `defaultScopes` and in the key's `scopes`:

```bash
SCOPES='["codeq:claim","codeq:heartbeat","codeq:nack","codeq:result","codeq:schedules:manage"]'
```

Sous keeps the schedules of all tenants on its own queues. The scope opens the schedules of the key's tenant, and no other route that codeQ leaves to administrators: the key cannot list queues, requeue or delete tasks, or change topics. Without the scope, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names it. The tenants' own keys do not need it.

A key that was issued with `codeq:admin` besides the worker scopes, as Sous asked for before codeQ had a scope for schedules alone, keeps working: `codeq:admin` includes the schedules, and the worker scopes are named. It also opens every other administrative route of the installation's tenant, so replace it when you can. Tikti keeps a client as it was created and caps the scopes of a key at those of its client, so a client created with `codeq:admin` and without `codeq:schedules:manage` cannot issue the narrower key; until Tikti can change a client, such an installation keeps the key it has. A key issued with `codeq:abandon`, which Sous no longer asks for because it never abandons a task, keeps working too.

### Where each key goes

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
      worker_stream_addr: codeq.example.com:9091
      producer_stream_addr: codeq.example.com:9092
      credential_file: /run/secrets/codeq
```

[Configuration Reference](Operators-Configuration-Reference) lists every field.

## Schedules

Sous has no scheduler of its own. The ticks of a schedule are produced by codeQ's cron, which Sous manages with codeQ's admin client (`PUT`, `GET` and `DELETE` on `/v1/codeq/admin/schedules`), with the installation's credential and on the installation's tenant.

- Creating a schedule in Sous first registers its rule on codeQ and then stores the record. A rule that codeQ refuses is answered `400 CS_VALIDATION_FAILED` and nothing is stored. Updating a schedule does the same with the new rule, which replaces the old one on codeQ: when the rule changed, the next tick comes at the first slot of the new rule, and when it did not, the next tick stays where it was. Deleting a schedule removes the record and then the rule.
- An interval schedule becomes the rule `@every <n>s`. A cron schedule passes its five-field expression and its timezone through.
- The name of a rule on codeQ is `cs-` followed by a digest of the tenant, the namespace and the schedule's name. Rules with other names are not Sous's and are left alone.
- At every slot codeQ puts one message on `cs.schedule`. The message names the schedule and nothing else; the invoker reads the schedule's record when it takes the tick, so a schedule that changed in between runs as it is now.
- The control plane compares the rules on codeQ with the schedule records once a minute. It creates or corrects the rule of every record and removes the rules that have no record. A rule that is registered with other deliveries for its ticks than the 20 of now counts as one to correct. This is also what gives the schedules of an installation that had the old scheduler their rules on codeQ.

Ticks produced while Sous is down wait on the queue and run when it is back. [Schedule](Event-Sources-Schedule) describes what this means for a function.

## Subscriptions

A subscription makes a function the worker of a topic on the tenant's own queues. The control plane only stores it; the invoker does the work with codeQ, with the tenant's key:

- Every invoker process lists the subscriptions when it starts and then every `cs_control.subscriptions.refresh_seconds` (10 seconds by default), and runs a consumer for each enabled one. A consumer claims the tasks of the topic like any codeQ worker, runs the function for each, and answers the task with the function's outcome, which is what the producer of the task reads back.
- What is done to a subscription through the API reaches codeQ at the next refresh. A changed topic, filter, mode, function or concurrency restarts the consumer with the new settings; `:disable` and a delete stop it; `:enable` starts it again. A consumer that stops takes no more tasks. A task that codeQ had already handed it, and that no handler had begun, goes back without a delivery counted, and the task in hand is answered first, so the old and the new consumer never hold tasks of the topic at once.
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
- **Work without room goes back, and uses no delivery.** Queued work that finds no room — the invoker runs as many functions as `cs_invoker_pool.workers.max_inflight` allows, its tenant runs its share of the invoker, or its function runs `max_concurrency` times — goes back to its queue at once for a wait that grows from about a second, doubling every time the work goes back, up to five minutes, and the consumer takes the next message. That holds for the installation's queues (`cs.invoke`, `cs.schedule`) and for the topic of a subscription alike. Nothing ran, so this is neither an attempt of the retry policy nor a delivery: Sous gives the task back with codeQ's `defer`, and the task comes again with the number of the delivery it had. codeQ lets a task come back this way a thousand times (`maxDeferralsDefault`), which with these waits is more than three days of waiting for room; after that it counts each return as a delivery. For a subscription this means that a later message of the topic can run before one that went back, and that the message runs when its wait is over, not within a second of the room it waited for. No consumer waits for room with a task in hand: the task that goes back is free for an invoker that has room, and codeQ holds it meanwhile, not a lease. At a full invoker the consumers therefore give back every task they are handed, each for its own wait, and a place that comes free goes to whoever asks next, a caller that waits or a task that comes again.
- **A task that is no message of Sous fails at once.** A task on `cs.invoke` or `cs.schedule` that does not carry the envelope Sous writes, or an invocation that cannot be read, is answered as failed without being delivered again: no delivery can make sense of it.
- **Callers that wait are not queued.** A synchronous call or a Cadence activity never reaches codeQ. A message for such a caller that an earlier version of Sous left on `cs.invoke` is answered as failed without running the function, because its caller gave up long ago; see [Migrations](Operators-Migrations).
- **Outages are waited out.** When codeQ does not answer, the consumers go on trying, with pauses that grow up to five seconds, and the log says when that begins (`workerclient: no tasks can be claimed, the worker keeps trying`) and when it is over (`workerclient: tasks can be claimed again`). The handlers that run go on, and their answers reach codeQ when it is back. A publish is tried again for up to fifteen seconds and then fails with `503 CS_CODEQ_UNAVAILABLE`. Everything resumes without a restart. These lines of codeQ's clients are in the log under the service `codeq`.
- **Stopping finishes the message in hand.** When the server is asked to stop, its consumers take no new messages, the messages that codeQ had handed them and that no handler had begun go back without a delivery counted, and the ones in hand run to their end and are answered.

A consumer that waits for work is told of a task as soon as there is one: over the worker stream codeQ sends it, and over the HTTP API codeQ holds the consumer's request open until then. So an idle queue adds no wait of its own before queued work starts. Synchronous invocations do not pass through codeQ at all.

## Capacity

The number of queued invocations one invoker process takes at a time is `cs_invoker_pool.workers.threads`. They are the handlers of one consumer of `cs.invoke`, which holds one connection to codeQ's worker stream however many they are; without the stream, each handler that is free keeps one request to codeQ open. The ticks of schedules have a consumer of their own, with at most four handlers per process, and every enabled subscription has, in each invoker process, a consumer with one handler, or with as many as its `max_concurrency` when it is unordered. Queued work shares the limit `cs_invoker_pool.workers.max_inflight` with the synchronous invocations. It waits for no place, in the invoker, in its tenant's share or under its function's `max_concurrency`: without room, it goes back to its queue, so that the consumers keep serving the other work and hold no task they cannot run. Add invoker processes to drain the queues faster; there is nothing to configure in codeQ when their number changes.

codeQ keeps a finished task, with payload and result, for a day, and a dead letter for fourteen days, unless the policy of its topic says otherwise. Size its disk for that, and treat it as a place where the bodies of requests are stored. It refuses new tasks while its data volume is more than four fifths full (`storage.admissionMaxUsedFraction`); publishing then fails with `503 CS_CODEQ_UNAVAILABLE` until there is room, and the work already queued goes on.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| The invoker logs `cannot consume topic ... retrying:` with `forbidden` and codeQ's words, and the queued work of that topic does not run | The key of the topic's owner names no worker scope: the installation's key for `cs.invoke` and `cs.schedule`, the tenant's for the topic of a subscription. Issue a key with `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`; `codeq:admin` does not stand in for them. Or the topic starts with `cf-`, which codeQ reserves: no subscription consumes it. Or codeQ is older than the version in `go.mod` and asks for `eventTypes`. See [What the scopes open](#what-the-scopes-open). |
| `/readyz` answers `CS_CODEQ_UNAVAILABLE` and says that codeQ does not accept the installation's credential | codeQ does not trust the Tikti that issued the token of the platform's key, or checks another audience than the key's (`identityIssuer`, `identityAudience`). |
| codeQ does not start and names `allowProducerAsWorker` | The setting was removed in v0.7.0. Delete the line. |
| `/readyz` answers `CS_CODEQ_NOT_CONNECTED` | Tikti refused the platform's key: wrong, expired or revoked. |
| `/readyz` answers `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong. |
| A function fails with `CS_CODEQ_NOT_CONNECTED` | The tenant has no `codeq/credential` secret, or stored a key of another tenant. |
| Creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and names `codeq:schedules:manage` | The installation's key has neither that scope nor `codeq:admin`. Create a client and a key that have it. |
| An asynchronous invocation or a function's publish fails with `500 CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: the request body is over the limit` | The event or the payload is larger than codeQ's `limits.maxBodyBytes`. Raise the limit on codeQ, or send less. |
| A function's publish fails with `CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: invalid 'command'` | codeQ takes new tasks only under a topic of 1 to 200 characters from `A-Z a-z 0-9 . _ : @ + -` that starts with a letter or a digit. |
| A message that waited for room for days is among the dead letters | It went back more often than codeQ lets a task go uncounted, a thousand times unless `maxDeferralsDefault` or the task says otherwise. Each further return counted as a delivery. Give its tenant or its function more room. |
| Creating a schedule fails with `400 CS_VALIDATION_FAILED` and codeQ's message | codeQ refused the rule, and its message says why: for a rule with six fields, for example, `invalid cron: expected exactly 5 fields, found 6`. |
| A subscription never fires | Subscriptions are consumed by the invoker. Look for `cannot consume topic` in the log of the process that has the `invoker` role; it is written once per cause, and the first row of this table has what it means. Otherwise check that the subscription is enabled: `GET .../subscriptions/{name}` answers `"enabled": false` after `:disable`, and a change waits for the invoker's next refresh. Then check the filter: a message that does not match is answered `{"skipped":"filter"}` and the function does not run. |
| The same task is logged as `returned to the queue` several times | Its handling keeps failing for a reason that is not the function's, such as storage that does not answer. After the last delivery it is in codeQ's dead-letter queue of that topic. |

## Local development

`make stack-up` builds the pinned Tikti and the codeQ of `go.mod` from source, runs them, and creates a platform tenant and two development tenants with their credentials. codeQ is built from the commit that `hack/stack/versions.env` names, answers `GET /version` with it, and runs with both streams, on the ports 18085 (workers) and 18086 (producers) unless `SOUS_STACK_CODEQ_WORKER_PORT` and `SOUS_STACK_CODEQ_PRODUCER_PORT` say otherwise. Every key is created with the four worker scopes. The platform's also has `codeq:schedules:manage`, and a second key of the platform's tenant has `codeq:admin` in its place, which the tests use as an operator's and as the key of an installation that still has that scope. A local stack that was created before Sous moved to codeQ's Go clients needs `make stack-reset` followed by `make stack-up`: the codeQ it builds now does not take the data of the one before. `make stack-config` prints the path of a Sous configuration that uses all of it.

The tests of this integration:

- `internal/plugins/messaging/codeq` tests the driver against a codeQ that runs in the process of the test, the server of the module that `go.mod` names, and against an identity provider that issues tokens for API keys as Tikti does. `make test` runs them. The tokens of that identity provider are those of API keys, with the worker scopes and without `eventTypes`: publishing and consuming over the streams and over the HTTP API alone (`TestAMessageIsPublishedConsumedAndAnswered`), how codeQ counts deliveries and the returns it does not count (`TestOutcomeDecidesWhatBecomesOfTheTask`), the isolation of the tenants' queues (`TestTenantsStayApart`, `TestTenantQueuesFailClosed`), a consumer that stops (`TestStoppingAConsumerLetsTheTaskInHandFinish`), and the schedules' rules and ticks (`TestSchedules`). `TestCodeQRefusesAConsumerWhoseKeyHasNoWorkerScope` gives a consumer the token of a key without the worker scopes, and shows the refusal. With `make test-stack`, `TestTheTokensOfTheAPIKeysOpenCodeQForAProducer` runs the driver against the stack: what the tokens that the real Tikti gives the stack's keys open on the real codeQ for a producer.
- `test/stack` runs the real `cs-server` against the stack, with `make test-stack`. `TestASubscriptionFollowsItsChangesOnTheRealQueue` has a function publish to a topic and a subscription run another function for each message, then moves the subscription to a third function, disables it so that no more runs happen while the message waits, and enables it again. `TestAFunctionAnswersTheTaskOfAnotherProducer` puts a task on the tenant's queue with codeQ's own API and reads the function's result back from codeQ. `TestQueuedWorkWithoutRoomDoesNotUseUpADelivery` queues two invocations of a function that runs one at a time and reads from codeQ that the one that went back was delivered once, and `TestARequeuedDeadLetterIsAnsweredFromItsRecord` requeues the dead letter of a failed invocation on codeQ and checks that the function does not run again. `TestAsynchronousWorkSurvivesKilledServices` covers asynchronous invocations, a message from one function to another and a schedule while the services are killed, `TestAScheduleTicksAcrossARestart` the ticks of the time Sous was down, and `TestAScheduleFollowsItsUpdateOnTheRealQueue` a schedule that a `PUT` moves to another rule and another function.

The token of the development user carries every action that the stack lists in `hack/stack/stack.sh`. Tikti takes them when the stack is created, so after an action is added, such as `cs:subscription:update` or `cs:schedule:update`, an existing stack needs `make stack-reset` and `make stack-up`.
