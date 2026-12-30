# Enabled Services: codeQ

[codeQ](https://github.com/osvaldoandrade/codeq) is the task queue behind everything asynchronous in Sous: invocations that nobody waits for, the ticks of schedules, messages that functions publish, and the subscriptions that turn messages into invocations. An invocation whose caller waits (the HTTP gateway, a synchronous API call, a Cadence activity) does not pass through codeQ: it goes straight to an invoker. `/readyz` of the control plane and of the Cadence poller fails while codeQ is unreachable or refuses the installation's credential. That of the gateway and of the invoker does not: the calls whose callers wait go on while codeQ is down, and only what needs the queue fails, each call with its own error.

This page is for the operator who connects the two. [codeQ Topics](Event-Sources-codeQ-Topics) describes the messages.

## Two kinds of queue

codeQ takes the tenant of a request only from its access token. Sous uses that to keep two kinds of queue apart:

| Queue | Whose credentials reach it | What it carries |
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

The platform queues live in a Tikti tenant reserved for the installation, for example `sous-platform`. **Nobody may belong to that tenant but the account of the installation's own consumers.** Whoever can write to `cs.invoke` can ask Sous to run any function of any tenant, and whoever can work on it reads the events of all of them. A token of the installation's key is also how the processes of one installation recognize each other when the invoker runs apart from the other roles (see [Tikti IAM](Enabled-Services-Tikti-IAM)).

The tenant queues are the tenant's regular codeQ queues. Its own services can produce to and consume from the same topics with their own credentials. No call in Sous can cross from one kind to the other: a topic that starts with `cs.` is refused to functions and to subscriptions, and a tenant without credentials gets `CS_CODEQ_NOT_CONNECTED`, never the installation's access.

## Setting up codeQ

Sous talks to codeQ with codeQ's own Go clients: `pkg/producerclient` creates the tasks, `pkg/workerclient` works on them, and `pkg/adminclient` keeps the schedules and asks codeQ who the installation is, which is what `/readyz` goes by. Sous needs the codeQ these clients are of: the version of `github.com/osvaldoandrade/codeq` in `go.mod`, which `hack/stack/versions.env` repeats as `CODEQ_REF` for the stacks to build. A test keeps the two the same (see [Which codeQ](#which-codeq)).

codeQ has to trust the same Tikti as Sous, for the tokens of its producers and for those of its workers:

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

The two audiences are two kinds of token. A token of `codeq-producer` creates tasks and, with the scope for it, keeps schedules. A token of `codeq-worker` works on tasks, and only on those of the commands it lists in its claim `eventTypes`. Sous has a credential for each (see [Creating the credentials](#creating-the-credentials)).

Do not set `allowProducerAsWorker`. codeQ removed it in v0.7.0 and does not start with a configuration that has it. It let every token that creates tasks work on them too, which is how Sous consumed until now.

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
| An older one | Not supported. codeQ's clients talk to a server of their own release and have no way around what an older one lacks. Before v0.7.0 codeQ also needed `allowProducerAsWorker` for Sous to consume, and before v0.6.0 it counted deliveries differently. |

Upgrade codeQ first, following its `UPGRADING.md`, and then Sous. [Migrations](Operators-Migrations) has the steps.

## Creating the credentials

Sous reaches codeQ with two kinds of token, because codeQ asks different things of a token that creates tasks and of one that works on them, and Tikti has a different way to each:

| Credential | What it is | What its token does |
| --- | --- | --- |
| The API key | A Tikti API key (the OAuth 2.0 `client_credentials` grant) for the audience `codeq-producer` | Creates tasks. The installation's also keeps the schedules, and is how the processes of the installation recognize each other. |
| The account of the consumers | The e-mail address and the password of an account in Tikti, exchanged for a token of the audience `codeq-worker` | Works on tasks: claims them, renews their leases, gives them back and answers them. |

The installation has both, for its own tenant. A tenant has the key if its functions publish, the account if it has subscriptions, and neither if it does neither: its functions can still be invoked.

### The API key

Tikti needs `iam.apiKeys.enabled: true`. Each tenant, the platform's included, needs a client for the audience `codeq-producer` and a key for it. The caller must be an administrator of that tenant (`code-admin:identity:write`). For a tenant that runs functions:

```bash
BASE=https://tikti.example.com/v1/admin/tenants/$TENANT
SCOPES='["codeq:queues:read"]'

curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"clientId\":\"codeq-producer\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\"],\"defaultScopes\":$SCOPES}"

curl -X POST "$BASE/api-keys" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"sous\",\"audience\":\"codeq-producer\",\"scopes\":$SCOPES,\"ttlDays\":90}"
```

The second answer carries the key in `credential`, once. Do not add the scope `codeq:publish`: codeQ reserves it for workload-bound tokens and refuses any other token that has it.

Creating a task needs no scope, and Tikti issues no token without one. So a tenant's key has one scope of its client, whichever: `codeq:queues:read` lets its token read the queues of its tenant and nothing more, and is what the local stack gives it. A key that was issued with the worker scopes `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`, as Sous asked for until now, keeps working as it is. Its token no longer works on tasks, whatever its scopes: it lists no commands.

The platform's key needs the scope `codeq:schedules:manage`, in the client's `defaultScopes` and in the key's `scopes`:

```bash
SCOPES='["codeq:schedules:manage"]'
```

Sous keeps the schedules of all tenants on its own queues. The scope opens the schedules of the key's tenant, and no other route that codeQ leaves to administrators: the key cannot list queues, requeue or delete tasks, or change topics. Without the scope, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names it. The tenants' own keys do not need it.

A key that was issued with `codeq:admin`, as Sous asked for before codeQ had a scope for schedules alone, keeps working: `codeq:admin` includes the schedules. It also opens every other administrative route of the installation's tenant, so replace it when you can. Tikti keeps a client as it was created and caps the scopes of a key at those of its client, so a client created with `codeq:admin` and without `codeq:schedules:manage` cannot issue the narrower key; until Tikti can change a client, such an installation keeps the key it has.

Where each key goes:

- **The platform's key** goes to the Sous configuration, as `plugins.messaging.codeq.credential_file` or the variable `CS_CODEQ_CREDENTIAL`. Every process of the installation has it.
- **A tenant's key** goes to that tenant's secret `codeq/credential`. With the Vault driver that is `{kv_mount}/data/sous/{tenant}/codeq/credential`. Sous checks that the key really belongs to the tenant before using it.

To rotate a key, call Tikti's `rotate` on it and store the new value. The old one keeps working during Tikti's overlap period. A tenant's key is read again when its access token is renewed, about every eight minutes with Tikti's defaults; the platform's key is read at start.

### The account of the consumers

codeQ lets a token claim, renew, return or answer a task only when the token lists the command of the task in its claim `eventTypes`, and has done so since v0.7.0. Tikti writes that claim only into the token it exchanges for the sign-in of an account. The token of an API key carries none, and Tikti issues no API key for the audience `codeq-worker`. So a consumer of Sous gets its token as an account does:

1. It signs the account in: `POST <accounts>/signInWithPassword`, with the e-mail address and the password of the account, and the API key of the Tikti installation in the header `X-API-Key`.
2. It exchanges the sign-in: `POST <accounts>/token/exchange`, for the audience `codeq-worker`, the tenant, the scopes `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`, and as `eventTypes` the topics that the process consumes for that tenant.

`<accounts>` is `plugins.messaging.codeq.worker.accounts_url`, which is `<plugins.authn.tikti.issuer_url>/v1/accounts` unless it is set. The four scopes are what a consumer does: it claims tasks, renews their leases, gives them back (`codeq:nack` opens both the return that counts as a delivery and `defer`, which does not) and answers them.

Each tenant that has subscriptions, and the platform's tenant, needs three things in Tikti:

- **A client `codeq-worker`** whose `defaultScopes` include the four scopes. Tikti refuses the exchange with `invalid audience` in a tenant without it:

  ```bash
  curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
    -H 'Content-Type: application/json' \
    -d '{"clientId":"codeq-worker","type":"SERVICE","allowedGrantTypes":["token_exchange"],"defaultScopes":["codeq:claim","codeq:heartbeat","codeq:nack","codeq:result"]}'
  ```

- **An account of the tenant** that signs in with a password, and whose role in Tikti allows the four scopes. Make an account for this and for nothing else: whoever holds its password signs in as it. An account that needs a second factor, or that signs in through SAML or OIDC only, cannot be used.
- **The API key of the Tikti installation**, the one Tikti is configured with (`apiKey`). Tikti asks it of every sign-in and of every exchange. It is one key for the whole Tikti, not a key of a tenant.

Where they go:

- **The platform's account** goes to the Sous configuration, as `address:password`, in `plugins.messaging.codeq.worker.account_file` or the variable `CS_CODEQ_WORKER_ACCOUNT`. It has to be an account of the tenant of the platform's key: its consumers work on the queues that the key creates tasks on.
- **The API key of the Tikti installation** goes to `plugins.authn.tikti.api_key_file` or the variable `CS_TIKTI_API_KEY`.
- **A tenant's account** goes to that tenant's secret `codeq/worker`, as `address:password`. With the Vault driver that is `{kv_mount}/data/sous/{tenant}/codeq/worker`. Sous checks that the token of the account is of the tenant before using it: a token of another tenant is not used, and the subscription consumes nothing (`CS_CODEQ_NOT_CONNECTED` in the log).

Only a process with the `invoker` role consumes, so only it needs the platform's account and the API key of the Tikti installation, and it does not start without them. The control plane, the gateway and the Cadence poller start without, and are better off not holding them.

The two files are read again at every sign-in, and so is a tenant's secret, so a changed password is picked up within the hour without a restart. A value given directly, or through a variable, is read at start.

### What Tikti allows an account

Tikti's sign-in is made for people, and has their limits:

- five sign-ins a minute from one address of the network, and five a minute for one e-mail address;
- ten token exchanges a minute for one account;
- a sign-in lasts an hour, and a token no longer than the sign-in behind it has left.

An operator of Tikti can lower these limits and cannot raise them.

Sous keeps within them as far as it can. A process signs an account in once and uses that sign-in for the exchanges of its first half hour. The consumers of one owner share one token, which lists the topics of all of them; a topic that is added later, by a new subscription for example, takes one more exchange. The token is renewed before it ends, with a new sign-in. A process that meets a limit leaves Tikti alone for as long as Tikti asks, a minute, and its log says `Tikti allows no more sign-ins for now`. `/readyz` of the invoker stays 200 and says it too, in the line `queue consumers: not signed in:` with the reason, which becomes `queue consumers: signed in` once the consumers of the installation's queues have their token; a sign-in that Tikti refuses, a wrong password for example, is tried again after five minutes, because every such attempt counts towards the lock of the account.

What follows for an installation:

- An invoker that starts signs in the platform's account and one account for every tenant with an enabled subscription. With more than four such tenants, the consumers of the fifth and later ones start a minute later, five accounts a minute. The same happens every hour, spread out as the tokens were issued.
- Processes that reach Tikti from one address share the five sign-ins a minute of that address, and the invokers of an installation share the five a minute of the platform's account. Many invokers that start in the same minute do not all consume at once.
- Meanwhile nothing else waits: the invocations whose callers wait do not use codeQ, tasks are created with the tokens of the API keys, and the queued work of the consumers that have no token yet stays on its queue.

## Configuration

```yaml
plugins:
  authn:
    driver: tikti
    tikti:
      issuer_url: https://tikti.example.com
      audience: sous
      api_key_file: /run/secrets/tikti-api-key     # the invoker
  messaging:
    driver: codeq
    codeq:
      base_url: https://codeq.example.com
      worker_stream_addr: codeq.example.com:9091
      producer_stream_addr: codeq.example.com:9092
      credential_file: /run/secrets/codeq
      worker:
        account_file: /run/secrets/codeq-worker    # the invoker
```

[Configuration Reference](Operators-Configuration-Reference) lists every field.

## Schedules

Sous has no scheduler of its own. The ticks of a schedule are produced by codeQ's cron, which Sous manages with codeQ's admin client (`PUT`, `GET` and `DELETE` on `/v1/codeq/admin/schedules`), with the token of the installation's API key and on the installation's tenant.

- Creating a schedule in Sous first registers its rule on codeQ and then stores the record. A rule that codeQ refuses is answered `400 CS_VALIDATION_FAILED` and nothing is stored. Updating a schedule does the same with the new rule, which replaces the old one on codeQ: when the rule changed, the next tick comes at the first slot of the new rule, and when it did not, the next tick stays where it was. Deleting a schedule removes the record and then the rule.
- An interval schedule becomes the rule `@every <n>s`. A cron schedule passes its five-field expression and its timezone through.
- The name of a rule on codeQ is `cs-` followed by a digest of the tenant, the namespace and the schedule's name. Rules with other names are not Sous's and are left alone.
- At every slot codeQ puts one message on `cs.schedule`. The message names the schedule and nothing else; the invoker reads the schedule's record when it takes the tick, so a schedule that changed in between runs as it is now.
- The control plane compares the rules on codeQ with the schedule records once a minute. It creates or corrects the rule of every record and removes the rules that have no record. A rule that is registered with other deliveries for its ticks than the 20 of now counts as one to correct. This is also what gives the schedules of an installation that had the old scheduler their rules on codeQ.

Ticks produced while Sous is down wait on the queue and run when it is back. [Schedule](Event-Sources-Schedule) describes what this means for a function.

## Subscriptions

A subscription makes a function the worker of a topic on the tenant's own queues. The control plane only stores it; the invoker does the work with codeQ, with the token of the tenant's account:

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
- **Work without room goes back, and uses no delivery.** Queued work that finds no room — its tenant runs its share of the invoker, or its function runs `max_concurrency` times — goes back to its queue at once for a wait that grows from about a second, doubling every time the work goes back, up to five minutes, and the consumer takes the next message. That holds for the installation's queues (`cs.invoke`, `cs.schedule`) and for the topic of a subscription alike. Nothing ran, so this is neither an attempt of the retry policy nor a delivery: Sous gives the task back with codeQ's `defer`, and the task comes again with the number of the delivery it had. codeQ lets a task come back this way a thousand times (`maxDeferralsDefault`), which with these waits is more than three days of waiting for room; after that it counts each return as a delivery. A consumer never holds a message while it waits for room. For a subscription that means that a later message of the topic can run before one that went back, and that the message runs when its wait is over, not within a second of the room it waited for.
- **Callers that wait are not queued.** A synchronous call or a Cadence activity never reaches codeQ. A message for such a caller that an earlier version of Sous left on `cs.invoke` is answered as failed without running the function, because its caller gave up long ago; see [Migrations](Operators-Migrations).
- **Outages are waited out.** When codeQ does not answer, the consumers go on trying, with pauses that grow up to a few seconds, and the log says when that begins (`no tasks can be claimed`) and when it is over (`tasks can be claimed again`). The handlers that run go on, and their answers reach codeQ when it is back. A publish is tried again for up to fifteen seconds and then fails with `503 CS_CODEQ_UNAVAILABLE`. Everything resumes without a restart.
- **Stopping finishes the message in hand.** When the server is asked to stop, its consumers take no new messages, the messages that codeQ had handed them and that no handler had begun go back without a delivery counted, and the ones in hand run to their end and are answered.

A consumer that waits for work is told of a task as soon as there is one: over the worker stream codeQ sends it, and over the HTTP API codeQ holds the consumer's request open until then. So an idle queue adds no wait of its own before queued work starts. Synchronous invocations do not pass through codeQ at all.

## Capacity

The number of queued invocations one invoker process takes at a time is `cs_invoker_pool.workers.threads`. They are the handlers of one consumer of `cs.invoke`, which holds one connection to codeQ's worker stream however many they are; without the stream, each handler that is free keeps one request to codeQ open. The ticks of schedules have a consumer of their own, with at most four handlers per process, and every enabled subscription has, in each invoker process, a consumer with one handler, or with as many as its `max_concurrency` when it is unordered. Queued work shares the limit `cs_invoker_pool.workers.max_inflight` with the synchronous invocations; it waits for a place in the invoker instead of being refused. It does not wait for its tenant's share or its function's `max_concurrency`: without room there, it goes back to its queue, so that the consumers keep serving the other work. Add invoker processes to drain the queues faster; there is nothing to configure in codeQ when their number changes.

codeQ keeps a finished task, with payload and result, for a day, and a dead letter for fourteen days, unless the policy of its topic says otherwise. Size its disk for that, and treat it as a place where the bodies of requests are stored. It refuses new tasks while its data volume is more than four fifths full (`storage.admissionMaxUsedFraction`); publishing then fails with `503 CS_CODEQ_UNAVAILABLE` until there is room, and the work already queued goes on.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `/readyz` answers `CS_CODEQ_UNAVAILABLE` and says that codeQ does not accept the installation's credential | codeQ does not trust the Tikti that issued the token of the platform's key, or checks another audience than the key's (`identityIssuer`, `identityAudience`). |
| codeQ does not start and names `allowProducerAsWorker` | The setting was removed in v0.7.0. Delete the line; Sous no longer needs it. |
| A process with the `invoker` role does not start and names `plugins.messaging.codeq.worker.account` or `plugins.authn.tikti.api_key` | It has no account for its consumers, or no API key of the Tikti installation. See [The account of the consumers](#the-account-of-the-consumers). |
| The invoker logs `no tasks can be claimed` with `Tikti allows no more sign-ins for now`, and its `/readyz` says `queue consumers: not signed in` | Tikti's limit of sign-ins for an address or an account. The invoker waits a minute and signs in again; `tasks can be claimed again` follows. See [What Tikti allows an account](#what-tikti-allows-an-account). |
| The invoker logs `no tasks can be claimed` with `Tikti refused the codeQ worker account` | Tikti's reason is in the line: a wrong password, a tenant without the client `codeq-worker` (`invalid audience`), scopes that the account's role does not allow, or a wrong API key of the Tikti installation. The sign-in is tried again after five minutes. |
| The invoker logs `no tasks can be claimed` and that a worker account `belongs to another tenant` | The account in the tenant's secret `codeq/worker` is of another tenant, or the platform's account is not of the tenant of the platform's key. |
| The invoker logs `no tasks can be claimed` and that a tenant `has no codeQ worker account` | The tenant has a subscription and no secret `codeq/worker`. |
| `/readyz` answers `CS_CODEQ_NOT_CONNECTED` | Tikti refused the platform's key: wrong, expired or revoked. |
| `/readyz` answers `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong. |
| A function that publishes fails with `CS_CODEQ_NOT_CONNECTED` | The tenant has no `codeq/credential` secret, or stored a key of another tenant. |
| Creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and names `codeq:schedules:manage` | The installation's key has neither that scope nor `codeq:admin`. Create a client and a key that have it. |
| An asynchronous invocation or a function's publish fails with `500 CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: the request body is over the limit` | The event or the payload is larger than codeQ's `limits.maxBodyBytes`. Raise the limit on codeQ, or send less. |
| A function's publish fails with `CS_CODEQ_PUBLISH_FAILED` and `codeQ refused it: invalid 'command'` | codeQ takes new tasks only under a topic of 1 to 200 characters from `A-Z a-z 0-9 . _ : @ + -` that starts with a letter or a digit. |
| A message that waited for room for days is among the dead letters | It went back more often than codeQ lets a task go uncounted, a thousand times unless `maxDeferralsDefault` or the task says otherwise. Each further return counted as a delivery. Give its tenant or its function more room. |
| Creating a schedule fails with `400 CS_VALIDATION_FAILED` and codeQ's message | codeQ refused the rule. It does not accept `7` for Sunday, for example; use `0`. |
| A subscription never fires | Check that it is enabled: `GET .../subscriptions/{name}` answers `"enabled": false` after `:disable`, and a change waits for the invoker's next refresh. Subscriptions are consumed by the invoker. Look for `no tasks can be claimed` and `cannot consume topic` in the log of the process that has the `invoker` role: the first is written when the consumer gets no token or no answer, the second when codeQ refuses it, each once per cause. Without either, check the filter: a message that does not match is answered `{"skipped":"filter"}` and the function does not run. |
| The same task is logged as `returned to the queue` several times | Its handling keeps failing for a reason that is not the function's, such as storage that does not answer. After the last delivery it is in codeQ's dead-letter queue of that topic. |

## Local development

`make stack-up` builds the pinned Tikti and the codeQ of `go.mod` from source, runs them, and creates a platform tenant and two development tenants with their credentials. Each of the three gets its API key, the client `codeq-worker` and the account of its consumers, which is the user of the tenant that the stack has; the account is in the file `codeq-<tenant>.worker` of the stack. The platform's key is created with `codeq:schedules:manage`, and a second key of the platform's tenant with `codeq:admin`, which the tests use as an operator's. codeQ runs with both streams. A local stack that was created before Sous moved to codeQ's Go clients needs `make stack-reset` followed by `make stack-up`: the codeQ it builds now does not take the data of the one before, and Tikti cannot change the clients it has. `make stack-config` prints the path of a Sous configuration that uses all of it. The tests of this integration:

- `internal/plugins/messaging/codeq` tests the driver against a codeQ that runs in the process of the test, the server of the module that `go.mod` names, and against an identity provider that answers as Tikti does. `make test` runs them: publishing and consuming over the streams and over the HTTP API alone, the isolation of the tenants' queues, how codeQ counts deliveries and the returns it does not count (`TestOutcomeDecidesWhatBecomesOfTheTask`), the tokens of the consumers and what they list (`TestConsumersOfAnOwnerShareItsSignIn`), a consumer that stops, and the schedules' rules and ticks. `TestTheStacksBuildTheCodeQOfTheClients` holds `hack/stack/versions.env` to `go.mod`. `internal/tikti` tests the sign-in and the exchange against the answers of Tikti's accounts API.
- `test/stack` runs the real `cs-server` against the stack, with `make test-stack`. `TestASubscriptionFollowsItsChangesOnTheRealQueue` has a function publish to a topic and a subscription run another function for each message, then moves the subscription to a third function, disables it so that no more runs happen while the message waits, and enables it again. `TestAFunctionAnswersTheTaskOfAnotherProducer` puts a task on the tenant's queue with codeQ's own API and reads the function's result back from codeQ. `TestQueuedWorkWithoutRoomDoesNotUseUpADelivery` queues two invocations of a function that runs one at a time and reads from codeQ that the one that went back was delivered once, and `TestARequeuedDeadLetterIsAnsweredFromItsRecord` requeues the dead letter of a failed invocation on codeQ and checks that the function does not run again. `TestAsynchronousWorkSurvivesKilledServices` covers asynchronous invocations, a message from one function to another and a schedule while the services are killed, `TestAScheduleTicksAcrossARestart` the ticks of the time Sous was down, and `TestAScheduleFollowsItsUpdateOnTheRealQueue` a schedule that a `PUT` moves to another rule and another function. Every `cs-server` that these tests start signs its consumers in at the stack's Tikti, which takes five sign-ins a minute from one address. An installation that starts after five others gets its sign-in when the minute is over. So an installation of the tests waits for the line `queue consumers: signed in` of its invoker's `/readyz` before it queues its first invocation or creates its first schedule, a test gives the queued work of a consumer that starts later, that of a new subscription for example, a hundred seconds, and the suite takes about a quarter of an hour. The conformance suite of the SDKs waits for the same line before its scenarios begin.

The token of the development user carries every action that the stack lists in `hack/stack/stack.sh`. Tikti takes them when the stack is created, so after an action is added, such as `cs:subscription:update` or `cs:schedule:update`, an existing stack needs `make stack-reset` and `make stack-up`.
