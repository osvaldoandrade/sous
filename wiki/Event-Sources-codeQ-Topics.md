# Event Sources: codeQ Topics

Functions exchange messages through [codeQ](Enabled-Services-codeQ), a task queue. A function publishes a message to a **topic**, and a **subscription** runs another function for each message on that topic.

A topic is a work queue. Each message goes to one consumer, which completes it or returns it to the queue. There are no partitions, offsets or consumer groups.

Sous also uses codeQ for its own queued work: asynchronous API calls and schedule ticks. Calls whose caller waits (an HTTP request, a synchronous API call, a Cadence activity) do not use codeQ; see [HTTP](Event-Sources-HTTP).

## Before you start

- A running Sous and a CLI session. See [Getting Started](Developers-Getting-Started).
- A codeQ credential for your tenant. The local stack sets one up for its development tenants. Elsewhere, an operator [creates it](Enabled-Services-codeQ#creating-the-credentials).

## Publish a message from a function

1. List the topics in the function's manifest, by name or with a wildcard at the end:

   ```json
   { "capabilities": { "codeq": { "publishTopics": ["orders.created", "jobs.*"] } } }
   ```

2. Publish from the code:

   ```js
   cs.codeq.publish("orders.created", { order: 42 });
   ```

The message goes to the queue of the function's tenant. Any consumer of that tenant can read it, inside or outside Sous.

- **No credential.** If the tenant has none, the call fails with `CS_CODEQ_NOT_CONNECTED`.
- **Reserved names.** Topics that start with `cs.` belong to the platform, and functions cannot publish to them.

## Run a function for each message

1. Write the function. The event is the message:

   ```js
   export default async function handle(event, ctx) {
     cs.log.info("shipping", event.order, "from", ctx.trigger.source.topic)
     return { shipped: event.order }
   }
   ```

2. Deploy it. A subscription does not check the version's role lists, so you need no `--invoke-*-roles` flag:

   ```bash
   cs fn deploy ship --alias prod
   ```

3. Subscribe it to the topic:

   ```bash
   cs subscription create ship-orders --topic orders.created --function ship@prod
   ```

4. After a message arrives, list the runs:

   ```bash
   cs activation list --function ship
   ```

The same subscription through the REST API, with a filter:

```bash
curl -X POST "$API/v1/tenants/acme/namespaces/default/subscriptions" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"ship-orders","topic":"orders.created","filter":"body.priority == \"high\"",
       "ref":{"function":"ship","alias":"prod"},"mode":"ordered"}'
```

The invoker, the role that runs functions, starts to consume the topic at its next refresh, within `cs_control.subscriptions.refresh_seconds` (10 by default).

### Settings of a subscription

| Field | CLI flag | Default | Meaning |
|---|---|---|---|
| `name` | The argument | Required | A lowercase letter, then 2 to 63 lowercase letters, digits, `_` or `-` |
| `topic` | `--topic` | Required | The topic to consume, up to 256 characters. It cannot start with `cs.`. |
| `ref` | `--function` | Required | The function to run, with an alias or a version |
| `filter` | `--filter` | Every message | Which messages run the function |
| `mode` | `--mode` | `ordered` | `ordered` or `unordered` |
| `max_concurrency` | `--max-concurrency` | `cs_control.subscriptions.worker_pool_default`, or 4 | Messages handled at once in `unordered` mode, at most 64 |

**One subscription per topic.** Two would split the messages between them. A second subscription of the tenant on the same topic fails with `409 CS_ALREADY_EXISTS`.

**Mode.** `ordered` handles one message at a time in each invoker process. `unordered` handles up to `max_concurrency` in each. Neither guarantees a global order: several invokers consume at once, and a message that goes back to the queue returns after newer ones.

**Filter.** A filter is one comparison, `<path> == "<value>"` or `<path> != "<value>"`:

| Path | Looks at |
|---|---|
| `body.kind`, or `kind` | A field of the message body. Nested fields work too: `body.order.kind`. |
| `event.type`, `event.tenant`, `event.id`, `event.schema` | A field of the [envelope](#the-envelope) |
| `type`, `tenant` | The envelope's fields. For body fields with these names, write `body.type` and `body.tenant`. |

A missing field counts as an empty string. codeQ marks a message that does not match as completed, with the result `{"skipped":"filter"}`, and does not deliver it again.

### What the function receives

The event is the message body, decoded from JSON. A body that is not JSON arrives as a string. The message can come from a function or from any other codeQ producer of the tenant.

`ctx.trigger.type` is `subscription`, and `ctx.trigger.source` holds:

| Key | Content |
|---|---|
| `binding` | The subscription's name |
| `topic` | The topic |
| `envelope_id` | The ID of the codeQ task |
| `delivery` | How many times codeQ has delivered the message, starting at 1 |
| `attempt` | The number of the attempt, starting at 1 |

The function runs as the principal `subscription:<name>`, with the role `role:subscription`.

### What the producer gets back

Whoever created the codeQ task can read the function's outcome as the task's result: an object with `activation_id`, `request_id`, `status`, `duration_ms`, `result` and `error`. codeQ marks the task `COMPLETED` when the function succeeded, and `FAILED` when it failed permanently.

### Delivery guarantees

- **At least once.** codeQ can deliver a message again, for example when an invoker dies before it reports the outcome.
- **A finished run is not repeated.** The activation ID is derived from the subscription and the codeQ task. If the run had finished, the stored outcome completes the task and the function does not run again. If it had not finished, the function runs again, so make its side effects safe to repeat.
- **Long functions run once.** The invoker holds a message for 60 seconds at a time and renews that lease while the function runs.

### Changing, disabling and deleting a subscription

```bash
# Replace the settings
cs subscription update ship-orders --topic orders.created --function ship-v2@prod

# Stop it, and start it again
cs subscription disable ship-orders
cs subscription enable ship-orders

# Remove it
cs subscription delete ship-orders
```

With the REST API:

```bash
curl -X PUT "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"topic":"orders.created","ref":{"function":"ship-v2","alias":"prod"},"mode":"ordered"}'

curl -X POST "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders:disable" -H "Authorization: Bearer $TOKEN"
curl -X POST "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders:enable" -H "Authorization: Bearer $TOKEN"

# 204, no body
curl -X DELETE "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders" -H "Authorization: Bearer $TOKEN"
```

- **An update replaces every setting.** A field you leave out goes back to its default: no filter, mode `ordered`. The name, the creation time and the enabled state stay. If another subscription consumes the new topic, the update fails with `409 CS_ALREADY_EXISTS`.
- **Disabling keeps the messages.** They wait on the topic until you enable the subscription again.
- **Disabling does not reserve the topic.** One minute later, another subscription can take it. Enabling then fails with `409 CS_ALREADY_EXISTS`, and the subscription stays disabled.
- **Repeating is safe.** Enabling an enabled subscription, or disabling a disabled one, changes nothing.
- **Changes apply at the invoker's next refresh.** The consumer finishes the message it is handling first. A message sent before that can still reach the old function.
- **A delete wins over a change made at the same time.** The change fails with `404 CS_NOT_FOUND`. When several changes to one subscription cross, a topic they claimed can stay taken for up to a minute.

**Permissions.** An update, an enable and a disable need the action `cs:subscription:update`. Creating needs `cs:subscription:create`, reading `cs:subscription:read` and deleting `cs:subscription:delete`. See [Tikti IAM](Enabled-Services-Tikti-IAM).

**Audit.** The audit log records `subscription.create`, `subscription.update`, `subscription.enable`, `subscription.disable` and `subscription.delete`.

**List.** `cs subscription list` shows the namespace's subscriptions. `GET .../subscriptions` returns `{"items": [...], "next_cursor": "..."}`, sorted by name. Pass `next_cursor` as `?cursor=` to get the next page, and `?limit=` from 1 to 500 (default 100) to set its size.

The [REST API](Developers-REST-API#111-codeq-subscription-bindings) lists every route, body and response.

## When a function fails

Two mechanisms repeat queued work, for different reasons.

| What happened | What Sous does | Counts as an attempt | Counts as a delivery |
|---|---|---|---|
| The function ran and failed | Applies the installation's retry policy, `cs_invoker_pool.retry` | Yes | Yes |
| Something else failed, such as storage | Returns the message to the queue. It comes back after 1 s, 4 s, 16 s and so on, up to 5 minutes. | No | Yes |
| The invoker, the tenant or the function had no room | Returns the message to the queue. It comes back after about 1 s, doubling up to 5 minutes. | No | No |

**The retry policy does not retry by default**: `max_attempts` is 1, and at most 10. With a higher value, a failure that the policy lists returns the message to codeQ for the policy's wait. Each attempt is its own activation.

**After the last attempt,** or after a failure that the policy does not repeat:

1. codeQ marks the task as failed, with the function's result. The message is then in the dead-letter queue of its topic.
2. The invoker publishes a dead-letter message (`cs.dlq.invoke.v1`) with the original invocation, the last error and the history of the attempts. It goes to `cs.dlq.invoke`, or to the topic in `dlq_topic`.

**Deliveries have a limit too.** codeQ moves a task to its dead-letter queue after 20 deliveries on a platform topic. On a tenant's topic the limit is 5, unless codeQ or the producer sets another.

Calls whose caller waits are never retried by Sous. HTTP and API clients repeat the call themselves, and Cadence applies the activity's own policy.

[Retries and dead letters](Managing-Functions-Retries) describes the policy, the attempts, the dead-letter message and [requeued messages](Managing-Functions-Retries#a-dead-letter-that-is-requeued-on-codeq).

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `cs.codeq.publish` fails with `CS_CODEQ_NOT_CONNECTED` | The tenant has no codeQ credential, or it was refused | [Create one](Enabled-Services-codeQ#creating-the-credentials) |
| `cs.codeq.publish` fails with `CS_RUNTIME_CAPABILITY_DENIED` | The manifest does not list the topic, or the topic starts with `cs.` | Add the topic to `publishTopics` and publish a version |
| The subscription exists, but its messages wait on the topic | The tenant's key lacks a worker scope: `codeq:claim`, `codeq:heartbeat`, `codeq:nack` or `codeq:result` | Issue a key with [the four scopes](Enabled-Services-codeQ#what-the-scopes-open) |
| The same | The topic starts with `cf-`, which codeQ reserves | Use another topic |
| The same | The subscription is disabled | `cs subscription enable <name>` |
| Creating a subscription fails with `409 CS_ALREADY_EXISTS` | The name or the topic is taken | `cs subscription list`, in each namespace |

## Platform topics

Sous keeps its own work on the installation's queues. Tenants can neither read nor write them.

| Topic | Message | Producer | Consumer |
|---|---|---|---|
| `cs.invoke` | `InvocationRequest` of an API call with `"mode":"async"` | Control plane | Invoker |
| `cs.schedule` | `ScheduleTick`, one per slot of a schedule | codeQ's cron, by the rules that the control plane registers | Invoker |
| `cs.dlq.invoke` | `DeadLetter`, in the format `cs.dlq.invoke.v1` | Invoker | Operators |
| `cs.audit.<tenant>` | `AuditEvent` | Control plane, when `plugins.audit.sink` is `codeq` | Operators |

The first three names are defaults. Change them in `plugins.messaging.codeq.topics` (`invoke`, `schedule`, `dlq_invoke`).

```mermaid
flowchart LR
  CTL[Control plane] -->|async API call| INV([cs.invoke])
  CRON[codeQ cron] -->|tick| SCH([cs.schedule])
  INV --> I[Invoker]
  SCH --> I
  T([tenant topic]) -->|subscription| I
  I -->|task result| Q[(codeQ)]
  I -.->|failed permanently| DLQ([cs.dlq.invoke])
  I -->|cs.codeq.publish| T
  GW[HTTP gateway] ==>|direct, no queue| I
  CAD[Cadence poller] ==>|direct, no queue| I
```

There is no topic for results. A caller that waits gets the result directly from the invoker. The result of queued work is the result of its codeQ task.

## Message formats

You need this section to read or write messages outside Sous, or to work on Sous itself. [Schemas](Reference-Schemas) has the complete, machine-readable definitions.

### The envelope

Sous wraps every message it publishes:

```json
{
  "schema": "cs.envelope.v1",
  "id": "msg_2f1c...",
  "ts_ms": 1730000000000,
  "tenant": "acme",
  "type": "RuntimePublish",
  "body": { "order": 42 },
  "trace": { "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" }
}
```

| Field | Meaning |
|---|---|
| `schema` | Identifies a message from Sous. |
| `id` | The ID of the codeQ task. |
| `ts_ms` | When the message was published. It does not order messages. |
| `tenant` | The tenant the message is about. On a tenant's queue, Sous takes it from the queue and ignores what the message says. |
| `type` | How to read `body`: `InvocationRequest`, `ScheduleTick`, `DeadLetter`, `RuntimePublish` or `AuditEvent`. |
| `body` | The message itself. |
| `trace` | Optional: the W3C trace context, when Sous traces (`server.tracing`). |

**Other producers need no envelope.** Sous passes their payload to the function as it is, and its envelope type is `codeq.task`.

**Traces on tenant topics.** Messages on a tenant's topics carry no trace unless the operator sets `server.tracing.tenant_topics`. They then carry only the `traceparent`, which every consumer of the topic can read. The subscription's run links to it from its own trace. The function does not receive it. See [Tracing](Operators-Observability#tracing).

### InvocationRequest

The unit of work the invoker runs, for every trigger. Its schema is [`cs.invoke.v1`](Reference-Schemas#2-invocationrequest). These fields are required:

| Field | Meaning |
|---|---|
| `activation_id` | The UUID of the activation. |
| `request_id` | A correlation ID of 8 to 64 characters, which Sous generates. For an asynchronous API call it is also the ID of the codeQ task, so publishing the call twice queues it once. |
| `tenant`, `namespace` | Who owns the function, and where it is. |
| `ref` | `function`, with an optional `alias` or `version`. Without either, the latest version runs. The invoker resolves an alias when the activation starts. |
| `trigger` | `type` (`http`, `api`, `schedule`, `cadence`, `subscription` or `invoke`) and `source`, an object that depends on the type. |
| `principal` | Who the function runs for: `sub` and `roles`. |
| `deadline_ms` | When the function must end, in Unix milliseconds. For a caller that waits, it includes the wait for a `max_concurrency` place. Queued work gets its whole timeout from the moment it starts, however long it waited. |
| `event` | The function's event: any JSON value. |

**Activation IDs prevent duplicate runs.** An invocation whose activation has finished returns the recorded outcome. Work that can arrive twice therefore gets an ID derived from what identifies it:

| Trigger | The ID is derived from |
|---|---|
| API or HTTP call without an `Idempotency-Key` | Nothing: it is random |
| Call with an `Idempotency-Key` | The key and the request |
| Schedule | The tick |
| Subscription | The subscription and the codeQ task |
| Cadence activity | The task token |

`trigger.source` can also hold:

| Key | Meaning |
|---|---|
| `attempt` | For queued work, the number of the attempt, starting at 1. |
| `retry_of` | From the second attempt on, the activation ID of the first. |
| `retry_policy` | A retry policy for this invocation, used instead of the installation's when it is valid. No API sets it, and the function does not see it. |
| `parent_activation_id` | The activation that started this one, when a function made the call. |
| `traceparent` | The W3C trace context that came with the call. |

### InvocationResult

The outcome of a run. Its schema is [`cs.results.v1`](Reference-Schemas#3-invocationresult). A caller that waits gets it as the response. For queued work, it is the result of the codeQ task. An attempt that will be retried does not complete the task.

| Field | Required | Meaning |
|---|---|---|
| `activation_id`, `request_id` | Yes | The same values as in the `InvocationRequest`. |
| `status` | Yes | `success`, `error`, or `timeout` when the deadline passed while the function ran. |
| `duration_ms` | Yes | How long the function ran, without the time in the queue. |
| `result` | No | The function's response: `statusCode` (100 to 599), `headers`, `body` and `isBase64Encoded`. |
| `error` | No | The failure: `type`, `message` and `stack`, and the `code` and `retryable` that the function chose, if any. |

### How the formats change

The name of each format ends in its version, such as `cs.invoke.v1`.

- **A new optional field** does not change the version. Ignore fields you do not know.
- **Removing or renaming a field, or changing its type,** needs a new version, such as `cs.invoke.v2`. Consumers support both versions until no producer uses the old one.
- **A published version does not change.** This includes the dead-letter format, `cs.dlq.invoke.v1`.

See [Migrations](Operators-Migrations) for the platform's migration policy.

## Next steps

- [codeQ](Enabled-Services-codeQ): setup, credentials and troubleshooting.
- [Retries and dead letters](Managing-Functions-Retries): repeat failed work, and find what failed permanently.
- [REST API](Developers-REST-API#111-codeq-subscription-bindings): the subscription routes.
- [Schedule](Event-Sources-Schedule): run a function on a clock instead of a message.
