# Event Sources: codeQ Topics

Functions exchange messages through [codeQ](Enabled-Services-codeQ), and Sous carries on it the work that nobody waits for: API calls in async mode, ticks of schedules, and messages of subscriptions. This page covers publishing from a function, subscribing a function to a topic, and the messages Sous uses internally. A call whose caller waits (an HTTP request, a synchronous API call, a Cadence activity) does not go through codeQ; see [HTTP](Event-Sources-HTTP).

A codeQ topic is a work queue. Each message goes to one consumer, which completes it or returns it. There are no partitions, offsets or consumer groups.

## Publishing from a function

The manifest lists the topics a function may publish to, literally or with a trailing wildcard:

```json
"capabilities": { "codeq": { "publishTopics": ["orders.created", "jobs.*"] } }
```

```js
cs.codeq.publish("orders.created", { order: 42 });
```

The message goes to the queue of the tenant the function runs for, with that tenant's codeQ credential. Any consumer of the tenant can read it there, inside or outside Sous. If the tenant has no credential the call throws `CS_CODEQ_NOT_CONNECTED`; [Enabled Services: codeQ](Enabled-Services-codeQ) explains how to connect a tenant.

Topics starting with `cs.` belong to the platform and are refused.

## Subscribing a function

```bash
curl -X POST "$API/v1/tenants/acme/namespaces/default/subscriptions" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"ship-orders","topic":"orders.created","filter":"body.priority == \"high\"",
       "ref":{"function":"ship","alias":"prod"},"mode":"ordered"}'
```

The control plane stores the subscription. The invoker (the `invoker` role of `cs-server`) reads the enabled subscriptions when it starts and then every `cs_control.subscriptions.refresh_seconds` (10 seconds by default), and consumes the topic of each one from its tenant's queue. The function bound to a topic is the worker of that topic: the invoker runs it once for each matching message, and what the function returns answers the codeQ task of the message.

The function receives the message as its event: the decoded JSON of the message body, or a string when the body is not JSON. `trigger.type` is `subscription`, and `trigger.source` carries `binding` (the name of the subscription), `topic`, `envelope_id` (the ID of the codeQ task), `delivery` (how often codeQ has handed the message out, 1 the first time) and `attempt`. The message can come from a function or from any other codeQ producer of the tenant; a payload without the Sous envelope is delivered as it is.

- **One subscription per topic.** Two would split the messages between them, so a second one on the same topic is refused with `409 CS_ALREADY_EXISTS`, also when both are created at the same time.
- **Filter.** `<path> == "<value>"` or `<path> != "<value>"`, where the path looks into the body (`body.kind`, or just `kind`) or the envelope (`event.type`). A message that does not match is not handed to the function. Its task is answered with `{"skipped":"filter"}`, so that it does not come back. An empty filter matches everything.
- **Mode.** `ordered` handles one message at a time in each invoker process. `unordered` handles up to `max_concurrency` in each. Neither guarantees a global order: several invoker processes consume at once, and a message that failed, or that found no room in the invoker, comes back later, after messages that were sent after it.
- **The tenant's key.** The invoker consumes the topic with the token of the tenant's API key, which needs the scopes of a worker (`codeq:claim`, `codeq:heartbeat`, `codeq:nack`, `codeq:result`). With a key that lacks them the subscription is stored and its messages wait on the topic. A topic whose name starts with `cf-` is reserved by codeQ and is not consumed ([codeQ](Enabled-Services-codeQ#what-the-scopes-open)).
- **Answer.** Whoever created the task reads, as the result of the task on codeQ, an object with `activation_id`, `request_id`, `status`, `duration_ms`, `result` (`statusCode`, `headers`, `body`) and `error`. A task whose function succeeded is completed. A task whose function failed for good is marked failed, with the same object as its result.
- **Delivery.** Delivery is at least once. The activation ID follows from the subscription and the ID of the task, so a message that is delivered again, for example because the invoker died before codeQ learned the answer, continues the same invocation: if it had finished, the stored outcome answers the task and the function does not run a second time. The lease of the message is renewed while the function runs, so a function that runs longer than the lease (60 seconds) still runs once.
- **Failures.** A function that fails is run again only if the installation's retry policy says so. See "Retries and dead letters" below.
- **Identity.** The function runs as the principal `subscription:<name>` with the role `role:subscription`.

### Changing, disabling and deleting a subscription

A subscription is changed in place, so that it keeps its name, its time of creation and its state:

```bash
# Point the subscription at another function, or another topic, filter or mode.
curl -X PUT "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"topic":"orders.created","ref":{"function":"ship-v2","alias":"prod"},"mode":"ordered"}'

# Stop and start it without losing it.
curl -X POST "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders:disable" -H "Authorization: Bearer $TOKEN"
curl -X POST "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders:enable" -H "Authorization: Bearer $TOKEN"

# Remove it: 204, no body.
curl -X DELETE "$API/v1/tenants/acme/namespaces/default/subscriptions/ship-orders" -H "Authorization: Bearer $TOKEN"
```

- **Update.** `PUT` replaces `topic`, `filter`, `mode`, `ref` and `max_concurrency`, checked as on create; a field left out takes its default (no filter, `ordered`). A new topic is claimed like a new subscription's: one that another subscription consumes is `409 CS_ALREADY_EXISTS`, and the topic the subscription leaves is free for others at once.
- **Deleted meanwhile.** A `PUT`, an `:enable` or a `:disable` writes only while the subscription is still the one it read. A subscription that a `DELETE` removes in between stays deleted: the call answers `404 CS_NOT_FOUND`, and holds no topic. Only when several changes of one subscription cross at the same time may a topic that they claimed stay taken, for a minute at most. A `DELETE`, or a `PUT` that moves the subscription to another topic, frees the topic it leaves only if the subscription it removed or moved still holds it: a subscription of the same name created again on that topic, or moved back to it, at the same moment keeps the topic, and no other subscription can take it.
- **Disable and enable.** `:disable` stops the subscription without deleting it, and `:enable` starts it again. The messages that arrive meanwhile wait on the topic, and the consumer takes them when it is back. A disabled subscription keeps its settings but not its topic: a minute after it was disabled, another subscription may take the topic, and `:enable` is then `409 CS_ALREADY_EXISTS` and leaves the subscription disabled. Asking for the state a subscription is already in changes nothing.
- **When it takes effect.** The invoker picks up every change at its next refresh (`cs_control.subscriptions.refresh_seconds`). A consumer that stops or restarts first answers the message in hand, so a message sent before that may still reach the old function; the ones after it reach the new one.
- **Permissions and audit.** `PUT`, `:enable` and `:disable` take the action `cs:subscription:update`, which installations grant like the other actions (see [Tikti IAM](Enabled-Services-Tikti-IAM)). Every change is in the audit log: `subscription.create`, `subscription.update`, `subscription.enable`, `subscription.disable` and `subscription.delete`.
- **Listing.** `GET .../subscriptions` answers `{"items": [...], "next_cursor": "..."}`, by name, a page at a time: pass `next_cursor` as `?cursor=` for the next page, with `?limit=` from 1 to 500 (100 by default).

The [REST API](Developers-REST-API#111-codeq-subscription-bindings) lists the routes, bodies and answers.

## Platform topics

These live on the installation's own queues. Tenants can neither read nor write them.

| Topic | Message | Producer | Consumer |
| --- | --- | --- | --- |
| `cs.invoke` | `InvocationRequest` of an API call with `"mode":"async"` | control plane | invoker |
| `cs.schedule` | `ScheduleTick`, one per slot of a schedule | codeQ's cron, by the rules the control plane registers | invoker |
| `cs.dlq.invoke` | `DeadLetter`, the envelope `cs.dlq.invoke.v1` | invoker | operators |
| `cs.audit.<tenant>` | `AuditEvent` | control plane, when `plugins.audit.sink` is `codeq` | operators |

The names of the first three come from `plugins.messaging.codeq.topics` (`invoke`, `schedule`, `dlq_invoke`); the table shows the defaults.

```mermaid
flowchart LR
  CTL[Control plane] -->|async API call| INV([cs.invoke])
  CRON[codeQ cron] -->|tick| SCH([cs.schedule])
  INV --> I[Invoker]
  SCH --> I
  T([tenant topic]) -->|subscription| I
  I -->|answers the task| Q[(codeQ)]
  I -.->|failed for good| DLQ([cs.dlq.invoke])
  I -->|cs.codeq.publish| T
  GW[HTTP gateway] ==>|direct, no queue| I
  CAD[Cadence poller] ==>|direct, no queue| I
```

There is no topic for results. A call whose caller waits does not touch codeQ: the HTTP gateway, the control plane (for a synchronous API call) and the Cadence poller hand the invocation straight to an invoker and get the result as the answer of that call. For queued work, the invoker answers the codeQ task with the result.

## Envelope

Sous wraps what it publishes in an envelope, defined by `Envelope` in `internal/plugins/messaging/messaging.go`:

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

- `schema` tells Sous messages from the payloads of other producers.
- `id` is the codeQ task ID. On reception Sous takes it from the task.
- `tenant` is the tenant the message is about. For a tenant's own queue, Sous sets it from the queue and ignores what the message says.
- `type` says how to read `body`: `InvocationRequest`, `ScheduleTick`, `DeadLetter`, `RuntimePublish` or `AuditEvent`. Payloads without an envelope get `codeq.task`.
- `ts_ms` is the publish time. It is informative and does not order messages.
- `trace`, optional, is the W3C trace context of what queued the message, when the process that queued it traces (`server.tracing`). On the installation's queues, the invoker that takes the message continues the trace. Messages of a tenant's topics carry none unless the operator sets `server.tracing.tenant_topics`: they then carry the `traceparent` alone, which every consumer of the topic can read, and the invocation of a subscription links to it from a trace of its own. The function does not receive it. See [Tracing](Operators-Observability#tracing).

## InvocationRequest

The `InvocationRequest` is the struct of that name in `internal/domain/invocation.go`, whose JSON shape, named `cs.invoke.v1`, [Reference: Schemas](Reference-Schemas#2-invocationrequest) transcribes. It is the unit of work the invoker runs, whether it arrives directly from a role with a caller waiting or as the body of a message on `cs.invoke`. Every field below is part of the shape; the reference marks the required ones.

Required fields:

- `activation_id` — a UUID. This is the platform-wide identifier of the activation; logs and persisted activation records key on it. API calls and HTTP requests without an `Idempotency-Key` get a random one. The others are derived, so that the same work delivered again finds its activation: from the key and the request for an `Idempotency-Key`, from the tick for a schedule, from the subscription and the task for a message, and from the task token for a Cadence activity. An invocation whose activation has already finished is answered from the record and does not run again.
- `request_id` — an opaque correlation token, 8 to 64 characters. For an API call in async mode it is also the ID of the codeQ task on `cs.invoke`, which makes publishing the invocation twice queue it once. Sous generates it.
- `tenant` — the owning tenant identifier, validated at ingress.
- `namespace` — the namespace within the tenant. Functions are addressed as `(tenant, namespace, function)`.
- `ref` — a function reference with required field `function` and optional `alias` and `version`. When `version` is missing, the invoker resolves the alias to a concrete version at activation time.
- `trigger` — an object with required `type` (one of `http`, `api`, `schedule`, `cadence`, `subscription`) and `source` (a free-form object whose shape depends on `type`).
- `principal` — the authenticated subject, with required `sub` and `roles` fields. Set by ingress after authentication; the invoker uses it for downstream authorization checks and audit attribution.
- `deadline_ms` — a wall-clock time (Unix milliseconds). For an invocation whose caller waits (`http`, `cadence`, synchronous `api`) it is the end of the function's time: it bounds the wait for a place under `max_concurrency` and the run itself. Work from a queue is given its whole timeout from the moment it starts, however long it waited.
- `event` — the user-visible payload. The shape is opaque to the platform.

Optional fields:

- `trigger.source.attempt` — for work from a queue, the number of the attempt, starting at 1. From the second attempt on, `trigger.source.retry_of` names the activation of the first attempt.
- `trigger.source.retry_policy` — a retry policy carried by the invocation itself. The invoker uses it when it is present and valid, and the installation's default otherwise; no API sets it today. The function does not see this key.
- `trigger.source.parent_activation_id` — a back-pointer set by the gateway when an invocation was initiated by another activation; used for child-activation lineage.
- `trigger.source.traceparent` — W3C trace context injected at ingress.

For the full machine-readable schema and a side-by-side reference of all platform schemas, see [Schemas](Reference-Schemas).

## InvocationResult

The `InvocationResult` is the struct of that name in `internal/domain/invocation.go`, whose JSON shape, named `cs.results.v1`, [Reference: Schemas](Reference-Schemas#3-invocationresult) transcribes. A caller that waits gets it as the answer of its call. For work from a queue, the invoker submits it to codeQ as the result of the task: codeQ marks the task `COMPLETED` when the function succeeded and `FAILED` when it failed for good, and the whole body travels in both cases. A failed attempt that will be repeated does not answer the task; the task returns to the queue instead.

Required fields:

- `activation_id` — the same UUID that arrived on the `InvocationRequest`. Producers MUST echo it verbatim.
- `request_id` — the same correlation token that arrived on the `InvocationRequest`. Producers MUST echo it verbatim.
- `status` — one of `success`, `error`, or `timeout`. A `timeout` is reported when the deadline elapsed during user code; a generic invoker failure (codec error, sandbox crash) reports `error`.
- `duration_ms` — wall-clock duration of user code, from dispatch to handler return. Excludes queue time.

Optional fields:

- `result` — an HTTP-like response object for the sync-HTTP path: `statusCode` (100–599), `headers` (string-keyed string map), `body` (string, possibly base64-encoded), and `isBase64Encoded`. Functions that do not target HTTP responses leave this empty.
- `error` — a structured error object with `type` (error class name), `message` (free-form text), and `stack` (truncated to 8,192 bytes by the invoker).

## Retries and dead letters

Two mechanisms are involved, and they answer different failures.

**codeQ redelivers.** If work from a queue could not be carried out or answered for a reason that is not the function's, for example because storage was down, its task goes back to the queue and is delivered again after a pause that grows from 1 second (1 s, 4 s, 16 s, and so on) up to 5 minutes. Such deliveries do not count as attempts of the function. Work that finds no room in the invoker goes back too, a subscription's message included, after a pause that doubles from about a second up to 5 minutes; it counts neither as an attempt nor as a delivery, because nothing ran. After 20 deliveries codeQ moves a task of a platform topic to its own dead-letter queue; a task of a tenant's topic has as many deliveries as codeQ or its producer gives it, five unless one of them says otherwise.

**The invoker applies a retry policy** to functions that ran and failed, for API calls in async mode, ticks of schedules and messages of subscriptions. `cs_invoker_pool.retry` sets the policy. The default is `max_attempts: 1`, which means no retry; the most is 10. A failed attempt that the policy repeats returns the message to codeQ with the wait of the policy, and each attempt is an activation of its own. When no attempt is left, or the failure is not one the policy repeats, the task is answered as failed with the function's result, and a dead-letter envelope (`cs.dlq.invoke.v1`) with the original invocation, the last error and the history of the attempts goes to the dead-letter topic (`cs.dlq.invoke` unless `dlq_topic` names another). With the default policy that is after the first failed run.

Callers that wait are never retried by Sous. An HTTP client or the caller of a synchronous API call repeats the request itself, and Cadence applies the retry policy of the activity.

[Retries and dead letters](Managing-Functions-Retries) describes the policy, the attempts and the dead-letter envelope in full.

## Schema evolution

The `schema` field on every envelope and the name of every shape (`cs.invoke.v1`, `cs.results.v1`) together enable forward-compatible additions. Adding an optional field to `cs.invoke.v1` does not bump the version: producers emit the new field, and consumers that do not understand it ignore it, as `encoding/json` does when the invoker decodes a request.

Removing a field, renaming a field, or changing a field's type requires a new major version. The protocol then operates in a migration window: producers emit the new schema string on a new topic version (`cs.invoke.v2`, or a new envelope `schema` value), consumers support both schema strings during the window, and the old version is retired once the lag-monitoring evidence shows no live producers remain.

Message schemas themselves are immutable once published. A consumer that observes a `cs.invoke.v1` envelope must continue to handle it correctly as long as that version is supported. The DLQ envelope follows the same rule: `cs.dlq.invoke.v1` is frozen; a future enrichment of the per-attempt record would ship as `cs.dlq.invoke.v2`.

See [Migrations](Operators-Migrations) for the platform-wide migration policy.

## Related pages

- [Enabled Services: codeQ](Enabled-Services-codeQ) for setup, credentials and troubleshooting.
- [Schemas](Reference-Schemas) for the machine-readable contracts.
- [REST API](Developers-REST-API) for the subscription endpoints.
