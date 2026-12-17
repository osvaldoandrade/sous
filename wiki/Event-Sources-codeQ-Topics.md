# Event Sources: codeQ Topics

Functions exchange messages through [codeQ](Enabled-Services-codeQ), and Sous carries its own invocations on it. This page covers publishing from a function, subscribing a function to a topic, and the messages Sous uses internally.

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
       "function_ref":{"function":"ship","alias":"prod"},"mode":"ordered"}'
```

`cs-control` consumes the topic from the tenant's queue and asks for one invocation per matching message. The function receives the message body as its event and `trigger.type` is `subscription`. The message can come from a function or from any other codeQ producer of the tenant; a payload without the Sous envelope is delivered as it is.

- **One subscription per topic.** Two would split the messages between them, so a second one on the same topic is refused.
- **Filter.** `<path> == "<value>"` or `<path> != "<value>"`, where the path looks into the body (`body.kind`, or just `kind`) or the envelope (`event.type`). Messages that do not match are consumed and dropped. An empty filter matches everything.
- **Mode.** `ordered` handles one message at a time in each `cs-control` replica. `unordered` handles up to `max_concurrency`. Neither guarantees a global order: several replicas consume at once, and a message that failed comes back later.
- **Delivery.** A message is completed after its invocation was queued. If `cs-control` dies in between, the message is delivered again and asks for the same invocation, not for a second one.

## Platform topics

These live on the installation's own queues. Tenants can neither read nor write them.

| Topic | Message | Producer | Consumer |
| --- | --- | --- | --- |
| `cs.invoke` | `InvocationRequest` | gateway, control, scheduler, Cadence poller | invoker pool |
| `cs.dlq.invoke` | `InvocationRequest` | invoker pool | operators |
| `cs.audit.<tenant>` | `AuditEvent` | control, when `plugins.audit.sink` is `codeq` | operators |
| `cs.cadence.heartbeat` | heartbeat | operators | Cadence poller |

```mermaid
flowchart LR
  GW[cs-http-gateway] --> INV([cs.invoke])
  CTL[cs-control] --> INV
  SCH[cs-scheduler] --> INV
  CAD[cs-cadence-poller] --> INV
  INV --> POOL[cs-invoker-pool]
  POOL -->|task result| INV
  POOL -.->|unusable or exhausted| DLQ([cs.dlq.invoke])
  POOL -->|cs.codeq.publish| T([tenant topic])
  T -->|subscription| CTL
```

There is no topic for results. The executor answers the codeQ task of the invocation, and the Cadence poller waits for that answer. The gateway and `cs-control` read the result of a synchronous call from storage.

## Envelope

Sous wraps what it publishes in an envelope, defined by `Envelope` in `internal/plugins/messaging/messaging.go`:

```json
{
  "schema": "cs.envelope.v1",
  "id": "msg_2f1c...",
  "ts_ms": 1730000000000,
  "tenant": "acme",
  "type": "RuntimePublish",
  "body": { "order": 42 }
}
```

- `schema` tells Sous messages from the payloads of other producers.
- `id` is the codeQ task ID. On reception Sous takes it from the task.
- `tenant` is the tenant the message is about. For a tenant's own queue, Sous sets it from the queue and ignores what the message says.
- `type` says how to read `body`: `InvocationRequest`, `RuntimePublish` or `AuditEvent`. Payloads without an envelope get `codeq.task`.
- `ts_ms` is the publish time. It is informative and does not order messages.

## InvocationRequest

The `InvocationRequest` body is described by `spec/cs.invoke.v1.json` (`$id: cs.invoke.v1`). It is the unit of work the invoker pool consumes. Every field below is part of the schema; required fields are flagged in the JSON Schema document.

Required fields:

- `activation_id` — a UUID v4 minted at ingress. This is the platform-wide identifier of the activation; logs, metrics, and persisted activation records all key on it. The invoker pool uses it for activation-level deduplication.
- `request_id` — an opaque caller-correlation token, 8 to 64 characters. It is also the codeQ task ID of the invocation, so it must be unique in the installation. Sous generates it.
- `tenant` — the owning tenant identifier, validated at ingress.
- `namespace` — the namespace within the tenant. Functions are addressed as `(tenant, namespace, function)`.
- `ref` — a function reference with required field `function` and optional `alias` and `version`. When `version` is missing, the invoker resolves the alias to a concrete version at activation time.
- `trigger` — an object with required `type` (one of `http`, `api`, `schedule`, `cadence`, `subscription`) and `source` (a free-form object whose shape depends on `type`).
- `principal` — the authenticated subject, with required `sub` and `roles` fields. Set by ingress after authentication; the invoker uses it for downstream authorization checks and audit attribution.
- `deadline_ms` — a wall-clock time (Unix milliseconds) after which nobody waits for the result. Past it, an invocation of type `http`, `cadence` or synchronous `api` is answered as a timeout without running. The other types run with the function's full time limit.
- `event` — the user-visible payload. The shape is opaque to the platform.

Optional fields:

- `trigger.source.attempt` — a 1-indexed retry counter, normalized by the invoker on re-publish.
- `trigger.source.retry_policy` — the per-trigger retry-and-DLQ policy (see "Retries and dead letters" below).
- `trigger.source.parent_activation_id` — a back-pointer set by the gateway when an invocation was initiated by another activation; used for child-activation lineage.
- `trigger.source.traceparent` — W3C trace context injected at ingress.

For the full machine-readable schema and a side-by-side reference of all platform schemas, see [Schemas](Reference-Schemas).

## InvocationResult

The `InvocationResult` body is described by `spec/cs.results.v1.json` (`$id: cs.results.v1`). The executor submits it to codeQ as the result of the invocation's task after every activation, whatever the outcome. codeQ marks the task `COMPLETED` for `success` and `FAILED` for anything else; the whole body travels in both cases.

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

**codeQ redelivers.** If an invocation could not be carried out or answered, for example because storage was down, its task goes back to the queue and is delivered again after a growing pause. After ten deliveries, about 25 minutes, codeQ moves the task to its own dead-letter queue of `cs.invoke`.

**The invoker pool applies a retry policy** to functions that ran and failed, for schedules, subscriptions and Cadence activities. `cs_invoker_pool.retry` sets the default and `trigger.source.retry_policy` overrides it. When the attempts are used up, the original `InvocationRequest` goes to `cs.dlq.invoke`. The default is `max_attempts: 1`, which means no retry.

Known limitation: raising `max_attempts` does not run the function again yet. The activation is final after its first run, so the following attempts find the stored result, and `dlq_topic` has no effect.

## Schema evolution

The `schema` field on every envelope and the `$id` on every JSON Schema document together enable forward-compatible additions. Adding an optional field to `cs.invoke.v1` does not bump the version: producers emit the new field, consumers that do not understand it ignore it, and `additionalProperties: false` in the schema is relaxed only at validation boundaries that the platform controls (the invoker is the strict validator; pass-through paths are tolerant).

Removing a field, renaming a field, or changing a field's type requires a new major version. The protocol then operates in a migration window: producers emit the new schema string on a new topic version (`cs.invoke.v2`, or a new envelope `schema` value), consumers support both schema strings during the window, and the old version is retired once the lag-monitoring evidence shows no live producers remain.

Message schemas themselves are immutable once published. A consumer that observes a `cs.invoke.v1` envelope must continue to handle it correctly as long as that version is supported. The DLQ envelope follows the same rule: `cs.dlq.invoke.v1` is frozen; a future enrichment of the per-attempt record would ship as `cs.dlq.invoke.v2`.

See [Migrations](Operators-Migrations) for the platform-wide migration policy and the `cs-migrate` job that rewrites stored records when KVRocks-side layouts evolve in parallel.

## Related pages

- [Enabled Services: codeQ](Enabled-Services-codeQ) for setup, credentials and troubleshooting.
- [Schemas](Reference-Schemas) for the machine-readable contracts.
- [REST API](Developers-REST-API) for the subscription endpoints.
