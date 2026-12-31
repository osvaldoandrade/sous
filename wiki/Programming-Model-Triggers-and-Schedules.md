# Programming Model: Triggers and Schedules

A **trigger** is what starts a function: an HTTP request, an API call, a schedule, a message on a codeQ topic or a Cadence task. This page helps you choose one, and explains what they have in common: the request the function receives, who it runs as, and what happens when the same work arrives twice.

## Choose a trigger

| Your situation | Use | Details |
|---|---|---|
| A client needs an answer: an API endpoint, a webhook | HTTP | [HTTP](Event-Sources-HTTP) |
| You run a function by hand or from a script, or want to queue a call and read the result later | API (`cs invoke`) | [REST API](Developers-REST-API#17-invoke-control-plane-api) |
| Work repeats at an interval or at set times, and nobody waits for it | Schedule | [Schedule](Event-Sources-Schedule) |
| Work starts when a message arrives on a topic | codeQ subscription | [codeQ Topics](Event-Sources-codeQ-Topics) |
| The work is one step of a durable process, with its own retries | Cadence activity | [Cadence Activities](Event-Sources-Cadence-Activities) |
| Another function needs the result | `cs.invoke` | [Calling another function](Programming-Model-Functions#calling-another-function) |

You can use several triggers for one function. Each version lists the roles that may start it through each of them.

## Try two triggers on one function

This publishes a function that both the API and a schedule may start. It needs a running Sous and a session; see [Getting Started](Developers-Getting-Started).

```bash
cs fn init nightly --template scheduled-job
cs fn deploy nightly --alias dev \
  --invoke-http-roles cs:function:invoke:api \
  --invoke-schedule-roles role:worker
cs invoke nightly@dev
cs schedule create nightly-run --every 30s --function nightly@dev
```

After the first tick, `cs activation list --function nightly` shows runs with the triggers `api` and `schedule`. Stop the schedule with `cs schedule delete nightly-run`.

The template matters: a function from the default template, `http-handler`, accepts HTTP and API calls only. On any other trigger it fails with its own code, `WRONG_TRIGGER`.

## How the triggers compare

| | HTTP | API | Schedule | codeQ subscription | Cadence activity |
|---|---|---|---|---|---|
| `trigger.type` | `http` | `api` | `schedule` | `subscription` | `cadence` |
| Received by | Gateway | Control plane | Invoker, from codeQ | Invoker, from codeQ | Cadence poller |
| Caller waits | Yes | Yes, or no with `"mode": "async"` | No | No | Yes, Cadence does |
| Runs as | The caller | The caller | `sp:cs-scheduler` | `subscription:<name>` | `sp:cs-cadence-poller` |
| Who may start it | `authz.invoke_http_roles` | `authz.invoke_http_roles` | `authz.invoke_schedule_roles` | `cs:subscription:create`, checked when the subscription is created | `authz.invoke_cadence_roles` |
| Event | The HTTP request | The `event` of the call | The schedule's `payload` | The message | The activity's input and identifiers |
| After a failure | The caller repeats | The caller repeats; with `async`, the retry policy | The retry policy | The retry policy | Cadence retries by the activity's policy |

The retry policy is `cs_invoker_pool.retry`. By default it does not retry. See [Retries and dead letters](Managing-Functions-Retries).

## How work reaches the function

```mermaid
flowchart LR
    HTTP[HTTP gateway] -->|direct| INVOKER[Invoker]
    CADENCE[Cadence poller] -->|direct| INVOKER
    API[Control plane API] -->|sync, direct| INVOKER
    API -->|async| CODEQ[codeQ]
    CRON[codeQ cron: schedule ticks] --> CODEQ
    PRODUCER[Messages on tenant topics] --> CODEQ
    CODEQ --> INVOKER
    INVOKER --> ACTIVATION[Activation]
```

Every trigger ends at the same invoker. The gateway, the control plane, the invoker and the Cadence poller are roles of one server, `cs-server`. What differs is whether the caller waits.

### The caller waits

The request goes straight to an invoker, and nothing is queued. The function must end within its `timeoutMs`.

- **No room in the invoker, or in the tenant's share of it:** the call fails at once with `429` and `Retry-After: 1`. The function did not run.
- **The version already runs `maxConcurrency` times:** the call waits for a place until its deadline, then fails with `429`.
- **No invoker can be reached:** the call fails with `503`.
- **The client goes away:** the function is stopped, unless a call through the gateway carries an `Idempotency-Key`.

For Cadence, the poller reports a call that could not run as a failed activity, and Cadence retries it by the activity's policy. The poller continues to take other tasks while activities run.

### The caller does not wait

The work goes through codeQ: asynchronous API calls on the topic `cs.invoke`, schedule ticks on `cs.schedule`, and messages on the tenant's own topics. An invoker takes each task and runs the function.

- **No room:** the task goes back to its queue and returns later. This does not count as a failed attempt.
- **The outcome:** read it from the activation. An asynchronous API call returns `202` with the activation ID.

## What the function receives

Every trigger builds the same request, an `InvocationRequest`:

| Field | Content |
|---|---|
| `activation_id` | The UUID of this run |
| `request_id` | The ID of the request. For an asynchronous API call, also the ID of the codeQ task |
| `tenant`, `namespace` | Where the function is |
| `ref` | `function`, the `alias` if one was used, and the `version` it resolved to |
| `trigger` | `type`, and `source` with details of the trigger |
| `principal` | `sub` and `roles`: who the function runs for |
| `deadline_ms` | When the function must end |
| `event` | The input of the handler |

For example:

```json
{
  "activation_id": "fbb6b1c8-3e1d-4f2c-8a4d-9b0f0c3a1e02",
  "request_id": "req_4b1f0c5e2a7d4c0b9e6f3a8d1c2b5e70",
  "tenant": "acme-dev",
  "namespace": "orders",
  "ref": { "function": "reconcile", "alias": "prod", "version": 13 },
  "trigger": {
    "type": "api",
    "source": {
      "path": "/v1/tenants/acme-dev/namespaces/orders/functions/reconcile:invoke",
      "mode": "sync"
    }
  },
  "principal": { "sub": "user:alice@example.com", "roles": ["cs:function:invoke:api"] },
  "deadline_ms": 1731000005000,
  "event": { "order_id": "o_7421" }
}
```

The handler gets `event` as its first argument. It reads the trigger as `ctx.trigger.type` and `ctx.trigger.source`, and the principal as `ctx.principal`. [Schemas](Reference-Schemas#2-invocationrequest) lists the keys of `source` for each trigger.

A trigger that names an alias follows it: move the alias, and HTTP calls, schedules, subscriptions and activities run the new version without a change to the trigger. See [draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias) for how soon.

## Who the function runs as

### HTTP and API calls: the caller

The gateway needs `Authorization: Bearer <token>` and checks, in this order:

1. The token is valid.
2. The tenant in the path is the tenant of the token. Otherwise the call fails with `CS_AUTHZ_RESOURCE_MISMATCH`.
3. The token carries the action `cs:function:invoke:http`. For an API call, the control plane checks `cs:function:invoke:api`.
4. The caller has a role in the version's `authz.invoke_http_roles`.

The function sees the real caller in `ctx.principal`. A webhook is an HTTP call like any other: the outside service must hold a token of your tenant.

The activation does not record the caller, and the audit history does not record calls.

### Schedules: `sp:cs-scheduler`

The function runs as a service principal with the roles `role:worker` and `sp:cs-scheduler`, not as the person who created the schedule. The version's `authz.invoke_schedule_roles` must list one of these roles. Otherwise each tick is skipped. See [Schedule](Event-Sources-Schedule#let-schedules-run-the-function).

### Cadence: `sp:cs-cadence-poller`

The function runs with the roles `role:cadence` and `sp:cs-cadence-poller`. The version's `authz.invoke_cadence_roles` must list one of them. The principal is the same for every domain and task list, so the list admits or refuses all of Cadence.

`trigger.source` carries the Cadence identifiers: `domain`, `tasklist`, `workflowId`, `runId`, `workflowType`, `activityId`, `activityType` and `attempt`. The event repeats them under `event.cadence`. The activity's input is in `event.input`, not decoded, as `{raw_base64, codec, content_type}`.

### Subscriptions: `subscription:<name>`

The function runs with the role `role:subscription`. No role list is checked when a message arrives. The check is on who creates the subscription.

## Idempotency

The `activation_id` identifies a run. When work arrives again under an ID whose run has finished, Sous returns the stored outcome and does not run the function. When it arrives twice at once in one invoker process, the function runs once and both get the same outcome.

| Trigger | Where the ID comes from |
|---|---|
| HTTP, API | From the `Idempotency-Key` header, together with the caller and the request. Without the header, every call is new |
| Schedule | From the schedule and the tick |
| Subscription | From the subscription and the codeQ task |
| Cadence | From the activity's task token |

This covers a second delivery of the same work. It does not cover:

- **Retries.** When the retry policy repeats a failed attempt, the function runs again on purpose, as a new activation.
- **Work that arrives again after its activation expired**, 7 days by default.
- **A run that was interrupted before its outcome was recorded.** The queue or Cadence may deliver the work again, and the function then runs again.
- **The same business operation sent twice** by a client, without a key.

So make destructive work idempotent in the function, for example with a marker in `cs.kv` under a key of the request. A read followed by a write is not atomic. Use `cs.kv.setIf`, or a downstream system that refuses duplicates.

> **Note:** `activation_id` and `request_id` are not secrets and are not signed. Do not use them to authorize anything.

[HTTP](Event-Sources-HTTP) explains the header for the gateway, and the [REST API](Developers-REST-API#33-idempotency-headers) for the control plane.

## Set up each trigger

| Trigger | What you create |
|---|---|
| HTTP | Nothing. Every published version has the address `/v1/web/{tenant}/{namespace}/{function}/{ref}`. With an empty `invoke_http_roles`, nobody can call it |
| Schedule | A schedule: a function, an interval or cron rule, and an overlap policy. `cs schedule create` |
| Subscription | A subscription: a function and a topic of your tenant. `cs subscription create` |
| Cadence | A worker binding: a domain, a task list and a map from activity types to functions. `cs worker create`. The poller picks up changes every `cs_cadence_poller.refresh_seconds`, 10 by default in `config.example.yaml` |

## Isolation between tenants

- **Calls.** A token of one tenant cannot call a function of another.
- **Queues.** All schedules share the installation's own topic. Each tick names its tenant, and the function runs in that tenant.
- **Topics.** Functions and subscriptions reach only the topics of their own tenant.
- **Data.** Records and `cs.kv` keys are stored per tenant.
- **Capacity.** The gateway's rate limits and each tenant's share of an invoker are per tenant. The invoker's total, `cs_invoker_pool.workers.max_inflight`, is shared.

For one tenant to use another's function, the owner must give the caller a token of the owner's tenant and expose the function over HTTP.

## Next steps

- [HTTP](Event-Sources-HTTP): map requests and responses, and see the size limits.
- [Schedule](Event-Sources-Schedule): intervals, cron rules, overlap and missed ticks.
- [codeQ Topics](Event-Sources-codeQ-Topics): run a function for each message.
- [Cadence Activities](Event-Sources-Cadence-Activities): bind functions to workflow activities.
- [Retries and dead letters](Managing-Functions-Retries): what happens when queued work fails.
