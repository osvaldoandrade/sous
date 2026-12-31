# Managing Functions: Retries and Dead Letters

When a queued call fails, Sous can run the function again after a wait. When the last attempt has failed, the call goes to a dead-letter queue, where you can inspect it and run it again. This page explains which failures are retried, how to set the retry policy and how to handle dead letters.

Retries are **off by default**: a queued call runs once until you raise `max_attempts`.

## Which calls are retried

It depends on whether a caller waits for the result:

| Trigger | Retried by Sous? |
|---|---|
| Asynchronous API call (`cs invoke --async`, or `"mode": "async"`) | Yes, by the retry policy |
| Schedule tick | Yes, by the retry policy |
| Subscription message | Yes, by the retry policy |
| HTTP request to the gateway | No. The caller gets the error and decides. Send an `Idempotency-Key` to repeat a request safely: see [HTTP](Event-Sources-HTTP) |
| Synchronous API call | No. The caller gets the error and decides |
| Cadence activity | No. Cadence applies the activity's own retry policy |

A retry can repeat work that a failed attempt had already done, such as a write or a payment. Before you turn retries on, make sure your functions can run twice for the same event.

## Turn retries on

Set the policy in the invoker's configuration. This example runs a call up to three times:

```yaml
cs_invoker_pool:
  retry:
    max_attempts: 3
    base_ms: 500
    max_ms: 30000
    jitter_pct: 20
    retryable_errors:
      - CS_RUNTIME_TIMEOUT
      - CS_RUNTIME_DEPENDENCY_ERROR
      - CS_RATE_LIMITED
      - Timeout
    dlq_topic: ""
```

| Setting | Default | Meaning |
|---|---|---|
| `max_attempts` | `1` | How many times a call can run, the first run included. `1` means no retry. The server does not start with a value above `10` or below `0` |
| `base_ms` | `500` | The wait after the first failed attempt. It doubles after each further attempt |
| `max_ms` | `30000` | The longest wait |
| `jitter_pct` | `20` in `config.example.yaml` | How much a wait varies at random, in percent, up or down. If the setting is absent, waits do not vary |
| `retryable_errors` | The four names above | The failures to retry. An empty list means the default list |
| `dlq_topic` | empty | The dead-letter topic. Empty means `plugins.messaging.codeq.topics.dlq_invoke`, which is `cs.dlq.invoke` by default |

The policy applies to the whole installation. You cannot set it for one function, schedule or subscription. A function can still decide about its own failures, as the next section shows.

## What counts as a failure

An attempt fails when the function:

- throws an error;
- returns something that is not a valid result;
- reaches its timeout;
- passes its limit of memory, processor time or call depth;
- or when its process ends without a result.

A function that returns a response with a `5xx` `statusCode` has **succeeded**, and Sous does not retry it. To have such a call retried, throw an error instead.

### Let the function decide

The function knows best whether its failure is worth a retry. Throw a `CsError` with a code of your own and `retryable`:

```js
throw new CsError("CARD_DECLINED", "the card was declined", { retryable: false })
```

| `retryable` | Effect |
|---|---|
| `false` | Never retried, whatever the policy says |
| `true` | Retried while attempts are left, even when `retryable_errors` does not name the failure |
| Not given | The policy decides |

The [host contract](Reference-Host-Contract#errors) has the same for Python and WebAssembly.

### Let the policy decide

Without `retryable`, a failure is retried when one of its names is in `retryable_errors` and attempts are left. A failure has up to three names:

| Name | Examples |
|---|---|
| The code the function chose, if any | `UPSTREAM_DOWN` |
| The error type | `Timeout`, `Exception`, `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow`, `RuntimeCrashed`. See [Error Codes](Reference-Error-Codes#error-types) |
| The code of its status | `CS_RUNTIME_TIMEOUT` for status `timeout`, `CS_RUNTIME_EXCEPTION` for status `error` |

The default list retries timeouts and does not retry exceptions. Common changes:

| To retry | Add |
|---|---|
| Errors that the function throws | `Exception` |
| Memory failures | `MemoryLimitExceeded`. The gateway's code `CS_RUNTIME_MEMORY_LIMIT` has no effect here |
| Every failure with status `error`, including limits and crashes | `CS_RUNTIME_EXCEPTION` |

These codes are never retried through the list, even if you add them: `CS_VALIDATION_FAILED`, `CS_VALIDATION_MANIFEST_INVALID`, `CS_VALIDATION_BUNDLE_TOO_LARGE`, `CS_VALIDATION_NAME_INVALID`, `CS_NOT_FOUND` and `CS_IDEMPOTENCY_CONFLICT`.

## How long Sous waits between attempts

The wait after attempt `n` is `base_ms`, doubled `n - 1` times. Sous varies it by up to `jitter_pct` percent, never lets it pass `max_ms`, and rounds it up to a whole second.

With the default settings:

| After attempt | Computed wait | Actual wait |
|---|---|---|
| 1 | about 0.5 s | 1 s |
| 2 | about 1 s | 1 to 2 s |
| 3 | about 2 s | 2 to 3 s |

codeQ holds the message during the wait. A waiting retry takes no room in the invoker and survives a restart of Sous.

If an invoker stops in the middle of an attempt, codeQ delivers the message again. The invoker finds the attempts that already ended in their activation records and continues after them. A function can run for longer than codeQ's 60-second lease, because the invoker renews the lease while the function runs.

## Follow the attempts of a call

Every attempt has its own **activation**, the record of one run. The first attempt has the activation ID that the asynchronous call returned. That activation shows only the first attempt, also when a later one succeeded.

To see how the call ended, read the tree of the first activation. The last child is the latest attempt:

```bash
cs invoke reconcile@prod --async
cs activation tree <activation_id>
```

The REST route is `GET /v1/tenants/{tenant}/activations/{id}/tree`.

Your function can tell that it runs as a retry:

| Field | Value |
|---|---|
| `ctx.trigger.source.attempt` | The number of the attempt, from `1` |
| `ctx.trigger.source.retry_of` | The activation ID of the first attempt. Only from the second attempt on |

The activation records have the same two fields under `trigger.source`.

When the policy allows more than one attempt, every attempt is recorded in full. [Activation sampling](Operators-Observability#activation-sampling) does not apply, because Sous counts attempts by their records.

## When a call fails permanently

A call fails permanently when:

- its last allowed attempt fails;
- an attempt fails with a failure that the policy does not retry;
- the function sets `retryable: false`.

With the default policy, that is the first failure. Sous then does two things:

1. It answers the codeQ task as `FAILED`, with a reason and the result of the last attempt. For a subscription, the producer of the message reads this answer. codeQ also keeps the task in the dead-letter queue of its topic.
2. It publishes a **dead-letter envelope** to the dead-letter topic, `cs.dlq.invoke` by default. The envelope holds the original call and the history of its attempts.

The two places serve different needs:

| | codeQ's dead-letter queue | The dead-letter topic |
|---|---|---|
| What it holds | The task itself | An envelope with the call and every attempt |
| Which failures | Every task that failed or ran out of deliveries | Only calls whose function failed permanently |
| Who can access it | The queue's owner: the tenant for a subscription's topic, the installation for `cs.invoke` and `cs.schedule` | The installation. Tenants cannot read or write it |
| Use it to | [Run the work again](#a-dead-letter-that-is-requeued-on-codeq) | See what failed, and alert on it |

A queued call whose function, alias or version no longer exists also fails at once. It is not retried, and no envelope is written.

### The dead-letter envelope

```json
{
  "schema": "cs.dlq.invoke.v1",
  "original_payload": { "activation_id": "...", "request_id": "...", "tenant": "acme-dev", "...": "..." },
  "last_error_code": "Timeout",
  "last_error_message": "...",
  "attempt_count": 3,
  "first_seen_at_ms": 1737302380100,
  "last_seen_at_ms": 1737302400123,
  "attempts": [
    { "attempt": 1, "activation_id": "...", "started_at_ms": 1737302380100, "duration_ms": 3001, "error_code": "Timeout", "error_message": "..." },
    { "attempt": 2, "activation_id": "...", "started_at_ms": 1737302385110, "duration_ms": 3002, "error_code": "Timeout", "error_message": "..." },
    { "attempt": 3, "activation_id": "...", "started_at_ms": 1737302397120, "duration_ms": 3000, "error_code": "Timeout", "error_message": "..." }
  ]
}
```

| Field | Meaning |
|---|---|
| `original_payload` | The call as it was queued |
| `last_error_code`, `last_error_message` | The error of the last attempt |
| `attempt_count` | How many attempts failed |
| `first_seen_at_ms` | When the first attempt started |
| `last_seen_at_ms` | When the envelope was written |
| `attempts` | One entry for each failed attempt. Its `activation_id` leads to the result and the log |

An error code is the code the function chose, or the error type when it chose none.

Each permanent failure has one envelope, even if codeQ delivers the failed message again. Sous does not consume the dead-letter topic and has no command to replay it. To process the envelopes, consume the topic with the installation's codeQ credential.

## A dead letter that is requeued on codeQ

To run a dead letter again, put it back on its queue with codeQ's admin API:

| Requeue | Route |
|---|---|
| One task | `POST /v1/codeq/admin/tasks/{id}/requeue` |
| The dead letters of a topic | `POST /v1/codeq/admin/queues/{command}/dlq/requeue?limit=N`. `limit` is 100 by default and 1000 at most |

Both need a key of the queue's tenant with the scope `codeq:dlq:manage` or `codeq:admin`. The key that Sous itself uses has neither. A task that is not a dead letter returns `409`.

codeQ delivers the task again under the same ID, and its count of deliveries starts over. What Sous runs depends on why the task became a dead letter:

| Why it was a dead letter | What happens after the requeue |
|---|---|
| The function failed permanently | The function runs again, with all the attempts of the retry policy |
| The task ran out of deliveries first, for example during a storage outage | The work continues with the next attempt of the policy. Attempts that already failed are not repeated |

This is the same for asynchronous calls, schedule ticks and subscription messages.

The results of the new run:

- Each new attempt has its own activation, a child of the first one in the tree. Its number continues: after two failed attempts, the next has `trigger.source.attempt` 3.
- The first activation keeps its failed status. Read the last child of the tree for the new result.
- If the work fails permanently again, it is a dead letter again, and you can requeue it again. Sous writes another envelope, which lists the attempts of all the runs. The envelopes are named `dlq_<request_id>`, `dlq_<request_id>_2` and so on.

### When a requeue does not run the work

Sous asks codeQ whether a task was requeued. codeQ's record of the task (`attemptLog` in `GET /v1/codeq/tasks/{id}`) keeps how its last ten deliveries ended. When Sous cannot tell that the task was requeued, it answers with the stored failure and does not run the function, so that work never runs twice by mistake. This happens when:

- the invoker stopped right after it took the requeued task, before the attempt left a record;
- codeQ did not answer;
- the task was returned because the invoker or the tenant had no room so many times that the failed delivery is no longer among the last ten.

The task is then a dead letter again. Requeue it once more. The invoker logs a warning when it cannot read codeQ or the records.

## When the platform fails, not the function

Sometimes Sous cannot run a call, or cannot record its result, because storage or codeQ does not answer. This does not count as an attempt. The message returns to the queue and is delivered again after 1 s, 4 s, 16 s and so on, up to 5 minutes.

codeQ limits how often it delivers a message:

| Queue | Deliveries |
|---|---|
| `cs.invoke` and `cs.schedule` | 20 |
| A subscription's topic | The number that the producer or codeQ's configuration sets, 5 by default |

Each retry of the policy also uses one delivery. On a subscription's topic, the deliveries can therefore run out before `max_attempts` is reached.

After the last delivery, codeQ moves the task to its own dead-letter queue. Sous writes **no** envelope for it, so watch both places.

### When there is no room

A call that finds its tenant at its share of the invoker, or its function at `max_concurrency`, returns to the queue. This uses neither an attempt nor a delivery. The wait grows from about 1 second to 5 minutes.

codeQ allows 1000 such returns by default, which is more than three days of waiting. After that, each return counts as a delivery.

## Schedules and subscriptions

- **Schedules.** Between two attempts, a tick does not count as running. With `overlap_policy: skip`, a later tick can therefore run while an earlier one waits for its retry. See [Schedule](Event-Sources-Schedule).
- **Subscriptions.** The producer reads the function's outcome from the codeQ task: completed when an attempt succeeded, failed when the call failed permanently. Both carry an object with `activation_id`, `request_id`, `status` and `duration_ms`, and with `result` and `error` when there is one. See [codeQ Topics](Event-Sources-codeQ-Topics).

## Monitor retries

The invoker exposes these counters at `/metrics`, without labels:

| Metric | Counts |
|---|---|
| `cs_invoke_retry_total` | Failed attempts that will be retried |
| `cs_invoke_retry_success_total` | Calls that succeeded after a failed attempt |
| `cs_invoke_dlq_total` | Calls that failed permanently |

An increase in `cs_invoke_dlq_total` means that functions are failing permanently. It does not count tasks that ran out of deliveries.

Every attempt also counts in `cs_invocations_total` under its own status. A tick that returns to the queue counts in `cs_schedule_ticks_total{outcome="retry"}`. For each attempt it will retry, the invoker logs `retry scheduled` with the tenant, the activation ID, the attempt and the error code.

## Next steps

- [codeQ](Enabled-Services-codeQ): the queue, its credentials and its scopes.
- [Observability](Operators-Observability): metrics and alerts.
- [Configuration Reference](Operators-Configuration-Reference#cs_invoker_pool): every setting of the invoker.
- [Error Codes](Reference-Error-Codes): what each failure means.
