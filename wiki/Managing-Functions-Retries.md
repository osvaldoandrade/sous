# Managing Functions: Retries and Dead Letters

This document describes what Sous does when a function fails: which
work is run again, how the attempts are spaced and recorded, and where
work ends up that failed for good. The short version is that Sous
retries only the work nobody waits for, that it does so through codeQ,
and that every attempt is an activation of its own.

## Which work is retried

An invocation takes one of two paths.

A call whose caller waits for the answer is never retried by Sous.
That is an HTTP request to the gateway, a synchronous call to the
control plane's `:invoke` endpoint, and a Cadence activity. The caller
gets the outcome, or an error, and decides itself whether to repeat
the call. An HTTP client that wants a repeated request to be safe
sends an `Idempotency-Key` (see [HTTP](Event-Sources-HTTP)). Cadence
applies the retry policy of the activity.

Work that nobody waits for goes through codeQ and is retried there,
when the retry policy says so. That is:

- an API call with `"mode":"async"`, which is answered `202` with
  `{"activation_id": ..., "status": "queued"}`;
- a tick of a schedule;
- a message of a subscription.

The invoker consumes this work from the platform topics `cs.invoke`
and `cs.schedule` and from the tenants' subscription topics
(`internal/roles/invoker/queued.go`).

## The retry policy

The policy is set for the whole installation, under
`cs_invoker_pool.retry` in the configuration:

```yaml
cs_invoker_pool:
  retry:
    max_attempts: 1          # 1 disables retry; at most 10
    base_ms: 500
    max_ms: 30000
    jitter_pct: 20
    retryable_errors:
      - CS_RUNTIME_TIMEOUT
      - CS_RUNTIME_DEPENDENCY_ERROR
      - CS_RATE_LIMITED
      - Timeout
    dlq_topic: ""            # empty = plugins.messaging.codeq.topics.dlq_invoke
```

| Setting | Meaning | Default |
| --- | --- | --- |
| `max_attempts` | How often the work runs at most, the first run included. `1` means no retry. A value above `10` or below `0` fails the load of the configuration. | `1` |
| `base_ms` | The wait after the first failed attempt. It doubles with each further attempt. | `500` |
| `max_ms` | The longest wait. | `30000` |
| `jitter_pct` | How far a wait is moved at random, in percent, either way. | `20` |
| `retryable_errors` | The failures that are repeated. An empty list means the default list. | the four names above |
| `dlq_topic` | The dead-letter topic. Empty means `plugins.messaging.codeq.topics.dlq_invoke`. | `cs.dlq.invoke` |

The default policy does not retry. An operator opts in by raising
`max_attempts`. There is no setting per function, per schedule or per
subscription: a version's configuration carries no retry policy, and
the API has no field for one.

## What counts as a failure

An attempt failed when the function did not reach an outcome with
status `success`: it threw, it returned something that is not a valid
result, it ran into its timeout, it passed one of its limits (memory,
processor time, call depth), or its process ended without an answer.
A function that returns a response
with a `5xx` `statusCode` succeeded as far as the platform is
concerned, and is not retried.

A function may say itself whether its failure is worth repeating: a
failure it chose carries a `code` of its own and `retryable` (see
[the host contract](Reference-Host-Contract#errors)). The word of the
function comes first:

- `retryable: false` is never repeated, whatever `retryable_errors`
  says;
- `retryable: true` is repeated while attempts are left, whether or not
  `retryable_errors` names it;
- without `retryable`, the policy decides by the names of the failure,
  as below.

A failed attempt without a word of the function is repeated when it
has a name on `retryable_errors` and attempts are left. A failure has
up to three names, and any one matches:

- the code the function chose, such as `UPSTREAM_DOWN`, when it chose
  one;
- the error type the runtime reported, such as `Timeout`,
  `Exception`, `MemoryLimitExceeded`, `CPULimitExceeded`,
  `StackOverflow` or `RuntimeCrashed` (see
  [Error Codes](Reference-Error-Codes#error-types));
- the code of its status: `CS_RUNTIME_TIMEOUT` for an attempt that
  ended with status `timeout`, `CS_RUNTIME_EXCEPTION` for one that
  ended with status `error`, whatever its error type.

The default list repeats timeouts and does not repeat exceptions. To
repeat exceptions as well, add `Exception` or `CS_RUNTIME_EXCEPTION`
to the list. `CS_RUNTIME_EXCEPTION` repeats every failure with status
`error`, the limits and `RuntimeCrashed` included; to repeat only
some, name their error types. `CS_RUNTIME_MEMORY_LIMIT`, the code the
HTTP gateway answers for a memory failure, is not a name the policy
matches: write `MemoryLimitExceeded`. None of the error types of the
limits is in the default list. A few codes are never repeated,
whatever the list says: `CS_VALIDATION_FAILED`, `CS_VALIDATION_MANIFEST_INVALID`,
`CS_VALIDATION_BUNDLE_TOO_LARGE`, `CS_VALIDATION_NAME_INVALID`,
`CS_NOT_FOUND` and `CS_IDEMPOTENCY_CONFLICT`
(`internal/domain/retry.go`).

## How an attempt is repeated

There is one attempt per delivery of the message. When an attempt
fails and the policy repeats it, the invoker returns the message to
codeQ and asks for it back after the wait of the policy. The queue
holds the message meanwhile, not a worker, so a waiting retry uses no
place in the invoker and survives a restart of Sous.

The wait after attempt `n` is `base_ms` doubled `n - 1` times, capped
at `max_ms`, and then moved by up to `jitter_pct` percent either way.
codeQ counts in whole seconds: the fraction of a wait is dropped, and
the shortest wait is one second. With the defaults, the waits after
the first three failed attempts are computed as about 0.5 s, 1 s and
2 s, and the queue holds the message for 1 s, 1 s and 1 to 2 s.

When the message comes back, the invoker finds the attempts that
already ran by their activation records and does not run them again;
it runs the next one. The same holds for a message that is delivered
again for another reason, for example because the process that held it
died: the work continues where the attempts stopped.

The lease of a message is 60 seconds and is renewed while the function
runs, so a function that runs longer than the lease still runs once.

## Every attempt is an activation

The first attempt has the activation ID of the work itself: for an
asynchronous API call, the ID the caller was given in the `202`
answer. Each later attempt has an activation of its own, whose ID is
derived from the first one and the number of the attempt, so that a
message delivered again finds the attempts that already ran.

The attempts are tied together in three ways:

- The later attempts are listed as children of the first in
  `GET /v1/tenants/{tenant}/activations/{id}/tree`.
- The trigger of every attempt carries `source.attempt`, the number of
  the attempt, starting at `1`. From the second attempt on it also
  carries `source.retry_of`, the activation ID of the first.
- The function sees both as `ctx.trigger.source.attempt` and
  `ctx.trigger.source.retry_of`, and can use them to behave
  differently on a retry.

Reading the first activation therefore shows the first attempt only.
To learn how a retried invocation ended, read its tree and then the
last child:

```bash
cs invoke reconcile@prod --async
cs activation tree $ACTIVATION_ID
```

`CONTROL_URL`, `TENANT` and `ACTIVATION_ID` stand for the address of
the control plane (`http://127.0.0.1:8080` on the local stack), the
tenant and the `activation_id` of the `202` answer.

Work whose policy allows more than one attempt is always recorded in
full. Activation sampling does not apply to it, because the attempts
are counted by their records.

## When no attempt is left

Work has failed for good when its last allowed attempt failed, when
an attempt failed with a failure that is not on `retryable_errors`, or
when the function called its failure not retryable.
With the default policy that is the first failed run. Two things
happen then.

The message is answered on codeQ as `FAILED`, with the result of the
last attempt and a reason. Whoever created the task reads that on
codeQ; for a subscription this is the producer of the message.

A dead-letter envelope is published to the dead-letter topic, on the
installation's own queues. Its name on the queue is derived from the
request, so it is there once, however often the failed message is
delivered again. The body has the schema `cs.dlq.invoke.v1`:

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

`original_payload` is the invocation as it was queued. `attempts` is
the history: one entry per failed attempt, with the activation where
its result and its log are, when it began, its duration and its error.
`error_code` and `last_error_code` are the code the function chose for
its failure when it chose one, and its error type otherwise.
`first_seen_at_ms` is when the first attempt began, and
`last_seen_at_ms` when the envelope was written.

The dead-letter topic belongs to the installation, so tenants can
neither read nor write it. Sous does not consume it and has no command
to replay it: an operator who needs the envelopes consumes the topic
with the installation's codeQ credential.

codeQ has a dead-letter queue of its own for every topic, and the
failed message is there too: codeQ keeps every task that ended as
failed among the dead letters of its topic, whatever failed it. So the
dead letters of `cs.invoke` and `cs.schedule` on codeQ, and those of a
subscription's topic, hold the work whose function failed for good next
to the messages that ran out of deliveries.

## Failures that are not the function's

Sometimes work cannot be carried out or recorded for a reason that has
nothing to do with the function, such as storage or codeQ not
answering. Such a failure does not count as an attempt. The message
goes back to the queue with the driver's own delay, which grows from
1 second by a factor of four (1 s, 4 s, 16 s, and so on) up to
5 minutes, and is delivered again.

A message on the installation's topics (`cs.invoke`, `cs.schedule`) is
allowed 20 deliveries, which leaves room for the ten attempts a policy
may ask for and for a long outage. After the last one codeQ moves the
task to its own dead-letter queue. That is a different place from the
dead-letter topic above, and no dead-letter envelope is written for
it.

Waiting for room uses none of these deliveries. Work that finds its
tenant at its share or its function at `max_concurrency` goes back to
its queue without using an attempt, and without codeQ counting the
delivery: nothing ran. That holds for the installation's topics and for
the topic of a subscription. The wait doubles from about a second up to five
minutes each time the work goes back. codeQ lets a task come back this
way a thousand times unless it is set otherwise, which is more than
three days of waiting; after that each return counts as a delivery.

A message of a subscription is a task on the tenant's own queue, and
whoever created it, or codeQ's own setting, decides how many deliveries
it has: five unless one of them says otherwise. Every delivery uses one
of them, the retries of the policy included. If the task runs out
before the policy does, codeQ dead-letters it in the same way.

A message that is delivered again after it was finished, for example
because the process died before codeQ learned the answer, runs
nothing: the stored outcome answers it.

## A dead letter that is requeued on codeQ

An administrator of the tenant on codeQ can put a dead letter back on
its queue (`POST /v1/codeq/admin/tasks/{id}/requeue`, with the scope
`codeq:dlq:manage` or `codeq:admin`; the installation's own key has
neither). `POST /v1/codeq/admin/queues/{command}/dlq/requeue?limit=N`,
with the same scopes, does it for the dead letters of a topic: 100 of
them unless `limit` says otherwise, and 1000 at most. codeQ then
delivers the same task again, under the same ID: its count of
deliveries starts over at 1, and its earlier result is gone. A
completed task is no dead letter, and codeQ answers its requeue with
`409`. What Sous does with a requeued task depends on why the task was
a dead letter.

- **It ran out of deliveries before its work was done**, for example
  during an outage of the storage. Nothing is on record for the work
  that did not run, so it runs now, with all the deliveries of the task
  ahead of it. Attempts that did run and failed are on record and are
  not run again; the next attempt of the retry policy is the one that
  runs.
- **Its function failed for good.** The invocation is on record with
  its outcome, and Sous runs the work again. Its attempts start over,
  with the whole retry policy ahead of them.

This holds for queued invocations, the ticks of schedules and the
messages of subscriptions alike.

Each attempt after the requeue is an activation of its own, as every
attempt is. The attempts are numbered after the ones on record: when
two attempts ran before the requeue, the next one has
`trigger.source.attempt` 3. Each carries `retry_of`, the activation ID
of the first attempt, and is listed under the first activation in
`GET /v1/tenants/{tenant}/activations/{id}/tree`. The activation the
caller was given keeps its failed outcome. The outcome of the new run
is on the new activations: read the tree and then the last child.

Work that fails for good again after a requeue is answered on codeQ as
failed and is a dead letter there again, which can be requeued again.
Sous publishes a dead-letter envelope for that run too. The envelope
of the first run is named `dlq_<request_id>` on the queue, that of the
second run `dlq_<request_id>_2`, and so on with the number of the run.
The envelope of a later run lists every attempt of every run.

Sous learns of the requeue from codeQ. codeQ keeps on a task how its
last ten deliveries ended (`attemptLog` in
`GET /v1/codeq/tasks/{id}`), and the log survives a requeue. A
delivery that finds the final failure on record asks codeQ. The task
was requeued when a delivery of it ended as failed and every delivery
since went back uncounted, as work does that found no room. A message
whose answer codeQ never got, because the process died before
answering, is not a requeued one: the stored outcome answers it and
nothing runs.

The work of a requeued dead letter does not run again in three cases:

- A delivery after the requeue ended in another way before an attempt
  left a record, for example because the invoker died right after
  taking the task.
- codeQ cannot be asked.
- The task went back for want of room so often before a place was
  found that the failed delivery is no longer among the ten that codeQ
  keeps. Work that had a place at the invoker and waited only for its
  function is not such a case: Sous remembers that delivery.

The task is then answered with the stored failure and is a dead letter
again, and can be requeued again. The invoker logs a warning when it
cannot read codeQ or the records.

## Schedules and subscriptions

A tick of a schedule is retried like any other queued work. Between
the attempts of a tick the schedule does not count as running, so
under `overlap_policy: skip` a later tick may run while an earlier one
waits for its retry. See [Schedule](Event-Sources-Schedule).

For a subscription, the answer of the codeQ task is the outcome of the
function. A task that succeeded, at the first attempt or at a later
one, is answered as completed with an object that has `activation_id`,
`request_id`, `status`, `duration_ms`, `result` and `error`; a task
that failed for good is answered as failed with the same object. See
[codeQ Topics](Event-Sources-codeQ-Topics).

## Observing retries

The invoker exposes three counters at `/metrics`. They have no labels.

| Series | Counts |
| --- | --- |
| `cs_invoke_retry_total` | Failed attempts that will be repeated. |
| `cs_invoke_retry_success_total` | Work that succeeded after a failed attempt. |
| `cs_invoke_dlq_total` | Work that failed for good and was dead-lettered. |

Every attempt also counts in `cs_invocations_total` under its own
status, and a tick that is returned to the queue counts in
`cs_schedule_ticks_total{outcome="retry"}`. The invoker logs
`retry scheduled` with the tenant, the activation ID, the number of
the attempt and the error for each attempt it will repeat.

## Related pages

- [Configuration Reference](Operators-Configuration-Reference) for
  `cs_invoker_pool.retry`.
- [codeQ](Enabled-Services-codeQ) for the queue, its credentials and
  its delivery.
- [Observability](Operators-Observability) for the metrics.
- [Migrations](Operators-Migrations) for what changed when retries
  moved to the queue.
