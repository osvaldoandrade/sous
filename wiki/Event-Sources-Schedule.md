# Event Sources: Schedule

A **schedule** runs a function at an interval ("every 30 seconds") or on a cron rule ("at 03:00 in São Paulo"). Use one for periodic work that nobody waits for: reconciliation, exports, nightly reports.

codeQ, the task queue Sous uses, puts a **tick** on a queue at each time of the rule. An invoker takes the tick and runs the function. There is no scheduler process.

## Before you start

- A running Sous and a session of the CLI. See [Getting Started](Developers-Getting-Started).
- Your token needs the action `cs:schedule:create`.

## Create a schedule

1. Create a function from the template for schedules. A function from the default template, `http-handler`, fails on a tick with `WRONG_TRIGGER`.

   ```bash
   cs fn init nightly --template scheduled-job
   ```

2. Publish it, and let schedules run it:

   ```bash
   cs fn deploy nightly --alias prod --invoke-schedule-roles role:worker
   ```

3. Create the schedule:

   ```bash
   cs schedule create nightly-run --every 30s --function nightly@prod
   ```

4. Wait for the first tick, then list the runs:

   ```bash
   cs activation list --function nightly
   ```

   Each run appears with the trigger `schedule`. Read its log with `cs logs <activation_id>`.

The first tick comes at the first time of the rule, not when you create the schedule. To stop it, run `cs schedule delete nightly-run`.

## Choose an interval or a cron rule

| | Interval | Cron |
|---|---|---|
| Use it for | Work that repeats steadily, and anything more often than once a minute | Work at a time of day, week or month |
| Flags | `--every 30s`, `--every 5m`, or a number of seconds | `--cron '0 3 * * *'`, and `--tz America/Sao_Paulo` |
| Range | 1 second to 24 hours | Once a minute at most |
| Time zone | None | An IANA name. `UTC` by default |

You give one or the other, never both. For a run at a fixed time each day, use cron: it follows the time zone and its daylight saving changes.

A cron rule has five fields: minute, hour, day of month, month, day of week. Sunday is `0` or `7`. Six fields, for seconds, are refused.

| Rule | Runs |
|---|---|
| `*/5 * * * *` | Every five minutes |
| `*/15 * * * *` | At `:00`, `:15`, `:30` and `:45` |
| `0 9-17 * * 1-5` | Every hour from 09:00 to 17:00, Monday to Friday |
| `0 3 1 * *` | At 03:00 on the first day of each month |
| `0 0 * * 0` | At midnight on Sunday |

These macros work too: `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight` and `@hourly`. `@daily` is `0 0 * * *`.

## Let schedules run the function

A schedule runs the function as the service principal `sp:cs-scheduler`, not as you. The principal has two roles, `role:worker` and `sp:cs-scheduler`. The version must list at least one of them in `authz.invoke_schedule_roles`, which you set at publish with `--invoke-schedule-roles`. Either one has the same effect. The list is empty by default, and then every tick is skipped.

This list covers schedules only. It does not let anyone call the function over HTTP or from Cadence.

You can create a schedule for a version that does not allow it. The schedule exists, but the function never runs. The person who publishes the function decides, not the person who creates the schedule.

## Fields of a schedule

| Field | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | Required | A lowercase letter, then 2 to 63 lowercase letters, digits, `_` or `-`. Unique in the namespace |
| `kind` | string | `cron` if `cron` is set, otherwise `interval` | `interval` or `cron` |
| `every_seconds` | integer | | The interval, 1 to 86,400 |
| `cron` | string | | The cron rule |
| `tz` | string | `UTC` | The time zone of the cron rule |
| `ref` | object | Required | `function`, and `alias` or `version`. With both, the version wins |
| `payload` | any JSON | `null` | The function's event at every tick |
| `overlap_policy` | string | `skip` | `skip`, `queue` or `parallel`. See [Overlap](#when-a-run-is-still-going-on) |
| `jitter_ms` | integer | `0` | Upper bound of a delay, 0 to 3,600,000. See [below](#spread-schedules-with-jitter) |

Sous adds `tenant`, `namespace`, `enabled` and `created_at_ms`. `enabled` is always `true` for a schedule you create, and no route changes it. The tenant comes from the path and must be your token's.

An interval schedule:

```json
{
  "name": "reconcile-every-30s",
  "every_seconds": 30,
  "overlap_policy": "skip",
  "ref": { "function": "reconcile", "alias": "prod" },
  "payload": { "mode": "drift-check" }
}
```

A cron schedule:

```json
{
  "name": "nightly-report",
  "kind": "cron",
  "cron": "0 3 * * *",
  "tz": "America/Sao_Paulo",
  "overlap_policy": "skip",
  "ref": { "function": "nightly-report", "alias": "prod" },
  "jitter_ms": 30000
}
```

> **Note:** Always give `ref` an alias or a version. The control plane accepts a schedule without either, but its ticks fail and never run the function. The CLI refuses it.

### Alias or version

The `ref` is resolved at each tick. With an alias, the next tick after you move the alias runs the new version, and a run in progress finishes on the old one. Moving it back works the same way. An invoker in another process may take up to a second to see the move ([details](Programming-Model-Functions#lifecycle-draft-version-alias)). With a version, every tick runs that version.

### The payload is fixed

Every tick sends the same `payload`, with no templates or substitution. A function that needs the time reads it itself, and one that needs state between ticks uses `cs.kv`. Set the payload with `--payload <file>` or `--data '<json>'`.

### Spread schedules with jitter

`jitter_ms` (`--jitter 5s`) delays each tick so that schedules with the same rule do not all start together. The delay is between zero and the bound, and is always the same for one schedule. It is computed from the tenant, namespace and name.

## Change or delete a schedule

`cs schedule update` replaces the schedule. It takes the flags of `cs schedule create`:

```bash
cs schedule update nightly-run --function nightly@prod --cron '*/5 9-17 * * 1-5' --tz America/Sao_Paulo
```

> **Note:** An update is a replacement, not a patch. A flag or field you leave out goes back to its default, the payload included.

- The name, the creation time and `enabled` stay. To rename a schedule, delete it and create another.
- If the interval, the cron rule or the time zone changes, the pending tick is dropped. The next one comes at the first time of the new rule.
- If only the function, payload, jitter or overlap policy changes, the next tick does not move.
- A tick that waits on the queue runs the schedule as it is when the tick is taken.

`cs schedule delete <name>` stops the ticks. If codeQ cannot be reached at that moment, the delete still succeeds, and Sous removes the rule from codeQ later.

## API routes

All paths start with `/v1/tenants/{tenant}/namespaces/{namespace}`.

| Action | Route | Action the token needs | Success |
|---|---|---|---|
| Create | `POST /schedules` | `cs:schedule:create` | `201` and the schedule |
| List | `GET /schedules?limit=&cursor=` | `cs:schedule:read` | `200` and a page, by name |
| Read | `GET /schedules/{name}` | `cs:schedule:read` | `200` and the schedule |
| Update | `PUT /schedules/{name}` | `cs:schedule:update` | `200` and the schedule |
| Delete | `DELETE /schedules/{name}` | `cs:schedule:delete` | `204` |

The body of an update is that of a create, without `name`:

```bash
curl -X PUT \
  -H "Authorization: Bearer $(cs auth token)" \
  -H "Content-Type: application/json" \
  -d '{"cron": "*/5 9-17 * * 1-5", "tz": "America/Sao_Paulo", "ref": {"function": "nightly", "alias": "prod"}}' \
  "<api-url>/v1/tenants/<tenant>/namespaces/default/schedules/nightly-run"
```

| Error | Cause |
|---|---|
| `400 CS_VALIDATION_NAME_INVALID` | The name breaks the rule for names |
| `400 CS_VALIDATION_FAILED` | A field is out of range, both `cron` and `every_seconds` are set, or codeQ refused the rule |
| `404 CS_NOT_FOUND` | No schedule has the name. An update never creates one |
| `409 CS_ALREADY_EXISTS` | A create used a name that is taken. The existing schedule stays as it is |
| `503 CS_CODEQ_UNAVAILABLE` | codeQ does not let Sous manage schedules. See [Troubleshooting](#troubleshooting) |

No route runs a schedule on demand. To run the function now, use `cs invoke`. The [REST API](Developers-REST-API) covers authentication and [pagination](Developers-REST-API#32-pagination-model).

## When a run is still going on

`overlap_policy` decides what a tick does while an earlier run of the same schedule has not finished.

| Policy | What happens | Use it when |
|---|---|---|
| `skip` (default) | The tick is skipped. The first tick after the run ends starts the next one | Two runs must not overlap, and a missed run does no harm |
| `queue`, `parallel` | Every tick runs, next to the earlier one if there is room | Every tick must run |

`queue` and `parallel` behave the same today.

With either, the version's `maxConcurrency` limits how many run at once in one invoker process. A tick without a place goes back to the queue and returns after a pause that doubles from about a second up to five minutes. With `maxConcurrency` 1, ticks run one at a time in each invoker process, but not necessarily in order. If the function is always slower than the rule, ticks pile up on the queue.

With `skip`, a slow function runs less often than its rule: at 90 seconds per run and a tick every 30 seconds, the ticks in between are skipped.

`skip` works with a mark that the invoker sets before the run and removes after it. If the invoker dies during a run, the mark expires `timeoutMs` plus five seconds after it was set, and ticks run again.

## What the function receives

The event is the schedule's `payload`. The rest is in `ctx`:

| Field | Value |
|---|---|
| `ctx.trigger.type` | `schedule` |
| `ctx.trigger.source.schedule_name` | The schedule's name |
| `ctx.trigger.source.tick_id` | The ID of the tick on codeQ. It does not give an order |
| `ctx.trigger.source.attempt` | `1` for the first attempt |
| `ctx.trigger.source.retry_of` | From the second attempt on, the activation ID of the first |
| `ctx.principal.sub` | `sp:cs-scheduler` |
| `ctx.deadline_ms` | The start of the run plus the version's timeout. Time spent on the queue does not count |

The activation ID follows from the schedule and the tick. If codeQ delivers a tick again after its run has finished, the function does not run again. See [Idempotency](Programming-Model-Triggers-and-Schedules#idempotency).

## Failures and missed ticks

**The function fails.** The tick is retried only if the installation's [retry policy](Managing-Functions-Retries), `cs_invoker_pool.retry`, allows it. By default it does not. Each attempt is its own activation. After the last one, the tick goes to the dead-letter queue. The next tick of the schedule comes as usual. With `skip`, it may run while the failed one waits for its retry.

**The function, alias or version does not exist.** The tick fails. No activation is recorded.

**Storage does not respond.** The tick goes back to the queue and returns after 1 second, then after longer waits up to 5 minutes. This does not count as an attempt. After 20 deliveries codeQ moves the tick to its dead-letter queue.

**Sous was down.** codeQ continued to produce ticks. They wait on the queue and run when an invoker is back, one run per missed time. A `skip` schedule skips those that arrive while another runs.

**codeQ was down.** No ticks were produced. When it is back, codeQ fires one tick for all the missed times and continues with the next one.

If you need durable timers, or exactly one run for each time, use a [Cadence workflow](Programming-Model-Workflows).

## How it works

```mermaid
sequenceDiagram
  participant U as You
  participant C as Control plane
  participant K as CefasDB
  participant Q as codeQ
  participant I as Invoker

  U->>C: create the schedule
  C->>Q: register the rule
  C->>K: store the schedule
  loop at each time of the rule
    Q->>Q: put a tick on cs.schedule
    I->>Q: take the tick
    I->>K: read the schedule and the version
    alt deleted, disabled, not allowed, or still running (skip)
      I->>Q: answer: skipped
    else
      I->>I: run the function
      I->>K: record the activation
      I->>Q: answer: the outcome
    end
  end
  loop at start, then every minute
    C->>Q: compare the rules with the schedules and correct them
  end
```

- **codeQ judges the rule.** The control plane registers it first. If codeQ refuses it, nothing is stored.
- **The tick names the schedule and nothing else.** The invoker reads the schedule when it takes the tick.
- **Names on codeQ.** A rule is called `cs-` and 40 hexadecimal characters, a digest of the tenant, namespace and name. An interval becomes `@every <n>s`.
- **The stored schedules are the truth.** When it starts and then every minute, the control plane adds missing rules, corrects different ones and removes those without a schedule.
- **Consumers.** Each invoker process handles up to four ticks at once, or fewer if `cs_invoker_pool.workers.threads` is below four. A long run holds its place, and the invoker keeps the tick's 60-second lease alive while it runs.

## Configure the installation

```yaml
plugins:
  messaging:
    codeq:
      topics:
        schedule: cs.schedule   # where codeQ puts the ticks; this is the default
cs_invoker_pool:
  retry:
    max_attempts: 1             # 1 means a failed tick is not retried
```

The installation's codeQ API key (`plugins.messaging.codeq.credential`) needs:

- **the scope `codeq:schedules:manage`**, or `codeq:admin`, to create schedules;
- **the worker scopes**, to take the ticks. Without them schedules exist but nothing runs, even with `codeq:admin`.

Tenants' own codeQ keys need neither. See [what the scopes open](Enabled-Services-codeQ#what-the-scopes-open).

The settings under `cs_scheduler` are ignored. Remove them if your file still has them.

There is no limit on how many schedules a tenant creates. Many one-second schedules can overload codeQ.

## Monitor schedules

`cs_schedule_ticks_total{outcome}`, on `/metrics` of the invoker, counts ticks by what happened to them:

| `outcome` | Meaning |
|---|---|
| `ran` | The function ran and succeeded |
| `skipped` | The tick was answered without a run |
| `failed` | The tick failed permanently |
| `retry` | The tick went back to the queue: for a retry, for jitter, or because there was no room |

Ticks that went back because storage or codeQ did not respond are not counted.

`cs_invocations_total{trigger="schedule"}` and `cs_invocation_duration_seconds{trigger="schedule"}` count and time the runs. The Grafana dashboard `deploy/observability/control-plane.json` shows the ticks.

Creating, updating and deleting a schedule write the audit events `schedule.create`, `schedule.update` and `schedule.delete`. Read them with `cs audit list --action schedule.create`. Ticks write none.

See [Observability](Operators-Observability) for all metrics.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Create fails with `503 CS_CODEQ_UNAVAILABLE` and names `codeq:schedules:manage` | The installation's codeQ key has neither that scope nor `codeq:admin` | Issue a key that has it. For an old local stack, run `make stack-reset`, then `make stack-up` and `make stack-config` |
| Create fails with `400 CS_VALIDATION_FAILED` | A field or the rule is not valid. If codeQ refused the rule, the message starts with "the schedule is not valid" | Correct what the message names |
| Update fails with `403 CS_AUTHZ_DENIED` | Your token lacks `cs:schedule:update` | [Grant the action](Operators-Migrations#changing-a-schedule-takes-a-new-action). For an old local stack, run `make stack-reset`, then `make stack-up` |
| The function did not run right after the create | The first tick comes at the first time of the rule | Wait for it |
| The function never runs and `skipped` grows | The version does not list a role of `sp:cs-scheduler`, or an earlier run has not finished | Publish with `--invoke-schedule-roles role:worker` and move the alias, or look at the running activation |
| `failed` grows | The function fails, or the function, alias or version does not exist | Run `cs activation list --function <name> --status error`, and check the alias with `cs alias list <name>` |
| The runs fail with `WRONG_TRIGGER` | The function comes from the template `http-handler` | Start from `--template scheduled-job`, or accept the trigger `schedule` in the handler |
| No outcome grows | No invoker runs, codeQ refuses its consumers, or the rule is not on codeQ | Look for `cannot consume topic cs.schedule` in the invoker's log, and for `cannot bring the schedules of the queue in line` in the control plane's |
| A `skip` schedule is silent for a while | An earlier run is still going on, or its invoker died | Wait: the mark expires `timeoutMs` plus five seconds after the run started |
| A cron schedule runs at the wrong time | `tz` is not the zone you expect | Check it with `cs schedule get <name> -o json` |
| Many runs follow a downtime of Sous | The ticks waited on the queue | Expected. `skip` drops those that would overlap |

## Not supported

- Cron rules with seconds. Use an interval.
- Pausing a schedule. Delete it and create it again.
- Skipping holidays. Check the date in the function.
- A rate limit across a tenant's schedules.

The [Roadmap](Reference-Roadmap) lists what is planned.

## Next steps

- [Triggers and Schedules](Programming-Model-Triggers-and-Schedules): compare schedules with the other triggers.
- [Retries and dead letters](Managing-Functions-Retries): retry failed ticks, and find the ones that failed permanently.
- [`cs schedule create`](Reference-CLI#cs-schedule-create): every flag of the command.
- [Functions](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities): roles and capabilities of a version.
