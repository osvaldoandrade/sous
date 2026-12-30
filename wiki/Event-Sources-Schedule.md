# Event Sources: Schedule

A schedule turns wall-clock time into invocations. It is one of the four first-class event sources of Sous, alongside HTTP, Cadence, and codeQ subscriptions. Sous has no scheduler process of its own: the ticks of a schedule are produced by codeQ's cron, and the invoker (the `invoker` role of `cs-server`) takes each tick from the queue and runs the function for it. The control plane (the `control` role) stores the schedule and keeps the rule on codeQ in line with the record.

A schedule is either an interval ("every 30 seconds") or a cron expression with a timezone. Intervals match the reconciliation loops of agent automation: reconcilers, drift detectors, and steady-state probes want "every 30 seconds, forever" and do not want timezone-aware skips, DST shifts, or month-boundary surprises. Cron schedules, added in epic E4.01, cover the cases that need calendar alignment, such as nightly reports. The validator that gates the two kinds is `Validate` in `internal/app/schedules`.

Because codeQ produces the ticks, they do not depend on Sous being up. Ticks produced while no invoker runs wait on the queue and run when one is back. Delivery of a tick is at least once, and the activation ID of a tick follows from the tick, so a tick that codeQ delivers a second time continues its own invocation instead of starting another.

## Schedule model

A schedule is a tenant-scoped record of shape `(tenant, namespace, name, every_seconds, overlap_policy, ref, payload, enabled)`, with a small set of optional cron extensions. The Go definition is `Schedule` in `internal/domain/schedule.go`.

Field by field:

- `tenant` and `namespace` partition the schedule. Names are unique inside a `(tenant, namespace)` pair. Tenants cannot create schedules in other tenants; the control plane derives the tenant from the bearer principal, not from the request body.
- `name` is the operator-chosen handle. It follows the rule of function names, `[a-z][a-z0-9_-]{2,63}`; any other name is refused with `400 CS_VALIDATION_NAME_INVALID`. Deleting a schedule that does not exist returns `404 CS_NOT_FOUND`.
- `every_seconds` is the tick interval for interval schedules. The validator constrains it to `[1, 86400]`.
- `overlap_policy` is one of `skip`, `queue`, or `parallel`. Defaults to `skip` when omitted. See "Overlap policies" below for the semantics.
- `ref` is a `ScheduleRef` of shape `(function, alias?, version?)`. The reference resolves to a concrete numeric version when a tick is handled, not at schedule-create time, so a promotion of an alias takes effect on the next tick without rewriting the schedule.
- `payload` is a static JSON value (`any` in Go) that becomes the function's `event` on every tick.
- `enabled` is `true` on every schedule the API creates. A record with `enabled: false` has its rule paused on codeQ, and a tick of it that still arrives is answered as skipped. No REST endpoint changes the field: an update keeps it as it is.

Optional cron extensions, added in E4.01 and append-at-bottom so prior records round-trip unchanged:

- `kind` is `"interval"` (default) or `"cron"`.
- `cron` is a 5-field expression (minute, hour, day-of-month, month, day-of-week) or one of the macros `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, `@hourly`.
- `tz` is an IANA timezone (e.g. `America/Sao_Paulo`). Defaults to `UTC`.
- `jitter_ms` delays every tick of the schedule by a fixed offset in `[0, jitter_ms)` derived from `fnv64a(tenant|namespace|name)`, so that schedules with the same rule do not all start at once. Capped at one hour.

A worked interval schedule:

```json
{
  "name": "reconcile-every-30s",
  "every_seconds": 30,
  "overlap_policy": "skip",
  "ref": { "function": "reconcile", "alias": "prod" },
  "payload": { "mode": "drift-check" }
}
```

A worked cron schedule:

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

The `ref` resolves to an alias or version when the tick is handled. If a schedule targets `reconcile@prod` and the `prod` alias moves from version 17 to version 18, the next tick runs version 18; in-flight invocations of version 17 are unaffected. If a schedule pins an explicit `version: 17`, every tick runs version 17 (until the schedule is updated to another reference). This late binding is intentional: operators promote aliases and the schedule follows.

The `payload` is static. There is no template interpolation, no `{{now}}` substitution, no per-tick computed body. Functions that need per-tick state keep it with `cs.kv`. A function that wants the current wall-clock time reads it inside the function body; the tick does not carry it. This keeps schedules pure data: two schedules with identical specs produce identical events on every tick, which makes recorded-and-replayed testing tractable.

### Validation rules

The control plane rejects malformed create and update requests with `CS_VALIDATION_FAILED` (HTTP 400). The validator is `Validate` in `internal/app/schedules`, and an update is held to the same rules as a create. The rules in summary:

- `name` length is `[3, 64]` after trimming surrounding whitespace.
- `kind` is `"interval"`, `"cron"`, or empty. Empty defaults to `cron` if `cron` is set, otherwise `interval`.
- For `kind=interval`, `every_seconds` is in `[1, 86400]`. Operators wanting daily ticks at a fixed time of day should use `kind=cron` with `@daily`, which honors timezone and DST.
- For `kind=cron`, the expression must parse via `internal/scheduler/cron.go` (`ValidateCron`) and the timezone (default `UTC`) must load via `time.LoadLocation`.
- `cron` and `every_seconds` are mutually exclusive. Supplying both returns `CS_VALIDATION_FAILED`.
- `jitter_ms` is in `[0, 3_600_000]`.
- `overlap_policy` is `skip`, `queue`, or `parallel`. Empty defaults to `skip`.
- `ref.function` is non-empty and at most 64 characters. `ref.alias`, when given, must be a valid alias name, and `ref.version` must not be negative. A version greater than zero takes precedence over the alias when the tick is handled.

A request that passes these checks is then put to codeQ, which is the judge of the rule. A rule that codeQ refuses is also answered `400 CS_VALIDATION_FAILED`, with codeQ's reason in the message, and nothing is stored. The one known difference between the two parsers is the day of week: Sous's validator takes both `0` and `7` for Sunday, codeQ takes only `0`. Write Sunday as `0`.

## Tick generation

Creating a schedule registers a rule with codeQ's cron (`PUT /v1/codeq/admin/schedules/{name}`) on the installation's own tenant. At every slot of the rule codeQ puts one message, a tick, on the installation's schedule topic (`plugins.messaging.codeq.topics.schedule`, default `cs.schedule`). The translation of a record into a rule is `RuleOf` in `internal/scheduler/queue.go`, which the control plane puts on codeQ with the schedule's tick as the message (`brokerSchedule` in `internal/roles/control/schedules.go`):

- An interval schedule becomes the rule `@every <n>s`.
- A cron schedule passes its expression and its timezone through unchanged.
- The name of the rule on codeQ is `cs-` followed by 40 hexadecimal characters, a digest of the tenant, the namespace and the schedule's name. Rule names on codeQ are shared by the whole installation and shorter than Sous allows, which is why the name is a digest.
- The tick names the schedule (`tenant`, `namespace`, `name`) and nothing else. What runs is read when the tick is handled, so a schedule that was updated in between runs as it is now.

The first tick of a new schedule comes at the first slot of its rule, not at the moment the schedule is created. An interval schedule of 30 seconds does not run once at creation; a cron schedule runs for the first time at its next matching minute.

Updating a schedule replaces its rule on codeQ. When the update changes the rule (the interval, the cron expression or its timezone), codeQ starts over from it: the slot the old rule was waiting for is dropped, and the next tick comes at the first slot of the new rule after the change. An update that leaves the rule as it is, and changes only the function, the payload, the jitter or the overlap policy, does not move the next tick.

The invoker consumes the schedule topic. Each invoker process takes ticks with up to four consumers (fewer when `cs_invoker_pool.workers.threads` is below four), and a consumer holds one tick until its function has returned. For each tick the invoker does the following (`runScheduleTick` in `internal/roles/invoker/schedules.go`):

1. It reads the schedule's record. If the record is gone, the schedule was deleted: the invoker removes the rule from codeQ and answers the tick as skipped. If the record is disabled, the tick is answered as skipped.
2. It waits out the schedule's jitter. A wait of a second or more is spent on the queue: the tick is returned once and comes back after the wait. A shorter wait is spent in the invoker.
3. It resolves `ref` to a version. A function, alias or version that does not exist fails the tick.
4. It checks the version's `authz.invoke_schedule_roles` against the scheduler principal (see "Identity at fire time"). A version that does not let schedules invoke it gets the tick answered as skipped.
5. For `overlap_policy: skip` it checks whether the previous tick of the schedule is still running (see "Overlap policies").
6. It runs the function and answers the tick on codeQ with the outcome.

A tick that will not run is answered, not failed: its answer on codeQ is an object `{"skipped": "<reason>"}`. Nothing is wrong with the queue's message in that case, so codeQ does not deliver it again.

While the function runs, the invoker renews the lease of the tick on codeQ, so a function that runs longer than the lease (60 seconds) still runs once.

### Invocation envelope

Each tick that runs produces one `InvocationRequest`, built in `runScheduleTick`. Its fields:

- `activation_id` is a UUID derived from the tenant, the namespace, the schedule's name and the ID of the tick on codeQ. The same tick always gives the same activation ID.
- `request_id` is `req_` followed by a UUID derived from the activation ID.
- `tenant`, `namespace` are copied from the schedule record.
- `ref` is the resolved FunctionRef with the alias preserved and `version` set to the concrete integer resolved for this tick.
- `trigger.type` is the literal string `"schedule"`.
- `trigger.source` is a map with `schedule_name`, `tick_id` (the ID of the tick on codeQ) and `attempt` (1 for the first attempt). An attempt after the first also carries `retry_of`, the activation ID of the first attempt. There is no `tick_seq`.
- `principal` is the system principal `sp:cs-scheduler` (see "Identity at fire time").
- `deadline_ms` is the moment the function starts plus `version.config.timeout_ms`. A tick gets its whole timeout from the moment it starts, however long it waited on the queue.
- `event` is the schedule's static `payload`, unmodified.

The request has the same shape as the ones the HTTP gateway and the Cadence poller build; only the `trigger` and the principal differ. A function reads `trigger.source` as `ctx.trigger.source`, on every runtime.

## Overlap policies

A schedule's `overlap_policy` controls what happens when a tick arrives while a prior invocation of the same schedule is still running. Three values are accepted, validated at create time.

### skip

`skip` is the conservative default. It is decided when a tick is taken from the queue: if the previous tick of the schedule is still running, this one is answered as skipped and the function does not run for it. Once the running tick has finished, the next tick runs normally.

`skip` is the right policy for reconcilers and idempotent long-running probes. If a drift-check function occasionally takes 90 seconds and the schedule runs every 30 seconds, `skip` ensures the system never runs two concurrent drift-checks; the ticks that arrive in the meantime are skipped, and the first tick after the run has finished starts the next one. The tradeoff is that a slow function effectively lowers its own tick rate.

### queue and parallel

For `queue` and `parallel` the invoker runs every tick and makes no overlap check of its own. How many ticks of the schedule run at once is then bounded by the `max_concurrency` of the function's version: a tick that finds all places taken goes back to the queue and comes again after a pause that doubles from about a second up to five minutes. With `max_concurrency: 1` the ticks run one after the other. codeQ does not guarantee that waiting ticks run in the order of their slots; `trigger.source.tick_id` tells them apart.

Use these policies when every tick must run eventually and dropping one is not acceptable. If the function is permanently slower than the tick rate, ticks pile up on the queue.

The invoker treats the two values alike. The policy that a schedule was created with is kept on its record.

## The running mark

The overlap check of `skip` uses one record per schedule that names the tick in progress. `BeginScheduleRun` and `EndScheduleRun` in the persistence interface (`internal/plugins/persistence/persistence.go`) write and remove it.

1. Before the function runs, the invoker sets the mark for this tick, with a lifetime of the version's `timeout_ms` plus five seconds. If the mark of another tick is there, the tick is answered as skipped.
2. When the function has returned, the invoker removes the mark. It removes only the mark of its own tick.
3. If the invoker dies while the function runs, the mark expires after its lifetime and ticks run again. The lifetime keeps one lost run from silencing a schedule for good.

Deleting a schedule removes its record and its mark in one step.

## Reconciliation

The handlers tell codeQ at once when a schedule is created, updated or deleted. In addition, the control plane compares the records with the rules on codeQ when it starts and then once a minute (`reconcileSchedules` in `internal/roles/control/schedules.go`). The records are the truth and the rules follow them:

- A schedule on record without a rule on codeQ gets one. A rule whose expression, timezone or paused state differs from the record is corrected. So is a rule whose ticks codeQ may deliver more or less often than Sous asks for now, as one that an older version registered: it is registered again, which leaves its next slot where it was.
- A rule that carries a Sous name and has no record is removed.

This repairs what a failed call left behind: a rule that a delete could not remove, and the rule of a create or an update whose record was not stored. When the storage refuses the record, because the name was taken or the schedule was deleted or changed meanwhile, the handler puts codeQ back in line itself. When the storage fails, the handler leaves the rule, since the record may have been stored all the same, and the reconciliation settles it. Before it corrects a rule, a round reads the record again, so that it follows a schedule that was changed or deleted while the round ran. It is also what moves the schedules of an installation that ran the old scheduler: after the upgrade their rules appear on codeQ within a minute of the control plane starting. See [Migrations](Operators-Migrations), section "One server binary, direct invocation and schedules on codeQ".

When codeQ cannot be brought in line, the control plane logs one warning (`cannot bring the schedules of the queue in line with the records, retrying`) and tries again at the next round. It logs once more when the rules are in line again.

### Configuration

Three parts of the configuration concern schedules (`internal/config`):

```yaml
plugins:
  messaging:
    codeq:
      topics:
        schedule: cs.schedule   # where codeQ puts the ticks; this is the default
cs_invoker_pool:
  retry:
    max_attempts: 1             # 1 means a failed tick is not repeated
```

The installation's codeQ API key (`plugins.messaging.codeq.credential`) needs the scope `codeq:schedules:manage` besides the worker scopes: it opens the schedules of the key's tenant and no other administrative route of codeQ. A key with `codeq:admin`, which includes it, works too. Without either, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope. Tenants' own codeQ keys do not need it. The worker scopes are what lets the invoker take the ticks: a key without them, `codeq:admin` or not, keeps the schedules and runs none ([codeQ](Enabled-Services-codeQ#what-the-scopes-open)).

The settings under `cs_scheduler` (`tick_ms`, `max_catchup_ticks`, `leader_election`) belonged to the scheduler process that no longer exists. They are ignored; a configuration file that still has them loads.

## Missed ticks and retries

Who was down decides what happens to the ticks of that time.

- **Sous was down, codeQ was up.** codeQ kept producing ticks. They wait on the queue and run when an invoker is back, one invocation per missed slot. For a `skip` schedule, a waiting tick that is taken while another tick of the schedule runs is skipped.
- **codeQ was down.** No ticks were produced. Slots missed in that time are not made up for one by one: codeQ fires one tick and resumes with the next slot.

A tick whose function fails is repeated only if the installation's retry policy says so (`cs_invoker_pool.retry`; by default it does not). Each attempt is an activation of its own, and a tick that failed for good is answered on codeQ as failed and leaves a dead letter. The next tick of the schedule is independent of this. See [Retries and dead letters](Managing-Functions-Retries).

A failure that is not the function's, such as storage that does not answer, does not count as an attempt. The tick returns to the queue and comes back after a wait that grows from 1 second up to 5 minutes.

Functions that need exactly-once-per-wall-clock-tick semantics should use Cadence workflows instead, which provide durable timers.

There is no `POST /schedules/{name}:trigger` endpoint that fires a schedule on demand. To run the function now, invoke it directly.

## Schedule CRUD

The control plane exposes a small REST surface for schedule management. The routes are wired in `internal/roles/control/main.go`.

| Action | Method | Path | Required principal action |
| --- | --- | --- | --- |
| Create | POST | `/v1/tenants/{tenant}/namespaces/{namespace}/schedules` | `cs:schedule:create` |
| List | GET | `/v1/tenants/{tenant}/namespaces/{namespace}/schedules?limit=&cursor=` | `cs:schedule:read` |
| Read | GET | `/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}` | `cs:schedule:read` |
| Update | PUT | `/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}` | `cs:schedule:update` |
| Delete | DELETE | `/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}` | `cs:schedule:delete` |

Create takes a `CreateScheduleRequest` body. It first registers the rule on codeQ and then stores the record, and it returns the stored `ScheduleRecord` with status 201. List answers a page of the schedules of the namespace by name, `{"items": [...], "next_cursor": "..."}`, as every list of the API does ([REST API](Developers-REST-API#32-pagination-model)). Creating a schedule under a name that is taken returns 409 `CS_ALREADY_EXISTS` and leaves the schedule that has it as it is, as for subscriptions and worker bindings. The record is stored only while the name is free, so of creates of one name at the same time, one is stored.

Update takes an `UpdateScheduleRequest` body, the body of a create without the name, and replaces the rule, the overlap policy, the reference and the payload of the schedule with it. It is a replacement, not a patch: a field the body leaves out takes its default, as on create. The name, `created_at_ms` and `enabled` stay. Like create, it first gives codeQ the rule, which codeQ may refuse with 400, and then stores the record; it returns the stored `ScheduleRecord` with status 200. A schedule that does not exist returns 404 `CS_NOT_FOUND`: an update never creates one. The record is written only while the schedule is still the one the update read, so an update that crosses a delete does not bring the schedule back: it returns 404, and removes the rule it gave codeQ. An update takes the action `cs:schedule:update`, which an installation grants like the other actions (see [Migrations](Operators-Migrations#changing-a-schedule-takes-a-new-action)).

Delete removes the record and the running mark and then the rule on codeQ. If codeQ cannot be told at that moment, the delete still succeeds: the next tick finds no record and removes the rule, and so does the reconciliation.

Get and list read the schedules of a namespace, and the audit history (`GET /v1/tenants/{tenant}/audit?action=schedule.create`, or `schedule.update`) shows which schedules were created and changed, and by whom.

The CLI maps onto the REST surface:

```
cs schedule create <name> --function reconcile@prod (--every 30s | --cron <rule> [--tz <zone>]) [--overlap skip|queue|parallel] [--jitter 5s] [--payload payload.json] [--namespace default]
cs schedule update <name> --function reconcile@prod (--every 30s | --cron <rule> [--tz <zone>]) [--overlap skip|queue|parallel] [--jitter 5s] [--payload payload.json] [--namespace default]
cs schedule list|get|delete [<name>] [--namespace default]
```

The CLI reads `--function` as `function@aliasOrVersion` and sends a `ref` with either `alias` or `version`, depending on whether the suffix is a number. `--every` takes a number of seconds or a duration such as `5m`; `--cron` makes a cron schedule instead; `--overlap` is `skip` by default. `cs schedule update` takes the flags of `cs schedule create` and replaces the schedule with what they say: a flag left out takes its default, as there.

Cross-link: see [Developers: REST API](Developers-REST-API) for envelope conventions, error codes, and authentication headers.

## Identity at fire time

Every scheduled invocation carries a system principal, not the identity of the operator who created the schedule. The principal is defined in `internal/roles/invoker/schedules.go`:

```go
var schedulerPrincipal = api.Principal{
    Sub:   "sp:cs-scheduler",
    Roles: []string{"role:worker", "sp:cs-scheduler"},
}
```

The `sp:` prefix denotes a service principal: a non-human identity managed by Sous, not by Tikti's user database. `sp:cs-scheduler` is the subject of every scheduled activation, regardless of the operator who created the schedule. The name is kept from the time when a scheduler process existed. This is deliberate: the schedule outlives the operator's session, and the function should authorize based on "a schedule is invoking me" rather than "alice@example.com is invoking me from three months ago".

The function's published version controls who may invoke it on the schedule path via `authz.invoke_schedule_roles`, a per-version allowlist. Before running the function, the invoker calls `IntersectsRoles(meta.Config.Authz.InvokeScheduleRoles, schedulerPrincipal)`. If the principal's roles do not intersect the allowlist, the tick is answered as skipped: the schedule is valid, but the function's version does not let schedules invoke it.

Common allowlist values:

- `["role:worker"]` accepts any service principal that carries `role:worker`. The scheduler principal always does.
- `["sp:cs-scheduler"]` accepts only the scheduler principal. Use it when a function should run on a schedule but not for other service principals (for example, not as a Cadence activity).
- `[]` (empty) lets no principal in. No tick of any schedule runs the version.

The schedule's IAM check is the function's lever, not the operator's. An operator who creates a schedule has `cs:schedule:create` against the namespace; whether a tick may run the function is governed by the function version's allowlist, which the function owner set at publish time. This separation lets a function owner refuse to run on schedule even if the namespace operator wires one up.

Cross-link: see [Enabled Services: Tikti IAM](Enabled-Services-Tikti-IAM) for principal model, role conventions, and the `cs:schedule:*` action taxonomy.

## Observability

No process is dedicated to schedules, so there is no port of its own to scrape: nothing listens on `:8083` any more. The measurements of schedules are part of what every Sous process serves at `/metrics`.

Metrics:

- `cs_schedule_ticks_total{outcome}` counts the ticks an invoker took from the queue, by what became of them. `ran` is a tick whose function ran, `skipped` a tick that was answered without a run, `failed` a tick that failed for good, and `retry` a tick that was returned to the queue to come back later: for a retry of a failed attempt, for the wait of `jitter_ms`, or for want of room in the invoker. A tick that went back because storage or codeQ did not answer is not counted.
- `cs_invocations_total{trigger="schedule"}` and `cs_invocation_duration_seconds{trigger="schedule"}` count and time the function runs themselves.

The metrics of the former scheduler process are gone; [Migrations](Operators-Migrations#one-server-binary-direct-invocation-and-schedules-on-codeq) names them. The bundled Grafana dashboard `deploy/observability/control-plane.json` reads `cs_schedule_ticks_total`.

Structured logs (JSON, one line per event):

- The control plane (`"service":"cs-control"`) warns when it cannot bring the rules on codeQ in line with the records, and when codeQ still produces the ticks of a deleted schedule.
- The invoker (`"service":"cs-invoker"`) warns when a failed attempt will be retried, when it cannot remove the rule of a deleted schedule, and when it cannot clear the running mark of a finished tick.

Audit events are emitted by the control plane on `schedule.create`, `schedule.update` and `schedule.delete`. Ticks produce no audit events; the activation record of each run is the trail of a tick.

Cross-link: see [Operators: Observability](Operators-Observability) for the full metric catalog, dashboard layout, and SLO definitions.

### Troubleshooting

Symptoms an operator may see, and where to look:

- **Creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE`.** If the message names the scope `codeq:schedules:manage`, the installation's codeQ API key has neither that scope nor `codeq:admin`. Issue a key that has it; a local stack whose key was created without either needs `make stack-reset`.
- **Creating a schedule fails with `400 CS_VALIDATION_FAILED` and the text "the schedule is not valid".** codeQ refused the rule. A common cause is `7` for Sunday; write `0`.
- **Updating a schedule fails with `403 CS_AUTHZ_DENIED`.** The token lacks the action `cs:schedule:update`, which is newer than the other actions on schedules. Grant it as [Migrations](Operators-Migrations#changing-a-schedule-takes-a-new-action) says; a local stack created before it needs `make stack-reset` and `make stack-up`.
- **A schedule never runs.** Look at `cs_schedule_ticks_total`. If `skipped` grows, the version's `authz.invoke_schedule_roles` rejects the scheduler principal, or (for `skip`) a previous tick is still running. If `failed` grows, the function, alias or version of the schedule does not exist, or the function fails. If no outcome grows at all, no invoker is running or codeQ refuses its consumers (the ticks wait on the queue), or the rule is not on codeQ: check the control plane's log for the reconciliation warning. An invoker that codeQ refuses logs `cannot consume topic cs.schedule of this installation, retrying:`, as it does when the installation's key names no worker scope ([codeQ](Enabled-Services-codeQ#what-the-scopes-open)).
- **A new schedule did not run right after it was created.** This is expected. The first tick comes at the first slot of the rule.
- **A `skip` schedule is silent for a while.** The prior tick is still running, or its invoker died without clearing the running mark. The mark expires `timeout_ms` plus five seconds after the tick started, and ticks then run again.
- **Cron schedule runs at unexpected times.** Verify that the `tz` field of the schedule matches operator expectations. codeQ evaluates the expression in that timezone.
- **A run of ticks follows a downtime of Sous.** This is expected: the ticks of the downtime waited on the queue, and each runs once. Use `overlap_policy: skip` for functions that should not make up for missed ticks one after the other.

## Roadmap

Intervals remain the recommended path for reconciler-shaped workloads. Cron expressions arrived in E4.01 (`8ecacd5`) as a backward-compatible opt-in; they exist for the calendar-aligned cases (nightly reports, end-of-month aggregations) that intervals cannot express cleanly.

Items deferred past v0.1:

- Per-second cron granularity. Current cron resolution is per-minute; sub-minute work must use intervals.
- List and Get REST endpoints exposed to tenants.
- Schedule-level pause/resume distinct from delete. The `enabled` field exists on the record but is not surfaced via REST.
- Cross-schedule rate limiting. A tenant that creates 10,000 one-second schedules can saturate codeQ today; capacity guardrails are tracked separately.
- Calendar-aware "skip on holidays" semantics. Out of scope for v0.1; expressible via function-level guards.

Cross-link: see [Reference: Roadmap](Reference-Roadmap) for the full delivery sequence.

## Worked operator scenarios

### Creating an interval schedule that calls an aliased function

An operator wants `reconcile@prod` to run every 30 seconds with skip-on-overlap semantics. The CLI invocation:

```
cs schedule create reconcile-30s --every 30 --function reconcile@prod --namespace payments
```

The CLI loads the auth config, builds a `CreateScheduleRequest`, POSTs to `/v1/tenants/{tenant}/namespaces/payments/schedules`, and prints the persisted record. The control plane validates the request, registers the rule `@every 30s` on codeQ, stores the schedule, and emits a `schedule.create` audit event. The first tick comes at the first slot of the rule, and from then on codeQ produces one tick every 30 seconds.

The function's published `prod` version must include `sp:cs-scheduler` or `role:worker` in `authz.invoke_schedule_roles`. The publish CLI surfaces this via `--invoke-schedule-roles`:

```
cs publish reconcile <dir> --alias prod --invoke-schedule-roles role:worker
```

If the allowlist is empty, codeQ still produces the ticks, but `IntersectsRoles` returns false and each tick is answered as skipped: the schedule exists, but no activations are produced. This is intentional defensive behavior: a function owner has the final say.

### Promoting an alias under a running schedule

The schedule from the prior example points at `reconcile@prod`. The team publishes `reconcile` version 18 and promotes the `prod` alias from version 17 to 18:

```
cs publish reconcile <dir>     # creates version 18
cs alias set reconcile prod 18
```

The schedule record is unchanged. For the very next tick the invoker calls `ResolveVersion(tenant, namespace, "reconcile", "prod", 0)`, which now returns 18, and runs version 18. Activations of version 17 already running under the prior alias resolution complete normally; new activations target 18.

If `prod` is rolled back to 17, the next tick re-resolves to 17. The schedule is immune to alias churn: it always invokes whatever `prod` currently points to.

### Switching a schedule from interval to cron

The operator updates the schedule in place:

```
cs schedule update reconcile-30s --function reconcile@prod --cron '*/5 9-17 * * 1-5' --tz America/Sao_Paulo --namespace payments
```

or, with the REST API, puts `reconcile.json`:

```
curl -X PUT -H "Authorization: Bearer $TOKEN" \
  -d @reconcile.json \
  "$API/v1/tenants/$TENANT/namespaces/payments/schedules/reconcile-30s"
```

```json
{
  "kind": "cron",
  "cron": "*/5 9-17 * * 1-5",
  "tz": "America/Sao_Paulo",
  "overlap_policy": "skip",
  "ref": { "function": "reconcile", "alias": "prod" }
}
```

The schedule keeps its name, its time of creation and its running mark. Its rule on codeQ is replaced, and it ticks for the first time by the new rule at the next cron-aligned time in `America/Sao_Paulo`; the tick the interval was waiting for does not come. The body names everything the schedule should be: the payload it had is gone unless the body gives it again. A schedule cannot be renamed: for another name, delete it and create it again.

### Cron expression cookbook

A handful of patterns that come up repeatedly:

- `*/5 * * * *` is every five minutes on the multiples of five.
- `*/15 * * * *` is every fifteen minutes, at `:00, :15, :30, :45`.
- `0 9-17 * * 1-5` is hourly during business hours, Monday through Friday, evaluated in the schedule's timezone.
- `0 3 1 * *` is 03:00 local on the first day of every month. Useful for end-of-billing-cycle aggregations.
- `@daily` is equivalent to `0 0 * * *`. Use cron macros when expressing daily or hourly intent so future readers can read the intent at a glance.
- `0 0 * * 0` is Sunday midnight. Write Sunday as `0`; codeQ does not accept `7`.

Per-second cron is not supported. Sub-minute work must use interval schedules.

## Comparison with other event sources

Schedules sit alongside three other event sources. All four end in the same invoker and leave the same kind of activation record; the differences are in how the invocation reaches the invoker, in identity, and in what happens after a failure.

| Aspect | Schedule | HTTP | Cadence | codeQ subscription |
| --- | --- | --- | --- | --- |
| Origin | Tick produced by codeQ's cron | External HTTP request | Cadence ActivityTask poll | Message on a topic of the tenant |
| Path to the invoker | Through codeQ (`cs.schedule`) | Direct, the caller waits | Direct, Cadence waits | Through codeQ (the tenant's topic) |
| `trigger.type` | `schedule` | `http` | `cadence` | `subscription` |
| Principal | `sp:cs-scheduler` | Caller's Tikti principal | `sp:cs-cadence-poller` | `subscription:<name>` |
| Authorization | `authz.invoke_schedule_roles` | `authz.invoke_http_roles` | `authz.invoke_cadence_roles` | `cs:subscription:create`, when the subscription is created |
| Ordering | None guaranteed; `tick_id` tells ticks apart | None across requests | Per-tasklist FIFO | None guaranteed; `ordered` mode handles one message at a time per invoker process |
| Overlap protection | `skip\|queue\|parallel` | None (concurrency-limited by version) | Cadence-side `max_concurrency` | None |
| Payload | Static per-schedule JSON | HTTP request mapped to event shape | Cadence ActivityTask input | Message body |
| Retries on failure | By `cs_invoker_pool.retry` (none by default); the next tick is independent | Caller retries | Cadence retries via its policy | By `cs_invoker_pool.retry` (none by default), then a dead letter |

The mental model: schedules are the "platform-internal cron" of Sous. They produce a stream of activations independent of any external caller, with system identity. If a function only runs on a schedule and never accepts HTTP traffic, its published version can leave `authz.invoke_http_roles` empty.

## End-to-end flow

```mermaid
sequenceDiagram
  participant O as Operator
  participant C as Control plane
  participant K as CefasDB
  participant Q as codeQ
  participant I as Invoker
  participant F as Function

  O->>C: POST .../schedules
  C->>Q: register the rule (topic cs.schedule)
  C->>K: CreateSchedule
  C-->>O: 201 ScheduleRecord
  opt the operator changes the schedule
    O->>C: PUT .../schedules/{name}
    C->>K: GetSchedule
    C->>Q: replace the rule
    C->>K: ReplaceSchedule, if it is still as read
    C-->>O: 200 ScheduleRecord
  end
  loop every slot of the rule
    Q->>Q: put a tick on cs.schedule
    I->>Q: claim the tick
    I->>K: GetSchedule, ResolveVersion, GetVersion
    alt record gone, disabled, or roles do not match
      I->>Q: answer the tick as skipped
    else overlap_policy = skip and the previous tick still runs
      I->>Q: answer the tick as skipped
    else
      I->>F: execute (sub=sp:cs-scheduler, tick_id)
      F-->>I: result
      I->>K: record the activation
      I->>Q: answer the tick with the result
    end
  end
  loop when the control plane starts, then every minute
    C->>Q: list the rules
    C->>K: ListAllSchedules
    C->>Q: create, correct or remove rules
  end
```
