# Operators: Runbooks

Use this page when an alert fires or a tenant reports a failure. Find the symptom in the table, open its runbook, check what it lists, and apply the fix for the cause you find.

## Find your runbook

| What you see | Runbook |
|---|---|
| HTTP callers get `5xx`, or a burn-rate alert fires | [1](#1-elevated-http-5xx-on-the-gateway) |
| Schedules do not run, or run late | [2](#2-schedules-do-not-fire-or-fire-late) |
| Cadence activities time out | [3](#3-cadence-activity-timeouts) |
| A Cadence workflow stays open with `DecisionTaskFailed` | [4](#4-workflows-that-fail-their-decision-tasks) |
| Audit events stop arriving | [5](#5-audit-events-do-not-reach-the-sink) |
| A tenant's signing key leaked | [6](#6-leaked-signing-key) |
| `/readyz` returns `CS_STORAGE_UNAVAILABLE` | [7](#7-cefasdb-unavailable) |
| `/readyz` returns a `CS_CODEQ_*` code, or queued work does not run | [8](#8-codeq-unavailable) |
| Invoker pods restart with `OOMKilled` | [9](#9-invoker-pods-run-out-of-memory) |
| CefasDB's disk fills up | [10](#10-activation-logs-fill-the-disk) |
| Callers get `429` | [11](#11-callers-get-429) |
| Functions fail with `MemoryLimitExceeded` or `RuntimeCrashed` | [12](#12-functions-stopped-at-a-limit-or-crashed) |
| Short calls get slower, and `start="on_demand"` grows | [13](#13-calls-wait-for-a-function-process) |
| `cs-python` functions fail with `IsolationUnavailable` | [14](#14-cs-python-functions-fail-with-isolationunavailable) |

For planned work, such as rotating credentials or backups, see [Administrative Operations](Operators-Administrative-Operations).

## Before you start

The runbooks use the names of the Helm chart: the namespace `code-sous-system` and the Deployments `cs-control`, `cs-http-gateway`, `cs-invoker-pool` and `cs-cadence-poller`. If one process runs every role, read them all as that process.

**Read a pod's readiness and metrics.** The image has no shell and no `curl`, so forward a port. The ports are 8080 (`cs-control`), 8081 (`cs-http-gateway`), 8082 (`cs-invoker-pool`) and 8084 (`cs-cadence-poller`).

```bash
kubectl -n code-sous-system port-forward deploy/cs-control 8080:8080 &
curl -s http://127.0.0.1:8080/readyz
curl -s http://127.0.0.1:8080/metrics
```

A role that is ready answers `ready`. Otherwise the answer names the cause.

**Search the logs of all pods of a Deployment:**

```bash
kubectl -n code-sous-system logs -l app=cs-invoker-pool --tail=-1 --prefix | grep "cannot consume topic"
```

**Read a tenant's data.** `cs` commands and API routes act for the tenant of your session. To read a tenant's activations or audit history, you need a login in that tenant with the right scopes.

## 1. Elevated HTTP 5xx on the gateway

**Symptoms**

- `CSControlPlaneAvailabilityBurnFast`, `CSDataPlaneAvailabilityBurnFast` or `CSDataPlaneLatencyBurnFast` fires.
- `cs_api_requests_total{status=~"5.."}` rises on the control-plane dashboard.
- Tenants report `5xx` responses from `/v1/web/...`.

**Check**

1. Is it still happening? The fast alerts need a high error rate over both the last hour and the last 5 minutes. An isolated spike that has passed no longer meets the second condition.
2. Which status and route? `sum by (status, route) (rate(cs_api_requests_total{service="gateway"}[1m]))`
3. Which error code? A failing response has the body `{"error":{"code":...,"message":...}}`. The code points to the cause below.

**Causes and fixes,** most frequent first:

| Response | Cause | Fix |
|---|---|---|
| `503 CS_INVOKER_UNAVAILABLE` | The gateway cannot reach an invoker at `cs_invoker_pool.url`. The pods are down, the address is wrong, or a NetworkPolicy blocks port 8082 | Restore `cs-invoker-pool`. Check its `/readyz` and its Service's endpoints |
| The same code; the message starts with `the invoker refused this process` | The gateway and the invoker do not use the same codeQ key | Give every Deployment the same configuration and the same `cs-codeq` Secret, and restart them |
| The same code; the message has `the invoker could not give the invocation to a process` | The invoker could not start a function process, or three in a row did not accept the call. The function did not run | Look for `cannot start a process for functions` in the invoker's log. See runbooks [9](#9-invoker-pods-run-out-of-memory) and [13](#13-calls-wait-for-a-function-process) |
| `503 CS_STORAGE_UNAVAILABLE` | CefasDB is slow or down. A function that ran, but whose activation could not be stored, also returns the storage error | See runbook [7](#7-cefasdb-unavailable) |
| `500 CS_RUNTIME_EXCEPTION`, `504 CS_RUNTIME_TIMEOUT`, `500 CS_RUNTIME_MEMORY_LIMIT` | The function itself fails, often since a recent version | Find the tenant with `sum by (tenant) (rate(cs_invocations_total{status!="success"}[5m]))`. Ask it to roll back: `cs fn rollback <function> --alias prod` |

codeQ is not a cause here, because synchronous calls do not use it. Neither is a full invoker: it returns `429` (runbook [11](#11-callers-get-429)).

**Escalate** to the platform owner if the error rate stays high after you restore the invoker and add gateway replicas.

## 2. Schedules do not fire, or fire late

codeQ produces one **tick** for each slot of a schedule, on the topic `cs.schedule`. The control plane registers the rules on codeQ and checks them once a minute. The invoker takes the ticks and runs the functions. So look for a missing rule, a missing tick, or a missing invoker.

**Symptoms**

- `rate(cs_schedule_ticks_total[5m])` is flat or lower than your schedules should produce.
- The control-plane dashboard shows it in "Schedule ticks by outcome" and "Schedule ticks that failed".

**Check**

1. What happens to the ticks? `sum by (outcome) (rate(cs_schedule_ticks_total[5m]))`

   | Outcome | Meaning |
   |---|---|
   | `ran` | The function ran |
   | `retry` | The tick went back to the queue and comes again |
   | `failed` | The function failed permanently, or the schedule's function, alias or version does not exist |
   | `skipped` | Sous took the tick and did not run the function |

2. Can the control plane manage the rules? In the log of `cs-control`, look for `cannot bring the schedules of the queue in line with the records`. The line names the cause. `the schedules of the queue are in line with the records again` marks the recovery.
3. Do the invokers take ticks? In the log of `cs-invoker-pool`, look for `cannot consume topic cs.schedule` and `schedule consumer failed`.
4. How many ticks wait on `cs.schedule` in codeQ?

**Causes and fixes**

| Cause | How to recognize it | Fix |
|---|---|---|
| The codeQ key lacks `codeq:schedules:manage` | Creating a schedule returns `503 CS_CODEQ_UNAVAILABLE` and names the scope. The log line of check 2 says the same | Issue a key with the scope, store it in the `cs-codeq` Secret, and restart the Deployments |
| The schedule is new | It has not reached its first slot | Wait. A schedule does not run when you create it |
| No invoker runs | Ticks wait on `cs.schedule` | Restore `cs-invoker-pool`. The waiting ticks then run |
| codeQ refuses the invokers | `cannot consume topic cs.schedule ... retrying:` with `forbidden`. `/readyz` does not show it | See runbook [8](#8-codeq-unavailable) |
| codeQ was down | No ticks for that time | See runbook [8](#8-codeq-unavailable). codeQ does not repeat every missed slot: it produces one tick and continues |
| Ticks are skipped | `outcome="skipped"` rises | See the list below |
| Ticks fail | `outcome="failed"` rises | Read the schedule's activations. If there are none, check that its function, alias and version exist. A function that failed permanently also leaves an envelope on `cs.dlq.invoke`: see [Retries](Managing-Functions-Retries) |
| The invoker is full | `outcome="retry"` rises | See runbook [11](#11-callers-get-429). The tick waits from about a second up to five minutes, and comes again |

Sous skips a tick when:

- the previous tick still runs and the schedule has `overlap_policy: skip`. The tenant can make the function faster or change the policy;
- the version does not list `role:worker` or `sp:cs-scheduler` in `invoke_schedule_roles`. The tenant publishes a version that does;
- the schedule is disabled, or was deleted and codeQ still has its rule. Sous removes the rule.

There is nothing to tune in Sous for late ticks. The settings under `cs_scheduler` have no effect.

**Escalate** to the platform owner if schedules lag while codeQ is healthy and the invokers are idle. One tenant may have created thousands of schedules that run several times a minute.

## 3. Cadence activity timeouts

**Symptoms**

- `cs_invocations_total{trigger="cadence",status="timeout"}` rises.
- Cadence shows activity timeouts or failures in the workflow runs.

**Check**

1. In the log of `cs-cadence-poller`, look for:

   | Log line | Meaning |
   |---|---|
   | `cadence poll failed` | The poller cannot take tasks |
   | `did not run` | The invoker refused the activity or could not be reached |
   | `cadence did not accept the result` | The function finished, but Cadence refused the answer or did not reply |
   | `is not polled: its tenant does not own the Cadence domain` | The binding's domain is missing from `cs_cadence_poller.tenant_domains` |

2. Does the invoker refuse calls? `rate(cs_invoker_refused_total[5m])`
3. Does the binding have room? Compare its activities in flight with its `limits.max_inflight_tasks`, which applies to each poller replica. No metric counts them per binding; `cs_invoker_inflight` counts per tenant.

**Causes and fixes**

| Cause | Fix |
|---|---|
| The invoker is full or unreachable. The poller fails the activity at once and does not retry it; Cadence retries it if the activity has a retry policy | Scale or restore `cs-invoker-pool`. Ask the tenant to give its activities a retry policy |
| The Cadence frontend is slow: polls succeed, but the responses time out | Check the Cadence frontend. Add `cs-cadence-poller` replicas |
| The timeout type is `HEARTBEAT`: the function does not call `cs.cadence.heartbeat` often enough | The tenant sends heartbeats more often, or sets a longer heartbeat timeout |
| Every heartbeat fails with `CS_CADENCE_HEARTBEAT_FAILED`: the invoker has no Cadence address | Set `cs_cadence_poller.cadence.addr` in the invoker's configuration. See [Heartbeats](Event-Sources-Cadence-Activities#heartbeats) |
| The function runs longer than its version's `timeout_ms` | The tenant publishes a version with a longer timeout, still below the activity's `StartToCloseTimeout` |

**Escalate** to the owner of the Cadence cluster if its latency is the cause.

## 4. Workflows that fail their decision tasks

This applies to bindings with `"kind": "workflow"`. Sous replays a workflow's history for each decision. If the code decides differently from what the history records, the decision fails and the run cannot continue.

**Symptoms**

- Runs stay open, and their history shows `DecisionTaskFailed`.
- The log of `cs-cadence-poller` has `workflow <type> of run <id> could not decide:`. When the replay does not match, it continues with `workflow: nondeterministic activity at ...` or a similar line. The details of the failed decision have the same text.

**Check**

1. Find the version that the run uses. A run keeps the version it started with: its history has a marker named `SousVersion`, with the function and the version. See [Versions of a run](Event-Sources-Cadence-Workflows#versions-of-a-run).
2. If there is no marker, the run follows the version that the binding names now. Find the function in the binding's `activity_map`: `cs worker list -o json`.
3. List what changed recently:

   ```bash
   cs fn versions <function>
   cs audit list --since 24h --action function.publish
   cs audit list --since 24h --action function.alias.set
   ```

**Causes and fixes**

| Cause | Fix |
|---|---|
| The version is not deterministic. The check at publish refuses direct calls such as `Date.now()` and `Math.random()`, but not every source of different decisions | The tenant fixes the code and publishes a new version. For the runs that are stuck, see below |
| The run has no version marker, and its alias moved to different code | Move the alias back: `cs fn rollback <function> --alias <alias>` |

Moving the alias changes only new runs and runs without a marker. A stuck run that has a marker stays on its version. Either terminate it, or reset it in Cadence to its first decision (`--reset_type FirstDecisionCompleted`), after the alias points at the fixed version. The reset starts a new run on that version, and **its activities run again**.

[Determinism requirements](Event-Sources-Cadence-Workflows#determinism-requirements) says what a workflow can use.

**Escalate** to the runtime's owner if a deterministic version still fails. Save the run's history from Cadence, so that they can replay it.

## 5. Audit events do not reach the sink

The control plane sends each change to the **audit sink** you configured, and also stores it in CefasDB. A failing sink does not affect the changes themselves.

**Symptoms**

- The log of `cs-control` repeats `audit sink "<name>" emit failed`.
- Events stop arriving at the webhook or the codeQ topic. `GET .../audit` still shows them.

**Check**

1. Which sink is configured?

   ```bash
   kubectl -n code-sous-system get cm cs-config -o yaml | grep -A 5 "audit:"
   ```

   If there is no `audit` block, the sink is standard output.

2. What does the log line say after `emit failed`?

**Causes and fixes**

| Sink | Cause | Fix |
|---|---|---|
| `webhook` | The receiver is down, or the network blocks it | Restore it. Test the address from a pod in the same namespace that has `curl`; the Sous image has none |
| `webhook` | `non-2xx status`: the receiver refuses the events. If it changed its HMAC secret, the signatures no longer match | Set the same secret in `plugins.audit.hmac_secret` and restart `cs-control` |
| `codeq` | codeQ is unavailable | See runbook [8](#8-codeq-unavailable) |
| `codeq` | The events are published, but nothing reads them | Check the consumer of the topics `<topic_prefix>.<tenant>`, on the installation's own queues |

**Recover the missing events.** Sous does not send them again. Read them from the history of each tenant:

```bash
cs audit list --since <start-of-the-incident>
```

Over the API, use `GET /v1/tenants/{tenant}/audit?since=<incident_start_ms>&limit=500`. Events come newest first; follow `next_cursor` until it is empty. The filters `actor` and `action` narrow the list.

> **Warning:** The history keeps an event for `cs_control.limits.activation_ttl_seconds`, 7 days by default. Export the events before they expire.

**Escalate** to the platform owner if events expired before you exported them, to assess the effect on compliance.

## 6. Leaked signing key

Use this when a tenant's private signing key leaked, or a signed version appears that the tenant did not publish.

**Rotating the key is not enough.** A rotated key signs nothing new, but the versions it signed keep running. You must also revoke it.

**Check**

1. Confirm the leak with the tenant, and note when and how it happened.
2. Note the ID (`kid`) of the leaked key. If it is still the active one: `cs signing-key active`.
3. List what was published since then, and compare it with what the tenant expected:

   ```bash
   cs audit list --since <time-of-the-leak> --action function.publish
   ```

**Fix**

> **Warning:** From the revocation until you publish again, every version signed with the leaked key stops running, the good ones too. A revocation is permanent.

1. Make a new key. This needs the scope `cs:tenant:signing-key:rotate`. Sous returns the private key only this once:

   ```bash
   cs signing-key rotate --out <new-key-file>
   ```

2. Revoke the leaked key. This needs the scope `cs:tenant:signing-key:revoke`:

   ```bash
   cs signing-key revoke <leaked-kid>
   ```

   Its versions now fail with `CS_SIGNATURE_INVALID`. Processes that cache the key learn of the change within `server.invocation_reads.cache_ttl_ms`, 1 second by default.

3. Publish the good versions again with the new key, and move their aliases:

   ```bash
   cs publish <function> <dir> --alias prod --sign-key <new-key-file>
   ```

   Pass the same limits and role flags as before.

4. Look for unsigned versions among the suspect ones. A revocation does not stop them. Move their aliases back to a good version. To refuse unsigned publishes from now on, set `plugins.signing.required: true`. This applies to every tenant, so first check that each one has a key.
5. Save the audit events of the incident. The history expires.

The API routes are `POST /v1/tenants/{tenant}/signing-keys/rotate` and `POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke`. See [Revoking a signing key](Operators-Security#revoking-a-signing-key).

**Escalate** to security on-call if the leak came from your own systems, such as a CI artifact. Until the revocation is done, block the tenant's publishes, which go to the control plane (`POST .../versions`).

## 7. CefasDB unavailable

**Symptoms**

- `/readyz` of every pod returns `CS_STORAGE_UNAVAILABLE`.
- The gateway returns `503` with the same code.
- The invoker's log says that tasks `returned to the queue`.

**Check**

1. Read the message of `/readyz`. If it says that a credential was refused, the key is the problem and not the database.
2. Check the CefasDB pod, its log (out of memory, disk full) and its volume.

**Causes and fixes**

| Cause | Fix |
|---|---|
| The disk is full, usually with activation logs and results | Enlarge the volume, then see runbook [10](#10-activation-logs-fill-the-disk) |
| Kubernetes evicted the pod | Schedule it on a node with enough resources, and raise its priority class |
| A NetworkPolicy or a service mesh blocks the Sous pods | Undo the network change |
| Tikti or CefasDB refuses the key in `CS_CEFASDB_CREDENTIAL` | Store the current key and restart the Deployments: see [CefasDB credential rotation](Operators-Administrative-Operations#cefasdb-credential-rotation) |

There is no replica to switch to, so bring the node back. The Sous pods reconnect without a restart.

**What happens to the work**

- **Synchronous calls** fail with `503` during the outage. Nothing is queued, so callers must repeat them.
- **Queued work** goes back to codeQ and runs after the recovery. The waits grow: 1 s, 4 s, 16 s, up to five minutes. These returns do not count as attempts of the function.
- **After more than an hour**, a message on the installation's queues can use up its 20 deliveries and move to the dead-letter queue. Requeue it on codeQ, or trigger the work again. To requeue, you need a token of the installation's tenant with `codeq:dlq:manage` or `codeq:admin`, which the installation's own key does not have. codeQ keeps dead letters for fourteen days by default. See [Requeue a dead letter](Managing-Functions-Retries#a-dead-letter-that-is-requeued-on-codeq).

**Escalate** if data is lost or corrupted, and restore the latest backup: see [CefasDB backup and restore](Operators-Administrative-Operations#cefasdb-backup-and-restore).

## 8. codeQ unavailable

**Symptoms**

- `/readyz` of `cs-control` and `cs-cadence-poller` fails. Kubernetes takes `cs-control` out of its Service, so the API is down.
- Asynchronous calls and changes to schedules fail with a `CS_CODEQ_*` code.
- `cs_schedule_ticks_total` stops, and no queued work runs.

HTTP calls to functions still work. They do not use codeQ, and the gateway and the invoker stay ready.

**Check**

1. Read `/readyz` of a `cs-control` pod:

   | Code | Points to |
   |---|---|
   | `CS_CODEQ_UNAVAILABLE` | codeQ is down, or does not accept the installation's token |
   | `CS_CODEQ_NOT_CONNECTED` | Tikti refuses the installation's codeQ key |
   | `CS_IDENTITY_UNAVAILABLE` | Tikti is down |

2. Check the codeQ pod, its log and its disk. From a pod that has `curl`: `curl -fsS <base_url>/metrics`, with the address in `plugins.messaging.codeq.base_url`.
3. If every `/readyz` returns 200 but queues grow, look for `cannot consume topic ... retrying:` in the invoker's log.

**Causes and fixes**

| Cause | Fix |
|---|---|
| codeQ is down | Restore it |
| The key in `CS_CODEQ_CREDENTIAL` expired or was rotated | Store the current key and restart the Deployments: see [codeQ credential rotation](Operators-Administrative-Operations#codeq-credential-rotation) |
| Tikti is down. Sous cannot renew its tokens | Restore Tikti |
| `cannot consume topic` with `forbidden`: the key names no worker scope. `codeq:admin` does not replace them | Issue a key with `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`. For a subscription's topic, it is the tenant's key |
| The same line: codeQ is older than Sous needs | Upgrade codeQ: see [Which codeQ](Enabled-Services-codeQ#which-codeq) |
| The same line, for a topic that starts with `cf-` | codeQ reserves these names. The tenant uses another topic |

**After the recovery**

- The Sous pods reconnect without a restart, and the queued work runs.
- Asynchronous calls that failed during the outage were not stored. Callers must repeat them.
- codeQ produces one tick for each schedule and continues. It does not repeat every missed slot.
- If codeQ lost schedule rules, the control plane restores them within a minute.

**Escalate** to codeQ's on-call if its data may be lost.

## 9. Invoker pods run out of memory

Functions run as processes inside the invoker's container and count against its memory limit. When the container runs out, the kernel normally ends a function process first. That call fails with `RuntimeCrashed`, `cs_invoker_functions_stopped_total{reason="crash"}` rises, and the pod stays. In some pods the kernel can choose the invoker instead: see [cs-invoker-pool](Operators-Deployment-Kubernetes#cs-invoker-pool).

**Symptoms**

- `cs-invoker-pool` pods restart with the reason `OOMKilled`.
- Callers that waited on the pod get `503 CS_INVOKER_UNAVAILABLE`. codeQ delivers its queued work again after the lease ends.

**Check**

1. Confirm the reason: `kubectl -n code-sous-system describe pod <pod>`.
2. Is the bundle cache near its limit? Compare `cs_invoker_cache_bytes` with `cs_invoker_pool.cache.bytes_max`.
3. Does one tenant dominate? `cs_invoker_inflight`, by tenant.
4. Read the settings the pods run with: `isolation.mode`, `isolation.spare`, `isolation.keep` and `workers.max_inflight`.

**Causes and fixes**

| Cause | Fix |
|---|---|
| More function processes than the pod can hold. Each running one holds up to its `memory_mb`, and the spare and kept ones wait beside them | Lower `workers.max_inflight`, `isolation.spare` or `isolation.keep`, or raise the memory limit. The formula is in [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) |
| The bundle cache takes too much | Lower `cache.bytes_max` |
| A function leaks memory with `isolation.mode: none`, where `cs-js` functions have no memory limit | Use `mode: process`, which ends the function at its `memory_mb` with `MemoryLimitExceeded`. The tenant fixes the leak |

Start by lowering `cache.bytes_max` or `workers.max_inflight`. Raise the memory limit only after you rule out a function that got worse.

**Escalate** to the runtime's owner if a new Sous release caused it, and go back to the previous image tag.

## 10. Activation logs fill the disk

**Symptoms**

- CefasDB's disk fills faster than the number of activations explains.

**Check**

1. Estimate each tenant's log volume. Multiply `sum by (tenant) (rate(cs_invocations_total[5m]))` by the average size of a log. No metric gives that size: read a few with `cs logs <activation_id>`. The dashboard panel "Activation-log volume (per tenant)" shows the rate of invocations, not bytes.
2. Confirm that CefasDB runs with its TTL reaper on and a large enough batch size. Otherwise expired rows stay on disk. See [CefasDB](Enabled-Services-CefasDB).

**Causes and fixes**

| Cause | Fix |
|---|---|
| A new version logs more | The tenant logs less, or moves the alias back |
| `cs_invoker_pool.limits.max_log_bytes` was raised | Go back to the default, 1 MiB |
| Activations are kept too long | Lower `cs_control.limits.activation_ttl_seconds` (7 days by default), or enlarge the volume |

New settings apply only to new activations. The stored ones keep their size and expiry, so if the disk is almost full, enlarge the volume first. The TTL also sets how long the audit history is kept.

**Escalate** by continuing with runbook [7](#7-cefasdb-unavailable) if the disk fills up.

## 11. Callers get 429

A call that gets `429` did not run. The caller can repeat it after the time in the `Retry-After` header. This is also true with an `Idempotency-Key`: Sous does not store the refusal, so the repeated call runs the function.

**Symptoms**

- Tenants report `429` from `/v1/web/...` or from synchronous `:invoke` calls.
- `cs_invoker_refused_total` or `cs_api_requests_total{status="429"}` rises.

**Check**

1. Read the error code:

   | Code | Comes from |
   |---|---|
   | `CS_RATE_LIMITED` | The request rate, checked by the gateway and by the control plane's `:invoke` route, before any invoker |
   | `CS_TENANT_INFLIGHT_LIMIT` | The invoker: the tenant has used its share |
   | `CS_CONCURRENCY_LIMIT` | The invoker: the process is full, or the version is at its `max_concurrency` |

2. Which limit of the invoker? `sum by (reason) (rate(cs_invoker_refused_total[5m]))`
3. How close are the pods? For each pod, compare `sum(cs_invoker_inflight)` with `workers.max_inflight`, and `cs_invoker_inflight{tenant="<tenant>"}` with the tenant's share, 64 by default.

**Causes and fixes**

| What you see | Cause | Fix |
|---|---|---|
| `reason="invoker"` | A pod is at `workers.max_inflight` | Add `cs-invoker-pool` replicas. Raise `workers.max_inflight` only if the pods have spare CPU and memory |
| `reason="tenant"` | A tenant is at its share. The log names it: `tenant inflight rejection tenant=...` | If you want the traffic, add replicas, because the share is per pod, or raise `CS_INVOKER_TENANT_INFLIGHT` on the invoker. If not, lower `rate_limits.tenant_rps`, which applies to every tenant |
| `reason="function"` | Calls waited for `max_concurrency` until their deadline. A call from another function (`cs.invoke`) does not wait and is refused at once | The tenant publishes a version with a higher `max_concurrency`, or a faster function |
| `CS_RATE_LIMITED` | The tenant exceeds `rate_limits.tenant_rps`, or the function exceeds `rate_limits.function_rps`. Each replica counts on its own | Raise the rate, or ask the tenant to slow down |

**Escalate** if calls are refused while the invokers are idle, after you compare the settings the pods run with against the ones you intended. If `workers.max_inflight` is missing, it is 1.

## 12. Functions stopped at a limit, or crashed

**Symptoms**

- Activations fail with the error type `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow` or `RuntimeCrashed`.
- HTTP callers get `500 CS_RUNTIME_MEMORY_LIMIT` or `500 CS_RUNTIME_EXCEPTION`.
- `cs_invoker_functions_stopped_total` rises.

Each failure ends only its own call. The invoker and the other functions continue.

**Check**

1. Why were the processes stopped? `sum by (reason) (rate(cs_invoker_functions_stopped_total[5m]))`. The reasons are `memory`, `cpu`, `stack`, `crash`, `timeout` and `canceled`. When the runtime itself reports the memory failure, as `cs-wasm` and Python's `MemoryError` do, this metric does not count it. Only the activation shows it.
2. Which tenant? `sum by (tenant) (rate(cs_invocations_total{status="error"}[5m]))`. If you set `server.metrics.function_labels: true`, you can also group by `function`.
3. Which functions, and what message?

   ```bash
   cs activation list --all-namespaces --status error --since 1h
   cs activation get <activation_id>
   ```

4. For `crash`, look for `the process of a function ended unexpectedly` in the invoker's log. The line has the tenant, the activation, how the process ended and what it printed.
5. Compare the memory of the invoker's container with its limit.

**Causes and fixes**

| Error type | Cause | Fix |
|---|---|---|
| `MemoryLimitExceeded` | The function needs more than its limit: `the function used more memory than its limit of N MB` | The tenant publishes a version with a larger `memoryMb`, at most 4096, or uses less memory. A published version's limit cannot change |
| `CPULimitExceeded` | The function used too much processor time, typically a `cs-python` function with several busy threads | The tenant fixes the function or raises its timeout |
| `StackOverflow` | Endless recursion: `the function nested more than 10000 calls` | The tenant fixes the function |
| `RuntimeCrashed` on many functions at once, with the container at its memory limit | The kernel ended function processes | See runbook [9](#9-invoker-pods-run-out-of-memory) |
| `RuntimeCrashed` on one function, with memory to spare | A fault in the runtime | Escalate |

Sous retries queued work after such a failure only if the retry policy lists the error type (`cs_invoker_pool.retry.retryable_errors`). Retrying a memory failure rarely helps. See [Retries](Managing-Functions-Retries).

**Escalate** a `RuntimeCrashed` that memory does not explain to the runtime's owner, with the log line of check 4 and the version's bundle.

## 13. Calls wait for a function process

Each call runs in a function process. It uses one that was **kept** from an earlier call of the same version, a **spare** one that is ready, or a new one started **on demand**, which takes a few milliseconds more.

**Symptoms**

- `cs_invoker_function_processes_total{start="on_demand"}` grows with the traffic.
- Short synchronous calls get a few milliseconds slower.

**Check**

1. How do calls get their process? `sum by (start) (rate(cs_invoker_function_processes_total[5m]))`
2. Does the invoker's log have `cannot start a process for functions`?
3. How many different versions run on one replica within a minute? Compare with `isolation.keep`.

**Causes and fixes**

| Cause | Fix |
|---|---|
| Bursts of calls with no kept process. Sous sizes the spares by the busiest second of the last minute, so a burst after a quiet minute finds only `spare_min` | Raise `cs_invoker_pool.isolation.spare` (at most 256). For bursts after quiet minutes, raise `spare_min` too |
| More versions run than `isolation.keep` holds, so a process ends before its function is called again | Raise `isolation.keep` (at most 4096). It does not help a function called less than once a minute, because a kept process waits one minute |
| `keep: 0` | None. Every call needs a fresh process by design |
| The invoker cannot start processes. The log line of check 2 repeats with the reason, and calls fail with `503 CS_INVOKER_UNAVAILABLE` | Give the container the memory and the processes it needs. See runbook [9](#9-invoker-pods-run-out-of-memory) |

Raise `spare` first. Spare and kept processes hold memory while they wait, so check the formula in [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) before you raise either.

**Escalate** if `on_demand` stays high, after you confirm that the pods run with the new settings.

## 14. cs-python functions fail with IsolationUnavailable

The invoker isolates each Python interpreter in Linux namespaces. If the node or the pod refuses them, `cs-python` functions fail and their code does not run. `cs-js` and `cs-wasm` functions are not affected.

**Symptoms**

- `cs-python` activations fail with the error type `IsolationUnavailable`.
- `cs_python_isolation_available` is 0 on those invokers.
- Their `/readyz` still returns 200, but its last line begins with `cs-python: isolation unavailable`.

**Check**

1. Read what was refused, after `Why:` in the start log:

   ```bash
   kubectl -n code-sous-system logs deploy/cs-invoker-pool | grep cs-python
   ```

2. Which pods? `min by (instance) (cs_python_isolation_available)`. If they are all on one kind of node, look at that node's policy.

**Causes and fixes**

| The log says | Cause | Fix |
|---|---|---|
| `making the mounts private: permission denied` | AppArmor's default container profile refuses the mounts, as on most Kubernetes nodes with AppArmor | Give the invoker another profile with the chart's `appArmorProfile.invokerPool` |
| `starting the sandbox: fork/exec /proc/self/exe: operation not permitted` | The kernel or seccomp refuses the namespaces: `user.max_user_namespaces=0`, `kernel.apparmor_restrict_unprivileged_userns=1` (as on Ubuntu 24.04), or a seccomp profile without `clone` and `unshare` | Allow them on the node or in the pod's seccomp profile |
| Something else | For example a missing directory, or a full temporary file system | Do what the message says |

[cs-python and its namespaces](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces) explains each layer and the profiles.

After the change, **restart the invokers**: each one tries the isolation only when it starts. If you run only code that you trust, you can turn the isolation off with `cs_invoker_pool.isolation.python: none`.

**Escalate** if the new start log says `cs-python: each interpreter runs in Linux namespaces of its own` and functions still fail. Either the node's policy changed after the start, or the function processes run under a different policy than the invoker. Compare the pod's security context with the node.

## After the incident

Write down what happened, and add what you learned to this page or to [Administrative Operations](Operators-Administrative-Operations).

## See also

- [Observability](Operators-Observability): the metrics, the dashboards and the alerts.
- [Configuration Reference](Operators-Configuration-Reference): the settings that the fixes change.
- [Capacity and Limits](Operators-Capacity-and-Limits): how to size the invokers.
- [Security](Operators-Security): signing, isolation and audit.
- `deploy/observability/alerts.rules.yaml` and `deploy/observability/slo.yaml`: the alert rules and the objectives behind them.
