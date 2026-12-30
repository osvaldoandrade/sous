# Operators: Runbooks

This page collects the incident playbooks operators run when an alert fires or a tenant escalates. Each runbook is keyed off the symptoms the operator observes — almost always a burn-rate alert, a rise in refusals or queue lag, or a tenant report — and unfolds into a triage path, a list of likely root causes ordered by frequency, the remediation steps that resolve each cause, and the escalation path when the runbook does not close the incident.

The platform-wide posture is "respond fast, recover safely, then write up." Sous emits enough signal that an operator with paged context can usually mitigate within ten minutes; the post-incident write-up updates this page or the [Operators Administrative Operations](Operators-Administrative-Operations) page so the next on-call sees the lesson. Runbook commands assume `kubectl` reaches the cluster and the CLI `cs` is on the operator's PATH; substitute the equivalent tooling for clusters that do not use Kubernetes. The runbooks name the Deployments of the Helm chart (`cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-cadence-poller`), each of which runs `cs-server` with one role. In an installation that runs every role in one process, read them as that one process.

For non-incident procedures — credential rotation, scheduled key rolls, backup and restore — see [Operators Administrative Operations](Operators-Administrative-Operations). For the signals these runbooks consume, see [Operators Observability](Operators-Observability).

## 1. Elevated HTTP 5xx on the gateway

**Symptoms.** The `CSControlPlaneAvailabilityBurnFast` or `CSDataPlaneLatencyBurnFast` burn-rate alert fires. The Grafana control-plane dashboard shows a spike in `cs_api_requests_total{status=~"5.."}`. Tenants report `503` responses against `/v1/web/...`.

**Triage.**

1. Confirm the burn rate is genuine. The `_PageFast` alert pairs a 1h burn-rate window with a 5m confirmation; a single isolated spike has already cleared the short window if it has recovered.
2. Inspect the status breakdown: `sum(rate(cs_api_requests_total{service="gateway"}[1m])) by (status, route)`.
3. Read the error code of a failing answer. The body is `{"error":{"code":...,"message":...}}`, and the code names the cause.
4. Check that the invoker is up and reachable: `/readyz` of the `cs-invoker-pool` pods, and the endpoints of its Service.
5. Check CefasDB: `/readyz` of any pod, and the latency of its disk.
6. Check codeQ: `/readyz` of a `cs-control` pod. A synchronous call does not use codeQ, and the gateway and the invoker stay ready while codeQ does not answer.

**Likely causes, ordered by frequency.**

- **No invoker reachable: `503 CS_INVOKER_UNAVAILABLE`.** The gateway hands every call to an invoker at `cs_invoker_pool.url` and answers this at once when none answers. The `cs-invoker-pool` pods are down or not ready, the address is wrong, a NetworkPolicy cuts port 8082, or the invoker refuses the gateway's token because the two Deployments do not hold the same codeQ key (the message then starts with `the invoker refused this process`). Remediation: restore the invoker Deployment; make every Deployment read the same config and the same `cs-codeq` Secret.
- **CefasDB slow or unavailable.** The gateway resolves functions in CefasDB, and the invoker loads bundles and records activations there. When it is down, the gateway answers `503 CS_STORAGE_UNAVAILABLE`. A function that ran but whose activation could not be written is answered with the storage error too, not with the function's answer. Remediation: see runbook 7.
- **No function process for the call: `503 CS_INVOKER_UNAVAILABLE`** with the message `the invoker could not give the invocation to a process`. The invoker could not start a function process, or three processes in a row did not take the invocation; when it cannot start processes, its log repeats `cannot start a process for functions` with the reason. The function did not run. Remediation: see runbooks 9 and 13.
- **Tenant-specific runtime regression.** A recently published version throws, times out or passes its memory limit, and the gateway answers `500 CS_RUNTIME_EXCEPTION`, `504 CS_RUNTIME_TIMEOUT` or `500 CS_RUNTIME_MEMORY_LIMIT` for it. The breakdown by `function` on `cs_invocations_total{status!="success"}` isolates the offender. Remediation: instruct the tenant to roll back through `PUT .../aliases/prod`; alias updates are atomic. See runbook 12 for functions that end at their limits.

A saturated invoker does not show here: it answers `429`, not `5xx`. See runbook 11.

**Escalation.** If restoring the invoker and scaling out `cs-http-gateway` do not reduce the burn rate, escalate to the platform owner channel.

## 2. Schedules do not fire, or fire late

Sous has no scheduler process. codeQ's cron produces one tick per slot of a schedule on the topic `cs.schedule`; the control plane registers the rules and reconciles them once a minute; the invoker takes the ticks and runs the functions. A schedule that does not fire is missing its rule, its tick, or an invoker to run it.

**Symptoms.** `rate(cs_schedule_ticks_total[5m])` flatlines or drops well below what the schedules should produce. Tenants report missed or late schedule fires. The control-plane dashboard's panels "Schedule ticks by outcome" and "Schedule ticks that failed" show the change.

**Triage.**

1. Inspect the outcomes: `sum by (outcome) (rate(cs_schedule_ticks_total[5m]))`. `ran` is a tick whose function ran, `retry` a tick returned to the queue, `failed` a tick whose function failed for good, `skipped` a tick that was answered without running.
2. Read the log of `cs-control` for `cannot bring the schedules of the queue in line with the records`. The line is written when the reconciliation starts to fail and names the cause; `the schedules of the queue are in line with the records again` follows when it recovers.
3. Read the log of `cs-invoker-pool` for `schedule consumer failed` and for `cannot consume topic cs.schedule`.
4. Check `/readyz` of the invoker pods and of codeQ, and look at the depth of `cs.schedule` on codeQ.

**Likely causes.**

- **The codeQ key lacks `codeq:schedules:manage`.** codeQ lets a token manage the schedules of its tenant only with that scope, or with `codeq:admin`, which includes it. Creating a schedule then fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope, and the reconciliation logs the same. Remediation: issue a key that has the scope (with Tikti, a key of a client whose scopes include it), store it in the `cs-codeq` Secret and restart the Deployments.
- **No rule yet.** After an upgrade from a version with its own scheduler, the reconciliation registers the existing schedules on codeQ within a minute of the first start of the control plane. A new schedule fires first at the first slot of its rule, not at creation.
- **No invoker takes the ticks.** The ticks wait on `cs.schedule` and run when an invoker is back; none is lost. Remediation: restore `cs-invoker-pool`.
- **The invokers run and their consumers have no token.** The log of an invoker says `no tasks can be claimed` and why: Tikti's limit of sign-ins, which ends by itself within a minute or so, or an account that Tikti refuses. `/readyz` does not show it. Remediation: see runbook 8.
- **codeQ was down.** No ticks were produced. codeQ does not make up for the missed slots one by one; it fires one tick and resumes. Remediation: see runbook 8.
- **Ticks are skipped.** `outcome="skipped"` rises when the previous tick of a schedule with `overlap_policy: skip` is still running, when the version behind the schedule does not list `role:worker` or `sp:cs-scheduler` in `invoke_schedule_roles`, or when the schedule was deleted and its rule is being removed. Remediation: the tenant shortens the function, changes the policy, or publishes a version that allows schedules.
- **Ticks fail.** `outcome="failed"` rises when the function fails for good or when the function or alias of the schedule does not exist. Each such tick leaves a dead-letter envelope on `cs.dlq.invoke`. Remediation: read the activations of the schedule; see [Retries and dead letters](Managing-Functions-Retries).
- **The invoker is full.** A tick waits for a place under `workers.max_inflight` and the tenant's share. Remediation: see runbook 11.

**Remediation.** There is nothing to tune in Sous for catch-up: the settings under `cs_scheduler` are ignored. Address the cause through the linked runbooks.

**Escalation.** If schedules lag against a healthy codeQ and idle invokers, the schedule-set itself may be pathological (a tenant creating thousands of sub-minute schedules). Engage the platform owner to negotiate a quota.

## 3. Cadence ActivityTask timeouts spiking

**Symptoms.** `cs_invocations_total{trigger="cadence",status="timeout"}` increases. The Cadence frontend reports activity timeouts or failures on the corresponding workflow runs.

**Triage.**

1. Read the log of `cs-cadence-poller` for `cadence poll failed` — is the poller still polling?
2. Inspect the inflight count against `limits.max_inflight_tasks` for the binding.
3. Inspect `rate(cs_invoker_refused_total[5m])` — does the invoker refuse calls for lack of room?
4. Search the poller's log for `did not run` (the invoker refused the activity or could not be reached) and for `cadence did not accept the result`.

**Likely causes.**

- **Invoker full or unreachable.** The poller hands an activity straight to an invoker. An invoker without room refuses it at once, and an invoker that cannot be reached does not answer; in both cases the poller fails the activity, and Cadence retries it by the activity's own retry policy. Sous does not retry activities itself. Remediation: scale `cs-invoker-pool`, or restore it; give the activities a retry policy in the workflow.
- **Cadence frontend slow.** Polls succeed but completion responses time out. Remediation: scale `cs-cadence-poller` replicas; check Cadence frontend health.
- **A heartbeat timeout on the activity.** An activity whose workflow sets a heartbeat timeout must call `cs.cadence.heartbeat` more often than that, or Cadence times it out (timeout type `HEARTBEAT`). Heartbeats are recorded by the invoker, so an invoker without `cs_cadence_poller.cadence.addr` fails every heartbeat with `CS_CADENCE_HEARTBEAT_FAILED` (see [Heartbeats](Event-Sources-Cadence-Activities#heartbeats)). Remediation: give the invoker processes the Cadence address; the tenant sends heartbeats more often, or lengthens the heartbeat timeout.
- **Tenant activity exceeds its declared timeout.** The function runs past its version's `timeout_ms`; a binding has no timeout of its own. Remediation: the tenant publishes a version with a longer timeout, below the activity's `StartToCloseTimeout`.

**Escalation.** If Cadence frontend latency drives the symptom, engage whoever runs the Cadence cluster.

## 4. Cadence DecisionTask determinism violations

This applies to workflow bindings (`"kind": "workflow"`; see [Cadence workflows](Event-Sources-Cadence-Workflows)).

**Symptoms.** Runs of a workflow that previously ran clean stay open, and their history shows `DecisionTaskFailed`. When the executor catches the mismatch itself, the log of `cs-cadence-poller` shows `workflow <type> of run <id> could not decide: workflow: nondeterministic activity at ...`, and the same text is in the details of the failed decision.

**Triage.**

1. Identify the workflow type from the Cadence error.
2. Inspect the function ref the workflow targets through the `WorkerBinding.activity_map`.
3. Pull the function's recent publish history from the audit history: `GET /v1/tenants/{tenant}/audit?action=function.publish`. There is no endpoint or command that lists versions.
4. Compare the bundle SHA of the version Cadence loaded against the alias the binding resolves to.

**Likely causes.**

- **Tenant published a new version with non-deterministic code.** A `Date.now()` call, a `Math.random()` call, or a non-deterministic library was introduced.
- **Alias updated mid-workflow.** A `PUT .../aliases/prod` swap during a long-running workflow can cause the workflow to resume against a version it did not start with.

**Remediation.** Instruct the tenant to roll back the alias to the previous version. Alias updates are always reversible. Once the workflow drains, the tenant fixes the determinism issue and re-publishes.

**Escalation.** If the determinism violation persists after rollback, the issue may be in the Sous runtime rather than the user code; engage the runtime owner and capture the workflow history through the Cadence CLI for offline replay.

## 5. Audit sink drop

**Symptoms.** The log of `cs-control` repeats the warning `audit sink ... emit failed`. Audit events stop arriving in the configured webhook target or codeq topic. Tenants depending on `GET .../audit` still see recent history, which is kept in CefasDB.

**Triage.**

1. Confirm the configured sink: `kubectl get cm cs-config -o yaml | grep -A 5 audit`.
2. For `webhook`: `curl -fsS <webhook_url>` from inside the `cs-control` pod to confirm reachability. Verify the HMAC secret has not rotated out from under the receiver.
3. For `codeq`: confirm codeQ is healthy (see runbook 8) and that the consumer of the audit topics is running. The topic name is `<topic_prefix>.<tenant>`, on the installation's own queues.

**Likely causes.**

- **Webhook receiver unreachable.** The SIEM is down or a network change broke the route. Remediation: restore the receiver; the audit history in CefasDB keeps recent events for replay through the API while the sink is down.
- **HMAC secret out of sync.** The receiver rotated its key but the operator did not update `plugins.audit.hmac_secret`. Remediation: align the keys and restart `cs-control`.
- **codeQ offline.** See runbook 8.

**Remediation.** The mutations themselves were not affected, and their events are in the history. After restoring the sink, tenants who need to backfill read them with `GET /v1/tenants/{tenant}/audit?since=<incident_start_ms>&limit=500`, newest first, and follow `next_cursor` until it is empty to reach every event since the start of the incident; the filters `actor` and `action` narrow them down.

**Escalation.** The endpoint pages over every event the history keeps: follow `next_cursor` until it is empty, which walks back to the events of the outage. They stay stored until they expire after `cs_control.limits.activation_ttl_seconds`. Engage the platform owner to assess the compliance impact of events that have expired.

## 6. Signing-key compromise: emergency rotation

**Symptoms.** A tenant reports that their Ed25519 signing private key has leaked (or is suspected to have leaked). A signed publish appears that the tenant did not authorize.

**Triage.**

1. Confirm the leak with the tenant. Capture the suspected disclosure channel and the timestamp.
2. Identify the active key: `GET /v1/tenants/{tenant}/signing-keys/active`.
3. Enumerate recent publishes from the audit history, `GET /v1/tenants/{tenant}/audit?action=function.publish`, and compare timestamps against the tenant's expected schedule.

**Remediation.**

1. Rotate the tenant's signing key immediately: `POST /v1/tenants/{tenant}/signing-keys/rotate`. The endpoint returns the new private key bytes **once** in the response body; deliver them through an out-of-band channel.
2. Quarantine the suspect publishes. The invoker checks signatures again before every invocation; once the active key rotates, the suspect versions stop running, and so do all other versions signed with the old key. If they happen to verify against the new key (rare; the new key is freshly generated), use `PUT .../aliases/prod` to roll the alias back to a known-good version.
3. If `plugins.signing.required` is `false`, the suspect publishes may have been unsigned. Flip the knob to `true` once the tenant confirms they have re-published every active version under the new key.
4. Force the suspect versions to re-publish. Old signed versions verify against the new key only if it produced them; otherwise the invoker refuses to execute. Operators re-publish the affected versions under the new key.
5. Save the answer of `GET /v1/tenants/{tenant}/audit?action=function.publish&since=<incident_start_ms>`, which documents the suspect publishes, for the post-incident write-up. The history expires.

**Escalation.** If the leaked key was the operator's own (e.g. a CI artifact contained a tenant-owned key with operator co-signature), engage security on-call and freeze the tenant's publish endpoint at the gateway level until rotation completes.

## 7. CefasDB unavailable

**Symptoms.** `/readyz` of every pod answers `CS_STORAGE_UNAVAILABLE`. The gateway returns `503` with the same code on every invocation, and the invoker logs that tasks are `returned to the queue`.

**Triage.**

1. Read the error of `/readyz` on any pod. If the message says that a credential was refused, the key is the problem, not the node.
2. Check the CefasDB pod state.
3. Check the CefasDB logs for OOM or disk-full.
4. Check the disk fill on the CefasDB volume.

**Likely causes.**

- **Disk full.** Activation logs and results dominate disk use; a sustained traffic spike at the default 1 MiB log cap fills the volume. See runbook 10.
- **Pod evicted.** Kubernetes evicted the CefasDB pod under node pressure. Remediation: reschedule onto a node with adequate resources; raise the pod's priority class to protect it from future evictions.
- **Network partition.** A NetworkPolicy or service-mesh change cut off the Sous pods from CefasDB. Remediation: roll back the network change.
- **Credential expired or rotated.** The Secret behind `CS_CEFASDB_CREDENTIAL` still holds a key that Tikti no longer accepts. Remediation: store the current key and restart the deployments (see [CefasDB credential rotation](Operators-Administrative-Operations#cefasdb-credential-rotation)).

**Remediation.** Bring the node back; there is no replica to fail over to. The Sous pods reconnect on their own. HTTP requests and synchronous API calls fail with `503` during the outage; nothing of them is queued, so their callers repeat them. Work that was already queued — asynchronous API calls, the ticks codeQ goes on producing, subscription messages — goes back to the queue each time an invoker fails to handle it, with pauses that grow (1 s, 4 s, 16 s, up to five minutes), and runs after the recovery. Such a failure does not count as an attempt of the function. An outage of more than an hour uses up the 20 deliveries of a message that was queued at its start; then requeue the ones that still matter from codeQ's dead-letter queue of the topic, or trigger the work again. A requeue needs a token of the installation's tenant with the scope `codeq:dlq:manage` or `codeq:admin`, which the installation's own key does not have; the task then has all its deliveries again and runs the work that did not run. codeQ keeps a dead letter for fourteen days unless the policy of its topic says otherwise.

**Escalation.** If CefasDB's data is lost or corrupted, restore from the most recent backup (see [CefasDB backup and restore](Operators-Administrative-Operations#cefasdb-backup-and-restore)).

## 8. codeQ unavailable

**Symptoms.** `/readyz` of the `cs-control` and `cs-cadence-poller` pods fails with `CS_CODEQ_UNAVAILABLE`. Asynchronous `:invoke` calls and the creation and deletion of schedules fail with a `CS_CODEQ_*` error. `cs_schedule_ticks_total` stops growing, and no queued work reaches the invoker. The gateway and the invoker stay ready, because a synchronous call does not use codeQ: HTTP callers are served as before. Kubernetes takes the control plane out of its Service while it is not ready.

**Triage.**

1. Read the error of `/readyz` on a `cs-control` pod. `CS_CODEQ_UNAVAILABLE` points to codeQ, `CS_CODEQ_NOT_CONNECTED` to the installation's credential, and `CS_IDENTITY_UNAVAILABLE` to Tikti.
2. Check the codeQ pod state, its logs and its disk.
3. From inside the cluster: `curl -fsS <plugins.messaging.codeq.base_url>/metrics`.

**Likely causes.**

- **codeQ down.** Restore the codeQ service; engage its on-call.
- **Credential expired or rotated.** The Secret behind `CS_CODEQ_CREDENTIAL` still holds a key that Tikti no longer accepts. Remediation: store the current key and restart the deployments (see [codeQ credential rotation](Operators-Administrative-Operations#codeq-credential-rotation)).
- **Tikti down.** Sous cannot obtain access tokens for codeQ once the current ones expire. Remediation: restore Tikti.
- **The consumers have no token, and nothing else is wrong.** Every `/readyz` answers 200, tasks are created, and none is taken: the queues grow. The consumers of the invoker sign in to Tikti as an account, and the log of an invoker pod says `no tasks can be claimed` with the reason; so does the line `queue consumers: not signed in:` of the invoker's `/readyz`. `Tikti allows no more sign-ins for now` is Tikti's limit of five sign-ins a minute for an account and for an address: it ends by itself, and comes with many invokers starting at once, or with an invoker that serves more than four tenants with subscriptions. `Tikti refused the codeQ worker account` is a wrong password, a tenant without the client `codeq-worker`, or a wrong API key of the Tikti installation; the invoker tries again after five minutes. Remediation: store the right account or key (see [codeQ credential rotation](Operators-Administrative-Operations#codeq-credential-rotation)) and restart the invokers, which then sign in at once.

**Remediation.** Once codeQ recovers, the Sous pods reconnect without a restart, the control plane becomes ready again, and the queued work drains at the rate the invoker's consumers take it. Asynchronous API calls that could not be published during the outage were refused, not buffered: their callers repeat them. codeQ does not make up for the schedule slots it missed one by one; it fires one tick per schedule and resumes. The control plane's reconciliation restores, within a minute, the schedule rules that codeQ may have lost.

**Escalation.** If codeQ data loss is suspected, engage the codeQ on-call to recover its volume.

## 9. Invoker OOM kills

**Symptoms.** Kubernetes restarts `cs-invoker-pool` pods with `OOMKilled` exit reason. The Grafana execution-plane dashboard shows the inflight panel reset on each pod restart. Callers that waited on the killed pod get `503 CS_INVOKER_UNAVAILABLE`; the queued work it held is delivered again when its lease runs out.

With `cs_invoker_pool.isolation.mode: process` the function processes run in the invoker's container and count against its memory limit. Each raises its `oom_score_adj` to 500, so that the kernel, when the container runs out of memory, ends a function process before the invoker: the invocation it ran ends with error type `RuntimeCrashed`, `cs_invoker_functions_stopped_total{reason="crash"}` rises, and the pod stays. Where the pod's own `oom_score_adj` is already above 500, the function processes keep it and the kernel chooses by memory alone (see [Deployment: Kubernetes](Operators-Deployment-Kubernetes#cs-invoker-pool)).

**Triage.**

1. Confirm the OOM through `kubectl describe pod cs-invoker-pool-...`.
2. Inspect `cs_invoker_cache_bytes` — is it near `cs_invoker_pool.cache.bytes_max`?
3. Inspect per-tenant inflight (`cs_invoker_inflight`) — is one tenant dominating?
4. Inspect the runtime metrics for an outlier function holding excessive memory.
5. Read the isolation settings the pods run with: `isolation.mode`, `spare`, `keep`, and `workers.max_inflight`.

**Likely causes.**

- **Cache budget too high.** The invoker keeps bundles in memory, up to `cache.bundles_max` bundles and `cache.bytes_max` bytes. `cache.bytes_max` plus the steady-state working set of in-flight activations exceeds the pod's memory limit. Remediation: lower `cache.bytes_max` or raise the pod memory limit in the Helm values.
- **More function processes than the pod holds.** With `mode: process` every running function is a process that holds up to its version's `memory_mb`, and the spare and kept processes wait beside them. `workers.max_inflight`, `isolation.spare` and `isolation.keep` together exceed what the pod's memory limit holds. Remediation: lower them, or raise the memory limit, by the bound in [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function).
- **Tenant function leaks memory, with `mode: none`.** Inside the invoker a `cs-js` function has no memory limit, and its memory is the invoker's. Remediation: switch to `mode: process`, where the function is ended at its `memory_mb` with `MemoryLimitExceeded`; instruct the tenant to fix the leak.
- **Concurrency too high for the workload.** `workers.max_inflight` and the average activation footprint together exceed the pod's memory limit. Remediation: lower `workers.max_inflight`.

**Remediation.** Lower `cache.bytes_max` or `workers.max_inflight` first; both are safe rollouts. Raise the pod memory limit only after confirming the cause is not a regressive function.

**Escalation.** If the cause is a regression in the runtime itself, engage the runtime owner and pin the previous image digest in the Helm values.

## 10. Activation log spillover

**Symptoms.** CefasDB's disk fill rate accelerates. The execution-plane dashboard's activation-log volume panel climbs without a matching activation-rate spike.

**Triage.**

1. Compute the per-tenant log volume: `sum by (tenant) (rate(cs_invocations_total[5m])) * <average log bytes per activation>`. Operators that have not instrumented average log bytes can sample with `cs logs <id>` against a few activations of each tenant.
2. Confirm that CefasDB runs with its TTL reaper on. Without it, or when its batch size is too small, expired rows stay on disk (see [CefasDB](Enabled-Services-CefasDB)).

**Likely causes.**

- **Tenant logs more per activation.** A new version writes more or longer log lines. Remediation: ask the tenant to reduce them, or to move the alias back to the previous version.
- **Per-activation log cap raised excessively.** An operator raised `cs_invoker_pool.limits.max_log_bytes` beyond what the volume can sustain. Remediation: roll back to the default 1 MiB.
- **Activation TTL too long.** `cs_control.limits.activation_ttl_seconds` defaults to 7 days; clusters that retain longer fill the volume proportionally. Remediation: lower the TTL or enlarge the CefasDB volume.

**Remediation.** Lower `max_log_bytes` or shorten `activation_ttl_seconds`. These affect new activations only; the ones already stored keep their size and expiry. Under immediate disk pressure, enlarge the volume.

**Escalation.** If the disk fills up before retention catches up, continue with runbook 7 (CefasDB unavailable).

## 11. Callers refused with 429

**Symptoms.** Tenants report `429` answers from `/v1/web/...` or from synchronous `:invoke` calls. `sum by (reason) (rate(cs_invoker_refused_total[5m]))` is above zero, or `cs_api_requests_total{status="429"}` rises.

**Triage.**

1. Read the error code of a refused call. `CS_RATE_LIMITED` comes from the gateway's per-tenant rate limit, before any invoker is asked. `CS_TENANT_INFLIGHT_LIMIT` and `CS_CONCURRENCY_LIMIT` come from the invoker and carry `Retry-After: 1`.
2. Break the invoker's refusals down by `reason`: `invoker`, `tenant` or `function`.
3. Compare `sum(cs_invoker_inflight)` per pod with `workers.max_inflight`, and `cs_invoker_inflight{tenant=...}` with the tenant's share (64 by default).

**Likely causes.**

- **`reason="invoker"`: a process is at `workers.max_inflight`.** Remediation: add `cs-invoker-pool` replicas, or raise `workers.max_inflight` if the pods have CPU and memory to spare.
- **`reason="tenant"`: a tenant is at its share.** The invoker's log names the tenant (`tenant inflight rejection tenant=...`). The limit is per invoker process, so more replicas also give the tenant more room. Remediation: lower the tenant's `rate_limits.tenant_rps` if the traffic is unwanted; raise the share with `CS_INVOKER_TENANT_INFLIGHT` on the invoker Deployment if it is legitimate.
- **`reason="function"`: callers gave up waiting for `max_concurrency`.** The function already ran as many times at once as its version allows, and the deadline of the waiting call came first. Remediation: the tenant publishes a version with a higher `max_concurrency` or a faster function.
- **`CS_RATE_LIMITED`.** The tenant exceeds `rate_limits.tenant_rps`, which every gateway replica applies on its own.

**Remediation.** A refused call ran nothing, so clients may repeat it; a client that honors `Retry-After` recovers on its own once there is room. A request with an `Idempotency-Key` that was refused is not stored under the key, so repeating it runs the function.

**Escalation.** If refusals persist with idle invokers, compare the limits the pods actually run with (`workers.max_inflight`, `CS_INVOKER_TENANT_INFLIGHT`) against the intended ones; a missing `workers.max_inflight` means `1`.

## 12. Functions end with MemoryLimitExceeded or RuntimeCrashed

**Symptoms.** `cs_invocations_total{status="error"}` rises for some functions. Their activations carry the error type `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow` or `RuntimeCrashed`, and HTTP callers get `500 CS_RUNTIME_MEMORY_LIMIT` or `500 CS_RUNTIME_EXCEPTION`. `sum by (reason) (rate(cs_invoker_functions_stopped_total[5m]))` is above zero.

**Triage.**

1. Break the stopped processes down by `reason`: `memory`, `cpu`, `stack`, `crash`, `timeout`, `canceled`. A memory failure that the runtime reports itself (a cs-wasm module refused memory, a Python `MemoryError`) is not in this counter; it shows only as the activation's error type.
2. Find the functions: `sum by (tenant, function) (rate(cs_invocations_total{status="error"}[5m]))` when the installation sets `server.metrics.function_labels: true`, or else `sum by (tenant) (...)` and the failed activations of each tenant (`GET /v1/tenants/{tenant}/activations?status=error`). Read the error type and message of a few activations with `GET /v1/tenants/{tenant}/activations/{id}`.
3. For `crash`, read the invoker's log for `the process of a function ended unexpectedly`. The line names the tenant and the activation, the way the process ended, and what it printed.
4. Compare the memory of the invoker's container with its limit.

**Likely causes.**

- **The function needs more memory than its version allows.** `MemoryLimitExceeded` with the message `the function used more memory than its limit of N MB`. Remediation: the tenant publishes a version with a larger `memoryMb` (up to 4096), or makes the function hold less. A version's `memory_mb` cannot be changed after publish.
- **The function computes past its processor time.** `CPULimitExceeded`, typically a cs-python function that keeps several threads busy. Remediation: the tenant fixes the function or raises its timeout.
- **Endless recursion.** `StackOverflow` with `the function nested more than 10000 calls`. Remediation: the tenant fixes the function.
- **The container ran out of memory.** `RuntimeCrashed` on many functions at once, with the container at its memory limit: the kernel ended function processes. Remediation: see runbook 9.
- **A fault of the runtime.** `RuntimeCrashed` on one function with the container well below its limit. Remediation: escalate.

**Remediation.** Each such failure ends only its own invocation; the invoker and the other functions go on. Queued work is repeated only when the retry policy names the error type (`cs_invoker_pool.retry.retryable_errors`; see [Retries and dead letters](Managing-Functions-Retries)). Repeating a memory failure rarely helps.

**Escalation.** For `RuntimeCrashed` that is not explained by the memory of the container, engage the runtime owner with the log line of step 3 and the bundle of the version.

## 13. Invocations wait for function processes to start

**Symptoms.** `cs_invoker_function_processes_total{start="on_demand"}` grows in step with the traffic, and the latency of short synchronous calls rises by a few milliseconds.

**Triage.**

1. Compare the ways invocations came by their process: `sum by (start) (rate(cs_invoker_function_processes_total[5m]))`.
2. Read the invoker's log for `cannot start a process for functions`.
3. Count the distinct function versions that run on one replica within a minute, against `isolation.keep`.

**Likely causes.**

- **Bursts of functions without a kept process.** More invocations at once find no kept process than there are spare ones. The spares follow the busiest second of the last minute up to `spare`, so a burst after a quiet minute finds only `spare_min` ready. Remediation: raise `cs_invoker_pool.isolation.spare` (at most 256), and `spare_min` when the bursts come after quiet minutes, if the memory of the replica allows.
- **Too few kept processes.** More versions run than `isolation.keep` holds, so a kept process is ended before its function comes again, and its next invocation needs a spare or a new process. Remediation: raise `isolation.keep` (at most 4096), if the memory allows. A function invoked less than once a minute finds no kept process in any case.
- **`keep: 0`.** Every invocation needs a fresh process by design; `on_demand` under load is expected. Remediation: none, or allow kept processes.
- **The invoker cannot start processes.** The log line of step 2 repeats with the reason, and calls fail with `503 CS_INVOKER_UNAVAILABLE` once no process is ready. Remediation: give the container the memory and processes it needs; see runbook 9.

**Remediation.** Raise `spare` first; each spare or kept process holds memory while it waits, so check the bound in [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) before raising either setting.

**Escalation.** If `on_demand` stays high after `spare` was raised, compare the settings the pods actually run with against the intended ones.

## 14. cs-python functions fail with IsolationUnavailable

**Symptoms.** cs-python activations fail with error type `IsolationUnavailable` and their code does not run, while cs-js and cs-wasm functions on the same invokers succeed. `cs_python_isolation_available` is 0 on the invokers that run them, and their `/readyz`, still `200`, ends with a line that begins `cs-python: isolation unavailable`.

**Triage.**

1. Read the start log of an invoker for its line about cs-python: `kubectl -n code-sous-system logs deploy/cs-invoker-pool | grep cs-python`. At level `error` it says what the system refused, after `Why:`.
2. Compare the reason with the causes below.
3. Check which nodes the failing pods run on: `min by (instance) (cs_python_isolation_available)`. Nodes of one kind, or of one OS image, point to the node's policy.

**Likely causes.**

- **`making the mounts private: permission denied`.** AppArmor's default container profile refuses the mounts, as on most Kubernetes nodes that run AppArmor. Remediation: give the invoker's container another profile, `Unconfined` or a profile of your own (the chart's `appArmorProfile.invokerPool`; see [cs-python and its namespaces](Operators-Deployment-Kubernetes#cs-python-and-its-namespaces)).
- **`starting the sandbox: fork/exec /proc/self/exe: operation not permitted`.** The kernel or the seccomp profile refuses the namespaces themselves: user namespaces off (`user.max_user_namespaces=0`), restricted to the programs AppArmor names (`kernel.apparmor_restrict_unprivileged_userns=1`, as on Ubuntu 24.04), or a seccomp profile without `clone` and `unshare` of namespaces. Remediation: allow them on the node, or in the pod's seccomp profile.
- **Another reason.** The sandbox could not be built for something else the message names, such as a missing directory or a full temporary file system. Remediation: as the message says.

**Remediation.** Change the pod or the node, then restart the invokers: an invoker tries the isolation once, as it starts. An installation that runs only code it trusts may set `cs_invoker_pool.isolation.python: none` instead.

**Escalation.** If the start log of the restarted invoker says `cs-python: each interpreter runs in Linux namespaces of its own` and functions still fail with `IsolationUnavailable`, the policy of the node changed after the start, or a function process runs under another policy than the invoker: compare the pod's security context and the node.

## Cross-references

- [Operators Observability](Operators-Observability) — the alert definitions and the metric inventory consumed by these runbooks.
- [Operators Configuration Reference](Operators-Configuration-Reference) — the YAML knobs each runbook adjusts.
- [Operators Capacity and Limits](Operators-Capacity-and-Limits) — the throughput model that informs scale-out decisions.
- [Operators Administrative Operations](Operators-Administrative-Operations) — non-incident procedures (credential rotation, backup and restore).
- [Operators Security](Operators-Security) — the threat model behind the signing-key rotation runbook.
- `deploy/observability/alerts.rules.yaml` — the alert definitions that page these runbooks.
- `deploy/observability/slo.yaml` — the SLO definitions whose burn rates page these runbooks.
