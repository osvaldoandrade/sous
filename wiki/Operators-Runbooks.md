# Operators: Runbooks

This page collects the incident playbooks operators run when an alert fires or a tenant escalates. Each runbook is keyed off the symptoms the operator observes — almost always a burn-rate alert, a queue-lag spike, or a tenant report — and unfolds into a triage path, a list of likely root causes ordered by frequency, the remediation steps that resolve each cause, and the escalation path when the runbook does not close the incident.

The platform-wide posture is "respond fast, recover safely, then write up." Sous emits enough signal that an operator with paged context can usually mitigate within ten minutes; the post-incident write-up updates this page or the [Operators Administrative Operations](Operators-Administrative-Operations) page so the next on-call sees the lesson. Runbook commands assume `kubectl` reaches the cluster and `cscli` is on the operator's PATH; substitute the equivalent tooling for clusters that do not use Kubernetes.

For non-incident procedures — credential rotation, scheduled key rolls, backup and restore — see [Operators Administrative Operations](Operators-Administrative-Operations). For the signals these runbooks consume, see [Operators Observability](Operators-Observability).

## 1. Elevated HTTP 5xx on cs-http-gateway

**Symptoms.** The `CSControlPlaneAvailabilityBurnFast` or `CSDataPlaneLatencyBurnFast` burn-rate alert fires. The Grafana control-plane dashboard shows a spike in `cs_api_requests_total{status=~"5.."}`. Tenants report `503` responses against `/v1/web/...`.

**Triage.**

1. Confirm the burn rate is genuine. The `_PageFast` alert pairs a 1h burn-rate window with a 5m confirmation; a single isolated spike has already cleared the short window if it has recovered.
2. Inspect the status breakdown: `sum(rate(cs_api_requests_total[1m])) by (status, route)`.
3. Inspect the queue lag: `cs_invoker_queue_lag_ms{topic="cs.invoke"}`.
4. Inspect the per-tenant inflight rejection rate: `rate(cs_invoker_inflight_rejected_total[5m])`.
5. Check codeQ: `/readyz` of any Sous service, and the depth of `cs.invoke` (`codeq_queue_depth{command="cs.invoke"}` on codeQ's `/metrics`).
6. Check CefasDB: `/readyz` of any Sous service, and the latency of its disk.

**Likely causes, ordered by frequency.**

- **Invoker pool saturated.** `cs_invoker_inflight` plateaus at `workers.max_inflight`, `cs_invoker_inflight_rejected_total` increases, and `cs_invoker_queue_lag_ms` grows. Remediation: scale `cs-invoker-pool` replicas; if a single tenant dominates, lower their `rate_limits.tenant_rps` at the gateway.
- **codeQ unavailable.** The gateway cannot publish to `cs.invoke` and answers `503 CS_CODEQ_UNAVAILABLE`; the invoker stops receiving envelopes. Remediation: see runbook 8.
- **CefasDB slow or unavailable.** The gateway resolves functions and reads results from CefasDB, and the invoker loads bundles and records activations there. When it is down, the gateway answers `503 CS_STORAGE_UNAVAILABLE`. Remediation: see runbook 7.
- **Tenant-specific runtime regression.** A recently published version throws on warm-up. The breakdown by `function` on `cs_invocations_total{status="error"}` isolates the offender. Remediation: instruct the tenant to roll back through `PUT .../aliases/prod`; alias updates are atomic.

**Escalation.** If two scale-outs of `cs-invoker-pool` and `cs-http-gateway` do not reduce the burn rate, escalate to the platform owner channel and engage the codeQ on-call.

## 2. Schedule lag

**Symptoms.** `rate(cs_scheduler_ticks_total[5m])` flatlines or drops well below the expected `1 / tick_ms` rate. Schedules fire late or skip. Tenants report missed schedule fires. The control-plane dashboard's schedule-tick panel drops or goes flat.

**Triage.**

1. Inspect `cs_scheduler_ticks_total` — is the rate zero or stalled?
2. Check `/readyz` of the scheduler pods. The leader's lease is a record in CefasDB, not a Kubernetes lease, and a replica that cannot renew it stops publishing.
3. Inspect the scheduler logs for `tick failed` and `schedule state write failed`.
4. Inspect `cs_scheduler_publish_errors_total` for codeQ publish failures.

**Likely causes.**

- **Leadership churn.** The lease lasts 5 seconds and is renewed every 2 seconds; both are fixed. Replicas alternate when renewals take longer than 2 seconds or when their clocks differ. Remediation: check the latency of CefasDB and the clock synchronization of the nodes.
- **Too many schedules for the database.** On every tick the leader reads the state of every enabled schedule, one after the other, and writes the state of those that fired, which waits for CefasDB's disk. Remediation: delete schedules that are no longer needed, raise `cs_scheduler.tick_ms`, or give CefasDB a disk with faster syncs.
- **codeQ publish errors.** The scheduler computes the next fire but cannot enqueue. Remediation: see runbook 8.
- **Excessive missed ticks after restart.** A restart that exceeded `max_catchup_ticks * tick_ms` deliberately drops the backlog. Operators expecting recovery raise `cs_scheduler.max_catchup_ticks`, but only when the surge will not flood downstream.

**Remediation.** Raise `cs_scheduler.max_catchup_ticks` for planned catch-up; address downstream causes through the linked runbooks otherwise.

**Escalation.** If schedule lag persists after a clean leadership election against a healthy CefasDB and codeQ, the schedule-set itself may be pathological (a tenant publishing thousands of sub-minute schedules). Engage the platform owner to negotiate a quota or to enable a tenant-scoped rate limit.

## 3. Cadence ActivityTask timeouts spiking

**Symptoms.** `cs_cadence_tasks_total{status="timeout"}` increases against a binding. The Cadence frontend reports activity timeouts on the corresponding workflow runs.

**Triage.**

1. Inspect `cs_cadence_polls_total` — is the poller still polling?
2. Inspect the inflight count against `limits.max_inflight_tasks` for the binding.
3. Inspect `cs_invoker_queue_lag_ms` — is the invoker backed up?
4. Search for `cs_cadence_respond_failed` log entries from `cs-cadence-poller`.

**Likely causes.**

- **Invoker pool saturated.** Activities reach the invoker but cannot acquire a slot before Cadence times them out. Remediation: scale `cs-invoker-pool`.
- **Cadence frontend slow.** Polls succeed but completion responses time out. Remediation: scale `cs-cadence-poller` replicas; check Cadence frontend health.
- **Heartbeat starvation.** Long activities exhaust the heartbeat budget (`heartbeat.max_per_second`) and Cadence times them out as unresponsive. Remediation: raise `heartbeat.max_per_second`; instruct tenants to chunk long activities.
- **Tenant activity exceeds its declared timeout.** The `WorkerBinding`'s configured activity timeout is shorter than the activity's actual duration. Remediation: tenant updates the binding to match the workload.

**Escalation.** If Cadence frontend latency drives the symptom, engage the [code-flow](https://example/code-flow) team.

## 4. Cadence DecisionTask determinism violations

**Symptoms.** Cadence frontend logs `NonDeterministicWorkflowPolicyError` against workflows that previously ran clean. The `cs-cadence-poller` logs emit `determinism_violation` warnings.

**Triage.**

1. Identify the workflow type from the Cadence error.
2. Inspect the function ref the workflow targets through the `WorkerBinding.activity_map`.
3. Pull the function's recent publish history: `cscli versions list <tenant>/<namespace>/<function>`.
4. Compare the bundle SHA of the version Cadence loaded against the alias the binding resolves to.

**Likely causes.**

- **Tenant published a new version with non-deterministic code.** A `Date.now()` call, a `Math.random()` call, or a non-deterministic library was introduced.
- **Alias updated mid-workflow.** A `PUT .../aliases/prod` swap during a long-running workflow can cause the workflow to resume against a version it did not start with.

**Remediation.** Instruct the tenant to roll back the alias to the previous version. Alias updates are always reversible. Once the workflow drains, the tenant fixes the determinism issue and re-publishes.

**Escalation.** If the determinism violation persists after rollback, the issue may be in the Sous runtime rather than the user code; engage the runtime owner and capture the workflow history through the Cadence CLI for offline replay.

## 5. Audit sink drop

**Symptoms.** The `cs-control` logs repeat the warning `audit sink ... emit failed`. Audit events stop arriving in the configured webhook target or codeq topic. Tenants depending on `GET .../audit` still see recent history, which is kept in CefasDB.

**Triage.**

1. Confirm the configured sink: `kubectl get cm cs-config -o yaml | grep -A 5 audit`.
2. For `webhook`: `curl -fsS <webhook_url>` from inside the `cs-control` pod to confirm reachability. Verify the HMAC secret has not rotated out from under the receiver.
3. For `codeq`: confirm codeQ is healthy (see runbook 8) and that the consumer of the audit topics is running. The topic name is `<topic_prefix>.<tenant>`, on the installation's own queues.

**Likely causes.**

- **Webhook receiver unreachable.** The SIEM is down or a network change broke the route. Remediation: restore the receiver; the audit history in CefasDB keeps recent events for replay through the API while the sink is down.
- **HMAC secret out of sync.** The receiver rotated its key but the operator did not update `plugins.audit.hmac_secret`. Remediation: align the keys and restart `cs-control`.
- **codeQ offline.** See runbook 8.

**Remediation.** The mutations themselves were not affected, and their events are in the history. After restoring the sink, tenants who need to backfill read them with `GET /v1/tenants/{tenant}/audit?since=<incident_start_ms>&limit=500`. One answer holds the latest 500 matching events; the filters `actor` and `action` narrow them down.

**Escalation.** The endpoint looks at a tenant's latest `plugins.audit.history_limit` events. If the outage produced more, raise the setting and restart `cs-control`: older events stay stored until they expire after `cs_control.limits.activation_ttl_seconds`. Engage the platform owner to assess the compliance impact of events that have expired.

## 6. Signing-key compromise: emergency rotation

**Symptoms.** A tenant reports that their Ed25519 signing private key has leaked (or is suspected to have leaked). A signed publish appears that the tenant did not authorize.

**Triage.**

1. Confirm the leak with the tenant. Capture the suspected disclosure channel and the timestamp.
2. Identify the active key: `GET /v1/tenants/{tenant}/signing-keys/active`.
3. Enumerate recent publishes: `cscli versions list <tenant>/...` and compare timestamps against the tenant's expected schedule.

**Remediation.**

1. Rotate the tenant's signing key immediately: `POST /v1/tenants/{tenant}/signing-keys/rotate`. The endpoint returns the new private key bytes **once** in the response body; deliver them through an out-of-band channel.
2. Quarantine the suspect publishes. The invoker checks signatures again before every invocation; once the active key rotates, the suspect versions stop running, and so do all other versions signed with the old key. If they happen to verify against the new key (rare; the new key is freshly generated), use `PUT .../aliases/prod` to roll the alias back to a known-good version.
3. If `plugins.signing.required` is `false`, the suspect publishes may have been unsigned. Flip the knob to `true` once the tenant confirms they have re-published every active version under the new key.
4. Force the suspect versions to re-publish. Old signed versions verify against the new key only if it produced them; otherwise the invoker refuses to execute. Operators re-publish the affected versions under the new key.
5. Save the answer of `GET /v1/tenants/{tenant}/audit?action=function.publish&since=<incident_start_ms>`, which documents the suspect publishes, for the post-incident write-up. The history expires.

**Escalation.** If the leaked key was the operator's own (e.g. a CI artifact contained a tenant-owned key with operator co-signature), engage security on-call and freeze the tenant's publish endpoint at the gateway level until rotation completes.

## 7. CefasDB unavailable

**Symptoms.** `/readyz` of every service answers `CS_STORAGE_UNAVAILABLE`. The gateway returns `503` with the same code on every invocation, and the invoker logs that tasks are `returned to the queue`.

**Triage.**

1. Read the error of `/readyz` on any service. If the message says that a credential was refused, the key is the problem, not the node.
2. Check the CefasDB pod state.
3. Check the CefasDB logs for OOM or disk-full.
4. Check the disk fill on the CefasDB volume.

**Likely causes.**

- **Disk full.** Activation logs and results dominate disk use; a sustained traffic spike at the default 1 MiB log cap fills the volume. See runbook 10.
- **Pod evicted.** Kubernetes evicted the CefasDB pod under node pressure. Remediation: reschedule onto a node with adequate resources; raise the pod's priority class to protect it from future evictions.
- **Network partition.** A NetworkPolicy or service-mesh change cut off the services from CefasDB. Remediation: roll back the network change.
- **Credential expired or rotated.** The Secret behind `CS_CEFASDB_CREDENTIAL` still holds a key that Tikti no longer accepts. Remediation: store the current key and restart the deployments (see [CefasDB credential rotation](Operators-Administrative-Operations#cefasdb-credential-rotation)).

**Remediation.** Bring the node back; there is no replica to fail over to. The services reconnect on their own, and the scheduler then fires up to `max_catchup_ticks` missed ticks per schedule. HTTP requests fail with `503` during the outage. Invocations that were already queued go back to the queue with growing pauses of up to five minutes and run after the recovery. An outage longer than about 25 minutes uses up their ten deliveries; then requeue the ones that still matter from codeQ's dead-letter queue of `cs.invoke`, or trigger the work again. codeQ drops them 24 hours after they were queued.

**Escalation.** If CefasDB's data is lost or corrupted, restore from the most recent backup (see [CefasDB backup and restore](Operators-Administrative-Operations#cefasdb-backup-and-restore)).

## 8. codeQ unavailable

**Symptoms.** The gateway returns `503 CS_CODEQ_UNAVAILABLE`. `/readyz` of every service fails. Schedulers emit `cs_scheduler_publish_errors_total` increments. The invoker pool drains and idles.

**Triage.**

1. Read the error of `/readyz` on any service. `CS_CODEQ_UNAVAILABLE` points to codeQ, `CS_CODEQ_NOT_CONNECTED` to the installation's credential, and `CS_IDENTITY_UNAVAILABLE` to Tikti.
2. Check the codeQ pod state, its logs and its disk.
3. From inside the cluster: `curl -fsS <plugins.messaging.codeq.base_url>/metrics`.

**Likely causes.**

- **codeQ down.** Restore the codeQ service; engage its on-call.
- **Credential expired or rotated.** The Secret behind `CS_CODEQ_CREDENTIAL` still holds a key that Tikti no longer accepts. Remediation: store the current key and restart the deployments (see [codeQ credential rotation](Operators-Administrative-Operations#codeq-credential-rotation)).
- **Tikti down.** Sous cannot obtain access tokens for codeQ once the current ones expire. Remediation: restore Tikti.

**Remediation.** Once codeQ recovers, the services reconnect without a restart and queued invocations drain at the invoker pool's service rate. Invocations that could not be published during the outage were refused, not buffered: HTTP callers retry, missed schedule ticks are not replayed, and Cadence retries its activities by policy.

**Escalation.** If codeQ data loss is suspected, engage the codeQ on-call to recover its volume.

## 9. Invoker OOM kills

**Symptoms.** Kubernetes restarts `cs-invoker-pool` pods with `OOMKilled` exit reason. The Grafana execution-plane dashboard shows the inflight panel reset on each pod restart.

**Triage.**

1. Confirm the OOM through `kubectl describe pod cs-invoker-pool-...`.
2. Inspect `cs_invoker_cache_bytes` — is it near `cs_invoker_pool.cache.bytes_max`?
3. Inspect per-tenant inflight (`cs_invoker_inflight`) — is one tenant dominating?
4. Inspect the runtime metrics for an outlier function holding excessive memory.

**Likely causes.**

- **Cache budget too high.** `cache.bytes_max` plus the steady-state working set of in-flight activations exceeds the pod's memory limit. Remediation: lower `cache.bytes_max` or raise the pod memory limit in the Helm values.
- **Tenant function leaks memory.** A `cs-js` or `cs-wasm` function allocates beyond its declared memory bound. Remediation: enforce the manifest memory cap; instruct the tenant to fix the leak.
- **Concurrency too high for the workload.** `workers.max_inflight` and the average activation footprint together exceed the pod's memory limit. Remediation: lower `workers.max_inflight`.

**Remediation.** Lower `cache.bytes_max` or `workers.max_inflight` first; both are safe rollouts. Raise the pod memory limit only after confirming the cause is not a regressive function.

**Escalation.** If the cause is a regression in the runtime itself, engage the runtime owner and pin the previous image digest in the Helm values.

## 10. Activation log spillover

**Symptoms.** CefasDB's disk fill rate accelerates. The execution-plane dashboard's activation-log volume panel climbs without a matching activation-rate spike.

**Triage.**

1. Compute the per-tenant log volume: `sum by (tenant) (rate(cs_invocations_total[5m])) * <average log bytes per activation>`. Operators that have not instrumented average log bytes can sample with `cs fn logs --activation <id>` against a few activations of each tenant.
2. Confirm that CefasDB runs with its TTL reaper on. Without it, or when its batch size is too small, expired rows stay on disk (see [CefasDB](Enabled-Services-CefasDB)).

**Likely causes.**

- **Tenant logs more per activation.** A new version writes more or longer log lines. Remediation: ask the tenant to reduce them, or to move the alias back to the previous version.
- **Per-activation log cap raised excessively.** An operator raised `cs_invoker_pool.limits.max_log_bytes` beyond what the volume can sustain. Remediation: roll back to the default 1 MiB.
- **Activation TTL too long.** `cs_control.limits.activation_ttl_seconds` defaults to 7 days; clusters that retain longer fill the volume proportionally. Remediation: lower the TTL or enlarge the CefasDB volume.

**Remediation.** Lower `max_log_bytes` or shorten `activation_ttl_seconds`. These affect new activations only; the ones already stored keep their size and expiry. Under immediate disk pressure, enlarge the volume.

**Escalation.** If the disk fills up before retention catches up, continue with runbook 7 (CefasDB unavailable).

## Cross-references

- [Operators Observability](Operators-Observability) — the alert definitions and the metric inventory consumed by these runbooks.
- [Operators Configuration Reference](Operators-Configuration-Reference) — the YAML knobs each runbook adjusts.
- [Operators Capacity and Limits](Operators-Capacity-and-Limits) — the throughput model that informs scale-out decisions.
- [Operators Administrative Operations](Operators-Administrative-Operations) — non-incident procedures (credential rotation, backup and restore).
- [Operators Security](Operators-Security) — the threat model behind the signing-key rotation runbook.
- `deploy/observability/alerts.rules.yaml` — the alert definitions that page these runbooks.
- `deploy/observability/slo.yaml` — the SLO definitions whose burn rates page these runbooks.
