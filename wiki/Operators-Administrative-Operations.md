# Operators: Administrative Operations

This page documents the routine operations that Sous operators run during the lifetime of a cluster. The procedures here are scheduled, planned changes — key rotations, credential rotations, sink migrations, and backup/restore drills. Incident-specific procedures (a process is down, a queue is overflowing, a tenant is rate-limited unexpectedly) live in [Operators: Runbooks](Operators-Runbooks).

The commands name the Deployments of the Helm chart: `cs-control`, `cs-http-gateway`, `cs-invoker-pool` and `cs-cadence-poller`, each of which runs the server `cs-server` with one role. An installation that runs every role in one process restarts that one process wherever a procedure rolls out one or more of these Deployments.

The operations below are written as runnable procedures with a short rationale, the steps in order, and the verification step that confirms success. Each procedure assumes the operator has admin-level access to the cluster, kubectl/helm tooling, and the credentials for any external system it touches.

## Signing key rotation

Tenant signing keys (Ed25519) sign published bundle versions. The publish handler of the control plane verifies the signature on every publish against the tenant's active public key (cited at internal/roles/control/signing_keys.go). The private half exists only on the publisher's machine; the public half is stored in CefasDB. Rotation creates a new key pair, returns the new private key once, and makes it the active key; the store keeps the public key it replaces.

The invoker checks the signature of a signed version again before every invocation, with the key that signed it. Rotation therefore leaves every published version running; from then on, publishes must be signed with the new key. Rotation does not undo what the old key published: after a suspected compromise, review the versions published since then and publish again those that are kept (see [Signing and SBOM](Managing-Functions-Signing-and-SBOM)).

When to rotate: scheduled rotation per the operator's key-lifecycle policy (typically annually), suspected private-key compromise, or before a publisher's machine changes hands.

**Procedure**:

1. Notify the publisher (the agent or human that signs bundles) that a rotation is imminent. They will need to switch to the new private key, and its `kid` in `X-CS-Signature`, before their next publish.
2. Call the rotation endpoint as the tenant admin: `POST /v1/tenants/{tenant}/signing-keys/rotate`. The response body contains `kid`, `algorithm`, `public_key`, `private_key`, and `created_at_ms`. The `private_key` field is the only place the private bytes are ever exposed — capture it immediately.
3. Hand the new private key to the publisher via the operator's secret-distribution channel. Confirm the publisher persisted it.
4. Verify the active key has changed: `GET /v1/tenants/{tenant}/signing-keys/active`. The response should show the new `kid` and `created_at_ms`.
5. Check that a publish signed with the new key succeeds. A publish still signed with the old key fails with `CS_SIGNATURE_INVALID`; the versions it signed before the rotation keep running.
6. Audit verification: `GET /v1/tenants/{tenant}/audit?action=tenant.signing_key.rotate` confirms a single `tenant.signing_key.rotate` event with the new `kid` in the detail map.

The rotation replaces the active key; the earlier public keys stay in CefasDB for the invoker, and the API returns only the active one. If a publisher loses the new private key before persisting it, the operator must rotate again. The private half of a key cannot be recovered.

## Tikti token rotation

Sous holds no credential for authenticating callers. The control plane and the gateway verify access tokens with the signing keys Tikti publishes, and fetch them again when a token names a key they do not know, so a rotation of Tikti's signing keys needs no action in Sous.

The Tikti credentials that Sous does hold are the API keys for CefasDB and codeQ and, in the invoker, what the consumers of codeQ sign in with: an account of the installation's tenant and the API key of the Tikti installation. See [CefasDB credential rotation](#cefasdb-credential-rotation) and [codeQ credential rotation](#codeq-credential-rotation).

## Vault token rotation

The invoker resolves secrets from Vault before a function runs, and every process reads the tenants' codeQ credentials from it, for the functions that publish to their tenant's topics and for the subscription consumers. The credential Sous uses is a static token: `plugins.secrets.vault.token`, or, when that is empty, the environment variable named by `plugins.secrets.vault.token_env` (default `VAULT_TOKEN`). The driver supports no other auth method; AppRole, Kubernetes auth and lease renewal are not implemented (`internal/plugins/secrets/vault/vault.go`). Each process reads the token once, when it starts.

When to rotate: before the token's TTL runs out, on suspected compromise, or before any change to the Vault auth method.

**Procedure**:

1. In Vault, mint a new token with the required policy attached. Confirm the new token can read the paths Sous needs: `vault kv get secret/sous/{tenant}/some-key`.
2. Put the new token where the processes take it from (`plugins.secrets.vault.token` in the deployment config, or the variable named by `token_env`) and roll out every Deployment, since each process builds the driver whatever its role: `kubectl rollout restart deployment/cs-control deployment/cs-http-gateway deployment/cs-invoker-pool deployment/cs-cadence-poller -n code-sous-system`.
3. Wait for rollout: `kubectl rollout status deployment/cs-invoker-pool -n code-sous-system`, then the same for the other Deployments.
4. Verify by invoking a function that resolves a secret. Confirm the function reads the expected value and that no `CS_SECRET_UNAVAILABLE` or `CS_SECRET_NOT_FOUND` errors appear in the invoker logs.
5. In Vault, revoke the old token: `vault token revoke <old-token>`.

## Audit sink switching

The audit recorder writes every successful control-plane mutation to a configured sink (stdout, codeq, or webhook). Switching sinks is a common operation when migrating from a dev-grade stdout setup to a production codeq or webhook pipeline. The switch must be coordinated so no events are lost in flight.

When to switch: production cutover, sink-provider change (new ledgerDB endpoint, new SIEM), or migration between sink types.

**Procedure**:

1. Provision the destination sink. For codeq, the topics `cs.audit.{tenant}` need no setup, but a consumer must be ready to take the events off them, with a token of the installation's tenant that lists them, which an account of that tenant gets from Tikti. For webhook, provision the receiver and confirm it accepts and verifies the HMAC signature.
2. Pause control-plane mutations for the switch. The recorder sends each event while its request is handled and does not try again, so nothing is left to drain, but an event that the sink does not take is only in the audit history in CefasDB.
3. Update `plugins.audit.sink` in the config. Set `plugins.audit.topic_prefix` (codeq), `plugins.audit.webhook_url`, and `plugins.audit.hmac_secret` (webhook) as appropriate.
4. Roll out the control plane: `kubectl rollout restart deployment/cs-control -n code-sous-system`.
5. Resume control-plane mutations. Verify the new sink is receiving events: for codeq, confirm that the consumer of `cs.audit.{tenant}` receives them; for webhook, check the receiver's logs.
6. Fill gaps from the audit history. `GET /v1/tenants/{tenant}/audit?since=<ms>&limit=500` returns a tenant's latest events since then, at most 500 in one answer. Export the missing events and post them to the new sink out-of-band.

The history pages back, newest first, over every event of the tenant, each kept for `cs_control.limits.activation_ttl_seconds`; follow `next_cursor` until it is empty. A page looks at no more than `plugins.audit.history_limit` stored events (default 1000).

## Alias snapshots

Aliases (`prod`, `staging`, `canary`) point at concrete version numbers. Operators occasionally take a point-in-time snapshot of alias state to support rollback rehearsals or to capture a known-good configuration before a major change.

When to snapshot: before a major migration, before a deployment that touches many functions, or as part of a rollback rehearsal.

**Procedure**:

1. Enumerate the aliases for the target tenant and namespace: `GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases` for each function. Capture the response.
2. Persist the captured state. A simple `aliases-{timestamp}.json` file per tenant suffices; some operators commit the snapshot to a version-controlled "alias state" repository.
3. To restore from snapshot: for each alias in the snapshot, call `PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}` with the captured version number. Restoring is a per-alias write; the order does not matter because each alias is independent.

Sous does not provide a bulk alias-snapshot endpoint in v0.1. The procedure above is operator-side scripting against the existing REST surface. The audit trail records every alias change with `function.alias.set` events; the snapshot is a deliberate operator artifact independent of the audit history.

## CefasDB backup and restore

CefasDB is the source of truth and runs as a single node, so its backup is the only protection against the loss of its disk. The procedure below copies the data directory (`-data`) while the node is stopped, which gives a consistent copy. Sous is unavailable meanwhile: calls fail with `503 CS_STORAGE_UNAVAILABLE`, and queued work (asynchronous calls, ticks of schedules, subscription messages) waits in codeQ. CefasDB also has backups of its own that run while it serves. The tests of Sous do not cover them, so rehearse a restore before relying on them.

When to back up: on a schedule, before major migrations, and before any cluster-wide upgrade.

**Procedure (backup)**:

1. Stop CefasDB: `kubectl scale statefulset/cefasdb --replicas=0 -n cefasdb-system` (or the equivalent for your deployment).
2. Copy the data directory to durable backup storage, or take a snapshot of its volume, and note the time.
3. Start CefasDB again and wait for `/readyz` of the Sous pods to return 200. They do not need a restart.
4. Verify the backup: in a non-production sandbox, start CefasDB on the copy and a `cs-server` against it; confirm that a handful of tenant reads return the expected data.

**Procedure (restore)**:

1. Stop all Sous processes to prevent writes during the restore: `kubectl scale deployment/cs-control deployment/cs-http-gateway deployment/cs-invoker-pool deployment/cs-cadence-poller --replicas=0 -n code-sous-system`.
2. Stop CefasDB as above.
3. Replace its data directory with the backup. The exact mechanism depends on how the directory is mounted — typically a PVC, which the operator overwrites with a one-shot job that copies the backup into place.
4. Start CefasDB with the same options as before, `-fsync` included.
5. Restart Sous: scale each Deployment back to its original replica count and wait for `/readyz` to return 200.
6. Verify by reading a few functions and their aliases (`GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}`) and by invoking one.

Everything written after the backup is lost. Versions published since then no longer exist, and their numbers are given out again to other code, so publish them again before moving traffic back. Schedules follow the restored records: within a minute of its start, the control plane's reconciliation removes from codeQ the rules of schedules that were created after the backup, and registers again the rules of schedules that were deleted after it. Communicate the time of the backup to tenants before performing a restore in production.

## CefasDB credential rotation

Every Sous process reaches CefasDB with one Tikti API key of the tenant reserved for the installation. Whoever holds it can read and change the data of all tenants. [CefasDB](Enabled-Services-CefasDB) explains how the key is created.

When to rotate: before the key expires (its `ttlDays` is set when it is created), on suspected compromise, or when someone who had access to it leaves.

**Procedure**:

1. In Tikti, call `rotate` on the key and capture the new value. The old key keeps working during Tikti's overlap period.
2. Store the new value where `plugins.persistence.cefasdb.credential_file` or the variable `CS_CEFASDB_CREDENTIAL` takes it from. The Helm chart reads it from the Secret named in `cefasdbCredentialSecret` (by default `cs-cefasdb`, key `credential`).
3. The key is read at start, so roll out every Deployment: `kubectl rollout restart deployment/cs-control deployment/cs-http-gateway deployment/cs-invoker-pool deployment/cs-cadence-poller -n code-sous-system`.
4. Verify that `/readyz` returns 200 on every pod. It answers `CS_STORAGE_UNAVAILABLE` and says so when Tikti or CefasDB refuses the credential.

## codeQ credential rotation

Sous creates tasks on its own codeQ queues with a Tikti API key of the tenant reserved for the installation, and on a tenant's queues with that tenant's own key. Its consumers work on the tasks with the token of an account, which they sign in to Tikti: an account of the installation's tenant for the installation's queues, and one of the tenant for a tenant's. [codeQ](Enabled-Services-codeQ#creating-the-credentials) explains how the keys and the accounts are created. The installation's key does two more things: it manages the schedule rules on codeQ, for which it needs the scope `codeq:schedules:manage`, and a token of it is how the processes of the installation recognize each other when the invoker runs apart from the other roles.

When to rotate: before a key expires (its `ttlDays` is set when it is created), when the policy of Tikti asks for a new password, on suspected compromise, or when someone who had access to a key or a password leaves.

**Procedure (the installation's key)**:

1. In Tikti, call `rotate` on the key and capture the new value. The old key keeps working during Tikti's overlap period. The new key must belong to the same tenant and the same client, with the same scopes, `codeq:schedules:manage` (or `codeq:admin`, if that is what the key has) included.
2. Store the new value where `plugins.messaging.codeq.credential_file` or the variable `CS_CODEQ_CREDENTIAL` takes it from. The Helm chart reads it from the Secret named in `codeqCredentialSecret` (by default `cs-codeq`, key `credential`).
3. The key is read at start, so roll out every Deployment: `kubectl rollout restart deployment/cs-control deployment/cs-http-gateway deployment/cs-invoker-pool deployment/cs-cadence-poller -n code-sous-system`. During the rollout, processes with the old key and with the new one call each other; that works, because the invoker accepts any valid token of the same tenant and audience.
4. Verify that `/readyz` returns 200 on the `cs-control` pods, whose check asks codeQ; the gateway and the invoker do not ask it. It answers `CS_CODEQ_NOT_CONNECTED` when Tikti refuses the key. Then invoke a function through the gateway, which proves that the gateway and the invoker still recognize each other, and create and delete a schedule, which proves that the key may manage schedules.

**Procedure (a tenant's key)**:

1. In Tikti, call `rotate` on the tenant's key and capture the new value.
2. Store it in the tenant's secret `codeq/credential`. With the Vault driver that is `{kv_mount}/data/sous/{tenant}/codeq/credential`.
3. No restart is needed with the Vault driver: the key is read again when the tenant's access token is renewed. With the `memory` driver the value is part of the configuration, so the processes must be restarted.
4. Verify with a function of the tenant that publishes to a topic. A refused key fails with `CS_CODEQ_NOT_CONNECTED`.

**Procedure (the account of the installation's consumers)**:

1. In Tikti, change the password of the account, or create another account of the installation's tenant with a role that allows `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`.
2. Store the account, as `address:password`, where `plugins.messaging.codeq.worker.account_file` or the variable `CS_CODEQ_WORKER_ACCOUNT` takes it from. The Helm chart reads it from the Secret named in `codeqWorkerAccountSecret` (by default `cs-codeq-worker`, key `account`), which only the invoker's Deployment has.
3. A file is read again at the next sign-in, within the hour. The variable is read at start, as the chart sets it, so roll out the invoker: `kubectl rollout restart deployment/cs-invoker-pool -n code-sous-system`. Tikti takes five sign-ins a minute for one account, so the pods of a large Deployment get their tokens over some minutes; the consumers of a pod that waits say `Tikti allows no more sign-ins for now` in its log, and the calls whose callers wait are not held up.
4. Verify with an invocation in `async` mode: its activation ends. The log of an invoker whose sign-in Tikti refuses says `Tikti refused the codeQ worker account of this installation` with Tikti's reason, and tries again after five minutes.

**Procedure (the account of a tenant's consumers)**:

1. In Tikti, change the password of the tenant's account, or create another one of the same tenant.
2. Store it, as `address:password`, in the tenant's secret `codeq/worker`. With the Vault driver that is `{kv_mount}/data/sous/{tenant}/codeq/worker`.
3. No restart is needed with the Vault driver: the secret is read again at the next sign-in, within the hour. With the `memory` driver the value is part of the configuration, so the invokers must be restarted.
4. Verify with a message on a topic the tenant subscribes to.

**Procedure (the API key of the Tikti installation)**: when Tikti's own API key changes, store the new one where `plugins.authn.tikti.api_key_file` or the variable `CS_TIKTI_API_KEY` takes it from (the Secret named in `tiktiApiKeySecret` of the chart, by default `cs-tikti`, key `api_key`) and roll out the invoker, unless it reads the key from a file. Only the invoker has this key.

## Draining a codeQ backlog

A codeQ topic is a single work queue. It has no partitions to add and nothing to rebalance, so scaling consumption is a change in Sous alone. Only the work nobody waits for is on the queue: asynchronous API calls on `cs.invoke`, the ticks of schedules on `cs.schedule`, and the messages of subscriptions on the tenants' topics. Calls whose callers wait never queue.

When to act: `cs_invoker_queue_lag_seconds` keeps growing, or the number of tasks that wait on `cs.invoke` does. `GET /v1/codeq/admin/queues` on codeQ answers that number, to a token of the installation's tenant with the scope `codeq:queues:read` or `codeq:admin`; the installation's own key has neither. codeQ's metrics have the same number in the gauge `codeq_queue_tasks`: `sum by (command) (codeq_queue_tasks{state="ready"})`.

**Procedure**:

1. Add `cs-invoker-pool` replicas, or raise `cs_invoker_pool.workers.threads` and roll the Deployment out. Each of the `threads` handlers of the consumer of `cs.invoke` runs one invocation at a time, and a new replica starts taking work as soon as its consumers have signed in to Tikti, which takes five sign-ins a minute for the installation's account: add replicas a few at a time. An invocation also needs a place under `workers.max_inflight` and the tenant's share, which the synchronous calls use too.
2. Verify that the depth falls.
3. If it does not, look for invocations that return to the queue: the invoker logs `returned to the queue` with the cause when the failure is not the function's, and `retry scheduled` when the retry policy repeats a failed function. A message whose handling keeps failing is in codeQ's own dead-letter queue of the topic after its 20th delivery; work whose function failed for good is there too, and leaves a dead-letter envelope on `cs.dlq.invoke` (see [Retries and dead letters](Managing-Functions-Retries)).

For incident-specific procedures (codeQ is unavailable, a tenant's traffic is spiking) see [Operators: Runbooks](Operators-Runbooks).
