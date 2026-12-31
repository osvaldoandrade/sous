# Operators: Administrative Operations

This page has the procedures for planned work on an installation: rotating keys, changing the audit sink, recording aliases, backing up and restoring CefasDB, and working through a codeQ backlog. For incidents, such as a process that is down, see [Runbooks](Operators-Runbooks).

| Task | When |
|---|---|
| [Signing key rotation](#signing-key-rotation) | On your schedule (often once a year), when a private key may have leaked, or before a publisher's machine changes hands |
| [Vault token rotation](#vault-token-rotation) | Before the token expires, or when it may have leaked |
| [CefasDB credential rotation](#cefasdb-credential-rotation), [codeQ credential rotation](#codeq-credential-rotation) | Before a key expires, when it may have leaked, or when someone who had access to it leaves |
| [Change the audit sink](#change-the-audit-sink) | When you move to production, or change the audit store |
| [Record and restore aliases](#record-and-restore-aliases) | Before a migration or a large release, or to rehearse a rollback |
| [CefasDB backup and restore](#cefasdb-backup-and-restore) | On a schedule, and before migrations and cluster upgrades |
| [Drain a codeQ backlog](#drain-a-codeq-backlog) | When queued work grows faster than it runs |

Tikti's own signing keys need no action here. The control plane and the gateway fetch them again when a token names a key they do not know.

## Before you start

- You need administrator access to the cluster, `kubectl` and `helm`, and the credentials of the service that the procedure changes.
- The API calls and the `cs` commands need a login of the tenant they act on, with the matching action. See [CLI](Developers-CLI#logging-in).
- The commands use the namespace and the Deployment names of the Helm chart.

### Restart the Deployments

Every process reads its configuration and its credentials when it starts. After you change one, restart the Deployments:

```bash
kubectl rollout restart deployment/cs-control deployment/cs-http-gateway deployment/cs-invoker-pool -n code-sous-system
kubectl rollout status deployment/cs-invoker-pool -n code-sous-system
```

Run `rollout status` for the other Deployments too. If you use Cadence, add `deployment/cs-cadence-poller` to the commands of this page. The chart leaves that Deployment out by default.

If one process has all the roles, restart that process instead.

## Signing key rotation

A tenant signs its versions with an Ed25519 key. The publisher holds the private half. CefasDB holds the public half, which the control plane uses to verify each signed publish and the invoker to verify each signed version it runs.

A rotation makes a new key pair and makes it the active key. Sous keeps the old public key, so **the versions it signed keep running**. New publishes must be signed with the new key.

1. Tell the publisher that the key is about to change.
2. Rotate the key as an administrator of the tenant:

   ```bash
   cs signing-key rotate --out acme.key
   ```

   The command writes the key pair to `acme.key`, which only you can read, and prints the public half. Through the API, call `POST /v1/tenants/{tenant}/signing-keys/rotate` and store the field `private_key` of the response.

   > **Warning:** The private key is in this response only, and nothing can recover it. If you lose it, rotate again.

3. Send the key to the publisher through your channel for secrets, and confirm that it is stored.
4. Check that the active key is the new one, by its `kid` and `created_at_ms`:

   ```bash
   cs signing-key active
   ```

5. Publish with the new key, with `cs publish <function> <directory> --sign-key acme.key`. A publish signed with the old key now fails with `CS_SIGNATURE_INVALID`.
6. Check the audit history for the event with the new `kid`:

   ```bash
   cs audit list --action tenant.signing_key.rotate
   ```

**If the old key leaked, rotation is not enough**: the versions it signed still run. Revoke it with `cs signing-key revoke <kid>`, and publish again the versions you want to keep, signed with the new key. Between the two steps, those versions do not run. See [Revoking a signing key](Operators-Security#revoking-a-signing-key) and [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

## Vault token rotation

The invoker reads from Vault the secrets of functions and the tenants' codeQ keys. Sous uses a static token: `plugins.secrets.vault.token` or, when that is empty, the environment variable that `plugins.secrets.vault.token_env` names (`VAULT_TOKEN` by default). It does not support AppRole, Kubernetes authentication or lease renewal.

Every process reads the token once, when it starts, whatever its role.

1. In Vault, create a token with the policy that Sous needs, and check that it can read a secret:

   ```bash
   vault kv get secret/sous/<tenant>/<name>
   ```

2. Put the new token where the processes read it.
3. [Restart the Deployments](#restart-the-deployments).
4. Call a function that uses a secret. Check that it gets the value, and that the invoker's log has no `CS_SECRET_UNAVAILABLE` or `CS_SECRET_NOT_FOUND`.
5. Revoke the old token:

   ```bash
   vault token revoke <old-token>
   ```

## CefasDB credential rotation

Every process reaches CefasDB with one Tikti API key, of the tenant reserved for the installation. [CefasDB](Enabled-Services-CefasDB) explains how to create it.

> **Warning:** Whoever holds this key can read and change the data of every tenant.

1. In Tikti, call `rotate` on the key and store the new value. The old key keeps working during Tikti's overlap period.
2. Put the new value where `plugins.persistence.cefasdb.credential_file` or the variable `CS_CEFASDB_CREDENTIAL` takes it from. The Helm chart reads it from the Secret named in `cefasdbCredentialSecret`: by default `cs-cefasdb`, key `credential`.
3. [Restart the Deployments](#restart-the-deployments) before the overlap period ends.
4. Check that `/readyz` returns `200` on every pod. If Tikti or CefasDB refuses the key, it returns `CS_STORAGE_UNAVAILABLE` and the reason.

## codeQ credential rotation

There are two kinds of codeQ keys, both Tikti API keys: one for the installation's own queues, and one for each tenant's queues. [codeQ](Enabled-Services-codeQ#creating-the-credentials) explains how to create them.

### The installation's key

This key also manages the schedule rules on codeQ, and it is how the processes of the installation recognize each other.

1. In Tikti, call `rotate` on the key and store the new value. The old key keeps working during Tikti's overlap period. The new key must have the same tenant, client and scopes: the four worker scopes, and `codeq:schedules:manage` (or `codeq:admin`, if the old key has that).
2. Put the new value where `plugins.messaging.codeq.credential_file` or the variable `CS_CODEQ_CREDENTIAL` takes it from. The Helm chart reads it from the Secret named in `codeqCredentialSecret`: by default `cs-codeq`, key `credential`.
3. [Restart the Deployments](#restart-the-deployments) before the overlap period ends. Processes with the old key and with the new one can call each other meanwhile, because the invoker accepts any valid token of the same tenant and audience.
4. Check each use of the key:

   | Check | What it proves |
   |---|---|
   | `/readyz` returns `200` on the `cs-control` pods | codeQ accepts the key. If Tikti refuses it, the response is `CS_CODEQ_NOT_CONNECTED`. The gateway and the invoker do not check codeQ |
   | A function answers through the gateway | The gateway and the invoker recognize each other |
   | You can create a schedule. Delete it afterwards | The key may manage schedules |

### A tenant's key

1. In Tikti, call `rotate` on the tenant's key and store the new value.
2. Put it in the tenant's secret `codeq/credential`. With the Vault driver, the path is `{kv_mount}/data/sous/{tenant}/codeq/credential`.
3. With the Vault driver, do not restart anything: the invoker reads the key again when it renews the tenant's access token. With the `memory` driver, the value is in the configuration, so restart the processes.
4. Run a function of the tenant that publishes to a topic, or send a message to a topic it subscribes to. A refused key fails with `CS_CODEQ_NOT_CONNECTED`.

## Change the audit sink

The control plane sends each change to one sink: `stdout`, `codeq` or `webhook`. It sends the event while it handles the request and does not try again. An event that the sink does not accept is only in the audit history in CefasDB. That is why you pause changes during the switch.

1. Prepare the destination.
   - `codeq`: the topics `cs.audit.{tenant}` need no setup. Start a consumer that holds the installation's codeQ key.
   - `webhook`: start the receiver, and check that it verifies the HMAC signature in the header `X-CS-Audit-Signature`.
2. Stop making changes through the control plane: publishes, aliases, schedules and the rest.
3. Set `plugins.audit.sink`, and the settings of the sink:

   | Sink | Settings |
   |---|---|
   | `codeq` | `plugins.audit.topic_prefix` (default `cs.audit`) |
   | `webhook` | `plugins.audit.webhook_url`, `plugins.audit.hmac_secret` |

4. Restart the control plane. Only this role writes audit events:

   ```bash
   kubectl rollout restart deployment/cs-control -n code-sous-system
   ```

5. Make one change, and check that the consumer or the receiver gets its event. Then resume changes.
6. Look for events that the sink missed, and send them to it yourself. `GET /v1/tenants/{tenant}/audit?since=<ms>&limit=500` returns a tenant's events since that time, newest first, at most 500 per page. Pass `next_cursor` as `cursor` until it is empty. `cs audit list --since <time>` reads all pages.

The history keeps each event for `cs_control.limits.activation_ttl_seconds`. A page looks at no more than `plugins.audit.history_limit` stored events (1000 by default), so it can hold fewer events than `limit` and still have a next page.

## Record and restore aliases

An alias, such as `prod`, points at a version. Record where the aliases point before a large change, so that you can return to that state. Sous has no command that does this for all functions at once: script these steps.

1. List the functions of the namespace, and save the aliases of each one:

   ```bash
   cs fn list
   cs alias list <function> -o json > aliases-<function>.json
   ```

   Through the API: `GET /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases`.

2. Store the files, for example in a version-controlled repository.
3. To restore, set each alias to the version you saved. The order does not matter:

   ```bash
   cs alias set <function> <alias> <version>
   ```

   Through the API: `PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}`.

The audit history records each alias change as `function.alias.set`.

## CefasDB backup and restore

CefasDB runs as a single node, so a backup is your only protection against the loss of its disk. This procedure copies the data directory (`-data`) while the node is stopped, which gives a consistent copy.

Sous is down during the copy. Calls fail with `503 CS_STORAGE_UNAVAILABLE`, and queued work waits in codeQ.

> **Note:** CefasDB can also make backups while it runs. The tests of Sous do not cover them, so rehearse a restore before you rely on one.

### Back up

The commands assume that CefasDB is the StatefulSet `cefasdb` in the namespace `cefasdb-system`. The chart of Sous does not install it, so use the names of your deployment.

1. Stop CefasDB:

   ```bash
   kubectl scale statefulset/cefasdb --replicas=0 -n cefasdb-system
   ```

2. Copy the data directory to durable storage, or take a snapshot of its volume. Note the time.
3. Start CefasDB, and wait until `/readyz` of the Sous pods returns `200`. The pods need no restart.
4. Test the backup outside production: start CefasDB on the copy and a `cs-server` that uses it, and read the data of a few tenants.

### Restore

> **Warning:** A restore loses everything written after the backup. Versions published since then no longer exist, and their numbers are given to other code. Tell the tenants the time of the backup before you restore in production.

1. Note the replica count of each Deployment. Then stop Sous, so that nothing writes during the restore:

   ```bash
   kubectl scale deployment/cs-control deployment/cs-http-gateway deployment/cs-invoker-pool --replicas=0 -n code-sous-system
   ```

2. Stop CefasDB, as for a backup.
3. Replace its data directory with the backup. When the directory is on a persistent volume, a one-shot job usually copies the backup into it.
4. Start CefasDB with the same options as before, `-fsync` included.
5. Scale each Deployment to its replica count, and wait until `/readyz` returns `200`.
6. Revoke again the signing keys that were revoked after the backup: the restored records have them as valid. Find them as `tenant.signing_key.revoke` in the events your [audit sink](Enabled-Services-ledgerDB-Audit#choose-a-sink) received: the history that `cs audit` reads is in CefasDB and went back too. See [Revoke a key](Managing-Functions-Signing-and-SBOM#revoke-a-key).
7. Apply again what else you tightened after the backup, such as an egress policy or a deleted function.
8. Read a few functions and their aliases, and call one function.
9. Publish again the versions that were published after the backup, before you move traffic back.

Schedules follow the restored records. Within a minute of its start, the control plane removes from codeQ the rules of schedules created after the backup, and registers again those of schedules deleted after it.

## Drain a codeQ backlog

Only work whose caller does not wait is on the queue: `async` API calls on `cs.invoke`, ticks on `cs.schedule`, and the messages of subscriptions on the tenants' topics.

**Is there a backlog?** Look at these signals:

- The metric `cs_invoker_queue_lag_seconds` keeps growing.
- The number of waiting tasks keeps growing. codeQ's metrics have it: `sum by (command) (codeq_queue_tasks{state="ready"})`. So does `GET /v1/codeq/admin/queues` on codeQ, for a token of the installation's tenant with the scope `codeq:queues:read` or `codeq:admin`. The installation's own key does not have these scopes by default.

**To drain it:**

1. Look for `cannot consume topic` in the invoker's log. It means that codeQ refuses the consumers, and more invokers do not help. See [What the scopes open](Enabled-Services-codeQ#what-the-scopes-open).
2. Add replicas of `cs-invoker-pool`, or raise `cs_invoker_pool.workers.threads` and restart the Deployment. Each thread runs one call from `cs.invoke` at a time. New replicas take work as soon as they are ready, and codeQ needs no change: a topic has no partitions.
3. Check that the number of waiting tasks falls.
4. If it does not, look in the invoker's log for work that goes back to the queue:

   | Log message | Meaning |
   |---|---|
   | `returned to the queue` | A failure that is not the function's. The line names the cause |
   | `retry scheduled` | The function failed, and the retry policy repeats it |

Queued calls also need a place under `cs_invoker_pool.workers.max_inflight` and in the tenant's share, which synchronous calls use too. More threads do not help when those are full.

A message of `cs.invoke` or `cs.schedule` that Sous cannot handle goes to the topic's dead-letter queue on codeQ after its 20th delivery. Work whose function failed permanently is there too, and also leaves a record on `cs.dlq.invoke`. See [Retries](Managing-Functions-Retries).

## Next steps

- [Runbooks](Operators-Runbooks): what to do in an incident.
- [Security](Operators-Security): the checklist for production.
- [Observability](Operators-Observability): the metrics that these procedures use.
- [Configuration Reference](Operators-Configuration-Reference): every setting named here.
