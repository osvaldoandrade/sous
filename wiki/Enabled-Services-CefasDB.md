# Enabled Services: CefasDB

[CefasDB](https://github.com/CefasDB/cefasdb-core) is the database of Sous. It stores functions, versions, code, aliases, schedules, activations, logs and everything that functions write with `cs.kv`. This page is for the operator who installs CefasDB and connects Sous to it.

Sous cannot work without it: `/readyz` fails on every role while CefasDB is unreachable or refuses the installation's credential.

## 1. Run CefasDB

Use the release in `hack/stack/versions.env`, which Sous is tested with. Run a **single node with `-fsync`**. Sous is developed and tested against no other topology.

```bash
cefasdb -data /var/lib/cefasdb -fsync \
  -grpc :9090 -http :8080 -tls-cert tls.crt -tls-key tls.key \
  -identity-jwks-url https://tikti.example.com/v1/.well-known/jwks.json \
  -identity-issuer https://tikti.example.com \
  -identity-audience cefasdb \
  -storage-ttl-reaper-enabled -storage-ttl-reaper-interval 5s -storage-ttl-reaper-batch-size 10000
```

- **`-fsync`** is off by default. Without it, a crash can lose writes that CefasDB has already acknowledged.
- **`-identity-jwks-url`** turns on authentication.
- **`-storage-ttl-reaper-enabled`** deletes expired rows from disk. Sous never returns an expired row, but without the reaper the rows keep their space. One sweep deletes at most the batch size per table. Choose the interval and the batch size to keep up with about four expiring rows per activation.

> **Warning:** Without `-identity-jwks-url`, CefasDB accepts every caller. Anyone who reaches the port can read and change the functions of all tenants.

A single node is a single point of failure. The multi-node modes of CefasDB v0.9.4 do not give the guarantees that Sous needs. Plan for the node's restart time, and [back up](Operators-Administrative-Operations#cefasdb-backup-and-restore) its data directory.

## 2. Create the credential

Sous authenticates with a Tikti API key. The key belongs to the tenant reserved for the installation, for example `sous-platform`, and its scopes name the tables Sous may use. You need Tikti's installation key and an administrator's access token of that tenant.

1. Set the address and the scopes. If you change `table_prefix`, change `sous` in the table names too:

   ```bash
   BASE=https://tikti.example.com/v1/admin/tenants/sous-platform
   SCOPES='["cefas:table:create","cefas:table:describe"'
   for table in sous_registry sous_activations sous_kv; do
     for action in item:read item:write query; do SCOPES="$SCOPES,\"cefas:$action:$table\""; done
   done
   SCOPES="$SCOPES]"
   ```

2. Create the client:

   ```bash
   curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H 'Content-Type: application/json' \
     -d "{\"clientId\":\"cefasdb\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\"],\"defaultScopes\":$SCOPES}"
   ```

3. Create the key:

   ```bash
   curl -X POST "$BASE/api-keys" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H 'Content-Type: application/json' \
     -d "{\"name\":\"sous\",\"audience\":\"cefasdb\",\"scopes\":$SCOPES,\"ttlDays\":90}"
   ```

   The response has the key in `credential`. Tikti shows it only once.

> **Warning:** This key can read and change the data of every tenant. Give it only to the Sous server processes.

Sous needs `cefas:table:create` only until the tables exist. To replace the key before it expires, see [CefasDB credential rotation](Operators-Administrative-Operations#cefasdb-credential-rotation).

## 3. Configure Sous

```yaml
plugins:
  persistence:
    driver: cefasdb
    cefasdb:
      addr: cefasdb.example.com:9090
      credential_file: /run/secrets/cefasdb
      table_prefix: sous
      tls:
        enabled: true
```

- **The credential** can also come from the variable `CS_CEFASDB_CREDENTIAL`.
- **TLS:** the access token travels with every call. Turn TLS off only when Sous and CefasDB run on the same host.
- **Several installations** can share one CefasDB if each has its own `table_prefix`.

[Configuration Reference](Operators-Configuration-Reference) lists every field.

Start Sous and check `/readyz`. It reads from every table, so a `ready` response shows that the address, the credential and the tables all work.

## Tables

Sous creates three tables on the first start. They are separate so that you can give them different access, backup and retention.

| Table | Content | What expires |
| --- | --- | --- |
| `<prefix>_registry` | Functions, drafts, versions, bundles, SBOMs, aliases, schedules, bindings, egress policies, signing keys, audit history, and a mark for each schedule whose tick is running | Drafts, audit events and the marks |
| `<prefix>_activations` | Activations, logs, and responses to requests with an `Idempotency-Key` | Everything |
| `<prefix>_kv` | What functions store with `cs.kv`, one partition per tenant | Keys that the function set with `ttlSeconds` |

The rows are internal to Sous, and their layout can change between releases. For inspection, this is how they are named:

- Every table has the keys `pk` and `sk` and the TTL attribute `ttl`.
- The partition key names the record: `function/<tenant>/<namespace>/<function>`.
- The sort key repeats the partition key and adds the row: `…|version/00000000000000000007`. CefasDB places rows by a 64-bit hash of the partition key, and two names can have the same hash. The full name in the sort key keeps tenants apart.
- Lists have their own partitions: `functions/<tenant>`, `activations/<tenant>` and `function-activations/<tenant>/<namespace>/<function>`. Activations and audit events are stored newest first.

## When CefasDB is down

- Calls fail with `503 CS_STORAGE_UNAVAILABLE`.
- Queued work goes back to codeQ and is delivered again after waits of up to five minutes. A message on the platform queues gets up to 20 deliveries, which covers an outage of half an hour or more. Tenant topics get fewer: see [Delivery limits](Enabled-Services-codeQ#delivery-limits).
- Everything resumes when the node returns. You do not need to restart Sous.

## What Sous relies on

- **Synchronized clocks.** Processes compare expiry times that other processes wrote. Keep the clocks of the installation within well under a second of each other.
- **Conditional writes of one row.** Everything that may happen only once is one such write: creating a function or a version, or starting and finishing a queued activation. Sous does not use `UpdateItem` or the conditions of `TransactWriteItems`, which lost updates under concurrency on CefasDB v0.9.4.
- **Strong reads,** except for confirmed versions and bundles, which never change.

These guarantees follow:

- **A publish is complete or invisible.** Sous writes the bundle and the SBOM first, then the version, then moves the alias. If a publish stops halfway, no version is visible. Repeat it with the same draft, and it finishes under the same number.
- **A deleted function does not come back.** A function created again under the same name never sees a version from a publish that was in progress during the delete.
- **`cs.kv.incr` and `cs.kv.setIf` lose no update.** If another write changes the key at the same time, Sous reads it and tries again, up to 64 times. Then the call fails with `CS_STORAGE_CAS_FAILED`.

## Limits

| What | Limit |
| --- | --- |
| `cs_invoker_pool.limits.max_result_bytes` | At most 512 KiB |
| `cs_invoker_pool.limits.max_log_bytes` | At most 3 MiB |
| A value written with `cs.kv` | 3.5 MiB, including its key |

The server does not start with a setting over its limit. These records are stored in one row, and CefasDB accepts messages of up to 4 MiB. Sous stores larger bundles and drafts in parts.

## Capacity

### Writes

Each write waits for the disk, so prefer storage with fast syncs. CefasDB groups the syncs of concurrent writes.

| Operation | Writes |
| --- | --- |
| A synchronous call | One, after the function returned: the activation and its log. A log too large for one batch needs more |
| Queued work | Three: the start, the final state and the log |
| Creating a function | Two: its record and its row in the tenant's list |

A synchronous call returns only after its write, so you can read the activation and its log at once. It has no `running` record while the function runs. The exception is a version with `durability: async`: see [Durability of activations](Programming-Model-Functions#durability-of-activations).

That one write is most of the latency of a synchronous call. [Capacity and Limits](Operators-Capacity-and-Limits#latency-of-a-synchronous-call) has measurements from one machine. `make bench-sync` measures yours, on the running local stack.

### Reads

A call reads the function, its alias, its version, its bundle, the signing key of a signed version and the tenant's egress policy. Each process keeps them in memory: `server.invocation_reads` configures this cache, and `cs_invoker_pool.cache` the one for bundles.

### Disk

Logs and results use most of the disk. Sous keeps them for `cs_control.limits.activation_ttl_seconds`. Bundles stay until their function is deleted. Versions of a function with the same code share one bundle.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `/readyz` returns `CS_STORAGE_UNAVAILABLE` | CefasDB is unreachable, or `tls.enabled` does not match its listener | Check `addr` and the TLS settings on both sides |
| The same, and the message says `CefasDB refused the credential` | The key's audience differs from `-identity-audience`, the key lacks a scope for one of the tables, or CefasDB trusts another Tikti | Compare the key with [Create the credential](#2-create-the-credential) and the `-identity-*` flags |
| The same, and the message says `Tikti refused the CefasDB credential` | The key is wrong, expired or revoked | Create a new key |
| `/readyz` returns `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong | Check Tikti and the setting |
| An error says that a table `was not created by Sous` | `table_prefix` points at another application's tables | Choose another prefix, and create a key with scopes for it |
| Disk use grows although activations expire | The TTL reaper is off or too slow | Turn it on, or raise its batch size |

## Local development

| Command | What it does |
| --- | --- |
| `make stack-up` | Builds the pinned CefasDB from source and runs it with the options above, without TLS. Its data is in `.stack/run/cefasdb` |
| `make stack-config` | Writes a Sous configuration that uses it |
| `make test-stack` | Runs the storage tests against it, and against processes that the tests start and kill while writing |
| `make bench-sync` | Measures one durable write and a synchronous call on your machine |

## Next steps

- [codeQ](Enabled-Services-codeQ): connect the queue that Sous needs.
- [Administrative Operations](Operators-Administrative-Operations): back up, restore and rotate the credential.
- [Capacity and Limits](Operators-Capacity-and-Limits): size the installation.
