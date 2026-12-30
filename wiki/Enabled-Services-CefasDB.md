# Enabled Services: CefasDB

[CefasDB](https://github.com/CefasDB/cefasdb-core) is the database of Sous. Functions, versions, bundles, aliases, activations, logs, schedules, bindings, policies, signing keys and everything functions store through `cs.kv` live there. Sous does not start serving without it: `/readyz` of every listener of the server fails while CefasDB is unreachable or refuses the installation's credential.

This page is for the operator who connects the two.

## Topology

Run a **single node with `-fsync`**. It is the only topology Sous is developed and tested against:

```bash
cefasdb -data /var/lib/cefasdb -fsync \
  -grpc :9090 -http :8080 -tls-cert tls.crt -tls-key tls.key \
  -identity-jwks-url https://tikti.example.com/v1/.well-known/jwks.json \
  -identity-issuer https://tikti.example.com \
  -identity-audience cefasdb \
  -storage-ttl-reaper-enabled -storage-ttl-reaper-interval 5s -storage-ttl-reaper-batch-size 10000
```

- **`-fsync`** is off by default. Without it, CefasDB acknowledges writes that a crash then loses.
- **`-identity-jwks-url`** turns authentication on. Without it, CefasDB accepts every caller, and whoever reaches the port can read and change the functions of all tenants.
- **`-storage-ttl-reaper-enabled`** lets CefasDB delete expired rows. Sous never shows an expired row, but without the reaper they stay on disk. One sweep deletes at most the batch size per table, so interval and batch size have to keep up with the rows that expire: about four for every activation.

Sous keeps working when the node restarts. While it is down, calls fail with `503 CS_STORAGE_UNAVAILABLE`, queued work goes back to codeQ and is delivered again after waits that grow up to five minutes, for up to twenty deliveries, which covers an outage of half an hour or more, and everything resumes without restarting Sous. A single node is also a single point of failure: CefasDB v0.9.4 in its multi-node modes does not give the guarantees Sous relies on, so plan for its restart time and back up its data directory.

Sous is tested with the CefasDB release pinned in `hack/stack/versions.env`.

## Creating the credential

Sous authenticates with a Tikti API key, like it does [with codeQ](Enabled-Services-codeQ). The key belongs to the tenant reserved for the installation, for example `sous-platform`, and its scopes name the tables it may use:

```bash
BASE=https://tikti.example.com/v1/admin/tenants/sous-platform
SCOPES='["cefas:table:create","cefas:table:describe"'
for table in sous_registry sous_activations sous_kv; do
  for action in item:read item:write query; do SCOPES="$SCOPES,\"cefas:$action:$table\""; done
done
SCOPES="$SCOPES]"

curl -X POST "$BASE/clients" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"clientId\":\"cefasdb\",\"type\":\"SERVICE\",\"allowedGrantTypes\":[\"client_credentials\"],\"defaultScopes\":$SCOPES}"

curl -X POST "$BASE/api-keys" -H "X-API-Key: $TIKTI_API_KEY" -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"sous\",\"audience\":\"cefasdb\",\"scopes\":$SCOPES,\"ttlDays\":90}"
```

The second answer carries the key in `credential`, once. Give it to Sous as `plugins.persistence.cefasdb.credential_file` or the variable `CS_CEFASDB_CREDENTIAL`.

Whoever holds this key can read and change the data of every tenant. Do not give it to anybody but the processes of the Sous server. `cefas:table:create` is needed only until the tables exist.

## Configuration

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

[Configuration Reference](Operators-Configuration-Reference) lists every field. The access token travels with every call, so leave TLS off only when both run on one host.

## Tables

Sous creates three tables on the first start. Their separation lets access, backup and retention differ.

| Table | Content | Expires |
| --- | --- | --- |
| `<prefix>_registry` | Functions, drafts, versions, bundles, SBOMs, aliases, schedules, bindings, egress policies, signing keys, audit history, the mark of a schedule whose tick is running | Drafts, audit events and the mark |
| `<prefix>_activations` | Activations, logs, answers to requests with an `Idempotency-Key` | Everything |
| `<prefix>_kv` | What functions store with `cs.kv`, one partition per tenant | When the function sets `ttlSeconds` |

Every table has the keys `pk` and `sk` and the TTL attribute `ttl`. A partition key names the kind of record and its identity, such as `function/<tenant>/<namespace>/<function>`. A sort key repeats the partition key and adds the row, such as `…|version/00000000000000000007`.

The repetition is deliberate. CefasDB places rows by a 64-bit hash of the partition key, which is not enough to keep tenants apart. The complete name in the sort key is.

The lists of the API read one partition each, by range of sort keys, a page at a time. The record of a function lives in the function's own partition, so each function also has a row in `functions/<tenant>`, a copy of its record that the create writes after the record and that a delete changes or removes with it. The finished activations of a tenant are listed in `activations/<tenant>`, and those of one function in `function-activations/<tenant>/<namespace>/<function>`, a summary of the record without its result; the batch that records the activation, or its log for queued work, writes them, and they expire with the record. CefasDB reads in ascending order only, so these rows and those of the audit history are named by the time left until a distant date, which lists them newest first.

Treat the rows as internal to Sous. Their layout can change between releases.

## What Sous relies on

- **Conditional writes of one row.** Whatever may happen only once is one row written under a condition: the creation of a function, a version, the start and the final state of an activation that came from a queue, the mark of a schedule whose tick is running. `cs.kv.incr` and `cs.kv.setIf` are made of them too: the key is read, and the new row is written on the condition that the row is still the one read (its write identifier) or that there is still none; a write that loses waits a little, reads again and tries again, up to 64 times, and then fails with `CS_STORAGE_CAS_FAILED`. `UpdateItem` and the conditions of `TransactWriteItems` lost updates under concurrency on CefasDB v0.9.4, and Sous does not use them.
- **Order of writes.** Records that refer to others are written after them. A version appears only once its bundle and SBOM are complete, and the alias moves after that. A publish that stops halfway leaves no visible version, and repeating it with the same draft finishes it under the same number. A version is written staged, which reads and lists leave out, and confirmed, on the condition that its row is still the one staged, once the publish found its function still the one it was given and not deleted. A delete of the function that comes after that check removes the staged version with the other rows of the function, before the record and so before a function can be created again under the name, and the confirmation finds nothing to confirm; a publish that finds its function deleted, or created again, stops with the version staged. Either way a function created again under the name never reads that version. The alias moves the same way: its row, or a staged one where there is none, is read before that check, and written over on the condition that it is still that row, so that a delete after the check leaves the move nothing to write. An alias set by itself and an uploaded draft are written in the same steps: staged, or read, before the check of the function, and written after it on that condition.
- **Clocks.** Expiry and the mark of a running tick compare times written by one process with the clock of another. Keep the clocks of the installation synchronized to well within a second.
- **Strong reads.** Sous asks for strong reads, which see every write CefasDB answered, except of the rows that never change once a read can see them: a confirmed version and a bundle are read with eventual consistency, from whichever replica answers, and again with a strong read only when that replica does not have them yet, or has the version only staged. Versions are removed only by the purge of a deleted function, and their numbers are never given out again.

Bundles and drafts larger than CefasDB's 4 MiB message limit are stored in parts. A record that is stored in one row limits two settings: `cs_invoker_pool.limits.max_result_bytes` to 512 KiB and `max_log_bytes` to 3 MiB. A value written with `cs.kv` can have 3.5 MiB.

## Capacity

An invocation whose caller waits reads the function, its alias, its version, its bundle, the signing key of a signed version and the egress policy of the tenant when its process does not hold them in memory yet (`server.invocation_reads`, and `cs_invoker_pool.cache` for bundles), and makes one write that waits for the disk: the final state of the activation and its log together, after the function returned. The activation is not recorded before the function runs, so there is no `running` record for such an invocation, and the caller is answered only after that write, so the activation and its log can be read back at once. A log too large for one batch takes more than one write. Work that comes from a queue makes three writes: the start, the final state, and the log. The rows that list an activation travel in the last write in both cases. Creating a function makes two writes: its record, under its condition, and its row in the list of the tenant. The cost of each is the time the disk takes to sync, so prefer storage with fast syncs. CefasDB groups the syncs of concurrent writes.

On the development machine where Sous was measured, that one write is most of the latency of a synchronous call through the gateway. The figures, for the write and for the whole call, are in [Capacity and Limits](Operators-Capacity-and-Limits#latency-of-a-synchronous-call). They are measurements of one machine, not guarantees. `make bench-sync` repeats them on the running stack.

Disk use is dominated by logs and results, kept for `cs_control.limits.activation_ttl_seconds`, and by bundles, kept forever. Versions of a function with the same code share their bundle.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `/readyz` answers `CS_STORAGE_UNAVAILABLE` | CefasDB is unreachable, or `tls.enabled` does not match its listener. |
| … and the log says `CefasDB refused the credential` | The key has another audience than `-identity-audience`, lacks a scope of one of the tables, or CefasDB trusts another Tikti. |
| … and the log says `Tikti refused the CefasDB credential` | The key is wrong, expired or revoked. |
| `/readyz` answers `CS_IDENTITY_UNAVAILABLE` | Tikti is unreachable, or `token_url` is wrong. |
| The log says that a table `was not created by Sous` | `table_prefix` points at tables of another application. |
| Disk use grows although activations expire | The TTL reaper is off or too slow. |

## Local development

`make stack-up` builds the pinned CefasDB from source and runs it with the options above, and `make stack-config` writes a Sous configuration that uses it. Its data is in `.stack/run/cefasdb`. `make test-stack` runs the storage tests against it, and against processes of their own that they kill while writing. `make bench-sync` prints what one durable write of an activation takes on that machine.
