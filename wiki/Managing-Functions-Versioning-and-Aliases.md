# Managing Functions: Versioning and Aliases

A **version** is a published function that never changes. An **alias** is a name, such as `prod`, that points at one version. You release a version by moving an alias to it, and roll back by moving the alias back.

## Release and roll back

These commands publish a version, promote it and undo the promotion. They need a function named `reconcile` that exists and its code in `./reconcile`.

1. Publish the next version and point `staging` at it. The output shows the version number:

   ```bash
   cs publish reconcile ./reconcile --alias staging --invoke-http-roles cs:function:invoke:http
   ```

2. Test the version through the alias, then point `prod` at it. Here the version is 7:

   ```bash
   cs alias set reconcile prod 7
   ```

3. If the version misbehaves, point `prod` back at the version before it:

   ```bash
   cs fn rollback reconcile --alias prod
   ```

Moving an alias copies nothing and deletes nothing. Version 6 stays stored while `prod` points at version 7, so you can always go back to it.

## Drafts, versions and aliases

| | Draft | Version | Alias |
|---|---|---|---|
| What it is | Uploaded files, not yet published | A published bundle and its configuration | A name that points at one version |
| Identified by | `drf_...` | A number, from 1 | A name you choose |
| Can change | No. Upload another one | No | Yes. You move it |
| Lifetime | 24 hours by default | Until you delete the function | Until you delete it, or the function |
| Can be invoked | No | Yes, by number | Yes, by name |

```mermaid
stateDiagram-v2
    [*] --> Function: POST /functions
    Function --> Draft: PUT /draft
    Draft --> Expired: TTL passes
    Draft --> Version: POST /versions
    Version --> Alias: PUT /aliases/{name}
    Alias --> Alias: move to another version
    Function --> Deleted: DELETE /functions/{name}
    Expired --> [*]
    Deleted --> [*]
```

[Entity State Machines](Reference-Entity-State-Machines) has the exact states and transitions.

## Drafts

A draft holds the files you uploaded and the SHA-256 of their bundle. `cs publish` creates and publishes a draft in one command; with the REST API these are two calls.

- **Expiry.** A draft lasts `cs_control.limits.draft_ttl_seconds`, 86400 seconds (24 hours) by default. After that, a publish fails with `CS_VALIDATION_FAILED` (`draft expired`) or `404 CS_NOT_FOUND` (`draft not found or expired`).
- **Parallel uploads.** Every upload creates its own draft. Two CI jobs that publish at the same time get two versions and do not disturb each other.
- **One version per draft.** To publish the same files as another version, upload them again.

## Versions

A version records:

| Field | Meaning |
|---|---|
| `version` | The number. Each function has its own sequence, which only grows. A publish that is abandoned can leave a gap |
| `sha256` | The digest of the bundle. See [Packages](Managing-Functions-Packages#the-bundles-sha-256) |
| `config` | The timeout, the memory, the concurrency, the roles for each trigger, the environment, the secret references and the capabilities |
| `published_at_ms` | When it was published |
| `signature` | The signature, when the publish carried one. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM) |

The retry policy is not part of a version. It is a setting of the installation: see [Retries](Managing-Functions-Retries).

You cannot change or delete a single version. To take one out of use, move its aliases to another version, or delete them. Anyone allowed to invoke the version can still call it by number. Only deleting the function removes its versions; if you create a function of that name again, the numbers continue from where they were.

Two publishes of identical files give two versions. The bundle is stored once, and each version keeps its own record.

### If a publish is interrupted

Publish the same draft again. The draft keeps its version number, so you never get a second version from it:

| State of the first publish | What the repeat does |
|---|---|
| It stopped before it finished | Completes it under the same number |
| It finished, but you lost the response | Returns `200` with the version. It does not move the alias again. This works for `cs_control.limits.draft_ttl_seconds` after the publish |
| It created the version, and the repeat asks for another configuration | Fails with `409 CS_IDEMPOTENCY_CONFLICT` |

A version becomes visible only after its bundle and its SBOM are stored. The alias moves last, so an interrupted publish can leave a version that exists while the alias still points at the previous one. The publish is complete when it returns `201`.

`cs publish` uploads a new draft each time, so running it again creates another version.

## Aliases

An alias name is 2 to 32 characters: a lowercase letter, then lowercase letters, digits, `_` or `-`. No name is reserved.

| Task | Command | REST route, under `.../functions/{name}` |
|---|---|---|
| Point an alias at a version | `cs alias set <function> <alias> <version>` | `PUT /aliases/{alias}` with `{"version": n}` |
| Point an alias at the version just published | `cs publish <function> <dir> --alias <alias>` | `POST /versions` with `"alias"` |
| Show where an alias points | `cs alias get <function> <alias>` | `GET /aliases/{alias}` |
| List the aliases | `cs alias list <function>` | `GET /aliases` |
| List the versions | `cs fn versions <function>` | `GET /versions` |
| Delete an alias | `cs alias delete <function> <alias>` | `DELETE /aliases/{alias}` |

An alias must point at a version that exists, never at a draft. After you delete an alias, everything that refers to it fails with `CS_NOT_FOUND`.

Setting an alias to the version it already points at is safe and only updates its `updated_at_ms`. When several requests move the same alias at once, one of them wins, and `cs alias get` shows which.

You cannot move several aliases in one operation. If you move `prod` and `staging` one after the other, they disagree for a short time.

### When a move takes effect

A move is one write, so a call sees either the old version or the new one.

Each server process remembers where an alias points for `server.invocation_reads.cache_ttl_ms`, 1000 ms by default:

- The process that made the move uses the new version at once.
- Other processes use it within that time.

If the control plane and the gateway run in separate processes, calls through the gateway can run the old version for up to a second after you move the alias. Runs that have already started finish on the version they started with.

## How Sous chooses the version of a call

A call names a version, an alias or both:

1. If it names a version number, that version runs.
2. If it names only an alias, the version the alias points at runs.
3. If it names neither, it fails with `CS_VALIDATION_FAILED` (`either alias or version must be set`). There is no default alias.

When the alias is resolved depends on the trigger:

| Trigger | The alias is resolved |
|---|---|
| HTTP request, API call (also with `--async`), Cadence activity | When Sous receives the call |
| Schedule tick, subscription message | When the invoker takes it from the queue |

A schedule bound to an alias therefore runs the version the alias points at when the tick runs.

## Who can publish and promote

Each step needs its own action, so you can give them to different people:

| Action | Allows |
|---|---|
| `cs:function:draft:upload` | Uploading a draft |
| `cs:function:publish` | Publishing a draft as a version |
| `cs:function:alias:set` | Moving an alias, also as part of a publish (`--alias`) |
| `cs:function:alias:delete` | Deleting an alias |

[Tikti IAM](Enabled-Services-Tikti-IAM#authorization) explains how to grant actions.

## Promotion patterns

Sous does not prescribe a release process. These three are common.

### Staging, then production

1. Publish with `--alias staging`.
2. Test through `staging`.
3. Point `prod` at the same version with `cs alias set`.

[Promote Through Aliases](Tutorial-Promote-Through-Aliases) is a full example.

### Canary

1. Publish the new version, and point `canary` at it.
2. Send a small share of the calls to `canary`.
3. When the new version has proved itself, point `prod` at it.

Sous does not split traffic between aliases. The split in step 2 must happen in your client, or in a load balancer in front of the gateway.

### One alias per region

Use names such as `prod-us` and `prod-eu`, and have the callers of each region use their alias. You can then roll back one region alone. To Sous these are ordinary aliases.

## Roll back

1. Find the last good version. `cs activation list --function reconcile` shows the version of each run, and `cs audit list --action function.alias.set` shows the past moves.
2. Move the alias back, to the previous version or to one you name:

   ```bash
   cs fn rollback reconcile --alias prod
   cs fn rollback reconcile --alias prod --to 5
   ```

   Without `--to`, the command chooses the newest version older than the current one. That is not always the version the alias pointed at before.
3. Call the function, then check `resolved_version` in its activation:

   ```bash
   cs invoke reconcile@prod
   cs activation get <activation_id> -o json
   ```

A signed version still verifies after you rotate the signing key. If you revoked the key that signed it, the version does not run, and you cannot roll back to it. See [Revoke a key](Managing-Functions-Signing-and-SBOM#revoke-a-key).

## What the audit history records

| Event | Written when | Detail |
|---|---|---|
| `function.draft.upload` | A draft is uploaded | The draft |
| `function.publish` | A version is published | `sha256`, `draft_id` and the `alias` it moved, if any |
| `function.alias.set` | An alias is moved on its own | The new `version` |
| `function.alias.delete` | An alias is deleted | |

Each event names who did it and carries the request ID. To reconstruct what an alias pointed at over time, read both `function.alias.set` and the `function.publish` events that name the alias. The events do not hold the previous version, and a rollback looks the same as a promotion. See [Audit](Enabled-Services-ledgerDB-Audit).

## Next steps

- [Local Dev to Publish](Tutorial-Local-Dev-to-Publish): the whole path from code to production.
- [Packages](Managing-Functions-Packages): what goes into a version.
- [Signing and SBOM](Managing-Functions-Signing-and-SBOM): sign versions and list their content.
- [REST API](Developers-REST-API) and [CLI](Developers-CLI): every route and command.
