# Tutorial: Promote Through Aliases

In about ten minutes you release version 2 of a function without touching the traffic of version 1. You try the new version under a second alias, move production to it, and roll it back.

## Before you start

- Finish [From Local Dev to First Publish](Tutorial-Local-Dev-to-Publish). You need its running server, its CLI session, `event.json`, and `reconcile` published with the alias `prod` at version 1.
- Run every command from the root of the repository.

## How a release works

A **version** is a published function: its code, its manifest, its limits and the roles that may call it. A version never changes, and no version is marked as the live one.

An **alias** is a name, such as `prod` or `staging`, that points at one version. You choose the names. Callers use the alias, so moving it is the release:

- To promote, point `prod` at the new version.
- To roll back, point `prod` at the old one. It is the same command.

The audit history records who moved an alias, when and to which version. The version itself does not record it.

## 1. Change the function

Replace `reconcile/function.js` with this code. It adds the field `version` to the response, so that you can tell the two versions apart:

```javascript
export default async function handle(event, ctx) {
  cs.log.info({ name: "reconcile", version: 2, activation_id: ctx.activation_id })
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ok: true, version: "v2", echo: event }),
    isBase64Encoded: false
  }
}
```

Test it:

```bash
./bin/cs fn test reconcile --event event.json
```

The last line of the output is the new body:

```json
{"ok":true,"version":"v2","echo":{"message":"hello"}}
```

A local test shows that the code loads and runs on the same runtime as the server. Whether it does the right thing is for you to check.

## 2. Publish version 2

```bash
./bin/cs publish reconcile reconcile \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http
```

The command prints the new version number, `2`. Roles and limits belong to each version, so pass the flags again: a version published without `--invoke-http-roles` cannot be called over HTTP or the API.

Publishing does not change what callers get. `prod` still points at version 1.

## 3. Point a staging alias at it

```bash
./bin/cs alias set reconcile staging 2
```

| Alias | Version |
|---|---|
| `prod` | 1 |
| `staging` | 2 |

`./bin/cs alias list reconcile` shows the same. Both aliases accept calls through the gateway, with the same authentication and the same kind of activation records. A separate alias is a convention, not a rule of Sous.

## 4. Call both aliases

Call `staging`:

```bash
curl -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "content-type: application/json" \
  -d '{"trace":"staging-canary"}' \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/staging
```

The body contains `"version":"v2"`. Its `echo` field is the whole event, which here is the HTTP request, with your JSON in `body` in base64.

Call `prod`:

```bash
curl -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "content-type: application/json" \
  -d '{"trace":"prod-baseline"}' \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/prod
```

The body has no `version` field:

```json
{"ok":true,"input":{"trace":"prod-baseline"}}
```

If the first call also has no `version` field, check the alias at the end of the URL.

In a real release, run your own checks against `staging` here, such as an integration test suite.

## 5. Confirm which version ran

The gateway returns only the function's response. `cs invoke` also prints the ID of the **activation**, the record of the run:

```bash
./bin/cs invoke reconcile@staging
./bin/cs invoke reconcile@prod
```

Read both records:

```bash
./bin/cs activation get <staging_activation_id> -o json
./bin/cs activation get <prod_activation_id> -o json
```

`resolved_version` is `2` in the first and `1` in the second. The records also hold the status, the duration and the result. `./bin/cs logs <activation_id>` prints the log.

If both show the same version, an alias points at the wrong one. Check with `./bin/cs alias list reconcile` before you promote.

## 6. Promote

```bash
./bin/cs alias set reconcile prod 2
```

| Alias | Version |
|---|---|
| `prod` | 2 |
| `staging` | 2 |

Repeat the `prod` call of step 4: the body now contains `"version":"v2"`.

The alias is one record, changed in one write, so each request gets either version 1 or version 2. Requests that had already resolved the alias finish on version 1.

With several `cs-server` processes, only the one that made the change uses it at once. The others may keep the old version for up to `server.invocation_reads.cache_ttl_ms`, 1 second by default.

You can leave `staging` where it is until the next release.

## 7. Read the audit history

The control plane records every successful change. List the alias changes, newest first:

```bash
./bin/cs audit list --action function.alias.set
```

Each line has the time, the actor, the action, the resource and the outcome. The promotion is the first line. Below it are the `staging` alias of step 3 and the first `prod` alias of the previous tutorial.

Add `-o json` to see the version that each change set:

```json
{
  "schema_version": "1",
  "event_id": "evt_3f0c2f0e-6a51-4c0e-9f0e-2f3a5f1f4a10",
  "ts": "2026-05-19T14:23:11.482Z",
  "tenant": "acme-dev",
  "actor": "apikey:ak_...",
  "action": "function.alias.set",
  "resource": "fn://acme-dev/default/reconcile/alias/prod",
  "outcome": "success",
  "detail": { "version": 2 }
}
```

The time of this event is when version 2 reached production.

Without `--action`, the list has every change of the tenant. For this release that includes:

| Action | Resource | Detail |
|---|---|---|
| `function.draft.upload` | `fn://acme-dev/default/reconcile/draft/<draft_id>` | The SHA-256 and the size of the upload |
| `function.publish` | `fn://acme-dev/default/reconcile@v2` | The SHA-256, the draft's ID and the alias that the publish set, if any |
| `function.alias.set` | `fn://acme-dev/default/reconcile/alias/<alias>` | The version |

The history keeps events for `cs_control.limits.activation_ttl_seconds`, 7 days by default. For longer retention, the control plane also sends each event to `plugins.audit.sink`, which in the local configuration is the server's standard output. See [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

## 8. Roll back

```bash
./bin/cs alias set reconcile prod 1
```

| Alias | Version |
|---|---|
| `prod` | 1 |
| `staging` | 2 |

Production runs version 1 again, with exactly the code, limits, capabilities and roles it had before. The audit history has one more `function.alias.set` event.

`./bin/cs fn rollback reconcile --alias prod` does the same without a version number: it moves the alias to the newest version older than the current one.

Version 2 stays published, and `staging` still points at it. Use it to investigate the problem. When you have a fix, publish version 3 and repeat the steps.

## The release in one picture

```mermaid
sequenceDiagram
  participant U as You
  participant CLI as cs CLI
  participant CTRL as control plane
  participant KV as CefasDB
  participant LDG as audit

  U->>CLI: publish reconcile
  CLI->>CTRL: upload draft
  CTRL->>KV: write draft
  CTRL->>LDG: function.draft.upload
  CLI->>CTRL: publish draft
  CTRL->>KV: write version 2, its bundle and SBOM
  CTRL->>LDG: function.publish
  U->>CLI: alias set reconcile staging 2
  CLI->>CTRL: set alias
  CTRL->>KV: write alias
  CTRL->>LDG: function.alias.set (staging, 2)
  U->>CLI: alias set reconcile prod 2
  CLI->>CTRL: set alias
  CTRL->>KV: write alias
  CTRL->>LDG: function.alias.set (prod, 2)
  U->>CLI: alias set reconcile prod 1
  CLI->>CTRL: set alias
  CTRL->>KV: write alias
  CTRL->>LDG: function.alias.set (prod, 1)
```

## Other ways to use aliases

- **Three aliases.** `next` always points at the latest version, `staging` at the candidate and `prod` at production. The audit history then shows each stage, at the cost of one more command per release.
- **A named rollback target.** On each release, also point `prod-prev` at the version that `prod` had. During an incident you do not need to look the version up. Callers can use `prod-prev` too, so tell them not to.
- **A share of production traffic.** An alias points at one version, and Sous does not split traffic between versions. Split it in a load balancer in front of Sous, between two aliases. The audit history does not record that split, so record it where you make it.

Schedules, Cadence worker bindings and codeQ subscriptions can also refer to an alias. You release their functions with the same command.

## Next steps

- [Building a Workflow](Tutorial-Building-a-Workflow): coordinate several functions with Cadence.
- [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases): the reference for this tutorial.
- [ledgerDB Audit](Enabled-Services-ledgerDB-Audit): the audit events and where to send them.
- [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias): the lifecycle in detail.
