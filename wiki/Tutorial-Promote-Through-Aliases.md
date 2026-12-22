# Tutorial: Promote Through Aliases

This tutorial assumes the reader has already worked through [Tutorial: From Local Dev to Publish](Tutorial-Local-Dev-to-Publish) and has v1 of a `reconcile` function published, with the `prod` alias pointing at it. The reader has been asked to ship a v2 of that function safely, with a manual canary period and a clear rollback path. The goal is to build the muscle memory for a promotion loop that is atomic at the routing layer, recorded in the audit stream, and reversible in a single command.

The page expands on the abbreviated reference at [Managing Functions: Versioning and Aliases](Managing-Functions-Versioning-and-Aliases) and should be read end to end the first time through. By the end the reader will have shipped a v2, exercised it on a `staging` alias, promoted it to `prod`, and rolled it back to v1 while reading the audit stream that records each step.

## What "promotion" means in SOUS

In a SOUS tenant, every version is immutable. Once `cs publish` records version 1, the bytes that produced it, the manifest that gated it, and the role allowlist that authorised it can never change. Publishing v2 produces a second, equally immutable record at version 2. Neither record contains a notion of "current" or "live"; the platform does not have a concept of an active version.

What the platform does have is the alias. An alias is a `(tenant, namespace, function, label) → version` pointer, where the label is any string the tenant chooses (`prod`, `staging`, `canary`, `eu-rollout`) and the version is one of the published numbers. Aliases are mutable: a single `cs alias set` call rewrites the pointer atomically, and that one write is what "promotion" actually is.

Two consequences follow from this model and they shape everything else in this tutorial. First, promotion and rollback are symmetric operations: pointing `prod` at v2 is the same kind of write as pointing it back at v1, with the same atomicity and the same audit envelope. Second, the version itself is never "promoted" — there is no record on v1 that says "was prod from T0 to T1, then prod from T2 onwards." The promotion history lives in the audit stream, not on the version, which keeps version metadata small and the audit stream the canonical source of truth.

## What the reader will do

Walk through a complete promotion loop:

1. Edit the function locally and rebuild a v2 candidate.
2. Publish v2 and point a fresh `staging` alias at it.
3. Exercise `staging` manually with curl while leaving `prod` on v1.
4. Read the activations from both aliases to confirm the shape of the change.
5. Promote `staging` to `prod` by repointing the alias.
6. Read the audit stream to see the two `function.alias.set` events.
7. Roll back by repointing `prod` back at v1.

The reader can complete the entire sequence in about ten minutes against the local stack from the first tutorial.

## 1. Make a v2 candidate

The reader edits `function.js` in the same working directory used in the first tutorial. The example change below adds a second field to the response body so that v1 and v2 are observably different at the wire:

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

In a real workload v2 would be a behavioural change rather than a cosmetic one, but the wire-distinguishable response is what makes the canary phase verifiable below. The reader should run `cs fn test` against the edited bundle before continuing, for the reasons described in the first tutorial:

```bash
./bin/cs fn test reconcile --event event.json
```

A green local test does not authorise a publish on its own — runtime parity does not imply behavioural correctness — but it does guarantee that the bytes about to be uploaded will at least load in the cluster's runtime.

## 2. Upload and publish v2

The publish loop is identical to the one used for v1; the platform does not distinguish between "first publish" and "subsequent publish" semantically. Upload a fresh draft from the edited working directory, and publish it as v2:

```bash
./bin/cs publish reconcile reconcile \
  --timeout-ms 3000 \
  --memory-mb 64 \
  --invoke-http-roles cs:function:invoke:http \
  --invoke-schedule-roles role:worker \
  --invoke-cadence-roles role:cadence
```

The control plane answers the upload with a new draft ID. Because the function bytes changed, the SHA-256 differs from v1. The audit stream records a `function.draft.upload` event with the SHA and size, which becomes useful when reconstructing what was published when.

The server assigns the next monotonic version number for `(acme-dev, default, reconcile)`, which is 2. It emits a `function.publish` audit event whose resource names the version (`fn://acme-dev/default/reconcile@v2`) and whose detail carries the SHA, the draft ID and the alias the publish set, if any. After this call the platform has two viable versions of `reconcile` in storage, and exactly one alias (`prod`, pointing at v1) on the routing surface.

A critical observation: nothing about publishing v2 changed the behaviour of any caller. The `prod` alias still points at v1, the gateway still resolves traffic to v1, and the activation stream is still filling with v1 records. Publish is decoupled from rollout by design. The reader can publish freely without worrying about a half-applied change, because there is no concept of "applying" a version until an alias points at it.

## 3. Wire a staging alias

The convention this tutorial follows is to canary new versions on a separate alias before touching production traffic. The platform makes no rule about this — an alias is whatever the tenant decides — but the pattern is the simplest way to exercise v2 with real auth, real routing, and real activations, without the blast radius of touching `prod`.

```bash
./bin/cs alias set reconcile staging 2
```

The control plane writes the alias pointer to CefasDB and emits a `function.alias.set` audit event. Its resource names the namespace, the function and the alias (`fn://acme-dev/default/reconcile/alias/staging`), and its detail carries the `version` — the same envelope shape that will record the eventual promotion to `prod`, which means a single audit query against the stream returns the full alias history without joining tables.

After this call the routing table for `reconcile` looks like:

| alias     | version |
|-----------|---------|
| `prod`    | 1       |
| `staging` | 2       |

Both aliases are real, both are routable through the gateway, and both produce activations against their respective versions.

## 4. Exercise staging with curl

Issue a request against the `staging` label:

```bash
curl -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "content-type: application/json" \
  -d '{"trace":"staging-canary"}' \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/staging
```

The response body should contain `"version":"v2"`, the field the edited handler added. If the reader sees `"ok":true` without the `version` key, the URL hit the `prod` alias by mistake — alias label is a positional segment in the gateway URL, and a typo silently routes to the other label.

For confidence, send a request against `prod` in the same shell:

```bash
curl -X POST \
  -H "Authorization: Bearer $(./bin/cs auth token)" \
  -H "content-type: application/json" \
  -d '{"trace":"prod-baseline"}' \
  http://localhost:8081/v1/web/acme-dev/default/reconcile/prod
```

The response body should lack the `version` field. The two-step comparison is the simplest verification that the canary alias is genuinely independent of production traffic.

In a real rollout the reader would replace these two curl calls with whatever the tenant's smoke test is: a synthetic transaction, a small fraction of real-user traffic routed at the load balancer above SOUS, an integration test suite run against `staging`. The shape is the same; the volume and confidence threshold are tenant policy.

## 5. Read activations to compare the two versions

The gateway returns only what the function returned. `cs invoke` also reports the `activation_id`, so run each alias once through it:

```bash
./bin/cs invoke reconcile@staging
./bin/cs invoke reconcile@prod
```

Then fetch both records:

```bash
curl -H "Authorization: Bearer $(./bin/cs auth token)" \
  http://localhost:8080/v1/tenants/acme-dev/activations/$STAGING_ACT
curl -H "Authorization: Bearer $(./bin/cs auth token)" \
  http://localhost:8080/v1/tenants/acme-dev/activations/$PROD_ACT
```

The activation record includes the version that handled the request (`resolved_version`), the duration, the status and the result body; the structured log lines are read with `cs logs <id>`. The reader should see `resolved_version: 2` and `resolved_version: 1` on the two records respectively, confirming end-to-end that the alias indirection is doing what the documentation claims.

This step is the one that catches the most subtle promotion bugs in practice. A function whose response body looks identical on `staging` and `prod` is almost always a sign that the alias write did not land — most commonly because the version flag was wrong on the `alias set` call, occasionally because the reader was looking at a stale activation. Reading the activation before promoting is cheap; reading it after promoting is too late.

## 6. Promote staging to prod

With v2 validated on `staging`, the promotion is a single command:

```bash
./bin/cs alias set reconcile prod 2
```

The control plane rewrites the `prod` alias pointer to version 2, atomically with respect to in-flight resolves. Any request that arrives at the gateway of the process that made this write resolves to v2; any request that the gateway started resolving before this write completes against v1. The gateway of another `cs-server` process may have read the alias a moment before, and resolves it to v1 until it reads it again, for up to `server.invocation_reads.cache_ttl_ms` (1 s by default). There is no inconsistent middle state where some callers see v1 and others see v2 within the resolution of a single request — the alias pointer is a single record, written in one step.

A second `function.alias.set` event lands in the audit stream. It is identical in shape to the one from step 3, but its resource ends in `/alias/prod` and its detail is `version: 2`. The two records together — step 3's `staging → 2` and step 6's `prod → 2` — are the full audit trail of this promotion. If the tenant's compliance regime later asks "when did v2 reach production traffic," the answer is the timestamp on the step-6 event.

The routing table is now:

| alias     | version |
|-----------|---------|
| `prod`    | 2       |
| `staging` | 2       |

Production traffic is on v2. The `staging` alias is still pinned to v2 as well, which is harmless — many tenants leave the previous canary pointer in place until the next promotion cycle.

## 7. Read the audit trail

The control plane emits an audit event on every successful mutation, to the sink set in `plugins.audit.sink`. In the local configuration that is the standard output of the server, `cs-server`. It also keeps the recent events of each tenant, which the reader can fetch:

```bash
curl -H "Authorization: Bearer $(make -s stack-token)" \
  "http://localhost:8080/v1/tenants/acme-dev/audit?action=function.alias.set"
```

The envelope shape is documented in [ledgerDB Audit](Enabled-Services-ledgerDB-Audit):

```json
{
  "schema_version": "1",
  "event_id": "3f0c2f0e-6a51-4c0e-9f0e-2f3a5f1f4a10",
  "ts": "2026-05-19T14:23:11.482Z",
  "tenant": "acme-dev",
  "actor": "user-1",
  "action": "function.alias.set",
  "resource": "fn://acme-dev/default/reconcile/alias/prod",
  "outcome": "success",
  "detail": { "version": 2 }
}
```

Filtering on the action `function.alias.set` and resources under `fn://acme-dev/default/reconcile/` returns the full history of every promotion and rollback for the function, in order, with the actor and timestamp on each. There is no separate "promotion log" the operator must consult — the alias write is the promotion, and the audit event for the alias write is the promotion record.

The reader who wants to see the promotion plus the publish in context can leave out the `action` parameter, which returns interleaved `function.draft.upload`, `function.publish`, and `function.alias.set` events in the order they were emitted. That timeline is the canonical "what happened to this function" view for incident analysis.

## 8. Roll back

If v2 turns out to be wrong — a regression caught in production, a metric that drifted, an alert that fired — the rollback is a single command:

```bash
./bin/cs alias set reconcile prod 1
```

The control plane rewrites the `prod` alias pointer back to version 1. The traffic shape returns to the pre-promotion state, atomically, in the same way that the forward promotion was atomic. A third `function.alias.set` audit event records the rollback.

Two properties of the platform make this safe in ways that matter under pressure.

The first is that v1's bundle, manifest, and role allowlist are still in CefasDB, byte-identical to what was running before the promotion. The reader is not reverting to an approximation of v1 — they are reverting to the exact bytes, with the exact runtime budget, the exact capability surface, and the exact role allowlist. There is no "what state was v1 in?" question to answer during an incident.

The second is that rollback is the same operation as promotion. The reader does not need to recall a separate command, a separate flag, or a separate confirmation step. Pointing `prod` at the older version is mechanically identical to pointing it at the newer version, which means the muscle memory built during routine promotion is exactly the muscle memory needed during a rollback. Operators tend to drift away from infrequently used commands; building the platform's rollback on the same primitive as the routine path keeps the rollback path warm.

After the rollback the routing table is:

| alias     | version |
|-----------|---------|
| `prod`    | 1       |
| `staging` | 2       |

The `staging` alias still points at v2, which the reader can use as a staging environment to investigate the regression without disturbing production traffic. v2 itself remains in storage forever, available for a future re-promotion once the underlying issue is fixed.

## Audit-trail diagram

```mermaid
sequenceDiagram
  participant U as Reader
  participant CLI as cs CLI
  participant CTRL as control plane
  participant KV as CefasDB
  participant LDG as audit sink

  U->>CLI: publish reconcile (v2)
  CLI->>CTRL: PUT draft
  CTRL->>KV: write draft
  CTRL->>LDG: function.draft.upload
  CLI->>CTRL: POST publish
  CTRL->>KV: write bundle and SBOM, then version record
  CTRL->>LDG: function.publish
  U->>CLI: fn alias set staging --version 2
  CLI->>CTRL: PUT alias
  CTRL->>KV: write alias pointer
  CTRL->>LDG: function.alias.set (staging → 2)
  U->>CLI: fn alias set prod --version 2
  CLI->>CTRL: PUT alias
  CTRL->>KV: write alias pointer
  CTRL->>LDG: function.alias.set (prod → 2)
  U->>CLI: fn alias set prod --version 1
  CLI->>CTRL: PUT alias
  CTRL->>KV: write alias pointer
  CTRL->>LDG: function.alias.set (prod → 1)
```

## Common variants of this loop

A few variations on the basic loop are worth naming. None of them require new platform primitives; they all compose on the same alias-set primitive used above.

Some tenants use three labels rather than two: a `next` alias that always points at the latest version regardless of validation state, a `staging` alias that points at the candidate currently under canary, and a `prod` alias that points at the active production version. The promotion path is then `next → staging → prod`, with each transition recorded as a separate `function.alias.set` event. The audit trail this produces is richer, at the cost of one extra alias write per promotion cycle.

Some tenants set both `prod` and a `prod-prev` alias on every promotion, where `prod-prev` becomes the previous version's pointer. Rollback then becomes "swap the two pointers" rather than "remember what version was previously live." The pattern reduces operator cognitive load during an incident, since the rollback target is named rather than discovered. The trade-off is that `prod-prev` consumes a routable label and may be a temptation for callers who should be using `prod`.

Some tenants never use `staging` and instead canary by routing a fraction of `prod` traffic at the load balancer above SOUS. The platform does not have first-class traffic-fraction routing yet, so this pattern relies on the surrounding infrastructure rather than SOUS itself. The audit trail is consequently thinner — there is no platform-level record of "5% of traffic moved to v2" because the platform never made that decision — and the reader who chooses this pattern should arrange for fraction-routing events to land in the same audit stream from the surrounding layer.

## What the reader has just internalised

The promotion loop reduces to one primitive (`cs alias set`) used three times: once to canary, once to promote, optionally once to roll back. The atomicity comes from a single write per alias change. The audit comes from a single `function.alias.set` event per write. The safety comes from versions being immutable, so rollback is bit-exact rather than approximate.

This shape is the one the rest of the platform builds on. Scheduled invocations target an alias; Cadence WorkerBindings target an alias; codeQ subscriptions target an alias. Promoting any one of those workloads is the same sequence the reader just walked. Once the alias loop is muscle memory the rest of the platform's release surface is essentially the same loop in a different costume.

## Next steps

- [Tutorial: Building a Workflow](Tutorial-Building-a-Workflow) extends the model to durable, multi-activity orchestration.
- [Managing Functions: Versioning and Aliases](Managing-Functions-Versioning-and-Aliases) is the reference companion to this tutorial.
- [Enabled Services: ledgerDB Audit](Enabled-Services-ledgerDB-Audit) covers consumer patterns for the audit stream.
- [Functions: draft, version, alias](Programming-Model-Functions#lifecycle-draft-version-alias) details the draft-version-alias state machine.
