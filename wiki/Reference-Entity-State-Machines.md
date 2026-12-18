# Reference: Entity State Machines

This page is the canonical FSM reference for the entities Sous persists. The transitions and invariants below are pinned by the contract test suite at `internal/roles/control/lifecycle_contract_test.go` (the E1.01 deliverable) and `internal/roles/control/signing_keys_test.go`. The contract suite is the executable form of this page — any code that changes a transition must update the suite in the same commit, and any documentation drift is a bug. Each section gives a mermaid state diagram and a prose walkthrough; the walkthrough is authoritative and the diagram exists to make the prose easier to scan.

## 1. Function

A function exists in one of two states. The interesting invariant is that delete is one-way — a soft-deleted function cannot be revived through `POST .../functions`. The record stays for audit (`?include_deleted=true` reads it) and its versions and aliases remain on disk so historical traffic can still be reasoned about.

```mermaid
stateDiagram-v2
    [*] --> exists: POST /functions
    exists --> deleted: DELETE /functions/{name}
    deleted --> [*]
```

Contract invariants for Function: a repeated `POST .../functions` with the same `(name, runtime, entry, handler)` returns the same record (idempotent create, 201 then 200); a `POST` that changes `runtime`, `entry`, or `handler` returns `409 CS_IDEMPOTENCY_CONFLICT`; a `POST` against a soft-deleted record also returns `409 CS_IDEMPOTENCY_CONFLICT`. Reads without `include_deleted=true` return `400 CS_VALIDATION_FAILED` after delete; with `include_deleted=true` they return the tombstoned record with a non-nil `deleted_at_ms`. See `TestLifecycleCreateReadDelete` and `TestLifecycleCreateIsIdempotent`.

## 2. Draft

A draft is a temporary upload bound to a function. It is stored in CefasDB with an expiry (`cs_control.limits.draft_ttl_seconds`, 24h by default). Two things can happen to a draft: it expires, or it is consumed by a publish. Both states (`expired`, `published-as-version`) are final.

```mermaid
stateDiagram-v2
    [*] --> created: PUT /draft
    created --> expired: TTL elapses
    created --> published_as_version: POST /versions (consumes draft)
    expired --> [*]
    published_as_version --> [*]
```

Contract invariants for Draft: each `PUT .../draft` returns a fresh `draft_id` and `expires_at_ms`; concurrent uploads never collide on `draft_id`, and a later upload never shortens an earlier draft's TTL window. Identical bundle bytes yield identical `sha256` values. A `POST .../versions` against an expired draft returns `400 CS_VALIDATION_FAILED` with the message `draft expired` or `draft not found or expired`; against a consumed one, `draft already consumed`. The draft is marked as consumed last, after the version and the alias are written. A publish that fails before that can therefore be repeated with the same draft, and finishes under the same version number. See `TestLifecycleDraftUploadIsolation`, `TestLifecycleConcurrentDraftsAllPersist`, `TestLifecyclePublishRejectsExpiredDraft`, and `TestLifecyclePublishIsResumedWithTheSameDraft`.

## 3. Version

A function version has exactly one state — `published`. Versions are immutable forever. There is no way out: no delete, no edit, no re-key. A draft has one version number: publishing it again never changes the version and never creates a second one.

```mermaid
stateDiagram-v2
    [*] --> published: POST /versions
    published --> published: (no transitions; immutable)
```

Contract invariants for Version: version numbers only grow per `(tenant, namespace, function)`; concurrent publishes return distinct integers and never produce duplicates or zeros. A publish that is abandoned halfway leaves a gap. A version becomes visible only once its bundle and SBOM are stored. The `(version, sha256, config)` triple is immutable after the first read-after-write — the contract suite re-reads version 1 after publishing version 2 and asserts its `sha256` has not drifted. Future explicit version-delete will need a 409 guard so callers cannot break a live alias through DELETE. See `TestLifecyclePublishAssignsMonotonicVersions`, `TestLifecycleConcurrentPublishesAreAtomic`, and `TestLifecyclePublishedVersionsAreImmutable`.

## 4. Alias

An alias is a mutable pointer from a short name (`dev`, `staging`, `prod`) to a `version` integer. The interesting property is the atomic swap — setting an alias writes one record, so a reader resolving the alias always observes either the pre-swap version or the post-swap version, never a torn value or a missing key (once the alias has been set at least once).

```mermaid
stateDiagram-v2
    [*] --> mapped_to_version_X: PUT /aliases/{alias}
    mapped_to_version_X --> mapped_to_version_Y: PUT /aliases/{alias}
```

Contract invariants for Alias: `PUT .../aliases/{alias}` with a `version` that has not been published returns `400 CS_VALIDATION_FAILED` — the control plane never persists a dangling pointer. Repeated swaps under load never produce torn reads — the alias-swap test runs 50 swaps concurrent with 4 readers and asserts the readers see only the two known versions (no error, no "other"). Reads after the first set always succeed; the alias is durable. Of two concurrent `PUT`s the last write wins. See `TestLifecycleAliasSetAndList`, `TestLifecycleAliasSwapIsAtomic`, and `TestLifecycleAliasRejectsUnknownVersion`.

## 5. Schedule

A schedule is `active` from the moment it is created until it is deleted, and `deleted` afterwards (the record is gone). The API creates and deletes schedules and has no call that pauses one: `POST .../schedules` stores the record with `enabled: true`. The `enabled` field is honoured where the record is read: for a record with `enabled: false` the rule on codeQ is paused, and a tick that arrives anyway is answered as skipped.

```mermaid
stateDiagram-v2
    [*] --> active: POST /schedules
    active --> deleted: DELETE /schedules/{name}
    deleted --> [*]
```

Sous keeps no tick state of its own: codeQ produces the ticks. Creating a schedule first registers its rule on codeQ (`@every <n>s` for `every_seconds`, the cron expression and its timezone otherwise) and then stores the record. A rule that codeQ refuses is a `400 CS_VALIDATION_FAILED` and nothing is stored. codeQ puts one tick per slot of the rule on the topic `cs.schedule`, and the invoker runs the function for each tick. Deleting removes the record and then the rule. Once a minute the control plane compares the rules on codeQ with the records: a record without its rule gets one, a rule that differs from its record is corrected, and a rule without a record is removed. The former `ScheduleState` (`next_tick_ms`, `tick_seq`) no longer exists.

Overlap semantics: when `overlap_policy` is `skip`, the invoker marks the schedule as running when it takes a tick, and a tick that is taken while the mark of another tick is there is answered as skipped. The mark is removed when the attempt of its tick ends, and it expires on its own five seconds after the function's timeout. With `queue` and `parallel` no mark is kept and every tick runs. A `deleted` schedule cannot be revived — re-create with the same name produces a new record. See [Schedule](Event-Sources-Schedule) for the behaviour of ticks.

## 6. WorkerBinding

A worker binding has the same three states as a schedule (`active`, `paused`, `deleted`) but the polling consequence is different. While `active`, the Cadence poller (the `cadence` role of `cs-server`) long-polls the configured task list and dispatches every received task through `activity_map` (for `kind: "activity"`) or to the workflow executor (for `kind: "workflow"`). While `paused`, the poller backs off — the long-poll loop is suspended and no `InvocationRequest` is emitted from this binding. While `deleted`, the binding record is gone and the poller stops polling that task list.

```mermaid
stateDiagram-v2
    [*] --> active: POST /worker-bindings
    active --> paused: PUT /worker-bindings/{name} enabled=false
    paused --> active: PUT /worker-bindings/{name} enabled=true
    active --> deleted: DELETE /worker-bindings/{name}
    paused --> deleted: DELETE /worker-bindings/{name}
    deleted --> [*]
```

Polling consequence: a paused binding does not "lose" tasks from Cadence's perspective — Cadence retains the task on the task list and a different worker (or this worker, once re-enabled) will pick it up. A deleted binding orphans its `worker_id` from Cadence's heartbeat view; operators should ensure the Cadence task list has at least one other worker before deleting.

## 7. Signing key

A tenant signing key has three states: `active` (the keystore will use it for new signatures and accept it for verification), `rotated` (the keystore no longer uses it for new signatures but still accepts it for verification of older bundles), and `revoked` (the keystore rejects it for verification, which fails the activation of any bundle still signed with that key).

```mermaid
stateDiagram-v2
    [*] --> active: POST /signing-keys
    active --> rotated: PUT /signing-keys/{id} state=rotated
    rotated --> revoked: PUT /signing-keys/{id} state=revoked
    active --> revoked: PUT /signing-keys/{id} state=revoked
    revoked --> [*]
```

Verification consequence: when a bundle's recorded `signature.key_id` resolves to an `active` or `rotated` key, the invoker verifies and loads the bundle as usual. When it resolves to a `revoked` key, the invoker fails the activation with `CS_SIGNATURE_INVALID` — the bundle is treated as untrusted. When it resolves to no key at all, the activation fails with `CS_SIGNATURE_KEY_NOT_FOUND`. Operators rotate keys by moving the old key to `rotated`, importing a new `active` key, re-publishing critical functions, and only then promoting the old key to `revoked`. See [Security](Security) for the operational playbook.

## 8. Activation

An activation is the record of one run of a function. Its final states are `success`, `error`, and `timeout`; `running` is the only state that can change. How the record comes to be depends on whether somebody waits for the answer.

```mermaid
stateDiagram-v2
    [*] --> running: queued work starts
    running --> success
    running --> error
    running --> timeout
    [*] --> success: caller waits
    [*] --> error: caller waits
    [*] --> timeout: caller waits
```

For a caller that waits (an HTTP request, a synchronous API call, a Cadence activity) nothing is stored before the function runs. After it returns, the final state of the activation and its log are stored in one write, and only then is the caller answered. Such an activation never has a stored `running` state, and `GET .../activations/{id}` returns its final state as soon as the caller has its answer.

Queued work (an API call in async mode, a tick of a schedule, a message of a subscription) is recorded as `running` when it starts and moved to its final state when it ends, so that a second delivery of the same message finds the first. A `running` record left behind by a delivery that never finished is replaced by the next delivery. An invocation whose activation already reached a final state is not run again: it is answered from the record. When queued work is retried, each attempt is an activation of its own; see [Retries and dead letters](Managing-Functions-Retries).

A function that reaches its timeout ends as `timeout` with error type `Timeout`. A function stopped at one of its limits, or whose process ended without an answer, ends as `error` with error type `MemoryLimitExceeded`, `CPULimitExceeded`, `StackOverflow` or `RuntimeCrashed` (see [Error Codes](Reference-Error-Codes#error-types)). A function whose caller stopped waiting is interrupted and ends as `error`; the cs-js runtime records the error type `Canceled` for it. A gateway request that carries an `Idempotency-Key` is the exception: its function runs to its end even when the client has gone. Activation records expire after `cs_control.limits.activation_ttl_seconds`; reading one after that returns `410 CS_ACTIVATION_TTL_EXPIRED`.
