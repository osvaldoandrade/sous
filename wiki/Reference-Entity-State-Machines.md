# Reference: Entity State Machines

This page is the canonical FSM reference for the entities Sous persists. The transitions and invariants below are pinned by the contract test suite at `internal/roles/control/lifecycle_contract_test.go` (the E1.01 deliverable) and `internal/roles/control/signing_keys_test.go`. The contract suite is the executable form of this page — any code that changes a transition must update the suite in the same commit, and any documentation drift is a bug. Each section gives a mermaid state diagram and a prose walkthrough; the walkthrough is authoritative and the diagram exists to make the prose easier to scan.

## 1. Function

A function exists, is being deleted, or is gone. A delete first marks the function (`deleted_at_ms`), and from then on no path runs it (in another `cs-server` process, within `server.invocation_reads.cache_ttl_ms`, 1 s by default, of the delete); then it removes the schedules, subscriptions and worker-binding activities that trigger it, and last the function's aliases, versions, drafts and record. Once it is gone the name is free: `POST .../functions` creates a new function, without aliases or versions, whose version numbers go on from the old ones. A delete that stopped midway leaves the function marked; deleting again finishes it.

```mermaid
stateDiagram-v2
    [*] --> exists: POST /functions
    exists --> deleting: DELETE /functions/{name}
    deleting --> [*]: the delete finishes
    deleting --> deleting: DELETE again after an interruption
```

Contract invariants for Function: a repeated `POST .../functions` with the same `(name, runtime, entry, handler)` returns the same record (idempotent create, 201 then 200); a `POST` that changes `runtime`, `entry`, or `handler` returns `409 CS_ALREADY_EXISTS`; a `POST` while a delete has not finished also returns `409 CS_ALREADY_EXISTS`. Reads of a function that is gone, or being deleted, return `404 CS_NOT_FOUND`; with `include_deleted=true` a function being deleted is returned with a non-nil `deleted_at_ms`. A `DELETE` of a function that is gone returns `404 CS_NOT_FOUND`. Drafts, publishes and aliases need a function that exists and is not deleted; a publish that a delete crosses before it stores its version answers `404 CS_NOT_FOUND`, and a function created again under the name meanwhile gets nothing of a publish that a delete crossed: no version, and no alias moved. See `TestLifecycleCreateReadDelete`, `TestLifecycleCreateIsIdempotent`, `TestADeletedFunctionCanBeCreatedAgainFresh` and `TestDeletingAFunctionRemovesWhatTriggersIt`.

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

Contract invariants for Draft: each `PUT .../draft` returns a fresh `draft_id` and `expires_at_ms`; concurrent uploads never collide on `draft_id`, and a later upload never shortens an earlier draft's TTL window. Identical bundle bytes yield identical `sha256` values. A `POST .../versions` against an expired draft returns `400 CS_VALIDATION_FAILED` with the message `draft expired` while its record is kept, and `404 CS_NOT_FOUND` with `draft not found or expired` once it is gone; against a consumed one, `200` with the version its publish made, or `409 CS_IDEMPOTENCY_CONFLICT` when the request asks for another configuration. The draft is marked as consumed last, after the version and the alias are written. A publish that fails before that can therefore be repeated with the same draft, and finishes under the same version number. See `TestLifecycleDraftUploadIsolation`, `TestLifecycleConcurrentDraftsAllPersist`, `TestLifecyclePublishRejectsExpiredDraft`, and `TestLifecyclePublishIsResumedWithTheSameDraft`.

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

A schedule is `active` from the moment it is created until it is deleted, and `deleted` afterwards (the record is gone). The API creates, changes and deletes schedules and has no call that pauses one: `POST .../schedules` stores the record with `enabled: true`, and `PUT .../schedules/{name}` replaces its rule and what it runs and leaves `enabled` as it is. The `enabled` field is honoured where the record is read: for a record with `enabled: false` the rule on codeQ is paused, and a tick that arrives anyway is answered as skipped.

```mermaid
stateDiagram-v2
    [*] --> active: POST /schedules
    active --> active: PUT /schedules/{name}
    active --> deleted: DELETE /schedules/{name}
    deleted --> [*]
```

Sous keeps no tick state of its own: codeQ produces the ticks. Creating a schedule first registers its rule on codeQ (`@every <n>s` for `every_seconds`, the cron expression and its timezone otherwise) and then stores the record. A rule that codeQ refuses is a `400 CS_VALIDATION_FAILED` and nothing is stored. codeQ puts one tick per slot of the rule on the topic `cs.schedule`, and the invoker runs the function for each tick. Updating registers the new rule on codeQ in the same way and then replaces the record, on the condition that it is still the one that was read: an update that crosses a delete answers `404 CS_NOT_FOUND` and leaves the schedule `deleted`. Deleting removes the record and then the rule. Once a minute the control plane compares the rules on codeQ with the records: a record without its rule gets one, a rule that differs from its record is corrected, and a rule without a record is removed. The former `ScheduleState` (`next_tick_ms`, `tick_seq`) no longer exists.

Overlap semantics: when `overlap_policy` is `skip`, the invoker marks the schedule as running when it takes a tick, and a tick that is taken while the mark of another tick is there is answered as skipped. The mark is removed when the attempt of its tick ends, and it expires on its own five seconds after the function's timeout. With `queue` and `parallel` no mark is kept and every tick runs. A `deleted` schedule cannot be revived — re-create with the same name produces a new record. See [Schedule](Event-Sources-Schedule) for the behaviour of ticks.

## 6. WorkerBinding

A worker binding is created by `POST /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers`, changed by `PUT .../cadence/workers/{name}` and deleted by `DELETE .../cadence/workers/{name}` (see [REST API](Developers-REST-API#110-cadence-worker-bindings)). While it is enabled, the Cadence poller (the `cadence` role of `cs-server`) long-polls the configured task list, for activity tasks or, with `"kind": "workflow"`, for decision tasks, and dispatches every received task through `activity_map`. A `PUT` with `"enabled": false` pauses it, and one with `"enabled": true` resumes it. The poller follows each change, and a deletion, at its next refresh.

```mermaid
stateDiagram-v2
    [*] --> active: POST .../cadence/workers
    active --> paused: PUT with enabled false
    paused --> active: PUT with enabled true
    active --> deleted: DELETE .../cadence/workers/{name}
    paused --> deleted: DELETE .../cadence/workers/{name}
    deleted --> [*]
```

A `POST` with `"enabled": false` creates a paused binding. A `PUT` replaces every setting of the binding, its `kind` and codecs included, and one that leaves `enabled` out enables the binding. The poller restarts the polls of a binding whose settings changed.

Polling consequence: deleting a binding does not "lose" tasks from Cadence's perspective — Cadence retains them on the task list until a worker polls it again. Operators should ensure the Cadence task list has another worker before deleting.

## 7. Signing key

A tenant has at most one signing key, its active one. There are no `rotated` or `revoked` states. `POST /v1/tenants/{tenant}/signing-keys/rotate` creates a new Ed25519 key pair, returns the private key once, and overwrites the active key; the first rotation is how a tenant gets a key. `GET /v1/tenants/{tenant}/signing-keys/active` reads the public half.

```mermaid
stateDiagram-v2
    [*] --> active: POST /signing-keys/rotate
    active --> active: POST /signing-keys/rotate (replaces the key)
```

Verification consequence: the publish handler checks a signed publish against the active key, and answers `CS_SIGNATURE_KEY_NOT_FOUND` when the tenant has none. The invoker checks a signed version again before it runs, against the key that is active then; a version signed with an earlier key, or a tenant without a key, fails the activation with `CS_SIGNATURE_INVALID`. Rotating therefore stops every version signed with the old key until it is published again with the new one. See [Administrative Operations](Operators-Administrative-Operations#signing-key-rotation) for the procedure.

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
