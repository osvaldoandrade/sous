# Reference: Entity State Machines

This page shows the states of each record that Sous stores, what moves it from one state to another, and what the API returns when a move is not allowed. Use it when you write a client, or when you need to know what a repeated or interrupted request does.

| Entity | States | Can it change? |
|---|---|---|
| [Function](#1-function) | exists, deleting | It can be deleted, and its name used again |
| [Draft](#2-draft) | created, expired, published | It is used once |
| [Version](#3-version) | published | Never |
| [Alias](#4-alias) | points at a version | It can move to another version, or be deleted |
| [Schedule](#5-schedule) | active | It can be changed or deleted |
| [WorkerBinding](#6-workerbinding) | active, paused | It can be changed, paused or deleted |
| [Signing key](#7-signing-key) | active, replaced, revoked | It can be replaced and revoked. Revoking is permanent |
| [Activation](#8-activation) | queued, running, success, error, timeout | Not after it reaches a final state |

The tests in `internal/roles/control/lifecycle_contract_test.go` hold the code to the rules of functions, drafts, versions and aliases. If you change one of these rules, change its test and this page in the same commit.

## 1. Function

```mermaid
stateDiagram-v2
    [*] --> exists: POST /functions
    exists --> deleting: DELETE /functions/{name}
    deleting --> [*]: the delete finishes
    deleting --> deleting: DELETE again after an interruption
```

**Create.** `POST .../functions` returns:

| Situation | Response |
|---|---|
| The name is free | `201` with the new function |
| The function exists with the same `runtime`, `entry` and `handler` | `200` with the existing function |
| It exists with another `runtime`, `entry` or `handler` | `409 CS_ALREADY_EXISTS` |
| It is being deleted | `409 CS_ALREADY_EXISTS` |

**Delete.** `DELETE .../functions/{name}` works in three steps:

1. It marks the function with `deleted_at_ms`. From then on nothing runs it. Another `cs-server` process may still run it for `server.invocation_reads.cache_ttl_ms`, 1 second by default.
2. It removes what triggers the function: its schedules, its subscriptions and its activities in worker bindings.
3. It removes the function's aliases, versions, drafts and record.

If a delete is interrupted, the function stays marked. Delete it again to finish.

**After a delete**, the name is free. A new function of that name has no aliases or versions, and its version numbers continue from the old ones.

**Reads and writes of a deleted function:**

- Reading or deleting a function that is gone returns `404 CS_NOT_FOUND`. So does reading one that is being deleted, unless you pass `include_deleted=true`; the response then has `deleted_at_ms`.
- Uploading a draft, publishing and setting an alias need a function that exists and is not being deleted.
- If a delete happens during a publish, the publish returns `404 CS_NOT_FOUND`. A function created again under the same name gets no version and no alias from that publish.

Tests: `TestLifecycleCreateReadDelete`, `TestLifecycleCreateIsIdempotent`, `TestLifecycleCreateConflictOnDifferentIdentity`, `TestADeletedFunctionCanBeCreatedAgainFresh`, `TestAnInterruptedDeleteIsFinishedByDeletingAgain`.

## 2. Draft

A **draft** is an uploaded bundle that is not yet a version. It expires, or a publish uses it.

```mermaid
stateDiagram-v2
    [*] --> created: PUT /draft
    created --> expired: its time runs out
    created --> published: POST /versions
    expired --> [*]
    published --> [*]
```

A draft expires after `cs_control.limits.draft_ttl_seconds`, 24 hours by default.

**Upload.** Each `PUT .../draft` returns a new `draft_id` and its `expires_at_ms`. Uploads never affect each other, even at the same time. The same files always give the same `sha256`.

**Publish.** `POST .../versions` with a draft returns:

| The draft | Response |
|---|---|
| Is new | `201` with the new version |
| Was published already, and the request asks for the same configuration | `200` with the version it became |
| Was published already, and the request asks for another configuration | `409 CS_IDEMPOTENCY_CONFLICT` |
| Has expired, and its record is still stored | `400 CS_VALIDATION_FAILED`, `draft expired` |
| Has expired, and its record is gone | `404 CS_NOT_FOUND`, `draft not found or expired` |

If a publish fails or you lose its response, send it again with the same draft. A draft has one version number, so you never get a second version.

Tests: `TestLifecycleDraftUploadIsolation`, `TestLifecycleConcurrentDraftsAllPersist`, `TestLifecyclePublishRejectsExpiredDraft`, `TestLifecyclePublishIsResumedWithTheSameDraft`.

## 3. Version

A **version** is a published bundle with its configuration. It has one state and never changes.

```mermaid
stateDiagram-v2
    [*] --> published: POST /versions
```

- You cannot edit or delete a version. It goes away only when its function is deleted.
- Version numbers only grow, for each function. Publishes at the same time get different numbers.
- Numbers can have gaps: a publish that is abandoned halfway uses one up.
- A version becomes visible only after its bundle and its SBOM are stored.

Tests: `TestLifecyclePublishAssignsMonotonicVersions`, `TestLifecycleConcurrentPublishesAreAtomic`, `TestLifecyclePublishedVersionsAreImmutable`.

## 4. Alias

An **alias** is a name, such as `prod`, that points at one version.

```mermaid
stateDiagram-v2
    [*] --> version_X: PUT /aliases/{alias}
    version_X --> version_Y: PUT /aliases/{alias}
    version_X --> [*]: DELETE /aliases/{alias}
```

- **Moving an alias is atomic.** A reader sees the old version or the new one, never anything else.
- **The version must exist.** `PUT .../aliases/{alias}` with an unpublished version returns `404 CS_NOT_FOUND`. A `version` that is not positive returns `400 CS_VALIDATION_FAILED`.
- **The last write wins** when two requests set the same alias at once.
- **After you delete an alias**, everything that calls the function through it fails with `CS_NOT_FOUND`.

Other `cs-server` processes may use the old version for `server.invocation_reads.cache_ttl_ms`, 1 second by default.

Tests: `TestLifecycleAliasSetAndList`, `TestLifecycleAliasSwapIsAtomic`, `TestLifecycleAliasRejectsUnknownVersion`, `TestAnAliasIsReadAndDeleted`.

## 5. Schedule

A **schedule** runs a function at an interval or on a cron rule. It is active from its creation until you delete it.

```mermaid
stateDiagram-v2
    [*] --> active: POST /schedules
    active --> active: PUT /schedules/{name}
    active --> [*]: DELETE /schedules/{name}
```

Sous stores the schedule, and codeQ produces its ticks from a rule. Each change writes to both:

| Request | What happens | If it fails |
|---|---|---|
| `POST` | Registers the rule on codeQ, then stores the schedule | A rule that codeQ rejects returns `400 CS_VALIDATION_FAILED`, and nothing is stored. A name that is taken returns `409 CS_ALREADY_EXISTS` |
| `PUT` | Registers the new rule, then replaces the schedule | If the schedule is deleted meanwhile, it returns `404 CS_NOT_FOUND` and the schedule stays deleted |
| `DELETE` | Removes the schedule, then the rule | A rule left behind is removed at its next tick or by the check below |

Once a minute the control plane compares the rules on codeQ with the stored schedules. It adds missing rules, corrects wrong ones and removes rules without a schedule.

**No pause.** The API cannot pause a schedule. A record has a field `enabled`, which a create sets to `true` and an update leaves as it is. If a stored record has `enabled: false`, its rule on codeQ is paused, and a tick that still arrives is skipped.

**Overlap.** `overlap_policy` decides what happens when a tick arrives while an earlier one runs:

| Policy | What happens |
|---|---|
| `skip` (default) | The invoker marks the schedule as running, and skips other ticks until the mark is gone. The mark goes when the attempt ends, or five seconds after the function's timeout |
| `queue`, `parallel` | Every tick runs. No mark is kept |

A deleted schedule cannot be restored. Creating one with the same name makes a new schedule. See [Schedule](Event-Sources-Schedule).

## 6. WorkerBinding

A **worker binding** connects a Cadence task list to functions. While it is active, the Cadence poller (the `cadence` role) takes tasks from the list and runs the function that `activity_map` names for each.

```mermaid
stateDiagram-v2
    [*] --> active: POST .../cadence/workers
    [*] --> paused: POST with enabled false
    active --> paused: PUT with enabled false
    paused --> active: PUT with enabled true
    active --> [*]: DELETE .../cadence/workers/{name}
    paused --> [*]: DELETE .../cadence/workers/{name}
```

- The binding takes activity tasks, or decision tasks when its `kind` is `workflow`.
- `PUT` replaces every setting, including `kind` and the codecs.
- A `PUT` without `enabled` activates the binding.
- The poller applies a change or a delete at its next refresh (`cs_cadence_poller.refresh_seconds`).
- A `POST` with a name that is taken returns `409 CS_ALREADY_EXISTS`.

Deleting a binding loses no task. Cadence keeps the tasks on the list until a worker polls it, so make sure that another worker does. The routes are in [REST API](Developers-REST-API#110-cadence-worker-bindings).

## 7. Signing key

A **signing key** is a tenant's Ed25519 key pair. The tenant signs its versions with the private half. Sous stores only the public half.

```mermaid
stateDiagram-v2
    [*] --> active: POST /signing-keys/rotate
    active --> replaced: POST /signing-keys/rotate
    active --> revoked: POST /signing-keys/{kid} revoke
    replaced --> revoked: POST /signing-keys/{kid} revoke
```

| State | A publish signed with the key | Versions it signed |
|---|---|---|
| active | Accepted | Run |
| replaced | Fails with `CS_SIGNATURE_INVALID` | Run |
| revoked | Fails with `CS_SIGNATURE_INVALID` | Fail with `CS_SIGNATURE_INVALID` |

- **Rotate** creates a key, makes it active and returns the private half. You get the private half only this once. A tenant gets its first key this way.
- **Revoke** (`POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke`) is permanent. Revoking again changes nothing. A key that the tenant never had returns `404 CS_NOT_FOUND`.
- **A revoked active key** is not replaced for you. Rotate to get a key that can sign.
- **Without a key**, a signed publish fails with `CS_SIGNATURE_KEY_NOT_FOUND`. So does `GET /v1/tenants/{tenant}/signing-keys/active`.

The invoker checks a signed version before it runs, with the key that signed it. Other `cs-server` processes learn of a revocation within `server.invocation_reads.cache_ttl_ms`, 1 second by default. For the procedures, see [Signing-key rotation](Operators-Administrative-Operations#signing-key-rotation) and [Revoking a signing key](Operators-Security#revoking-a-signing-key).

## 8. Activation

An **activation** is the record of one run of a function. `success`, `error` and `timeout` are final states: the record does not change after it reaches one.

```mermaid
stateDiagram-v2
    [*] --> queued: asynchronous API call
    queued --> running: an invoker starts it
    queued --> error: the function is gone
    [*] --> running: schedule tick or subscription message
    running --> success
    running --> error
    running --> timeout
    [*] --> success: synchronous call
    [*] --> error: synchronous call
    [*] --> timeout: synchronous call
```

### Synchronous calls

These are an HTTP request, a synchronous API call, a Cadence activity and a call from another function. Sous stores nothing before the function runs. When it ends, Sous writes the final state and the log together, and then responds. You can read the activation as soon as you have the response.

There are two exceptions:

- With the durability `async`, Sous responds first and writes the activation shortly after. See [Durability](Programming-Model-Functions#durability-of-activations).
- With live logs, the activation reads as `running` while the function runs. See [Live logs](Programming-Model-Functions#live-logs).

### Queued work

These are an asynchronous API call, a tick of a schedule and a message of a subscription.

- An asynchronous API call is stored as `queued` before you get its activation ID.
- The activation becomes `running` when the function starts, and final when it ends.
- If the invoker stops midway, codeQ delivers the message again, and the new run replaces the `running` record.
- A message that arrives again after its activation is final does not run the function again. The stored result is used.
- Each retry is an activation of its own. See [Retries](Managing-Functions-Retries).

### How a run ends

| What happened | Status | Error type |
|---|---|---|
| The function reached its timeout | `timeout` | `Timeout` |
| It passed a limit | `error` | `MemoryLimitExceeded`, `CPULimitExceeded` or `StackOverflow` |
| Its process ended without a result | `error` | `RuntimeCrashed` |
| The caller went away, and the function was stopped | `error` | `Canceled` |

A gateway request with an `Idempotency-Key` is not stopped when its client goes away. The function runs to its end. [Error Codes](Reference-Error-Codes#error-types) lists every error type.

### Expiry

Activations expire after `cs_control.limits.activation_ttl_seconds`, 7 days by default. Reading one that has expired returns `410 CS_ACTIVATION_TTL_EXPIRED`, and later `404 CS_NOT_FOUND`.
