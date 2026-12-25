# Programming Model: Functions

A function in Sous is the smallest deployable unit of user code.

The platform addresses every function by the triple `(tenant, namespace, name)` and gives it a versioned identity that participates in a strict immutable-artifact lifecycle.

The triple is enough to identify a function in any API path, audit record, or invocation envelope.

The version, or an alias that resolves to one, is what fixes the exact bytes that run.

Sous deliberately accepts function source as plain UTF-8 text rather than a build artifact.

A function bundle is the entry file of its runtime plus a JSON manifest, and the platform stores both together under a content hash: JavaScript source (`function.js`) for `cs-js`, Python source (`function.py`) for `cs-python`, and a WebAssembly module (`module.wasm`) for `cs-wasm`.

For JavaScript and Python there is no compile step between source and execution; a WebAssembly module is compiled by its author before upload.

The bytes the developer tested locally are the bytes the cluster runs.

The contract is enforced symmetrically across both the local CLI and the invoker of an installation: a function that ran successfully on a laptop produces the same observable result when invoked through any trigger family in production, modulo the side-effect surface the manifest opens up.

The bundle is small, declarative, and self-describing.

The manifest enumerates everything the platform needs to know about the function before it accepts execution: the runtime that will host it, the entry file and exported handler, the resource limits the invoker must enforce, and the capability allowlists that bound its side effects.

Every privilege a function ever holds at runtime appears as a literal value in this manifest, which means every privilege change is a version change, which means every privilege change is a reviewable diff.

## The function entity

The control plane materializes a function as a record under the tenant's namespace, addressed by name.

The record carries the durable identity attributes — runtime, entry, handler — and the lifecycle pointers to drafts, versions, and aliases.

The record is created idempotently: re-issuing the same create call with the same identity attributes returns the existing record.

Conflicting attributes return `CS_ALREADY_EXISTS`.

The implementation lives in `internal/roles/control/lifecycle.go` and the contract is anchored in `lifecycle_contract_test.go`.

The function entity is not the running artifact.

It is the long-lived envelope that owns a sequence of versions and a set of aliases.

Deleting a function stops it on every path and removes it, with its versions, its aliases and the schedules, subscriptions and worker-binding activities that trigger it. The name is then free; a function created again under it starts without versions, and its version numbers go on from the old ones, so a number never names other code.

## The bundle: source plus manifest

A bundle is two files:

- the entry file: `function.js`, which exports a single async handler under the name `default`, or `function.py` or `module.wasm` for the other runtimes.
- `manifest.json`, which declares runtime, limits, and capabilities.

The manifest schema is `cs.function.script.v1` (see `spec/cs.function.script.v1.json`).

At publish time, the control plane validates the manifest (`FunctionManifest.Validate`, which follows the schema), checks that the declared runtime is one of `cs-js`, `cs-python` and `cs-wasm`, and stores the canonical bundle bytes under a SHA-256 content address.

The JSON Schema is strict (`additionalProperties: false`), but the control plane reads the manifest with Go's JSON decoder, which ignores fields it does not know: an undeclared field is dropped rather than refused, and it grants nothing.

Future capability families require an explicit schema bump.

A minimal manifest looks like this:

```json
{
  "schema": "cs.function.script.v1",
  "runtime": "cs-js",
  "entry": "function.js",
  "handler": "default",
  "limits": {
    "timeoutMs": 5000,
    "memoryMb": 128,
    "maxConcurrency": 10
  },
  "capabilities": {
    "kv": { "prefixes": ["orders/"], "ops": ["get", "set"] },
    "codeq": { "publishTopics": ["orders.events"] },
    "http": { "allowHosts": ["api.example.com"], "timeoutMs": 3000 }
  }
}
```

Every field above is mandatory.

The strictness is deliberate: there is no default `timeoutMs`, no implicit memory allocation, no implicit capability surface.

A function that does not declare a capability simply does not have it.

Any host API call against an undeclared resource fails closed with a typed error at the runtime boundary.

Limits the manifest must declare:

- `timeoutMs` — per-invocation wall budget (1 ms to 900 000 ms).
- `memoryMb` — per-invocation memory budget (16 MiB to 4096 MiB).
- `maxConcurrency` — per-version concurrency cap (1 to 100).

Capability families the manifest must declare:

- `kv` — `cs.kv` key prefixes and the subset of operations (`get`, `set`, `del`) the function may use.
- `codeq` — codeQ topics on which the function may publish.
- `http` — outbound hosts the function may fetch from, plus a per-call timeout.

Two capability families are optional, and a manifest without one grants nothing of it:

- `invoke` — `{"functions": [...]}`, the functions of the tenant the function may call: each the name of a function in the namespace the caller runs in, or `namespace/function`, at most 64. The configuration of a version names it as `capabilities.invoke` only when the manifest lists at least one function, so that a manifest without it keeps the configuration, and the signature, it had.
- `cadence` — `{"domains": [...]}`, the Cadence domains whose workflows the function may start and talk to, at most 64, each a domain the configuration gives its tenant (`cs_cadence_poller.tenant_domains`): the control plane refuses to publish a version that names another, with `CS_AUTHZ_DENIED`. The configuration of a version names it as `capabilities.cadence` only when the manifest lists at least one domain. See [Workflow Clients](Programming-Model-Workflow-Clients).
The manifest has two more optional fields:

- `durability` — `sync` (the default) or `async`: when the activation of a call whose caller waits is written. See [Durability of activations](#durability-of-activations).
- `sampling` — which activations are kept in full, such as `{"mode": "tail", "tailOnError": true, "tailOnSlowMs": 250}`. See [Sampling of activations](#sampling-of-activations).
- `logs` — `end` (the default) or `live`: whether the lines the function logs are also written while it runs, for a reader that follows them. See [Live logs](#live-logs).

The `cs-js` and `cs-wasm` runtimes treat user code as untrusted.

There is no implicit filesystem, no implicit process spawn, no implicit network.

Every side effect flows through host APIs surfaced as `cs.*`, and every host API checks the running version's manifest before it acts.

`cs-python` is different: it runs the host's CPython as a separate interpreter process, with resource limits and an audit hook that refuses process spawn and sockets. The function reaches the same host APIs through the module `cs` (see [Host calls: the module cs](Creating-Functions-Python#host-calls-the-module-cs)), whose calls the runner checks against the manifest as it does those of cs-js. On Linux the interpreter runs in namespaces of its own, which keep it from the host's files, from every other process and from the network; elsewhere, or with `cs_invoker_pool.isolation.python: none`, it runs as the server's user and reads what that user reads. See [Security](Operators-Security#the-runtimes).

See [Reference: Schemas](Reference-Schemas) for the full manifest specification and field-by-field semantics.

## Lifecycle: draft, version, alias

Sous models the function lifecycle as a sequence of immutable artifacts with a single mutable pointer per alias.

The split makes rollouts safe by construction: a promotion is a pointer update, not a mutation of a published artifact.

Production traffic can be redirected and reverted without rewriting history.

```mermaid
stateDiagram-v2
    [*] --> Draft: upload bundle
    Draft --> Version: publish
    Draft --> [*]: TTL expires
    Version --> Version: publish another\n(monotonic +1)
    Version --> Alias: alias create or update
    Alias --> Alias: alias retarget\n(safe rollback)
    Version --> [*]: function delete
```

A **draft** is a transient upload.

It cannot be changed — uploading again makes another draft — it is time-bound, and it is meant only to support iterative validation before a publish. There is no route that deletes an alias; an alias is only retargeted.

The default draft TTL lives in `internal/limits.DefaultDraftTTLSeconds`; expired drafts disappear without a trace.

Multiple drafts may coexist for the same function.

They receive distinct draft IDs and run their TTL windows independently, so concurrent uploads from a CLI and a CI pipeline do not collide.

A **version** is an immutable publish.

A publish takes the function's next number for its draft. The version appears once its bundle and SBOM are stored, and an abandoned publish leaves a gap in the numbers.

The resulting `(tenant, namespace, name, version)` tuple is permanent.

The bundle bytes never change after the publish completes.

Audit replay, signed deployment, and forensic comparisons all depend on this invariant: a version number identifies one and only one bundle, forever.

An **alias** is the only mutable pointer in the lifecycle.

It is a per-function name (for example `prod`, `canary`, `staging`) that resolves to exactly one version at a time.

Production traffic typically targets aliases rather than raw version integers.

Aliases are inexpensive to update and inexpensive to revert: a retarget is a single key write and readers observe either the pre-update or post-update version, never a torn state.

This is why a rollout is a low-risk operation in Sous — there is no migration to undo, only a pointer to flip.

The lifecycle has one more important invariant that is easy to miss: drafts and versions live in distinct namespaces.

A draft is identified by a generated draft ID that has no relationship to the version integer it will eventually become.

A draft never silently turns into a version — publishing is an explicit operation that consumes the draft, performs the validation pass, and emits a new version.

This separation means that an unpublished draft can be superseded by another upload or abandoned without any risk to running traffic, and a published version is never produced by accident.

For the complete narrative of how a function progresses through these states, including idempotency rules, validation failures, and the contract tests that pin the invariants, see [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases).

## Two privilege layers: roles and capabilities

Every function execution is constrained by two independent allowlists, both pinned to the function version:

**Capabilities** declare what the version may do once it runs.

The host APIs check the manifest before they act.

A function that does not list a KV prefix cannot read or write under it.

A function that does not list a codeQ topic cannot publish to it.

A function that does not list an outbound host cannot fetch from it.

A function that does not list another function under `invoke` cannot call it.

Capability checks run on the invoker, against the version's stored manifest, with no opportunity for user code to influence the decision.

**Roles** declare who may invoke the version, and through which trigger family.

The version's `authz` block names the roles the caller must hold for each trigger type (HTTP, schedule, Cadence).

Role checks run on the trigger boundary — the HTTP gateway, the invoker when it takes a tick of a schedule, the Cadence poller — against the principal of the invocation.

A caller without the required role receives a clean refusal at the boundary; the invocation envelope is never built and the function never runs.

These two layers compose rather than overlap.

Roles answer "is this caller allowed to ask?".

Capabilities answer "is this code allowed to do?".

A version may be safely callable by a wide audience while still being tightly constrained in what it can touch, because the audience question and the side-effect question are answered separately.

Both layers travel with the version.

There is no way to expand a function's privileges except by publishing a new version with a new manifest and, optionally, retargeting an alias to it.

A code review that touches the manifest is a review of every privilege change.

An audit of past behavior can replay against the exact manifest that was in force at the time.

### Enforcement points

The two layers run on different machines, against different inputs, at different moments in the request path:

- **Role enforcement** happens at the trigger boundary, before the function runs. For HTTP, that is the gateway; for a schedule, that is the invoker, when it takes the tick from the queue; for Cadence, that is the poller. A caller that fails the role check never runs the function.
- **Capability enforcement** happens at the runtime boundary, in the process that runs the function (a function process of its own by default, the invoker with `cs_invoker_pool.isolation.mode: none`), immediately before each host API call; for a function in a process of its own, the invoker checks again each call that the process hands it (keys, codeQ, `cs.invoke`, heartbeats, calls to workflows) against the manifest of the bundle it resolved. A function that issues `cs.http.fetch` against an undeclared host never produces an outbound connection — the runtime rejects the call before any DNS resolution occurs.

This split keeps the trust boundary explicit.

The trigger surface trusts Tikti to authenticate the caller.

The runtime surface trusts the manifest to constrain the code.

Each side enforces what it knows best, and each side's enforcement is a clean refusal rather than a runtime warning.

### Default-deny everything

The platform's default for any privilege is denial.

A manifest with empty capability arrays grants no side effects at all.

The function can compute and return a value, but it cannot read KV, cannot publish to codeQ, and cannot make HTTP requests.

This is the cheapest possible function to operate and the safest possible starting point for new code.

Authors add capabilities as the function's design demands them, and every added capability shows up in the manifest's diff.

## The publish path, step by step

A publish operation is the single moment at which the platform commits to a function's bytes.

It is also the place where the manifest's promises are checked.

The control plane runs the following steps, in order:

1. **Resolve the draft.** The publish call names a draft ID. The control plane fetches the draft record; an expired, missing or already published draft fails the publish with `CS_VALIDATION_FAILED`.
2. **Validate the manifest.** The control plane parses the manifest and validates it (`Manifest.Validate` in `internal/domain/manifest.go`, which follows `spec/cs.function.script.v1.json`): the schema name, a runtime among `cs-js`, `cs-python` and `cs-wasm`, the entry, a `handler` of `default`, the ranges of the limits, and the capability blocks. A violation fails with `CS_VALIDATION_MANIFEST_INVALID` and a message that names the field, for example `unsupported runtime` or `timeoutMs out of range`. The manifest is the only source of the capabilities: the version's `config.capabilities` repeats them, and a publish whose configuration names other capabilities fails with `CS_VALIDATION_FAILED` for `config.capabilities`.
3. **Check a workflow for determinism.** When the manifest declares `cadence.kind: "workflow"`, the determinism linter scans the code for forbidden APIs and refuses the publish with `CS_WORKFLOW_NON_DETERMINISTIC` and the list of violations. Other functions skip this step.
4. **Freeze the imports and check the size.** Declared imports are fetched from the allowed mirrors and frozen into the bundle; the bundle that results must fit `cs_control.limits.max_bundle_bytes`, or the publish fails with `CS_BUNDLE_TOO_LARGE`. When the installation requires signatures (`plugins.signing.required: true`), the bundle's signature is checked against the tenant's active key here; by default an unsigned publish is accepted. No check loads the code: a `cs-wasm` module that does not instantiate, or JavaScript that does not parse, fails at its first invocation.
5. **Reserve the version number.** The control plane gives the draft the function's next number. Two concurrent publishes of different drafts get different numbers; publishing the same draft again gets the same one.
6. **Store the version.** The control plane writes the bundle and the SBOM, then the version record, then the alias if the request names one. The version exists from the moment its record is written. A crash before that leaves no visible version, and repeating the publish with the same draft completes it.
7. **Emit the audit record.** The control plane emits a `function.publish` audit event to the configured audit sink, naming the tenant, the principal, the version (`fn://<tenant>/<namespace>/<function>@v<n>`), the bundle SHA and the draft. The audit record is the evidence the publish happened.

The order matters.

Validation precedes allocation, so a malformed manifest never claims a version number.

A version is never visible without the bytes that go with it.

The audit record is last, after the version is stored, so audit can never refer to a version that does not exist.

After publish, the new version is invocable by integer (`ref.version = N`).

Aliases do not automatically point at the new version. A publish moves an alias only if the request names one (`alias`, or `--alias` in the CLI); otherwise retargeting is a separate, explicit operation.

## Identity in the invocation envelope

When any trigger family produces an invocation, the request envelope (schema `cs.invoke.v1`, see [Reference: Schemas](Reference-Schemas#2-invocationrequest)) carries the function's identity as `tenant`, `namespace`, and a `ref` block.

The `ref` always contains the function `name` and one of `alias` or `version`.

The invoker resolves the alias to a concrete version at dispatch time, looks up the stored bundle, applies the version's manifest, and runs the handler.

Activation records preserve both the alias that was requested and the version that actually executed.

A later audit can answer the question "what code did this caller hit?" without ambiguity.

The envelope also carries the caller's `principal` (Tikti `sub` plus roles), an `activation_id`, a `request_id`, the `trigger` block, the `deadline_ms`, and the user-supplied `event` payload.

Triggers differ in how they fill these fields — the HTTP gateway carries the caller's Tikti identity, a tick of a schedule carries a system identity, the Cadence poller carries its own service identity — but the shape they produce is identical, and the invoker runs the function the same way for each.

A simplified invocation envelope looks like this:

```json
{
  "activation_id": "fbb6b1c8-3e1d-4f2c-8a4d-9b0f0c3a1e02",
  "request_id": "req_01HMZJ8X3...",
  "tenant": "t_abc123",
  "namespace": "orders",
  "ref": { "function": "reconcile", "alias": "prod" },
  "trigger": { "type": "http", "source": { "path": "/v1/web/t_abc123/orders/reconcile/prod" } },
  "principal": { "sub": "user:alice@example.com", "roles": ["orders.invoke"] },
  "deadline_ms": 1731000005000,
  "event": { "order_id": "o_7421" }
}
```

The envelope is the same shape regardless of trigger family.

The `trigger.source` block carries family-specific context (the HTTP path, the name of the schedule and the ID of the tick, the Cadence workflow identifiers, the subscription and topic of a message), but the rest of the fields are uniform.

The function reads the block as `ctx.trigger.source`, next to `ctx.trigger.type`.

This is what makes the invoker a single component rather than three: it takes one shape of request from every producer.

## Calling another function

A function calls another function of its tenant with `cs.invoke(ref, event)` in cs-js, or the import `cs_invoke` in cs-wasm, and waits for its answer. The ref is `function` or `namespace/function`, with `@alias` or `@version` after it; without either the call runs the latest version. Nothing is callable unless the caller's manifest lists it:

```json
"invoke": { "functions": ["notify", "billing/charge"] }
```

The two privilege layers split here as everywhere. The caller's capability decides whether the call may be made; the called function's role allowlists (`authz`) do not apply, because no outside caller is asking. The called function runs under its own manifest, limits and secrets, never the caller's, so calling a function never widens what either can touch.

The called function is an activation of its own: the trigger `invoke`, a `trigger.source` that names the caller's activation (`parent_activation_id`), the first activation of the chain (`root_activation_id`) and the depth of the call, and the calling function as its principal, `function:<namespace>/<function>` with no roles. A function that needs the end user's identity receives it in the event. The activation is a child of the caller's in the tree that `GET /v1/tenants/{tenant}/activations/{id}/tree` returns.

Three rules keep calls from running away:

- **Deadline.** The called function runs until the earliest of the caller's deadline, its own timeout and the timeout the call asks for, and stops when the caller stops.
- **Depth.** A chain of calls goes at most `cs_invoker_pool.limits.invoke_depth` calls deep from its first function, 8 by default. The call past it fails with `CS_INVOKE_DEPTH_EXCEEDED`, so functions that call each other end.
- **Room.** The caller holds its place in the invoker while it waits, so the call does not wait for a place of its own: without room it fails at once with `CS_CONCURRENCY_LIMIT` or `CS_TENANT_INFLIGHT_LIMIT`. A function that calls itself needs a `maxConcurrency` above 1.

The answer is what the called function answered under the response rule; its failure fails the call with `CS_INVOKE_FAILED`, carrying the code it chose. The full contract, with every error, is in [Calling another function](Reference-Host-Contract#calling-another-function).

## Idempotency

The `activation_id` field on the invocation envelope is the platform's idempotency key.

An invocation whose activation has already finished is answered from the stored record and does not run again.

The same invocation arriving twice at the same moment in one invoker process runs once, and both callers get the same outcome.

For an invocation queued on `cs.invoke`, the `request_id` is in addition the codeQ task ID, so publishing the same request twice queues it once.

A trigger that delivers the same work again therefore does not run the function a second time once the first run has finished.

Triggers get this behavior for free:

- The HTTP gateway derives `activation_id` from the optional `Idempotency-Key` header using a UUIDv5 of the caller, the function reference, the key and the request; identical retries collapse to the same activation.
- A tick of a schedule determines its `activation_id`; a tick that codeQ delivers again resolves to the same activation and does not re-execute.
- A message of a subscription determines its `activation_id` in the same way, from the subscription and the codeQ task.
- The Cadence poller derives `activation_id` from the `taskToken` hash; a redelivered ActivityTask resolves to the same activation.

User code does not need to be idempotent for a redelivery of the same work to be safe — the platform's idempotency key absorbs it.

Retries are a different matter: when the installation's retry policy repeats a failed attempt of queued work, the function runs again on purpose, as an activation of its own (see [Retries and dead letters](Managing-Functions-Retries)).

User code does still need to be idempotent against arbitrary upstream retries (for example, the same task delivered to two different pollers across a network partition).

The manifest's capability surface gives it the primitives to do that explicitly with KV writes under a request-scoped key. A check followed by a write is not atomic, so attempts that overlap still need a downstream system that refuses duplicates.

### What the idempotency key is not

The `activation_id` and the `request_id` are not security tokens.

They are not session identifiers.

They are not signed.

Whoever hands an invocation to the invoker chooses them, and the invoker will answer a repeated `activation_id` from whatever activation got there first. Only the processes of the installation can do that: the invoker's internal endpoint and the `cs.invoke` topic both require the installation's own credential.

The platform's idempotency is a delivery-quality feature, not a trust feature.

Authentication lives in `principal`; authorization lives in `authz` allowlists; idempotency lives in `request_id`.

The three are independent and serve distinct purposes.

## Parity across runtimes

The function contract is independent of the runtime that implements it.

The platform ships with `cs-js` as the default in-tree runtime, with `cs-wasm` and `cs-python` adapters following the same registry shape (`internal/runtime/registry.go`).

Every runtime adapter implements the same handler contract: it receives the bundle bytes and an `InvocationRequest`, produces an `ExecutionOutput`, and respects the manifest's limits and capabilities.

The parity guarantee is observable: a function whose handler is pure (no host API calls) produces the same output bytes in `cs-js`, `cs-wasm`, and `cs-python`.

A function that uses host APIs produces the same call sequence on each runtime, in the same order, with the same per-call enforcement.

The CLI runner exercises the same adapter the cluster uses, so a function validated locally is validated against the same bytes that will run in production.

Cross-runtime determinism is not a free property of the runtimes themselves — it is a property of the host API surface.

The handler is allowed to do anything the runtime permits, but only the host APIs (`cs.kv`, `cs.codeq`, `cs.http`, `cs.cadence`, `cs.invoke`, `cs.env`) interact with the rest of the system.

Two runtimes that implement the same host API surface produce indistinguishable activations for the same input.

The control plane refuses to publish a function whose runtime is not one of `cs-js`, `cs-python` and `cs-wasm`: manifest validation fails with `CS_VALIDATION_MANIFEST_INVALID` (`unsupported runtime`).

The three runtimes are built into every `cs-server` binary; there is no adapter to enable. `cs-python` also needs a `python3` on the `PATH` of the invoker.

An invocation of a runtime that the running binary does not have fails with `CS_RUNTIME_UNSUPPORTED`; the runtime registry (`internal/runtime/registry.go`) is what the invoker consults for that.

## The activation: the durable record

An activation is the platform's persistent record of one invocation.

The activation record (`Activation` in `internal/domain/activation.go`) captures the function reference that was requested and the version that was resolved, the trigger (type and source), the status, the start, end and wall-clock duration, the result envelope or the error, the request ID, and the parent and root activations of a call chain. The structured log lines the function emitted are stored next to it and read with `GET .../activations/{id}/logs`. The record does not keep the input event, the caller's principal, or how much memory or processor time the function used.

For work from a queue, an activation is written as `running` when the function starts and gets its final state once.

For an invocation whose caller waits (HTTP, a synchronous API call, a Cadence activity), nothing is written before the function runs: the final state and the log are written in one durable write after the function returned, and the caller is answered only then, unless its function's durability is `async` (below).

In every case the record never changes once it is final.

A failed invocation produces an activation whose status is `error` or `timeout`.

A synchronous invocation that is still bound to its client's request is interrupted when that client goes away. If that stops its function and the activation is recorded, its status is `error`; on the cs-js runtime the error type is `Canceled`. Queued work is not bound to a client's request, and an `Idempotency-Key` on a call through the HTTP gateway detaches the run from it: a client that goes away interrupts neither, but either may still end early, as at its deadline or when the invoker stops.

An invocation that is delivered again after it finished returns the same activation.

The activation is what operators read when they debug an invocation.

It answers "what ran, with which outcome"; who changed the function, its versions and its aliases is in the audit stream, and the activation does not name the caller.

Activations and their logs are stored in CefasDB under their tenant.

Retention is set for the installation (`cs_control.limits.activation_ttl_seconds`, 7 days by default); the platform never deletes an activation that is still inside the retention window.

Because activations preserve both the alias requested and the version resolved, they survive alias retargets cleanly.

A `prod` alias that pointed at version 12 yesterday and version 13 today produces activations with the correct version in each window.

A later audit replay does not need to reconstruct the alias's history because the activation already carries the answer.

### Durability of activations

A version's `durability` says when the activation of a call whose caller waits is written. It is `durability` in the manifest, or `config.durability` of the publish, which wins; a version that names it nowhere has `sync`, and the version keeps what it was published with.

- **`sync`** (the default) writes the activation, its log and its entries in the lists of activations in one durable write, and answers the caller after it. A read of the activation right after the answer finds it, when the sampling records it.
- **`async`** answers the caller as soon as the function returned, and writes the activation afterwards. The invoker holds the activations of such calls in a bounded queue and writes them in batches, many activations in one write of CefasDB, which makes them durable at once: the write that a `sync` call waits for, about 7 ms on the reference machine, is taken out of the answer and shared.

The cost of `async` is consistency for readers: **a read of the activation right after the answer may not find it**. `GET /v1/tenants/{tenant}/activations/{id}` answers `404`, its log reads without its end (empty, or the lines written live), and the lists of activations leave it out until the invoker has written it, usually a few milliseconds after the answer; `cs_invoker_activation_lag_seconds` shows the lag of the records it wrote (see [Observability](Operators-Observability)). A record whose write fails for good never comes, although the caller was answered. A client that needs to read the activation right away keeps `sync`, with a sampling that records the activation: a record that `sync` cannot write fails the call, but one that the sampling leaves out does not.

What stays `sync` whatever the version says:

- a call with an `Idempotency-Key`: a repeat of it is answered with the outcome of the first run, which must be on record before the first answer;
- a Cadence activity, which Cadence may deliver again;
- work from a queue (an asynchronous invoke, a tick of a schedule, a message of a subscription): it is recorded when it starts, so that a second delivery finds it.

The invoker also writes the activation before the answer when its queue is full (1024 activations or 32 MiB; `cs_invoker_activation_sync_fallbacks_total` counts these calls). When it stops, it writes what the queue holds once its roles stopped and before the process ends, for up to 5 seconds. A write that fails is tried again a few times, and an activation that still could not be written is logged and counted in `cs_invoker_activation_write_failures_total`. So with `async`, an invoker that is killed rather than stopped, or a storage that is down when the invoker writes, loses the activations of calls whose callers already had their answers.

### Sampling of activations

A version's sampling policy says which of its activations are kept in full. It is `sampling` in the manifest, in camelCase (`mode`, `headPerMinute`, `tailOnError`, `tailOnSlowMs`, `probability`), or `config.sampling` of the publish, in snake case, which wins; a version that names it nowhere keeps every activation, and the version keeps what it was published with. The modes are `always`, `head` (the first `headPerMinute` activations of the function a minute, the others not recorded), `tail` (every activation recorded, the result and the log kept only for those that failed or were slow) and `probabilistic` (a share of the activations, chosen by their IDs). A policy that its mode refuses fails the publish: `CS_VALIDATION_MANIFEST_INVALID` in the manifest, `CS_VALIDATION_FAILED` naming `config.sampling` in the configuration. A signature covers the policy when the version has one.

The caller is answered whatever the policy keeps. What is kept in full whatever it says:

- a call with an `Idempotency-Key`, whose repeat is answered with the outcome on record;
- a Cadence activity, which Cadence may deliver again;
- an asynchronous invoke, whose caller reads its outcome from the activation;
- work from a queue whose retry policy allows more than one attempt, whose attempts are counted by their records.

The modes, and what each keeps of an activation, are described in [Observability](Operators-Observability#activation-sampling).

### Live logs

A version's `logs` says when the lines its function logs are written. It is `logs` in the manifest, or `config.logs` of the publish, which wins; a version that names it nowhere has `end`, and the version keeps what it was published with. A signature covers it when it is `live`, so the configurations of the default keep the canonical form they had and their signatures still verify.

- **`end`** (the default) writes the log whole with the final state of the activation. Until the function returns, the log reads as empty.
- **`live`** also writes the lines while the function runs, so that `cs logs --follow` and the `Follow` of the SDKs show them as they come.

With `live`, the invoker hands each line the function logs, in any runtime, inside the invoker or from the process of the function, to a writer of its own, which never makes the function wait. The writer stores a part once **64 lines** wait or **half a second** after the first of them came, whichever is first, one write at a time and at least 100 ms apart. Half a second is what a person who follows a log takes for live: with the reads of a follower, held until there is a line and polled every half second at most, a line shows within about a second. 64 lines write a burst at once, in parts no larger than a quarter of a row of the storage. The gap bounds a function that logs without pause to about ten writes a second, whose parts grow instead.

The rules of the log hold for the lines written live:

- **Format and secrets.** A line is `[level] message`, with the values of the version's secrets taken out, as in the log stored at the end.
- **Limit.** The lines stop where the runtime cut the log at `cs_invoker_pool.limits.max_log_bytes`. The truncation marker comes at the end of the log, when it is stored whole.
- **The same log.** When the activation ends, the log is stored whole with its record, with the same lines at the same offsets. A reader that followed it reads on from its cursor without a line twice. The lines written live are then removed, so that the log is kept once; if the invoker stops before it removed them, or the removal fails, they expire with the activation.
- **Sampling.** A live log is written when the activation is recorded at all, and then it is kept whatever the sampling says of the log: lines a reader may have read are not taken back. An activation that the sampling does not record writes nothing.
- **Durability.** With `durability: async`, the lines are written while the function runs as with `sync`; the whole log comes with the record, after the answer.
- **Runs.** Each run of an activation writes its live log under a name of its own. A second delivery of queued work whose first run was lost starts the log over: readers see the lines of the run that wrote last, and once the activation ends, the log of the run that ended it.
- **Failures.** A write that fails fails nothing: the function goes on, `cs_invoker_live_log_write_failures_total` counts it (see [Observability](Operators-Observability)), its lines go out again with the next part, and the whole log is stored at the end all the same.

- **A call whose caller waits.** Its final state is stored only once it ended, so for a live log the invoker writes that it runs before the function starts, and the call waits for that write, at most two seconds. The activation reads as `running` from then on, before its first line too, and `Follow` waits for its lines.
- **A run that stores no end.** When the final state of such a call cannot be stored, its log ends after the lines there are, and its activation is not found. The readers learn it at once from an invoker that goes on, and otherwise, as when the invoker died, one minute after the deadline of the function. A record that is stored even later is read all the same. The log of queued work does not end this way: the queue may deliver the work again.

Writing a log live costs a few writes of the storage per activation and about 8% on a warm call that logs three lines, measured by `BenchmarkLogWriting`; the default, `end`, costs what it cost before.

### An activation that is not found

`404 CS_NOT_FOUND` for an activation says that it has no record now, and nothing more. It proves neither that the activation never existed, nor that its function ended, nor that it did not run.

- **A call whose caller waits** has no record while it runs, and reads as `running` only when its log is [live](#live-logs). It may stay without one: when the invoker stopped before it wrote the final state, when that write failed, when the call was given up before its function started, or when the sampling keeps nothing of it. With `durability: sync`, a final state that cannot be written fails the call, although its function ran; with `async`, the caller may have had its answer already.
- **An asynchronous invoke** is on record as `queued` before it is answered, and as `running` when its function starts. Neither status proves that a function runs now. When the invoker stops, or cannot write the final state, the queue may deliver the work again, and the function may then run again. If no delivery records an end, the record keeps its last status until it expires.
- **A client that goes away** interrupts a synchronous call, whose record, if one is written, says `error` when that stopped the function. It does not interrupt a call through the HTTP gateway with an `Idempotency-Key`, nor work that is already queued; neither is sure to reach its end. A reader that stops following a log stops only its own reads.
- **An activation that expired** is `410 CS_ACTIVATION_TTL_EXPIRED` for a time when its end was on record, and `404` otherwise.

`Follow` works within these limits. Without a line read or a cursor to start from, it ends with `CS_NOT_FOUND` when the activation has no record, even while the function runs. With either, it goes on while there is no record, even when the invoker stopped and no end will ever be written: a reader that must not wait without limit sets its own.

## Resource budgets

The manifest's `limits` block names three concrete budgets the invoker enforces per invocation.

Each one is a hard cap, not a recommendation.

Each one has a typed error code that surfaces to the caller and to the activation log when it is exceeded.

**Timeout** caps wall-clock duration.

The handler's deadline is set from `deadline_ms` in the envelope, which the trigger derives from the manifest's `timeoutMs`.

The runtime preempts the handler when the deadline passes; any work in flight at that moment is discarded, and the activation records a timeout failure.

Outbound HTTP calls inside the handler are independently bounded by `capabilities.http.timeoutMs`, so a misbehaving downstream cannot consume the function's entire budget on a single hung request.

**Memory** caps what the function holds.

The limit is the version's `memory_mb`, which publish takes from `memoryMb` unless the publish request sets it.

For `cs-js`, the process that runs the function ends it when the function holds more than its limit; memory the function has let go of does not count. For `cs-wasm`, the module's linear memory cannot grow beyond the limit: `memory.grow` answers -1. For `cs-python` on Linux, an allocation beyond the limit fails, which Python raises as `MemoryError`.

A function that passes its limit fails with error type `MemoryLimitExceeded`, and the HTTP gateway answers `500 CS_RUNTIME_MEMORY_LIMIT`. A cs-wasm module or a cs-python function that handles the refusal goes on.

The limit does not hold everywhere: a cs-js function inside the invoker (`cs_invoker_pool.isolation.mode: none`) and a cs-python function outside Linux are not limited. [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) has the details for each runtime.

The activation does not record how much memory the function used.

Two further limits need no field. The processor time of a function is limited, from its timeout, as a backstop for the timeout; a function that passes it fails with `CPULimitExceeded`. A cs-js function may nest 10,000 calls; beyond that it fails with `StackOverflow`.

**Concurrency** caps how many invocations of a version may execute simultaneously in one invoker process.

The invoker does not start an N+1 invocation while N are already running for the same version: the invocation waits in line for a place.

A caller that waits (HTTP, a synchronous API call, a Cadence activity) stays in line until the deadline of its invocation and then gets `429 CS_CONCURRENCY_LIMIT`, without the function having run for it. Work from a queue (a tick of a schedule, a message of a subscription, an async API call) stays in line until a place is free.

The three budgets compose: a function may consume up to `memoryMb` for up to `timeoutMs`, and each invoker process may run up to `maxConcurrency` of those at once.

The platform's capacity planning uses these as the planning unit; see [Capacity and Limits](Operators-Capacity-and-Limits) for how the budgets translate to invoker sizing.

## Function patterns

The function contract supports a small set of recurring patterns.

They are not framework features; they are what falls out naturally from the manifest-driven capability surface and the uniform invocation envelope.

**Pure compute.** A function with all-empty capability arrays performs a computation on the `event` payload and returns a result.

The most common shape is the data-transform: parse a payload, derive a value, return it.

Pure-compute functions are the cheapest to operate because they cannot fail in ways that involve external systems.

**KV-backed cache or counter.** A function with a single KV prefix and `get`/`set` ops implements a tenant-scoped cache or counter.

Schedule-triggered KV maintenance jobs follow this pattern: they read a counter, perform a periodic action, and write the new value. A `get` followed by a `set` is not atomic: activations that overlap can overwrite each other's update. A counter that must count every event uses `cs.kv.incr` (the op `incr`), and a value that must change only from what was read uses `cs.kv.setIf` (the op `setIf`); both are atomic (see [Host Contract](Reference-Host-Contract#keys-and-values)).

The `del` op is for resets and cleanup.

**Event publisher.** A function with a non-empty `codeq.publishTopics` array consumes an inbound event (HTTP, schedule, or Cadence), processes it, and publishes downstream events on the tenant's codeQ topics.

This is the canonical shape for fan-out: one trigger produces many downstream events for other functions to consume.

**HTTP integration.** A function with `http.allowHosts` calls an external API and returns its result.

The allowHosts list bounds the function's network surface; a function that should never reach the public internet declares no allowHosts and the runtime denies every outbound call.

**Cadence activity.** A function that participates in a Cadence workflow declares `authz.invoke_cadence_roles` to admit the poller and uses any combination of the three capability families (KV, codeQ, HTTP) to do its work.

The activity sees a normal invocation envelope; the durability lives in the workflow that scheduled it.

**Composition.** A function with `invoke.functions` calls other functions of the tenant and builds its answer from theirs: a gateway function that checks a request and hands it to the function that does the work, or one that asks several functions and merges what they say. Each call is an activation of its own, a child of the caller's, so the tree of activations shows the whole request. A call that need not be waited for is better published on a codeQ topic that the other function subscribes to.

**Mixed-trigger function.** A function may declare role allowlists for multiple trigger families (`invoke_http_roles`, `invoke_schedule_roles`, `invoke_cadence_roles`) on the same version.

Because the function code is identical and the manifest's capability surface is identical, a function that handles all three trigger families behaves consistently across them.

The trigger family only controls who can call, not what the function does.

## Anti-patterns

Three patterns make functions harder to reason about and harder to evolve.

The platform does not forbid them, but operators should treat them as warning signs.

**A function that depends on global state.**

The runtime intentionally does not preserve state between invocations of a function.

A handler that caches values in a module-level variable does not find them at its next invocation: every invocation starts with a fresh interpreter, also when it runs in a function process that ran the same version before.

Long-lived state belongs in KV under a declared prefix, where the access pattern is visible in the manifest.

**A function whose manifest grants a wildcard surface.**

A KV prefix of `""` (empty string), an allowHosts entry of `*`, or a publishTopics entry that covers an entire namespace family defeats the purpose of capability declarations.

The platform's schema does not enforce minimum specificity, but a reviewer should reject any manifest whose allowlists are broader than the function's actual usage.

**A function that mutates its own version.**

There is no API for this, but the pattern shows up indirectly: a function that writes its own configuration into KV and re-reads it on the next invocation effectively gives itself a mutable backdoor that the version's manifest does not record.

Configuration that changes the function's behavior belongs in the version itself, or in a tenant-scoped configuration entity that other tooling owns.

## Why immutability matters

The immutable-version rule is the keystone of the entire model.

It is what makes published versions auditable, what makes capability changes reviewable, and what makes rollback a cheap pointer flip.

The same rule is what Cadence workflow replay relies on (see [Workflows](Programming-Model-Workflows)): a workflow replayed against its history must run the same code that produced that history, or determinism is lost.

Aliases let production move forward without disturbing history.

Immutability lets history stay reliable while production moves forward.

The rule extends to deletion.

No API path changes or erases a single version. Deleting the function removes all of its versions at once, and the numbers they had are never given out again, so a version number in an audit record names one piece of code for good. Bundles are stored under their digests and are not removed with the versions.

## The local development cycle

The function model is designed so that a developer can iterate locally with the same primitives the cluster uses.

The CLI (see [CLI](Developers-CLI)) drives the cycle end to end:

1. **Scaffold.** `cs fn init <function>` writes a starter `function.js` and `manifest.json` into a fresh directory. The starter manifest of each template grants a small, named surface (the default `http-handler` grants KV under `ctr:`, codeQ publish on `jobs.*` and HTTP to `api.example.com`); the author narrows or widens it before publishing. `--runtime python` writes a `function.py`, and `--runtime wasm` a manifest for the `module.wasm` the author builds.
2. **Iterate locally.** `cs fn test <dir> --event payload.json` invokes the local runtime against the working bundle. The local runtime is the same code the invoker uses (`internal/runtime/runner.go`, and the Python and WebAssembly runners next to it) so the local result is the cluster result, modulo the side-effect surface: `cs.kv`, `cs.codeq` and `cs.http` are not there, and say so, unless `--stack` gives the run those of a stack.
3. **Upload as draft and publish.** `cs publish <function> <dir>` uploads `manifest.json` and the runtime's entry file to the control plane as a draft, then publishes the draft: the control plane runs all the publish-path validations and allocates a version. The CLI prints the version integer that resulted.
4. **Promote.** `cs alias set <function> prod <n>` retargets an alias to the new version. Production traffic flips on the next request.

Each step has a single responsibility and a single failure mode.

A local iteration cannot break production.

A draft cannot accidentally become a version.

A publish cannot accidentally move traffic.

The flow is intentionally explicit because each gate corresponds to a different risk class, and bundling them would hide the gates.

## The function as a contract surface

The function model amounts to a contract with five parts.

Each part is a separate axis of evolution, and each one travels with the version that declared it:

1. **Identity.** `(tenant, namespace, name)` plus version or alias. Stable across the function's lifetime; alias retargets do not change identity, only resolution.
2. **Code.** The bundle's entry file (`function.js`, `function.py` or `module.wasm`). Replaceable only by publishing a new version.
3. **Limits.** Time, memory, concurrency. Replaceable only by publishing a new version.
4. **Capabilities.** KV prefixes, codeQ topics, HTTP hosts. Replaceable only by publishing a new version.
5. **Roles.** Who may invoke through which trigger. Replaceable only by publishing a new version.

A function's behavior at any point in history is fully determined by which version was resolved at that moment.

The activation log records the resolution.

The version's stored bundle records the contract.

Audit, debugging, and forensic replay all start from those two records — no other state is needed to reconstruct what happened.

## Where to read next

- [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases) — full lifecycle semantics, draft TTLs, publish atomicity, alias retarget rules.
- [Creating Functions: JavaScript](Creating-Functions-JavaScript) — concrete bundle layout, manifest examples, handler signatures for `cs-js`; [Python](Creating-Functions-Python) and [WebAssembly](Creating-Functions-WebAssembly) for the other two runtimes.
- [Reference: Schemas](Reference-Schemas) — the canonical manifest and invocation envelope schemas.
- [Programming Model: Triggers and Schedules](Programming-Model-Triggers-and-Schedules) — how the three trigger families produce an invocation against a function ref.
- [Programming Model: Workflows](Programming-Model-Workflows) — how Cadence workflows compose function invocations into durable orchestrations.
