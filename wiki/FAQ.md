# Frequently Asked Questions

This page collects the questions most often asked about Sous: what it is,
how it relates to other function platforms, which runtimes it supports,
what guarantees the supply chain provides, and how the moving parts of the
system behave under failure. Each answer is written for readers who have
at least skimmed the [Home](Home) page; deeper material is linked inline.

The answers below describe the system as implemented in the main
repository. Where a capability is on the roadmap rather than in the
current build, the answer says so in prose. Roadmap context is tracked in
[Reference Roadmap](Reference-Roadmap).

## What is Sous?

Sous is a serverless functions runtime. It
accepts small pieces of code as UTF-8 text, stores them addressed by
content hash, and runs them under guarded language runtimes when an HTTP
request, a scheduled tick, a message on a topic, or a Cadence activity
task arrives. The server is one binary, `cs-server`, and a process does
the roles it is started with: `control` is the control plane API,
`gateway` is the HTTP gateway for web requests, `invoker` runs the
functions and takes the queued work from codeQ, and `cadence` polls
Cadence. By default one process has the first three. A single CLI, `cs`,
drives all of these surfaces locally and remotely.

The shape of the platform is borrowed from Apache OpenWhisk: control-plane
resources for packages, functions, versions, aliases, and triggers; a
data plane in which invokers run the code and a queue carries the work
that nobody waits for; and an explicit capability model that defines what user code may do once
it is running. The opinionated additions on top of that shape are
runtime parity (a single test harness governs all three runtimes),
text-first packaging (no build step, no container image), and an
explicit role-and-capability privilege model that is locked in at
version creation time and cannot drift under the feet of a running
deployment.

Sous is intended to be authored by agents as well as humans. The CLI,
REST API, and SDKs are designed to be self-describing enough for a model
to generate a function, run it locally, publish it, and reason about its
trigger surface without out-of-band knowledge. The platform's
contract-first stance — capability declarations, bundle signatures where
the installation requires them, an audit event for every change — is what
makes that delegation safe.

## How does Sous compare to OpenWhisk and AWS Lambda?

Sous shares OpenWhisk's vocabulary and most of its mechanical decisions.
Both treat a function as a versioned artifact with a manifest, and both
expose the resulting activations as queryable records. Sous queues only
the work that nobody waits for: an invocation whose caller waits goes
straight to an invoker, without a topic in between. The other
practical differences are that Sous packages are text-only — there is no
Docker-based action runtime — and that Sous's capability model is more
granular: a function declares the specific side-effects it intends to
perform (KV operations under declared key prefixes, codeQ publish to
declared topics, HTTP fetch to allowlisted hostnames), and the runtime
refuses any operation outside that declaration.

The comparison with AWS Lambda is more about deployment model than
runtime. Lambda functions are bundled into zip files or container images,
deployed through a build pipeline, and invoked through a tightly coupled
set of AWS event sources. Sous functions are bundles of source files plus
a manifest, deployed by uploading those files, and invoked through HTTP,
schedules, Cadence, or topic subscriptions; the trigger surface is
portable and not tied to any single cloud provider. Sous also exposes the
activation history as a first-class resource rather than as a side-effect
of CloudWatch logs.

The biggest behavioral overlap with Lambda is the activation contract:
input and output are JSON, handlers are async, and timeouts are enforced
from outside the function. Sous has no counterpart to provisioned
concurrency and no pool of warm runtimes: the invoker keeps the bundles
it has read in a cache (`cs_invoker_pool.cache`) and starts the runtime
for every activation. It keeps a few function processes ready, and
keeps the process of a function for its next invocation, but nothing of
an earlier invocation is left in the runtime. The operator-facing knobs
are documented under
[Operators: Capacity and Limits](Operators-Capacity-and-Limits).

## Which runtimes are supported?

Three runtimes are supported in the main build. `cs-js` is a JavaScript
runtime built on `goja`, which executes ES2015+ code in Go, without a
separate interpreter: by default in a process of its own for the
function, which the invoker starts from `cs-server` itself, or inside
the invoker when `cs_invoker_pool.isolation.mode` is `none`. It is the
default runtime and the reference implementation for the capability
contract. `cs-python` runs the host's CPython: the function's process
(or the invoker) starts a separate `python3` interpreter process, hands
it the bundle and the request, and reads back a JSON response over a
pipe. The interpreter runs with resource limits and an audit hook that
refuses some operations, but it is not a sandbox and does not isolate
tenants from each other. `cs-wasm` is a WebAssembly runtime built on
`wazero`. WASI is not registered: a module may import only the host
functions Sous provides, so modules built for a WASI target fail to
load, while modules built for `wasm32-unknown-unknown` (Rust, TinyGo
with `-target wasm`, AssemblyScript and others) run.

All three runtimes implement the same handler contract — a single async
function that takes a request object and returns a response object — and
the same capability surface. A shared parity harness runs an identical
battery of tests against every runtime so that error mapping, capability
enforcement, and timeout behavior cannot diverge. See
[Creating Functions: JavaScript](Creating-Functions-JavaScript),
[Creating Functions: Python](Creating-Functions-Python), and
[Creating Functions: WebAssembly](Creating-Functions-WebAssembly) for
the per-runtime specifics, and
[Development Tools: Parity Harness](Development-Tools-Parity-Harness)
for how parity is enforced.

The roadmap considers additional runtimes (notably a JVM target for
languages like Kotlin and Scala) as future work. The procedure for
adding a runtime — registering a name, implementing the runtime
interface, wiring up capability enforcement, and extending the parity
harness — is documented under
[Contributors: Adding a Runtime](Contributors-Adding-a-Runtime).

## Does Sous support child workflows or signals?

Both. Sous runs Cadence workflows written as
cs-js functions: the Cadence poller (the `cadence` role of `cs-server`)
replays a workflow against the history of its run for each decision task
of a workflow binding, and runs the activities it schedules, through an
activity binding, on an invoker. The workflow API, `cs.workflow`, schedules activities (with
timeouts and retry policies, one at a time or several with
`Promise.all`) and cancels them, runs local activities within a decision
task, starts and cancels durable timers,
waits for signals, records side effects, answers queries, learns that
someone asked to cancel the run, and completes, fails or cancels the run.
It also starts child workflows, signals other runs and asks Cadence to
cancel them, reads and sets the search attributes of the run, and
continues the run as new. Activities can send heartbeats
and learn of their cancellation. A workflow written with a Cadence client
library can also call Sous functions as activities. And any function,
under any trigger, can be a client of Cadence: it starts workflows of the
domains of its tenant, signals, queries, cancels and terminates their
runs, and waits for their results
([Workflow Clients](Programming-Model-Workflow-Clients)).

[Programming Model: Workflows](Programming-Model-Workflows)
describes what exists, and [Building a Workflow](Tutorial-Building-a-Workflow)
runs a workflow end to end on a local Cadence.

## How is the supply chain hardened?

Every published version is a content-addressed bundle: the control plane
stores it under its SHA-256 and generates a CycloneDX SBOM that lists
its files. A publish may carry an `ed25519` signature over the canonical
bundle payload, made with the tenant's active signing key, in the
`X-CS-Signature` header. Whether it must depends on the installation:
with `plugins.signing.required: true` an unsigned publish is refused
with `CS_SIGNATURE_MISSING`; with the default, `false`, it is accepted
and only a signature that is given is checked. A signature that does not
verify against the tenant's active key is refused with
`CS_SIGNATURE_INVALID` either way.

At invocation time, the invoker checks the bytes it loads against the
version's SHA-256, and re-verifies the signature of a signed version
with the tenant's key that signed it when it loads the bundle. This catches
storage corruption and tampering between publish and execute. The
capability model layers on top: even if a signed bundle is loaded, the
runtime refuses to execute any capability the manifest did not declare.

The implementation lives under E5 (Packaging, dependencies and supply
chain) on the roadmap. The signing keys of E5.02 are kept per tenant,
one active key at a time, with the earlier ones kept to verify the
versions they signed; the SBOM of E5.03 is generated at publish and
read back with `GET .../versions/{version}/sbom`. Operators who need a deeper walkthrough
of the threat model and the verification path should read
[Operators: Security](Operators-Security) and
[Managing Functions: Signing and SBOM](Managing-Functions-Signing-and-SBOM).

## Where do I file issues?

Issues, feature requests, and roadmap discussion happen in the GitHub
repository at
[github.com/osvaldoandrade/sous](https://github.com/osvaldoandrade/sous).
The roadmap epics are tracked as GitHub issues with the `roadmap` label;
individual tasks carry the `roadmap` and `enhancement` labels and
reference their parent epic in the body. Bug reports and small
enhancements should be filed without the `roadmap` label; if a request
grows into something epic-sized, it is promoted to the roadmap at
planning time.

For security-sensitive reports — vulnerabilities, supply-chain concerns,
capability bypass — the project prefers a private channel rather than a
public issue. The procedure is in
[SECURITY.md](https://github.com/osvaldoandrade/sous/blob/main/SECURITY.md),
and [Operators: Security](Operators-Security) says what Sous promises.

Documentation issues (errors, omissions, requests for new sample
applications) are filed in the same repository and tagged `docs`. The
source for these wiki pages lives under `wiki/` in the main repo;
editing notes for contributors are in
[Contributors: Resources](Contributors-Resources).

## Can I bring my own auth, secrets, or queue providers?

Yes. The integration points are pluggable drivers, configured under the
`plugins` section of `config.yaml`. The current drivers and their
defaults are documented in `config.example.yaml` and in
[Operators: Configuration Reference](Operators-Configuration-Reference):
`plugins.authn.driver` defaults to `tikti`,
`plugins.persistence.driver` defaults to `cefasdb`, and
`plugins.messaging.driver` defaults to `codeq` (the project's task
queue). Each driver implements a small interface;
alternative implementations can be wired in by registering a new driver
name and pointing the config at it.

The same pattern extends to secrets and the audit trail. Secrets are
read through a driver that today targets a Vault-style backend, described
in [Enabled Services: Vault Secrets](Enabled-Services-Vault-Secrets).
Audit events go to a sink chosen with `plugins.audit.sink`: standard
output (the default), a codeQ topic, or an HMAC-signed webhook, as
[Enabled Services: ledgerDB Audit](Enabled-Services-ledgerDB-Audit)
describes; CefasDB keeps each tenant's recent events for
`GET /v1/tenants/{tenant}/audit`. Either can be replaced by an
implementation that matches its interface.

Pluggability is a deliberate choice for self-hosting. Sous does not bake
in a single vendor's identity or storage; what it does bake in is the
contract — what an authn driver must answer, what a persistence driver
must guarantee for idempotency, what a messaging driver must promise
about delivery — so that a swap is a mechanical exercise rather than a
semantic one. The contract documents are listed under
[Contributors: Resources](Contributors-Resources).

## Is there a managed offering?

No. Sous is self-hosted. The repository ships everything required to run
the platform — a Helm chart under `deploy/` for Kubernetes, a local stack
of Tikti, CefasDB and codeQ (`make stack-up`), and the CLI for both
local development and remote operation. Operators are responsible for
provisioning CefasDB, codeQ, Tikti, and a Cadence service if Cadence
workflows are in scope.

The absence of a managed offering is intentional. The platform is
positioned for organizations that want their function-execution layer
under their own control plane, frequently because the functions interact
with internal systems that should not be exposed to a SaaS provider. The
deployment guides under
[Operators: Deployment Kubernetes](Operators-Deployment-Kubernetes) and
[Operators: Local Stack](Operators-Deployment-Docker-Compose)
cover production and local development, and
[Operators: Capacity and Limits](Operators-Capacity-and-Limits)
documents the sizing knobs.

If a managed offering is later built, it will be developed by a separate
vendor and announced through the repository. The roadmap explicitly
excludes billing, metering, quotas-as-product, and multi-region
active/active control planes from the open-source project; those belong
to a commercial layer if and when one exists.

## How are activations retried?

Retry behavior depends on whether somebody waits for the answer. A
caller that waits is never retried by Sous. An HTTP request through the
gateway and a synchronous API call get the outcome of the function, or a
refusal such as `429` when the invoker is at a limit, and the caller
decides whether to repeat the request. A Cadence activity is retried by
Cadence, by the retry policy of the activity; the Cadence poller is a
translator, not a retry engine, for that path.

Work that nobody waits for (an API call in async mode, a tick of a
schedule, a message of a subscription) follows the retry policy of the
invoker (`cs_invoker_pool.retry`), which by default allows one attempt
and therefore does not retry. With more attempts, a failure that the
policy lists returns the message to codeQ for the wait the policy sets,
and the next delivery runs the function again. Each attempt is an
activation of its own, listed under the first. When no attempt is left,
the message is answered on codeQ as failed and a dead-letter envelope
goes to the topic `cs.dlq.invoke`.
[Retries and dead letters](Managing-Functions-Retries) describes the
mechanism in full.

A second mechanism covers failures of the platform itself. codeQ leases
each message to one invoker, and the invoker renews the lease while the
function runs. If the invoker dies, the lease runs out and codeQ
delivers the message again, a few seconds later. If the work could not be carried out because
storage or codeQ did not answer, the message goes back to the queue with
a growing pause (1 s, 4 s, 16 s and so on, up to five minutes); this
does not count as an attempt of the retry policy. codeQ dead-letters a
message of the installation's own topics after twenty deliveries; a
message on a tenant's topic follows the limit codeQ itself is configured
with, five deliveries by default. Work that only waits for room in the
invoker uses none of them. A message that is delivered again
after its work finished is answered with the stored outcome, without
running the function a second time.

Idempotency is the user function's responsibility. Each attempt has an
activation ID of its own (`ctx.activation_id`). From the second attempt
on, `ctx.trigger.source.retry_of` carries the activation ID of the first
attempt, which is the same for every attempt of one piece of work, and
`ctx.trigger.source.attempt` carries the number of the attempt, so that
the function and downstream systems can deduplicate. The
function can keep markers in `cs.kv` to recognize work it has already
done; a check followed by a write is not atomic, so overlapping attempts
need a downstream system that refuses duplicates. See
[Operators: Capacity and Limits](Operators-Capacity-and-Limits) for the
configurable bounds and [Operators: Runbooks](Operators-Runbooks) for
what to do with dead-lettered work.

## What is codeQ?

codeQ is the task queue that Sous uses for everything asynchronous. It
is a separate service with an HTTP API, developed at
[github.com/osvaldoandrade/codeq](https://github.com/osvaldoandrade/codeq).
The work that nobody waits for goes through it: API calls in async mode
wait on the topic `cs.invoke`, the ticks of schedules, which codeQ's own
cron produces, on `cs.schedule`, and the messages of subscriptions on
the tenants' own topics. The invoker that claims a task answers it on
the same codeQ task, so there is no topic for results. Work whose
attempts are used up leaves a copy on `cs.dlq.invoke`. An invocation
whose caller waits (an HTTP request, a synchronous API call, a Cadence
activity) does not pass through codeQ: it goes straight to an invoker.
codeQ is also what lets user functions emit events for downstream
consumers under the `codeq.publish` capability.

The message format is documented in
[Reference: Schemas](Reference-Schemas#2-invocationrequest); the topics are described in
[Event Sources: codeQ Topics](Event-Sources-codeQ-Topics) and the setup in
[Enabled Services: codeQ](Enabled-Services-codeQ). A topic is a work
queue: each message goes to one consumer, at least once. There are no
partitions, offsets or consumer groups. For local development,
`make stack-up` builds and runs the codeQ release Sous is tested with.

User functions can subscribe to topics of their own tenant. A function
bound to a topic is the worker of that topic: what it returns is the
result of the codeQ task, which whoever created the task reads there. The
platform's topics, which start with `cs.`, live in a codeQ tenant
reserved for the installation and cannot be reached from functions. A tenant connects its
queues with two secrets: a Tikti API key in `codeq/credential`, with
which its functions publish, and an account of the tenant in
`codeq/worker`, with which its subscriptions consume. A tenant that
neither publishes nor subscribes needs none.

## How is local development kept in parity with the cluster?

The `cs` CLI links against the same runtime libraries that
the invoker uses, so `cs fn test mine` exercises the
function under the same `goja` (or Python, or `wazero`) host that the
cluster will use. With `--stack`, the run also reaches the storage and
the queue of a stack through the adapters the invoker uses, as a tenant. Capability enforcement, host APIs, timeout handling,
and error mapping are identical because they are the same code. The
parity harness under
[Development Tools: Parity Harness](Development-Tools-Parity-Harness)
maintains a battery of cross-runtime tests that the CI pipeline runs on
every change; a behavior that differs between local and cluster is
treated as a bug.

The deliberate parity has two corollaries. The first is that local
development does not need a running stack to test basic behavior — a
single CLI command suffices. The second is that anything a function can
do in the cluster, it can do locally if the operator wires up the right
back-ends. `make stack-up` brings up Tikti, CefasDB and codeQ for tests
that exercise identity, persistence and messaging without spinning up a
full cluster.

The boundary of the parity guarantee is the runtime contract itself:
handler shape, capability surface, error codes, and host APIs. It does
not extend to operational characteristics — cold-start time, concurrency
limits, observability fan-out — which are tuned on a per-deployment
basis. The local CLI is designed for fast iteration, not for
production-equivalent load.

## How are versions, aliases, and packages organized?

A package is a namespace for related functions; a function is a named
entity within a package; a version is an immutable bundle (signed, when
the publisher signs it) attached to a function; and an alias is a mutable pointer from a stable
name to a version. Production traffic typically targets aliases rather
than raw versions because changing an alias is an atomic, auditable
operation that does not modify history. The model is described in
detail under
[Managing Functions: Packages](Managing-Functions-Packages) and
[Managing Functions: Versioning and Aliases](Managing-Functions-Versioning-and-Aliases).

Versions are addressed by a monotonically increasing integer per
function; each also records the SHA-256 of its bundle. Once a version is
published, neither its code nor its manifest can change — a new version
must be published instead. Aliases can be moved between versions freely
with `cs alias set`, and each move is a `function.alias.set` audit event, so
the alias's history can be read back from the audit stream.

Promotion workflows — for example, promoting a function from `dev` to
`staging` to `prod` — are expressed as alias moves. The
[Promote Through Aliases](Tutorial-Promote-Through-Aliases) tutorial
walks through the recommended pattern, including how to gate promotion
behind the role allowlist and how to read the audit events to
reconstruct who promoted what and when.
