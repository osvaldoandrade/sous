# Sous

Sous (`code-sous`) is a serverless functions runtime.
It accepts small, self-contained pieces of code, runs them inside guarded
language runtimes, and exposes them through a stable trigger contract so
that the same function behaves the same way whether it is invoked from a
local developer machine, an HTTP request, a cron entry, or a Cadence
workflow. The platform takes its overall shape from Apache OpenWhisk — a
control plane that manages functions and aliases, a data plane that routes
invocations, and an execution plane that runs untrusted user code under
explicit capabilities — but it makes a small number of opinionated choices
of its own.

Sous accepts function code as UTF-8 text and stores it verbatim, hashed by
content. There is no build step, no container image to bake, and no
deployment pipeline between authoring a function and being able to invoke
it. The same runtime code that powers the cluster also powers the `cs`
CLI, so a function that runs locally with `cs fn test` runs the same code
path under the invoker.
Every side effect a function can produce — reading from key-value storage,
publishing to a topic, signing a payload, fetching from an external host —
is declared as a capability in the function manifest, and every trigger
that may reach the function is declared as a role allowlist. This produces
a contract that an agent can reason about: a function cannot quietly
acquire new privileges, and a new version cannot quietly change its
trigger surface.

## What makes Sous distinct

Sous treats functions as text first and bundles second. The canonical
artifact is a directory of source files and a manifest, not an image or a
tarball produced by a build server. Three runtimes implement the same
contract: `cs-js` (powered by `goja`, not V8), `cs-python` (the host's
CPython, run as a separate interpreter process with resource limits and
an audit hook; it is not a sandbox and does not isolate tenants from each
other), and `cs-wasm` (powered by `wazero`, without WASI). By default
every function runs in a process of its own, held to its memory and CPU
limits. Parity between the runtimes is
enforced by a shared test harness so that handler semantics, error
mapping, and capability enforcement do not drift across languages. The
text-first stance is also why publish is cheap: a `cs publish` is a
diff over a small set of files, not a multi-minute image rebuild.

Sous runs as one server binary, `cs-server`, whose roles (`control`,
`gateway`, `invoker`, `cadence`) can share one process or run apart.
Every way of starting a function converges on the same invoker. The HTTP
gateway accepts web requests, the control plane accepts API calls in sync
or async mode, schedules fire on an interval or a cron expression, a
function bound to a codeQ topic runs for each message of that topic, and
the Cadence poller takes activity tasks from a Cadence service and runs
the function bound to each. Each invocation is described by the same
`InvocationRequest` shape. When somebody waits for the answer (an HTTP
request, a synchronous API call, a Cadence activity), the request goes
straight to an invoker and nothing is queued. Work that nobody waits for
(an async API call, a tick of a schedule, a message of a subscription)
goes through `codeQ`, the task queue that Sous uses for asynchronous
work: codeQ's own cron produces the ticks, an invoker claims each task,
runs the function, answers the task with an `InvocationResult`, and
repeats a failed attempt when the retry policy allows it. Functions serve
Cadence as activities, and as workflows that the Cadence poller replays
for each decision task (see [Building a Workflow](Tutorial-Building-a-Workflow)).

Privileges are explicit and versioned. The control plane records the role
allowlist for each version, the capability set for each version, and the
public key of each tenant that may sign bundles. A publish is rejected if
the manifest is not valid, if the bundle is too large, or if a Cadence
workflow bundle uses non-deterministic calls. When the installation
requires signatures (`plugins.signing.required: true`), a publish is also
rejected unless the bundle is signed by the tenant's active key; by
default an unsigned publish is accepted and a signature is recorded when
one is given. The control plane generates a CycloneDX SBOM for every
version it publishes. Every control-plane mutation is written as an event
to the configured audit sink (standard output, a codeQ topic or a
webhook). The combination of content-addressed bundles, optional signed
publishes, and capability declarations gives operators a precise answer
to the question "what is running, who authorized it, and what is it
allowed to do?".

## Reading paths

Sous documentation is organized by role. The sidebar on the left lists
every page; the three clusters below are the recommended entry points for
new readers. Each path begins with a brief orientation and ends with a
concrete tutorial so that a reader can confirm understanding by running
something.

### For developers

Developers who want to publish their first function should walk this
path. Start with [Prerequisites](Developers-Prerequisites) to install the
toolchain and credentials, then read [Using Sous](Developers-Using-Sous)
for the conceptual map of packages, functions, versions, aliases, and
triggers. From there, [Getting Started](Developers-Getting-Started) is
the shortest end-to-end exercise.

The reference material for daily work is split across three pages:
[CLI](Developers-CLI) for the command-line surface,
[REST API](Developers-REST-API) for programmatic access, and
[Clients](Developers-Clients) for language SDKs that wrap the REST
surface. Language-specific authoring guides cover
[JavaScript](Creating-Functions-JavaScript),
[Python](Creating-Functions-Python), and
[WebAssembly](Creating-Functions-WebAssembly).
[Retries and dead letters](Managing-Functions-Retries) describes what
happens to queued work when a function fails. When the time comes to
ship something, the [Local Dev to Publish](Tutorial-Local-Dev-to-Publish),
[Promote Through Aliases](Tutorial-Promote-Through-Aliases), and
[Building a Workflow](Tutorial-Building-a-Workflow) tutorials walk
through three representative scenarios end-to-end.

### For operators

Operators who own a Sous deployment should begin with
[Architecture](Operators-Architecture), the canonical system map.
[Deployment: Kubernetes](Operators-Deployment-Kubernetes) covers
production, and [Local Stack](Operators-Deployment-Docker-Compose)
covers a developer's machine. The services Sous depends on are described
in [CefasDB](Enabled-Services-CefasDB), [codeQ](Enabled-Services-codeQ)
and [Tikti IAM](Enabled-Services-Tikti-IAM).

Day-two work is covered by [Administrative Operations](Operators-Administrative-Operations)
and the [Configuration Reference](Operators-Configuration-Reference),
which together describe every operator action and every tunable.
[Observability](Operators-Observability) documents the metrics,
traces, and logs surface. [Security](Operators-Security),
[Runbooks](Operators-Runbooks),
[Capacity and Limits](Operators-Capacity-and-Limits), and
[Migrations](Operators-Migrations) round out the operational lifecycle.
Cross-cutting references for operators are listed under
[Operators: Resources](Operators-Resources).

### For contributors

New contributors should start at
[Project Structure](Contributors-Project-Structure) for an orientation
to the monorepo layout — the server and the CLI under `cmd/`, the roles
of the server and the shared libraries under `internal/`, the schemas
under `spec/`, and the roadmap under `roadmap/`. [What to Contribute](Contributors-What-to-Contribute)
collects the current pickup list, with pointers into roadmap epics and
good-first-issue work.

[Resources](Contributors-Resources) gathers the project conventions:
how this wiki is generated and edited, how commits are structured, how
issues are labeled, and where the design discussion happens. The
[Adding a Runtime](Contributors-Adding-a-Runtime) guide is the reference
for the most common platform extension — wiring up a new language under
the shared capability model, registering it with the invoker, and
hooking it into the parity harness.

## Source repository

Sous is developed in the open at
[github.com/osvaldoandrade/sous](https://github.com/osvaldoandrade/sous).
The repository contains the server (`cs-server`, whose roles are the
control plane, the HTTP gateway, the invoker, and the Cadence poller),
the `cs` CLI, and the runtime adapters in a single Go module.
Issues, the labeled roadmap, and the source for these wiki pages live in
the same repository; see [Reference Roadmap](Reference-Roadmap) for the
current sequencing of work and [Contributors Resources](Contributors-Resources)
for the wiki publishing workflow.
