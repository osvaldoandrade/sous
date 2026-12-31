# Sous

Sous (`code-sous`) runs functions as a service. You publish a small piece of code, and Sous runs it when something calls it: an HTTP request, an API call, a schedule, a message on a codeQ topic or a Cadence task.

A function is plain text: a source file and a `manifest.json`. There is no build step and no container image between writing a function and calling it.

## The ideas you need

| Term | What it is |
|---|---|
| **Function** | Your code and its manifest. Sous stores the files as they are and identifies them by the hash of their content. |
| **Manifest** | `manifest.json`: the function's runtime, its limits (time, memory) and its capabilities. |
| **Capability** | Something the manifest lets the function reach: the key-value store, codeQ topics, outside hosts. A function reaches nothing that its manifest does not name. |
| **Version** | A published function. A version never changes; each publish creates the next one. |
| **Alias** | A name such as `prod` that points at one version. You promote or roll back by moving the alias. |
| **Trigger** | What starts a function: an HTTP request, an API call, a schedule, a codeQ topic or a Cadence task. Each version lists the roles that may start it through each trigger. |
| **Activation** | The record of one run: its status, its result and its log. |

[Using Sous](Developers-Using-Sous) explains each of them, and the [Glossary](Reference-Glossary) lists every term.

## The runtimes

Three runtimes run the same contract, and a shared test suite, the [Parity Harness](Development-Tools-Parity-Harness), keeps them alike.

| Runtime | Language | Runs on |
|---|---|---|
| `cs-js` | [JavaScript](Creating-Functions-JavaScript) | `goja`, not V8 |
| `cs-python` | [Python](Creating-Functions-Python) | The host's CPython, as a separate interpreter process with resource limits and an audit hook |
| `cs-wasm` | [WebAssembly](Creating-Functions-WebAssembly) | `wazero`, without WASI |

By default every function runs in its own process, held to its memory and CPU limits.

> **Warning:** `cs-python` is not a sandbox and does not isolate tenants from each other. [Security](Operators-Security) says what Sous protects and what it does not.

The `cs` CLI contains the same runtime code as the server. A function that passes `cs fn test` on your machine runs the same code path when it is published.

## How a call runs

Sous is one server binary, `cs-server`. A process takes one or more of four roles, which can share a process or run apart:

| Role | What it does |
|---|---|
| `control` | The control plane: the API that publishes and manages functions |
| `gateway` | The HTTP gateway: receives web requests for functions |
| `invoker` | Runs the functions |
| `cadence` | The Cadence poller: takes tasks from a Cadence service and runs the function bound to each |

Every trigger ends at the same invoker, and every call has the same shape, an `InvocationRequest`. What differs is whether the caller waits:

- **The caller waits** (an HTTP request, a synchronous API call, a Cadence activity). The request goes straight to an invoker. Nothing is queued.
- **The caller does not wait** (an asynchronous API call, a tick of a schedule, a message of a subscription). The work goes through codeQ, the task queue Sous uses. An invoker claims each task, runs the function and returns the result to codeQ. If the run fails, the invoker retries it when the [retry policy](Managing-Functions-Retries) allows.

Functions also serve Cadence as workflows, which the Cadence poller replays for each decision task. See [Building a Workflow](Tutorial-Building-a-Workflow).

## What Sous checks and records

**At publish**, the control plane rejects a function when:

- its manifest is not valid;
- its bundle is too large;
- it is a Cadence workflow and uses non-deterministic calls;
- the installation requires signatures (`plugins.signing.required: true`) and the bundle is not signed by the tenant's active key. By default an unsigned publish is accepted, and a signature is recorded when you give one.

**For each version**, the control plane records who may call it (the role allowlist of each trigger), what it may reach (its capabilities) and a CycloneDX SBOM.

**For each change**, the control plane writes an event to the audit sink you configure: standard output, a codeQ topic or a webhook.

Together these answer three questions about any function: what is running, who authorized it, and what it is allowed to do.

## Where to start

### You write functions

| Step | Page |
|---|---|
| 1. Install the tools and get credentials | [Prerequisites](Developers-Prerequisites) |
| 2. Learn the model: functions, versions, aliases, triggers | [Using Sous](Developers-Using-Sous) |
| 3. Publish and call your first function | [Getting Started](Developers-Getting-Started) |
| 4. Write in your language | [JavaScript](Creating-Functions-JavaScript), [Python](Creating-Functions-Python), [WebAssembly](Creating-Functions-WebAssembly) |
| 5. Follow a full scenario | [Local Dev to Publish](Tutorial-Local-Dev-to-Publish), [Promote Through Aliases](Tutorial-Promote-Through-Aliases), [Building a Workflow](Tutorial-Building-a-Workflow) |

For daily work: the [CLI](Developers-CLI), the [REST API](Developers-REST-API), the [Clients](Developers-Clients) (SDKs for the API), and [Retries](Managing-Functions-Retries) for what happens to queued work when a function fails.

### You operate Sous

| Step | Page |
|---|---|
| 1. See how the parts fit | [Architecture](Operators-Architecture) |
| 2. Deploy | [Deployment: Kubernetes](Operators-Deployment-Kubernetes) for production, [Local Stack](Operators-Deployment-Docker-Compose) for one machine |
| 3. Set up the services Sous needs | [CefasDB](Enabled-Services-CefasDB), [codeQ](Enabled-Services-codeQ), [Tikti IAM](Enabled-Services-Tikti-IAM) |
| 4. Configure and administer | [Configuration Reference](Operators-Configuration-Reference), [Administrative Operations](Operators-Administrative-Operations) |
| 5. Keep it running | [Observability](Operators-Observability), [Security](Operators-Security), [Runbooks](Operators-Runbooks), [Capacity and Limits](Operators-Capacity-and-Limits), [Migrations](Operators-Migrations) |

[Operators: Resources](Operators-Resources) lists the references that cut across these pages.

### You contribute to Sous

| Step | Page |
|---|---|
| 1. Find your way in the repository | [Project Structure](Contributors-Project-Structure) |
| 2. Pick something to work on | [What to Contribute](Contributors-What-to-Contribute) |
| 3. Learn the conventions: commits, issues, this wiki | [Resources](Contributors-Resources) |
| 4. Add a language | [Adding a Runtime](Contributors-Adding-a-Runtime) |

## Source

Sous is developed at [github.com/osvaldoandrade/sous](https://github.com/osvaldoandrade/sous). One Go module holds the server, the `cs` CLI and the runtimes. The issues, the [Roadmap](Reference-Roadmap) and the source of these pages are in the same repository.
