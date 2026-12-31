# Frequently Asked Questions

Short answers to common questions about Sous, with links to the pages that explain more. If you are new to Sous, read [Home](Home) first.

## What is Sous?

Sous runs functions as a service. You publish a small piece of code with a manifest, and Sous runs it when something calls it: an HTTP request, an API call, a schedule, a message on a codeQ topic or a Cadence task.

- **There is no build step.** You upload source files, or a compiled module for WebAssembly. You need no container image.
- **The manifest limits what a function can reach.** A function can use only the keys, topics and hosts that its manifest names.
- **A published version never changes.** You release by moving an alias to another version.

People and AI agents can both write functions. The `cs` CLI, the REST API and the SDKs cover every step: create, test, publish, call and inspect. To try it, follow [Getting Started](Developers-Getting-Started).

## How does Sous compare to OpenWhisk and AWS Lambda?

**Apache OpenWhisk** has a similar model: functions, triggers, activations, and invokers fed by a queue. Sous differs in three ways:

- Synchronous calls go straight to an invoker. Only asynchronous work is queued.
- Functions are files. There is no runtime for Docker images.
- The manifest names each key prefix, topic and host that a function may use.

**AWS Lambda** has a similar contract: JSON in, JSON out, and a timeout that the platform applies. Sous differs in three ways:

- You upload source files and a manifest, not a zip file or a container image.
- You run Sous yourself. Its triggers are HTTP, schedules, codeQ and Cadence, not the services of one cloud.
- Each run is an activation that you read through the API.

Sous has no provisioned concurrency. The invoker caches bundles and keeps a few processes ready, which shortens the start of a function. See [Capacity and Limits](Operators-Capacity-and-Limits).

## Which runtimes are supported?

| Runtime | Language | Notes |
|---|---|---|
| [`cs-js`](Creating-Functions-JavaScript) | JavaScript | Runs on `goja`, not on Node.js. The default |
| [`cs-python`](Creating-Functions-Python) | Python | Runs on the host's `python3`, which you must install |
| [`cs-wasm`](Creating-Functions-WebAssembly) | WebAssembly, for example from Rust | Runs on `wazero` without WASI. Build for `wasm32-unknown-unknown`; a module built for WASI does not load |

All three get the same event, use the same host calls and return the same kind of response. A shared [test suite](Development-Tools-Parity-Harness) checks this.

> **Warning:** `cs-python` is not a sandbox and does not isolate tenants from each other. Read [Security](Operators-Security#the-runtimes) before you run code that you do not trust.

To add a language, see [Adding a Runtime](Contributors-Adding-a-Runtime).

## Does Sous support child workflows or signals?

Yes, both. You write a Cadence workflow as a `cs-js` function, with the API `cs.workflow`. A workflow can:

- run activities and local activities, with timeouts and retries;
- start timers, wait for signals and answer queries;
- start child workflows;
- signal or cancel other runs;
- handle its own cancellation;
- record side effects and set search attributes;
- continue as a new run.

Any function, in any runtime, can also start a workflow, signal it, query it, cancel it and wait for its result. See [Workflow Clients](Programming-Model-Workflow-Clients). To run a workflow on your machine, follow [Building a Workflow](Tutorial-Building-a-Workflow).

## How is the supply chain hardened?

**When you publish**, Sous:

- stores the bundle under the SHA-256 of its content;
- writes an SBOM that lists its files and dependencies;
- checks the signature, if you send one, with your tenant's active key.

**When a function runs**, the invoker checks the bundle against its SHA-256. If the version is signed, it also checks the signature with the key that signed it. This detects a bundle that changed in storage.

By default a signature is optional. To require one, set `plugins.signing.required: true`; an unsigned publish then fails with `CS_SIGNATURE_MISSING`. A wrong signature always fails with `CS_SIGNATURE_INVALID`. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

## Where do I file issues?

- **Bugs, feature requests and documentation errors:** open an [issue](https://github.com/osvaldoandrade/sous/issues) from its template.
- **Questions:** use [Discussions](https://github.com/osvaldoandrade/sous/discussions).
- **Security problems:** do not open a public issue. Report them privately, as [SECURITY.md](https://github.com/osvaldoandrade/sous/blob/main/SECURITY.md) explains.

The source of this wiki is in `wiki/` in the same repository. [Contributors: Resources](Contributors-Resources) explains how to change it.

## Can I bring my own auth, secrets, or queue providers?

Yes, but a new provider means writing Go code. Sous reaches each service through an interface, and a setting chooses the implementation, the **driver**:

| Service | Setting | Drivers that ship with Sous |
|---|---|---|
| Identity | `plugins.authn.driver` | `tikti` |
| Database | `plugins.persistence.driver` | `cefasdb` |
| Queue | `plugins.messaging.driver` | `codeq` |
| Secrets | `plugins.secrets.driver` | `memory` (default, for development), `vault` |
| Audit events | `plugins.audit.sink` | `stdout` (default), `codeq`, `webhook` |

To add a driver, implement the interface under `internal/plugins/` and add it to `cmd/cs-server/plugins.go`. [Configuration Reference](Operators-Configuration-Reference) lists the settings of each.

## Is there a managed offering?

No. You run Sous yourself. The repository has what you need:

- a Helm chart for [Kubernetes](Operators-Deployment-Kubernetes);
- a [local stack](Operators-Deployment-Docker-Compose) for development.

You also provide the services Sous uses: Tikti, CefasDB and codeQ, and Cadence if you run workflows or activities. Billing, metering and quotas as a product are not part of the project's [roadmap](Reference-Roadmap).

## How are activations retried?

It depends on whether the caller waits.

**Synchronous calls are not retried by Sous.** An HTTP or API caller gets the result, or an error such as `429`, and decides what to do. Cadence retries its own activities, by the activity's retry policy.

**Asynchronous work can be retried.** This is an asynchronous API call, a tick of a schedule or a message of a subscription. The policy `cs_invoker_pool.retry` allows one attempt by default, so nothing is retried until you raise `max_attempts`. Then:

1. An attempt fails with an error that the policy lists.
2. The message goes back to codeQ and waits.
3. The next attempt runs. It is a new activation, listed under the first.
4. After the last attempt, a copy of the work goes to the dead-letter topic `cs.dlq.invoke`.

**Failures of the platform do not count as attempts.** If an invoker dies, codeQ delivers its messages again. If storage or codeQ does not respond, the message waits 1 s, 4 s, 16 s and so on, up to five minutes. codeQ gives up after 20 deliveries on the installation's own topics, and after five by default on a tenant's topic.

**A function can run more than once for the same work**, so make it safe to repeat. From the second attempt on, `ctx.trigger.source.retry_of` has the activation ID of the first attempt, and `ctx.trigger.source.attempt` has the number of the attempt. See [Retries](Managing-Functions-Retries) and, for dead letters, [Runbooks](Operators-Runbooks).

## What is codeQ?

[codeQ](https://github.com/osvaldoandrade/codeq) is the task queue that Sous uses for asynchronous work. It is a separate service.

| Topic | What it holds |
|---|---|
| `cs.invoke` | Asynchronous API calls |
| `cs.schedule` | Ticks of schedules, which codeQ itself produces |
| `cs.dlq.invoke` | Copies of work that failed permanently |
| Your tenant's topics | Messages that functions publish and subscribe to |

Synchronous calls do not use codeQ.

A topic is a work queue: each message goes to one consumer, at least once. There are no partitions, offsets or consumer groups. A function that subscribes to a topic is its worker, and what it returns becomes the result of the task.

To publish or subscribe, your tenant needs an API key in its secret `codeq/credential`. Functions cannot use topics that start with `cs.`. See [codeQ](Enabled-Services-codeQ) to set it up, and [codeQ Topics](Event-Sources-codeQ-Topics) to use it.

## How is local development kept in parity with the cluster?

The `cs` CLI contains the same runtime code as the server. `cs fn test` runs your function in it, with the same host calls, checks, timeouts and errors, and needs no server.

| Command | Keys, queues and HTTP |
|---|---|
| `cs fn test <dir>` | Not available. A call to them fails with a message that explains why |
| `cs fn test <dir> --stack <config> --tenant <tenant>` | The real services of the installation that the file configures |

Some things differ from a server. No memory limit applies, and `cs.invoke` always fails, because `cs fn test` runs one function only. Do not use it to measure speed. See [Local Test](Development-Tools-Local-Test).

## How are versions, aliases, and packages organized?

| Term | What it is |
|---|---|
| Namespace | A group of functions in a tenant |
| Function | A name in a namespace, with its versions and aliases |
| Package, or bundle | The files of a function: its code and manifest |
| Version | A published bundle with a number. It never changes |
| Alias | A name, such as `prod`, that points at one version |

Point your callers at an alias, not at a version number. To release, publish a version and move the alias:

```bash
cs alias set reconcile prod 12
```

To roll back, move it back. Each move is recorded in the audit log as `function.alias.set`, so you can see who moved it and when. See [Packages](Managing-Functions-Packages), [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases) and the tutorial [Promote Through Aliases](Tutorial-Promote-Through-Aliases).
