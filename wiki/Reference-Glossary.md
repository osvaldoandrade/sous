# Reference: Glossary

This page defines the terms that the wiki uses, in alphabetical order. Each entry links to the page that explains the term in full.

If you are new to Sous, read these first, in this order: [function](#function), [manifest](#manifest), [capability](#capability), [draft](#draft), [version](#version), [alias](#alias), [trigger](#trigger), [activation](#activation).

## A

### Activation

The record of one run of a function. It has an ID (`activation_id`), the function and version that ran, the trigger, the status (`success`, `error` or `timeout` once it ended), the result and the log. It expires after `cs_control.limits.activation_ttl_seconds`. See [the activation](Programming-Model-Functions#the-activation-the-durable-record).

### Alias

A name, such as `dev` or `prod`, that points at one version of a function. You release or roll back by moving the alias. The move is atomic: a caller gets the old version or the new one. See [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases).

## B

### Bundle

The files of a function, packed together with its manifest. Sous identifies a bundle by the SHA-256 of its content. See [Packages](Managing-Functions-Packages).

## C

### Cadence poller

The `cadence` role of `cs-server`. It takes tasks from a Cadence service and runs the function bound to each. See [Cadence Activities](Event-Sources-Cadence-Activities).

### Capability

Something the manifest lets a function reach: keys of the key-value store, codeQ topics, outside hosts, other functions and Cadence domains. A function can reach nothing else. The control plane checks the list when you publish, and the runtime applies it on every call. See [roles and capabilities](Programming-Model-Functions#two-privilege-layers-roles-and-capabilities).

### CefasDB

The database of Sous. It stores functions, versions, bundles, activations, logs, schedules, bindings, policies, signing keys, the audit history and what functions save with `cs.kv`. See [CefasDB](Enabled-Services-CefasDB).

### CLI

The `cs` command. It uploads and publishes functions, calls them, reads their logs, and manages aliases, schedules and bindings. `cs fn test` runs a function on your machine without a server. See [CLI](Developers-CLI).

### Codec

How the bytes of a Cadence payload are read and written: `json` (the default), `msgpack` or `raw`. A worker binding names one for input and one for output. Any other name fails with `CS_VALIDATION_UNSUPPORTED_CODEC`. See [Codecs](Event-Sources-Cadence-Activities#codecs).

### codeQ

The task queue of Sous. It holds asynchronous work: asynchronous API calls (topic `cs.invoke`), the ticks of schedules (topic `cs.schedule`) and the messages of tenants' topics. Synchronous calls do not use it. See [codeQ](Enabled-Services-codeQ).

### Cold start

A run for which the invoker first has to read the function's bundle from CefasDB. Later runs find it in the invoker's cache. The metric `cs_invoker_cold_starts_total` counts cold starts by runtime. See [Capacity and Limits](Operators-Capacity-and-Limits).

### Control plane

The part of Sous that manages functions: the `control` role of `cs-server`, which serves the REST API. It holds functions, versions, aliases, schedules, bindings, signing keys and the audit history. See [Architecture](Operators-Architecture).

## D

### Data plane

The part of Sous that runs functions: the `gateway`, `invoker` and `cadence` roles of `cs-server`. See [Architecture](Operators-Architecture).

### Dead-letter topic

The codeQ topic, `cs.dlq.invoke` by default, that receives a copy of queued work that failed permanently. The metric `cs_invoke_dlq_total` counts these. See [Retries](Managing-Functions-Retries).

### Decision task

The Cadence task that asks a workflow what to do next, such as run an activity, start a timer or finish. An **activity task**, in contrast, asks for one piece of work. See [Cadence Workflows](Event-Sources-Cadence-Workflows).

### Determinism linter

The check of workflow code when you publish. It rejects calls whose result changes from run to run, such as `Date.now`, `Math.random` and `setTimeout`, with `CS_WORKFLOW_NON_DETERMINISTIC` and a list of `violations[]`. See [Determinism Linter](Development-Tools-Determinism-Linter).

### Draft

An uploaded bundle that is not yet a version. It expires after 24 hours by default (`cs_control.limits.draft_ttl_seconds`). Publishing turns a draft into one version. See [Entity State Machines](Reference-Entity-State-Machines).

### Driver

The implementation that Sous uses for a service it depends on: identity, database, queue, secrets. You choose it with a `plugins.*.driver` setting. See [Configuration Reference](Operators-Configuration-Reference).

## E

### Egress allowlist

A tenant's own list of the hosts its functions may call. It applies on top of the hosts in each manifest. A call that it blocks fails with `CS_EGRESS_DENIED`. See [Egress allowlists](Operators-Security#egress-allowlists).

## F

### Function

The code that you publish, under a name in a tenant and a namespace. A function has versions and aliases. See [Functions](Programming-Model-Functions).

### Function process

The process in which the invoker runs a function, by default. It runs one version of one function, one call at a time, and holds it to its memory and CPU limits. If it fails, no other call is affected. See [limits of a running function](Operators-Capacity-and-Limits#limits-of-a-running-function).

## G

### Gateway

The `gateway` role of `cs-server`. It receives HTTP requests for functions at `/v1/web/...` and passes them to an invoker. See [HTTP](Event-Sources-HTTP).

## H

### Host call

A call from a function to the platform, such as `cs.kv.get` or `cs.http.fetch`. See [Host Contract](Reference-Host-Contract#host-calls).

## I

### Invoker

The `invoker` role of `cs-server`. It runs the functions and writes their activations. It gets synchronous calls directly and asynchronous work from codeQ. See [Architecture](Operators-Architecture).

## L

### ledgerDB

The name of the destination for audit events. You choose it with `plugins.audit.sink`: standard output, a codeQ topic or a signed webhook. See [ledgerDB Audit](Enabled-Services-ledgerDB-Audit).

## M

### Manifest

The file `manifest.json` of a function. It names the runtime, the code file, the limits and the capabilities, and optionally dependencies and Cadence settings. See [Schemas](Reference-Schemas).

## N

### Namespace

A group of functions inside a tenant, such as `payments` or `payments-staging`. It is part of the path of every function, schedule and binding. See [Using Sous](Developers-Using-Sous).

## P

### Parity harness

The test suite that runs the same functions on every runtime and checks that they give the same outcome. See [Parity Harness](Development-Tools-Parity-Harness).

### Principal

Who makes a call: a subject, a tenant and a list of roles, read from a verified Tikti access token. See [Tikti IAM](Enabled-Services-Tikti-IAM).

### Publish

To turn a draft into a version. Sous checks the manifest, the determinism of a workflow and the signature, adds the declared dependencies, and stores the bundle with its SBOM. It can also point an alias at the new version. See [lifecycle](Programming-Model-Functions#lifecycle-draft-version-alias).

## R

### Reference (ref)

What a caller names to say which version to run: a function, with an alias or a version number. If a ref has both, the version number wins. If it has neither, the call fails with `CS_VALIDATION_FAILED`. See [Schemas](Reference-Schemas).

### Result

What a run returns: the status, the duration, and either the response (status code, headers, body) or the error. See [InvocationResult](Reference-Schemas#3-invocationresult).

### Retry

Running failed asynchronous work again. The policy `cs_invoker_pool.retry` says how often and for which errors; by default, never. Each attempt is an activation of its own. Sous does not retry synchronous calls. See [Retries](Managing-Functions-Retries).

### Role

The word has two meanings:

- **A caller's role** is a string in its access token. Each version lists the roles that may start it, per trigger (`invoke_http_roles`, `invoke_schedule_roles`, `invoke_cadence_roles`). See [Tikti IAM](Enabled-Services-Tikti-IAM#authorization).
- **A role of `cs-server`** is one of its jobs: `control`, `gateway`, `invoker` or `cadence`. See [Architecture](Operators-Architecture).

### Runtime

What runs the code of a function: `cs-js` for JavaScript, `cs-python` for Python and `cs-wasm` for WebAssembly. See [Home](Home).

## S

### Sandbox

What keeps a function's code away from the host. `cs-js` and `cs-wasm` give the code no files, processes or network. `cs-python` is not a sandbox: on Linux, namespaces hide the host from the interpreter, and elsewhere only a best-effort check does. See [Sandbox model](Operators-Security#sandbox-model).

### SBOM

A software bill of materials: the list of what a version contains, in the CycloneDX format. It has every file and dependency with its hash. Sous writes one for every version. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

### Schedule

A record that runs a function at an interval or on a cron rule. codeQ produces a **tick** for each time slot, and the invoker runs the function for each tick. See [Schedule](Event-Sources-Schedule).

### Secret

A value, such as an API key, that a version names and a provider such as Vault keeps. The invoker gets it before the function runs, and the function reads it with `cs.env.get`. Sous does not store the value. A missing secret fails with `CS_SECRET_NOT_FOUND`, and an unreachable provider with `CS_SECRET_UNAVAILABLE`. See [Vault Secrets](Enabled-Services-Vault-Secrets).

### Signing key

A tenant's Ed25519 key pair, which proves who published a version. You sign with the private half, and Sous checks with the public half. A key that you replaced still verifies the versions it signed, until you revoke it. See [Signing and SBOM](Managing-Functions-Signing-and-SBOM).

### Subscription

A record that runs a function for each message of one of the tenant's codeQ topics. See [codeQ Topics](Event-Sources-codeQ-Topics).

## T

### Tenant

The owner of functions and data, and the main security boundary of Sous. Every record belongs to one tenant, and a caller can only use its own. A tenant's name matches `[a-z][a-z0-9-]{1,62}` or `t_[a-z0-9]{6,32}`. See [Tikti IAM](Enabled-Services-Tikti-IAM).

### Tikti

The identity provider of Sous. It issues the access tokens that callers present, and the ones that Sous uses on CefasDB and codeQ. Sous stores no passwords. See [Tikti IAM](Enabled-Services-Tikti-IAM).

### Trigger

What started a run. A function reads it as `ctx.trigger.type` and `ctx.trigger.source`.

| Type | What started the function |
|---|---|
| `http` | A request to the gateway |
| `api` | A call to the control plane's `:invoke` route, synchronous or not |
| `schedule` | A tick of a schedule |
| `subscription` | A message on a codeQ topic of the tenant |
| `cadence` | A Cadence activity |
| `invoke` | Another function, with `cs.invoke` |

See [Triggers and their events](Reference-Host-Contract#triggers-and-their-events).

## V

### Version

A published bundle with its configuration. It never changes. Versions of a function are numbered from 1; the numbers only grow and can have gaps. See [Versioning and Aliases](Managing-Functions-Versioning-and-Aliases).

## W

### Worker binding

A record that connects a Cadence task list to functions. It names the domain, the task list, the function for each activity type, and the codecs. See [Worker bindings](Event-Sources-Cadence-Activities#worker-bindings).

### Workflow

A function that coordinates activities, timers and signals over time, on Cadence. Sous runs workflows written for `cs-js`. See [Workflows](Programming-Model-Workflows).
