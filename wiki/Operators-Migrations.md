# Operators: Migrations

Read this page before you upgrade or roll back a Sous installation. It says how releases are numbered, what you can undo, and what each past change asks of you and your users.

## Find the sections you need

1. Find the release you run now. Every row with a later release applies to you.
2. Read those sections from the bottom of the table up, oldest first.
3. Do what each one asks before you start the new release, unless the section gives another order.

| First tagged release with the change | Change |
|---|---|
| v0.11.0 | [codeQ v1.0.0 and its Go clients](#codeq-v100-and-its-go-clients) |
| v0.11.0 | [codeQ v0.6: a key for schedules, and waiting without deliveries](#codeq-v06-a-key-for-schedules-and-waiting-without-deliveries) |
| v0.10.0 | [A tenant binds only its Cadence domains](#a-tenant-binds-only-its-cadence-domains) |
| v0.10.0 | [A publish keeps the function's runtime](#a-publish-keeps-the-functions-runtime) |
| v0.9.0 | [A deploy reads the function's name from the manifest](#a-deploy-reads-the-functions-name-from-the-manifest) |
| v0.9.0 | [The cs-python scratch directory has a quota](#the-cs-python-scratch-directory-has-a-quota) |
| v0.9.0 | [Changing a schedule takes a new action](#changing-a-schedule-takes-a-new-action) |
| v0.7.2 | [The Helm chart has no Cadence by default](#the-helm-chart-has-no-cadence-by-default) |
| v0.7.2 | [cs-python functions are handlers](#cs-python-functions-are-handlers) |
| v0.7.2 | [Durations in seconds](#durations-in-seconds) |
| v0.7.2 | [The CLI has new commands](#the-cli-has-new-commands) |
| v0.7.2 | [The error model, idempotency and key revocation of API v1](#the-error-model-idempotency-and-key-revocation-of-api-v1) |
| v0.7.2 | [Every list pages with a cursor](#every-list-pages-with-a-cursor) |
| v0.3.0 | [Functions in their own processes, with memory and CPU limits](#functions-in-their-own-processes-with-memory-and-cpu-limits) |
| v0.3.0 | [One server binary, direct invocation and schedules on codeQ](#one-server-binary-direct-invocation-and-schedules-on-codeq) |
| v0.3.0 | [The CLI logs in with a Tikti API key](#the-cli-logs-in-with-a-tikti-api-key) |
| v0.3.0 | [CefasDB replaces KVRocks](#cefasdb-replaces-kvrocks) |
| v0.3.0 | [codeQ replaces the Kafka transport](#codeq-replaces-the-kafka-transport) |
| v0.3.0 | [Tenant isolation hardening](#tenant-isolation-hardening) |

Each section describes Sous as that change left it. Where a later change replaced something, the section says so.

## Release versioning

Sous uses semantic versioning. The server `cs-server` and the CLI `cs` ship from one repository and carry the same tag.

| Level | Example | What it may contain |
|---|---|---|
| **Major** | `v2.0.0` | Breaking changes: a deprecated field goes, a new schema version becomes mandatory, an error code is renamed. Upgrade only after every tenant has left the deprecated surface. |
| **Minor** | `v1.4.0` | Additions: settings with safe defaults, error codes, metric series. Existing tenants see no change unless they opt in. |
| **Patch** | `v1.4.3` | Bug fixes only. A patch never changes a schema, a wire format or a metric label. |

- **Pin one release.** Every process of an installation runs the same release, whatever its roles. Mixed versions are supported only while you roll out a single minor release.
- **Deprecation.** A deprecated surface keeps working for at least one minor release after the release notes announce it. The notes name the replacement and the release that removes the old surface.

## What stays compatible during a rollout

**Upgrade the invokers first**, then the processes with the other roles. This order holds for both ways work reaches an invoker:

- **Through codeQ.** Processes with the `control` role queue the asynchronous API calls, and processes with the `invoker` role consume them.
- **Directly.** When the invoker runs in its own process, the other roles send it an `InvocationRequest` as JSON and read back an `InvocationResult`.

| Surface | Rule |
|---|---|
| **codeQ message envelopes** | They carry the `schema` field `cs.envelope.v1`. Within a major release, fields can appear but never disappear. Messages of two releases can share a topic. |
| **Old producer, new consumer** | Works. Every field a newer release adds is optional. |
| **New producer, old consumer** | The old consumer ignores fields it does not know. This is unsupported in production, but a partial rollback can cause it. Check first that the release added no required field; the release notes name the rare cases where it did. |
| **Stored records** | JSON documents. A release that adds an optional field writes it at the record's next change, and readers ignore unknown fields. The release notes say when a change needs more. |
| **Function manifests** | The only accepted `schema` is `cs.function.script.v1`. It is fixed in the code, not in the configuration, so a new schema needs a release that accepts it. |
| **Triggers** | They have no schema version. |

A manifest with another schema fails the publish with `400 CS_VALIDATION_MANIFEST_INVALID`. A stored bundle whose manifest is refused at run time fails its activation with error type `ManifestError` and the same code.

`sampling` is an example of an additive change. It is optional in the trigger, the manifest and the version's configuration. A trigger without it uses the version's policy, and a version without one records every activation (`mode: always`). Older versions therefore keep every activation, and their signatures still verify. [Activation sampling](Operators-Observability#activation-sampling) lists the activations that are always kept in full.

[codeQ Topics](Event-Sources-codeQ-Topics) shows the envelope.

## Rollback rules

**You can undo:**

- **An alias update.** `PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}` moves the alias atomically. To roll back, send a second `PUT` with the previous version. Old versions never change and can still run.
- **An image upgrade.** Set `image.tag` in `deploy/helm/code-sous/values.yaml` back to the previous release and apply it again. Two changes are exceptions: the one from [KVRocks to CefasDB](#cefasdb-replaces-kvrocks) cannot be rolled back this way, and the one to [one server binary](#one-server-binary-direct-invocation-and-schedules-on-codeq) leaves schedule rules on codeQ. [codeQ v1.0.0](#codeq-v100-and-its-go-clients) also needs an older codeQ.
- **A configuration change.** Revert the ConfigMap and restart the affected Deployment. Sous stores nothing of the previous configuration.
- **A schedule or worker binding change.** These change only through their create, update and delete calls. Make the opposite call; the audit history says who made each change.

**You cannot undo, or only with effort:**

- **Signing-key rotation.** The replaced key cannot become the active key again. Versions it signed keep running, because Sous keeps its public half.
- **Signing-key revocation.** It is permanent. The versions the key signed stop running until you publish them again with a new key. See [Revoking a signing key](Operators-Security#revoking-a-signing-key).
- **Function deletion.** It removes the function's aliases, versions, drafts and triggers. You can create a function with the same name, and its version numbers continue from the old ones, but you must publish the code again.
- **Dead-letter queue drain.** Messages drained from a dead-letter topic without acknowledgement are gone. Copy them first if you may need to run them again.

A rollback across a major release is not supported. To go back, restore a backup taken before the upgrade: see [CefasDB backup and restore](Operators-Administrative-Operations#cefasdb-backup-and-restore).

## Test a release before you deploy it

If you prepare your own build, run these suites in CI before a cluster gets the image:

```bash
make test-parity
make test-contract
go test ./internal/domain/... ./api/...
make stack-up && make test-stack
```

| Suite | What it checks |
|---|---|
| **Parity harness** (`make test-parity`) | Runs the fixtures in `test/parity/fixtures/` on every runtime they have code for, and compares the outcomes. Every fixture has code for `cs-js` and `cs-python`; `kv-roundtrip` and `simple-echo` have none for `cs-wasm`. Without a `python3`, the `cs-python` cells are skipped. No fixture covers `cs.codeq.publish` or `cs.http.fetch`. |
| **Contract tests** (`make test-contract` and the `go test` line) | The function lifecycle on the control plane, the shared types and the OpenAPI document. |
| **Stack tests** (`make test-stack`) | Run the real `cs-server` against a real Tikti, CefasDB and codeQ. |

The stack tests cover:

- publishing, invoking, promoting and rolling back a function while each service is killed in between, with nothing stored or queued lost;
- the storage driver, with the database killed while it writes;
- roles in separate processes: a `429` at once at the limits, a client that hangs up, a `503` without an invoker;
- a function that fails once and succeeds on its retry;
- another producer's codeQ task, which gets the function's result;
- a function at its memory or call-depth limit, which fails alone while others respond. The call depth is also tested with functions inside the invoker.

`make test-stack-long` adds two tests that take minutes. In one, a function runs for 400 seconds and must run once. In the other, a schedule ticks every minute for ten minutes, with a restart in the middle.

A clean run does not prove that a deploy is safe. Watch the burn-rate alerts after it: see [Observability](Operators-Observability).

## codeQ v1.0.0 and its Go clients

**Who is affected:** every installation. Sous now uses codeQ's own Go clients, which work only with a codeQ of their own release. That is the version of `github.com/osvaldoandrade/codeq` in `go.mod`, repeated as `CODEQ_REF` in `hack/stack/versions.env`.

> **Warning:** The new codeQ cannot open the old one's data and does not convert it. Queued work, ticks, dead letters and messages on the tenants' topics that are still in the old codeQ stay behind.

**What to do:**

1. Check the scopes of the API keys. codeQ no longer has `allowProducerAsWorker`: a token can work on tasks only when its key names the worker scopes.
   - A tenant's key needs `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`.
   - The installation's key needs those four and `codeq:schedules:manage`.
   - Keys issued as [codeQ](Enabled-Services-codeQ#creating-the-credentials) describes already have them, and you can keep those keys.
   - `codeq:admin` does not replace a worker scope. Issue such a key again with the four scopes. Otherwise codeQ refuses its consumers and that owner's queued work waits. See [What the scopes open](Enabled-Services-codeQ#what-the-scopes-open).
2. Prepare the new codeQ's configuration, following its `docs/upgrading.md`:
   - Delete `allowProducerAsWorker`. codeQ does not start with it.
   - Keep `limits.maxBodyBytes`.
   - Open the gRPC streams `workerStreamAddr` and `producerStreamAddr` if you want Sous to use them. The invokers must reach the worker stream, and every Sous process the producer stream. Without the streams, Sous uses the HTTP API.
   - Run the new version's `codeq-server --validate` with your server's file and environment.
3. Let the invokers finish what is queued, then stop the old codeQ.
4. Install the new codeQ with empty data directories. On another release's data, it stops at start with a message that names the data format.
5. Upgrade every Sous process right after codeQ. If codeQ has the streams, set `plugins.messaging.codeq.worker_stream_addr` and `producer_stream_addr`. This Sous does not work against codeQ v0.6, and the previous one is not tested against the new codeQ. Work queued in between waits on codeQ until the new invokers consume it.
6. Do nothing about the schedules. The control plane registers them again when it starts, and then checks them once a minute.
7. On a local stack, run `make stack-reset` and `make stack-up` once. On the Compose stack, run `make compose-reset`.

**What changes:**

- **A subscription's message that finds no room goes back to its topic.** The wait doubles from about a second up to five minutes, and codeQ counts no delivery. Before, the consumer held the message. A later message can now run before one that went back, and a message runs when its wait ends, not as soon as there is room.
- **Queued work does not wait inside a full invoker.** At `cs_invoker_pool.workers.max_inflight`, it goes back to its queue with the same waits and no delivery counted, so another invoker can take it. A free place goes to whichever call asks next. While synchronous calls keep an invoker full, its queued work runs later than before.
- **A requeued dead letter runs again.** If its function had failed permanently, Sous used to return the stored failure. It now runs the work with the whole retry policy, in new activations listed under the first one. A message is still answered from its record when the process died before it could answer codeQ. See [Retries](Managing-Functions-Retries#a-dead-letter-that-is-requeued-on-codeq).
- **`/readyz` does not say whether consumers can consume.** On the control plane and the Cadence poller, it checks that codeQ responds and accepts the token of the installation's key. Look in the invoker's log for `cannot consume topic ... retrying:`, followed by codeQ's reason. It appears once for each cause, such as a key without a worker scope.
- **A topic whose name starts with `cf-` is not consumed.** codeQ reserves those names. A subscription to one is stored, and its messages wait.
- **A consumer uses one connection.** With the streams, the consumer of `cs.invoke` has one connection for all its handlers, instead of one open request each.
- **A stopping consumer returns what it has not begun**, without a delivery counted. The message it is running finishes, as before.
- **A task that is not a Sous message fails at its first delivery.** This applies to the installation's topics. Such a task used to come back until its deliveries ran out.
- **A publish retries for fifteen seconds while codeQ does not respond**, then fails with `503 CS_CODEQ_UNAVAILABLE`. It used to fail after three tries.
- **The log includes codeQ's clients**, under the service `codeq`. `workerclient: no tasks can be claimed, the worker keeps trying` means a consumer gets no response from codeQ. `workerclient: tasks can be claimed again` means that is over.

**Going back:** install the older Sous and a codeQ v0.6 with `allowProducerAsWorker`, again with empty data directories. This has not been tested.

## codeQ v0.6: a key for schedules, and waiting without deliveries

**Who is affected:** installations on codeQ v0.5. This step takes Sous from codeQ v0.5.14 to v0.6.0. Take it first, with the Sous version that belongs to it, and then the [step to codeQ v1.0.0](#codeq-v100-and-its-go-clients).

> **Note:** No tagged Sous release is built with codeQ v0.6. v0.10.0 names codeQ v0.5.14 in `hack/stack/versions.env`, and v0.11.0 names v1.0.0. The Sous of this step is a commit between the two.

codeQ v0.6 counts one attempt for each delivery and can take a task back without counting it (`defer`). It also has a scope for a tenant's schedules alone, and gives its refusals codes.

**What to do:**

1. Prepare the configuration of codeQ v0.6.0:
   - Run `codeq-server --validate` of v0.6.0 with your server's file and environment. v0.6 does not start with a setting it does not know; v0.5 ignored it.
   - Keep `allowProducerAsWorker: true`. codeQ logs at every start that it is deprecated, but the Sous of this step needs it.
   - Set `limits.maxBodyBytes`. codeQ v0.6 refuses a task or result over 1 MiB by default; v0.5 took any size. The events of asynchronous calls and the payloads functions publish are such tasks. `34603008` covers the 32 MiB the control plane accepts in a request. See [codeQ](Enabled-Services-codeQ#setting-up-codeq).
2. Check the topic names in your tenants' subscriptions and in their functions' `publishTopics`. codeQ v0.6 creates a task only under a name of 1 to 200 characters from `A-Z a-z 0-9 . _ : @ + -` that starts with a letter or a digit. A publish to another name fails with `500 CS_CODEQ_PUBLISH_FAILED`. Tasks already stored under such a name are still delivered. The topics of Sous itself conform.
3. Upgrade codeQ to v0.6.0 and no further, following sections 0.5.16, 0.5.17 and 0.6.0 of its `UPGRADING.md`. It opens the v0.5 data directory as it is, and a task in progress keeps its attempts.
4. Upgrade every Sous process right after codeQ. Until then the previous Sous works against codeQ v0.6 with two differences. It takes the second delivery of a message for its first, and the tasks it creates, registered schedules included, may be delivered 100 times.
5. Check the scopes of the installation's codeQ key. It needs `codeq:schedules:manage` and the worker scopes `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`. A tenant's key needs the four worker scopes.
   - **New installation:** issue exactly those scopes. `codeq:admin` opens every administrative route of the installation's tenant on codeQ.
   - **Existing key with `codeq:admin`:** it keeps working, because that scope includes the schedules. So does a key with `codeq:abandon`, which Sous never used. A narrower key needs a Tikti client that allows `codeq:schedules:manage`. Tikti cannot change a client, so until it can, such an installation keeps its key.
   - **Neither scope:** creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names `codeq:schedules:manage`.
6. Review your alerts on codeQ's dead letters. codeQ v0.6 also keeps tasks that ended as failed there. The dead letters of `cs.invoke`, `cs.schedule` and the tenants' topics now include functions that failed permanently, not only messages that ran out of deliveries.
7. Do nothing about queued work or schedules. A task the older version created keeps its 100 attempts, now 100 deliveries. The control plane registers each old schedule rule again with 20 deliveries, when it starts and then once a minute. The schedule keeps its next slot, and a queued tick keeps its attempts.
8. On a local stack, run `make stack-reset` and `make stack-up` once, because its Tikti client was created without `codeq:schedules:manage`. On the Compose stack, run `make compose-reset`.

> **Warning:** Do not run this version of Sous against codeQ v0.5. A task would get half its deliveries, and work without room would stay leased until its lease ran out.

**What changes:**

- **Waiting for room uses no deliveries.** Queued work goes back to the queue when its tenant uses its whole share of the invoker, or its function already runs `max_concurrency` times. The wait doubles from about a second up to five minutes, and can go on for more than three days. Messages on the installation's topics have 20 deliveries again instead of 50, so work that really fails reaches the dead letters sooner. In this step a subscription's message still waits in its own consumer; the step to codeQ v1.0.0 changes that.
- **A message on a tenant's topic has five deliveries instead of three**, with codeQ's own setting. codeQ counts the delivery and not the return, so a subscription has more room for retries.
- **A message whose function failed permanently is a dead letter on codeQ.** The tenant's producers and administrators can see it. In this step, requeuing it returns the stored outcome; from codeQ v1.0.0 on, it runs again.
- **`trigger.source.delivery` counts as before:** 1 for a message's first delivery, and one more for each that follows.
- **After an invoker dies, its message comes back a little later.** When a lease runs out, codeQ v0.6 waits a random time: up to ten seconds after a first delivery, longer after later ones.
- **A refused schedule rule shows codeQ's reason.** For example, `400 CS_VALIDATION_FAILED` says `the schedule is not valid: invalid cron: expected exactly 5 fields, found 6: [* * * * * *]`.
- **codeQ limits topic names and message sizes**, as steps 1 and 2 say.

**Going back:** install the older Sous first, and then the older codeQ if you need to. codeQ's notes say what a way back from v0.6 keeps. This has not been tested.

## A tenant binds only its Cadence domains

**Who is affected:** every installation with Cadence. A worker binding can now name only a domain that `cs_cadence_poller.tenant_domains` gives its tenant. Until you list a tenant's domains, none of its bindings is polled, and none can be created or changed. Cadence separates only domains, not tenants, so this setting is what keeps tenants apart.

**What to do**, before the upgrade:

1. Read the domain of every binding with `GET /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers`, in each namespace.
2. If bindings of two tenants share a domain, split it first, between the workflows that use it. A domain belongs to one tenant at most, and a file that gives one to two tenants does not load.
3. Give each domain to its tenant in the [configuration](Operators-Configuration-Reference#cs_cadence_poller). With the Helm chart, the setting goes under `.Values.config`.

   ```yaml
   cs_cadence_poller:
     tenant_domains:
       acme: [orders, billing]
   ```

4. After the upgrade, check that the metric `cs_cadence_bindings_unowned` is `0`. If it is not, add the missing domain and restart the processes, which read the setting only at start.
5. On a local stack, run `make stack-config` again. It gives `acme-dev` the domain `sous-test`, which `make cadence-up` registers, and `admin-dev` the domain `sous-admin-test`.

**What changes:**

- **The poller skips a binding whose tenant does not own its domain.** It takes none of its tasks, logs `worker binding <tenant>/<namespace>/<name> is not polled: ...` once, and counts it in `cs_cadence_bindings_unowned`.
- **The control plane refuses such a binding with `403 CS_AUTHZ_DENIED`**, on create and on update. Enabling a paused binding is an update too. Update a stored binding to a domain of its tenant, or delete it.
- **Nothing stored changes.** The routes and the binding records stay as they were.

## A publish keeps the function's runtime

**Who is affected:** clients that call the REST API themselves. `cs fn deploy`, `cs publish` and the three SDKs already refused such a deploy.

**What to do:** to move a function to another runtime, create a new function with that runtime. Or delete the function and create it again; a delete also removes its versions, its aliases and its triggers.

**What changes:**

- **A publish whose manifest names another runtime than the function's fails** with `400 CS_VALIDATION_FAILED` for `manifest.runtime`, and nothing is stored. Before, the version ran on the manifest's runtime while the function named another. See the [REST API](Developers-REST-API).
- **A manifest that names no runtime is `cs-js`**, as before. So is a function created without one.
- **Versions already published keep running**, whatever their runtime.

## A deploy reads the function's name from the manifest

**Who is affected:** users of `cs fn deploy <dir>`, of `Functions.Deploy` in the Go SDK, and of `deploy` in `@osvaldoandrade/sous/node`. The server does not read the manifest's `name`, so nothing changes there.

All three SDKs now choose the name in the same order. The Rust SDK already did. See [Deploy](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md#deploy).

1. `--name`, or the name in the deploy options (`DeployOptions.Name` in Go).
2. The `name` in `manifest.json`.
3. The directory's name.

**What to do**, before the upgrade:

1. Compare the `name` in each manifest with its directory's name. `cs fn init` writes the directory's name, so they differ only after you copy or rename a directory.
2. Where they differ, set `name` to the function you mean, or deploy with `--name`.
3. Replace a `name` that is `.` or `..`. An older `cs fn init .` wrote `"name": "."`, and a deploy now refuses it.

**What changes:**

- **A copied or renamed directory deploys under the manifest's name.** If `hello2/manifest.json` still says `"name": "hello"`, `cs fn deploy hello2` now publishes a new version of `hello`. It used to create `hello2`. The command prints the function it deployed.
- **A manifest with no `name`, or a blank one, deploys under the directory's name**, as before. In `@osvaldoandrade/sous/node`, this used to fail. A `name` that is not a string is refused before anything is sent.
- **`cs publish <function> [<dir>]` does not change.** You give it the function.
- **`cs fn init .` uses the working directory's name.**

## The cs-python scratch directory has a quota

**Who is affected:** installations that run cs-python functions. The scratch directory is the function's working directory and its `/tmp`. It had no size limit, so a function could fill the invoker's disk.

The new setting `cs_invoker_pool.limits.python_scratch_mb` limits what one interpreter's scratch directory may hold, besides the bundle's files:

| Value | Effect |
|---|---|
| Missing, or `0` | The default, `64` MB |
| `1` to `65536` | The quota in MB |
| Below `0` or above `65536` | The configuration does not load |

[Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) describes the limit.

**What to do:**

1. Add the scratch directory to the memory of every process with the `invoker` role. With `isolation.python: namespaces` on Linux, the default, it moves from disk to a tmpfs. Plan for at most `(workers.max_inflight + isolation.keep) * (python_scratch_mb + largest bundle)`. This memory is not part of the function's `memory_mb`. [Sizing](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) says how to lower the bound.
2. Shrink the volume or ephemeral-storage limit of the invoker's temporary directory if you sized it for what functions write. It now holds only the bundles' files.
3. Find the functions that write more than the quota, in one run or kept from one run to the next. Raise `python_scratch_mb` on the invoker, or have the function remove files it no longer needs. A version cannot ask for a larger quota.
4. Check your AppArmor profile only if you wrote one that names each mount of the sandbox instead of allowing `mount`. Add a tmpfs on the `/work` of the interpreter's root, with `nosuid`, `nodev` and `noexec`. Otherwise the pod needs nothing new, and `/readyz` and `cs_python_isolation_available` report isolation as before.

**What changes:**

- **A write beyond the quota fails** with `OSError` (`ENOSPC`).
- **One file cannot grow beyond the quota**, or beyond the version's `memory_mb` if that is less. The write fails with `OSError` (`EFBIG`). It was `memory_mb` alone before. `cs fn test` applies this too, with the default quota.
- **Without namespaces, the directory stays on disk.** This is the case with `isolation.python: none` and on every system but Linux. One run can still write as much as the disk takes. The function process measures the directory after each response and replaces an interpreter that left more than the quota. The next run then starts with an empty `/tmp` and a fresh import. With many files in the bundle, measuring takes milliseconds after each response.

**Going back:** no setting removes the quota. A large `python_scratch_mb` comes closest, and uses that memory. The previous release ignores the setting, and nothing stored depends on it.

## Changing a schedule takes a new action

**Who is affected:** everyone who changes schedules. You can now change a schedule in place with `PUT /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}`, `cs schedule update` or the SDKs' `Schedules.Update`. The call replaces the rule, the overlap policy, the function and the payload ([REST API](Developers-REST-API#195-update-schedule)). It needs the action `cs:schedule:update`, which Tikti does not add to anyone by itself.

**What to do**, as for any action ([Tikti IAM](Enabled-Services-Tikti-IAM#authorization)):

1. Add `cs:schedule:update` to the default scopes of each tenant's `sous` client. An API key's scopes cannot exceed them.
2. Add it to the roles and API keys of whoever should change schedules, usually those with `cs:schedule:create`. A principal with `role:admin` needs nothing.
3. Get a new token. A token carries the scopes it was issued with, so a session has the action from its next token on.
4. On a local stack, run `make stack-reset` and `make stack-up`. The stack sets its actions when it is created.

Existing schedules need nothing: their records and their rules on codeQ stay as they are.

**What changes:**

- **Without the action, the `PUT` fails with `403 CS_AUTHZ_DENIED`.** The other schedule routes work as before.
- **Deleting and creating again still works.** It is the way to rename a schedule.
- **Simultaneous creates of one name have one winner.** For a schedule, subscription or worker binding, one create returns `201` and the others `409 CS_ALREADY_EXISTS`. The later write used to win.
- **A delete wins over a simultaneous change.** A `PUT` of any of the three, or an `:enable` or `:disable` of a subscription, returns `404 CS_NOT_FOUND` when it crosses a `DELETE`. The target stays deleted.

## The Helm chart has no Cadence by default

**Who is affected:** Helm installations with Cadence that relied on the chart's defaults. The chart used to start two `cs-cadence-poller` replicas pointed at `cadence-frontend:7833`, which could not connect where there was no Cadence. The defaults are now `replicas.cadencePoller: 0` and an empty `config.cs_cadence_poller.cadence.addr`.

**What to do:** set both values before you upgrade. From v0.10.0 on, also set [`tenant_domains`](#a-tenant-binds-only-its-cadence-domains).

```yaml
replicas:
  cadencePoller: 2
config:
  cs_cadence_poller:
    cadence:
      addr: cadence-frontend:7833
```

**What changes:** without replicas, the chart leaves out the poller's Deployment. Without the address, the invokers fail heartbeats with `CS_CADENCE_HEARTBEAT_FAILED`. See [Kubernetes](Operators-Deployment-Kubernetes#cs-cadence-poller).

## cs-python functions are handlers

**Who is affected:** every cs-python function written as a script. Such a script read `{"event", "ctx"}` from standard input and printed its response on the last line of standard output. A cs-python function is now `handler(event, ctx)`, at the top level of `function.py`. There was no deprecation window: published scripts fail until you replace them.

**What to do**, for each function:

1. Put the script's body in `def handler(event, ctx):`.
2. Use the arguments instead of `json.load(sys.stdin)`.
3. Return the response dict instead of printing it.
4. Replace `cs_log(level, message)` with `cs.log.info(message)`, `cs.log.warn(message)` or `cs.log.error(message)`, and add `import cs`.
5. Check the manifest's `capabilities`. They were not checked for cs-python before, and now they are.
6. Run `cs fn test`, publish a new version and move the aliases to it.

The result looks like this:

```python
import cs


def handler(event, ctx):
    cs.log.info("started")
    return {"statusCode": 200, "body": "ok"}
```

`cs fn init <dir> --runtime python` writes a function in the new form, with `cs.pyi` for your editor.

**What changes:**

- **The handler's return value is the response**, as in every runtime. What the function prints is its log: standard output at `info`, standard error at `error`.
- **The module `cs` has the host calls of cs-js:** `cs.log`, `cs.kv` (`get`, `set`, `delete`, `incr`, `set_if`), `cs.codeq.publish`, `cs.http.fetch`, `cs.env` and `cs.cadence.heartbeat`. `cs.CsError` is for a failure the function chooses.
- **A script without a handler fails** with `Exception` and a message that says `function.py defines no handler`. A script that reads standard input fails at the read, with a message that says the request is in the handler's arguments. `cs_log` is gone.
- **A caller that goes away fails the run with `Canceled`**, as in cs-js. It was `Exception`. `ResponseDecodeError` now means that the interpreter broke its connection to the runtime.

See the [handler contract](Creating-Functions-Python#handler-contract).

## Durations in seconds

**Who is affected:** anyone with dashboards, alerts or recording rules on Sous metrics. Duration histograms and the invoker's two lag gauges are now in seconds, with new names:

| Before | Now |
|---|---|
| `cs_invocation_duration_ms` | `cs_invocation_duration_seconds` |
| `cs_api_request_duration_ms` | `cs_api_request_duration_seconds` |
| `cs_invoker_queue_lag_ms{topic}` | `cs_invoker_queue_lag_seconds{topic}` |
| `cs_invoker_activation_lag_ms` | `cs_invoker_activation_lag_seconds` |

**What to do:**

1. Rename the metrics in your own rules, alerts and dashboards. A query with an old name finds no series after the upgrade.
2. Convert the bounds: `le="3000"` becomes `le="3"`, and `cs_invoker_queue_lag_ms > 5000` becomes `cs_invoker_queue_lag_seconds > 5`.
3. If a query groups or filters by `function` or `namespace`, set `server.metrics.function_labels: true`. Without it, `cs_invocations_total` and `cs_invocation_duration_seconds` do not carry those labels, because their series grew with the number of functions. See [Cardinality](Operators-Observability#cardinality).
4. Load the rules in `deploy/observability/alerts.rules.yaml` and `slo.yaml` again, and both dashboards: the control-plane one is version 2.0.0, the execution one 3.0.0. They use the new names.

**What changes:**

- The histogram buckets go down to a quarter of a millisecond, and the lag gauges keep fractions of a second. See [Durations](Operators-Observability#durations).
- New series: `cs_invocation_stage_seconds{stage}`, `cs_cache_hits_total{cache}` and `cs_cache_misses_total{cache}`.
- New settings, off by default: `server.metrics.function_labels` and `server.tracing`. With tracing on, the platform's codeQ messages carry an optional `trace` field, which older consumers ignore.

## The CLI has new commands

**Who is affected:** scripts that call `cs`. The CLI now has a command for each service of the Go SDK.

**What to do:** change your scripts.

| Before | Now |
|---|---|
| `cs fn draft upload <name> --path <dir>`, then `cs fn publish <name> --draft <id>` | `cs publish <name> <dir>`, or `cs fn deploy <dir>`, which also creates the function |
| `cs fn invoke <ref> --mode async` | `cs invoke <ref> --async`, with `--wait` to wait for the activation |
| `cs fn logs --activation <id>` | `cs logs <id>`, with `--follow` until the activation ends |
| `cs fn alias set <name> <alias> --version <n>` | `cs alias set <name> <alias> <n>` |
| `cs fn test --path <dir>` | `cs fn test <dir>` |
| `cs schedule create <name> --fn <ref> --every 30` | `cs schedule create <name> --function <ref> --every 30s` |
| `cs cadence worker create` | `cs worker create`; the old name still works |
| `cs http invoke <path>` | The command for that route, or `curl` with `cs auth token`. `cs http` now sends a request to a function through the gateway |
| `--format json`, `--json`, `cs help -o json` | `-o json` on every command. `cs <command> --help` and [Reference: CLI](Reference-CLI) describe the commands |

**What changes:**

- **Exit code for a refused request.** A `4xx` response now exits `1`. Code `2` is for what may work if repeated: a `5xx`, a `429` or no response. The other codes keep their meaning. See [Exit codes](Developers-CLI#exit-codes).
- **The session moves by itself.** The first time the new `cs` runs, the session in `code-sous/auth.json` becomes the profile `default`, in `sous/config.json` and `sous/credentials.json` of the same configuration directory. The old file is removed.
- **`cs fn test` has no substitute services.** It used to give a function an in-memory `cs.kv` and a `cs.codeq` that sent nothing. A call to either, or to `cs.http`, now fails with a message that explains why. Use `--stack` to give the function a stack's real services.

## The error model, idempotency and key revocation of API v1

**Who is affected:** clients of the REST API and the gateway. There was no deprecation window. Stored records, keys and versions keep working.

**What to do:**

1. If a client reacts to `CS_IDEMPOTENCY_CONFLICT` because a record already exists, make it react to `CS_ALREADY_EXISTS`.
2. Update clients that expect the old status codes or bodies in the table.
3. Grant the new action `cs:tenant:signing-key:revoke` to each tenant's administrators.

**What changes:**

| Case | Before | Now |
|---|---|---|
| Creating a function whose name exists with another runtime, entry or handler, or is still being deleted | `409 CS_IDEMPOTENCY_CONFLICT` | `409 CS_ALREADY_EXISTS` |
| Subscribing to a topic another subscription consumes | `409 CS_IDEMPOTENCY_CONFLICT` | `409 CS_ALREADY_EXISTS` |
| A function that misses its deadline, through the gateway | `500 CS_RUNTIME_TIMEOUT` | `504 CS_RUNTIME_TIMEOUT`; the message names the activation |
| The same, on a synchronous `:invoke` of the control plane | `200` with `status: timeout` | `504 CS_RUNTIME_TIMEOUT`; the message names the activation |
| Deleting a function or a schedule | A body, `{"status": "deleted"}` | `204 No Content`, without a body |
| A control-plane JSON body over 32 MiB | Cut, then `400 CS_VALIDATION_FAILED` | `413 CS_BODY_TOO_LARGE` |
| A path with no route | A text response | `404 CS_NOT_FOUND` in the error envelope, on both roles |
| A method the path does not serve | A text response | `405 CS_METHOD_NOT_ALLOWED` in the error envelope, on both roles |
| Repeating a publish with a consumed draft | `400 CS_VALIDATION_FAILED` ("draft already consumed") | `200` with the version it made |

- **`CS_IDEMPOTENCY_CONFLICT` has a narrower meaning.** It is for an `Idempotency-Key` already used with another request or still in progress, and for a draft already published with other code or configuration.
- **An invalid request names the wrong fields** in the error envelope's new `details`.
- **Every `POST` and `PUT` of the control plane accepts an `Idempotency-Key`**, except the rotation of a signing key. Requests without one behave as before.
- **`GET /v1/info`** returns the release, the API version, the limits and the features. It needs no token.
- **You can revoke a signing key** with `POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke`. The versions it signed stop running. See [Security](Operators-Security#revoking-a-signing-key).

## Every list pages with a cursor

**Who is affected:** clients that list aliases or read the audit history, and installations with functions from an earlier release. Every list now accepts `limit` (1 to 500, default 100) and `cursor`, and returns `{"items": [...], "next_cursor": "..."}`. See [REST API](Developers-REST-API#32-pagination-model).

**What to do:**

1. Add the actions `cs:function:alias:delete` and `cs:schedule:read` to the `defaultScopes` of the `sous` client in Tikti, for the people who need them ([Tikti IAM](Enabled-Services-Tikti-IAM#api-keys-for-the-cli)). They guard deleting an alias and reading schedules. `role:admin` already has them.
2. Create each function of an earlier release again, or it does not appear in the list. Send `POST .../functions` with the same name, runtime, entry and handler; it returns `200` and lists the function. A script that deploys every function of a project does this for you.
3. Do nothing about old activations. They are not listed, but they expire after `cs_control.limits.activation_ttl_seconds`, and the list is complete from then on.
4. Update clients that read the two responses below.

**What changes:**

| Route | Before | Now |
|---|---|---|
| `GET .../functions/{name}/aliases` | `{"aliases": [...]}` | A page, sorted by name. `404 CS_NOT_FOUND` when the function does not exist or its delete has started |
| `GET /v1/tenants/{tenant}/audit` | `{"events": [...]}`: the latest `limit` matches, oldest first, without the events between `since` and them | A page, newest first. Its cursor reaches every event the history keeps |

- **`plugins.audit.history_limit` has a new meaning.** It limits how many stored events one page looks at, not which events you can read.
- **A stored audit event that cannot be decoded is left out**, instead of failing the request.
- **A bad `limit`, `since` or `cursor` fails with `400 CS_VALIDATION_FAILED`.** The audit history used to ignore a bad `since` or `limit`.
- **New routes:** the control plane lists functions, namespaces, versions, aliases, schedules and activations. It reads one version, alias or schedule, and deletes an alias.

## Functions in their own processes, with memory and CPU limits

**Who is affected:** every installation. The invoker now runs each function in its own process, which serves one version of one function of one tenant. The version's `memory_mb`, from the manifest's `limits.memoryMb`, is now enforced, and functions have a CPU-time limit. Stored data does not change.

[Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) describes the limits. [Security](Operators-Security#a-process-for-each-function) says what the process isolates and what it does not.

**What to do:**

1. Install nothing. The invoker starts the function processes from the running `cs-server` program, in the same machine or container, and the server image does not change. A configuration without `cs_invoker_pool.isolation` uses a process per function. On Windows, where that is not available, functions run inside the invoker.
2. Size the memory of every process with the `invoker` role. Each running function has a process with up to its version's `memory_mb`. `isolation.spare` (default 4) and `isolation.keep` (default 32) add waiting processes. Lower `workers.max_inflight` or raise the container's memory until the bound in [Sizing](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) fits. The example configuration and the Helm chart keep `max_inflight: 2048`, which counts places, not memory.
3. Check the `memory_mb` of the versions in use. The CLI used to publish with 64 MB unless you gave `--memory-mb`; it now uses the manifest's limit unless you give the flag. You cannot change a version's limit. For a function that needs more, publish a version with a larger `memoryMb` and move its aliases.
4. Leave `SOUS_FUNCTION_PROCESS` unset everywhere. The invoker sets it for the processes it starts, and a `cs-server` started with it does not become a server.
5. Review `cs_invoker_pool.retry.retryable_errors`. Queued work that fails with one of the new error types is retried only if the list names that type, or names `CS_RUNTIME_EXCEPTION`, which covers every failure with status `error`.
6. Update your monitoring. `cs_invoker_function_processes_total{start}` and `cs_invoker_functions_stopped_total{reason}` are new. See [Observability](Operators-Observability#invocations) and runbooks 12 and 13 in [Runbooks](Operators-Runbooks). An alert or client that reads `CS_RUNTIME_EXCEPTION` as a timeout must now read `CS_RUNTIME_TIMEOUT`.

**What changes:**

| A function that | Fails with error type | Applies to |
|---|---|---|
| holds more than its `memory_mb` | `MemoryLimitExceeded`; the gateway returns `500 CS_RUNTIME_MEMORY_LIMIT` | cs-js in a function process, cs-wasm linear memory in both modes, cs-python on Linux |
| uses more CPU time than the limit derived from its timeout | `CPULimitExceeded` | Function processes and Python interpreters. In practice, a cs-python function that keeps several threads busy |
| nests more than 10,000 calls | `StackOverflow`, which the function's `try`/`catch` does not catch | cs-js |
| loses its process for another reason | `RuntimeCrashed`. The invoker and the other functions continue | Function processes |

- **A function can survive a refused allocation.** A cs-wasm module or a cs-python function that handles the refusal of memory continues.
- **Deep recursion no longer stops the invoker.** It used to grow the invoker's stack until the invoker died.
- **cs-python functions cannot lift their limits.** `resource.setrlimit` and `resource.prlimit` fail with `CS_RUNTIME_CAPABILITY_DENIED`.
- **The gateway tells failures apart.** It returns `CS_RUNTIME_TIMEOUT` for a timeout, `CS_RUNTIME_MEMORY_LIMIT` for memory and `CS_RUNTIME_EXCEPTION` otherwise, where all three were `CS_RUNTIME_EXCEPTION`. A synchronous `:invoke` on the control plane returns `200` with the status and the error. In this step a timeout is a `500` at the gateway; the later [error model](#the-error-model-idempotency-and-key-revocation-of-api-v1) makes it `504` on both.
- **Secrets are redacted.** The values of a version's secrets appear as `[redacted]` in the activation's log and in its error's message and stack. The function's result is not changed.
- **State still does not survive between runs.** A process may run the same version again, but each run starts with a fresh interpreter, without earlier global variables.
- **A call takes a little longer**, because the invoker passes it to another process. See the [measurements](Operators-Capacity-and-Limits#latency-of-a-synchronous-call).

**Going back:**

- **To functions inside the invoker:** set `cs_invoker_pool.isolation.mode: none` and restart the invokers. A cs-js function then has no memory limit. The rest stays: the cs-wasm memory limit, the cs-python limits, the cs-js call depth, the redaction of secrets and the gateway's codes.
- **To the previous release:** deploy its image. It ignores the `isolation` block, and nothing stored has changed.

## One server binary, direct invocation and schedules on codeQ

**Who is affected:** every installation. Three things change:

- One binary, `cs-server`, replaces `cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-scheduler` and `cs-cadence-poller`. Its `--roles` flag chooses what a process does.
- A synchronous call goes straight to an invoker, not through codeQ.
- codeQ's cron produces the ticks of schedules, and the invoker runs them. Sous has no scheduler process.

Stored functions, versions, aliases, schedules and bindings stay as they are.

**What to do:**

1. Drain `cs.invoke`. Stop the old gateway, control plane, scheduler and Cadence poller, and let the old invoker empty the topic. The new invoker does not run a queued call whose caller was waiting (an HTTP request, a synchronous API call, a Cadence activity): it marks the message as failed. Queued asynchronous calls still run.
2. Remove the `cs-scheduler` Deployment, its Service, and anything that probes or scrapes port 8083.

   > **Warning:** Stop the old scheduler before you start the new version. If it still runs, it fires every schedule a second time.

3. Give the installation's codeQ key the scopes for schedules. codeQ v0.5 needs `codeq:admin`, besides `codeq:claim`, `codeq:heartbeat`, `codeq:nack`, `codeq:abandon` and `codeq:result`. From codeQ v0.6 on, `codeq:schedules:manage` replaces `codeq:admin`: see [the codeQ v0.6 step](#codeq-v06-a-key-for-schedules-and-waiting-without-deliveries).
   - In Tikti, the key's client must have the scope too.
   - Store the key where `plugins.messaging.codeq.credential`, `credential_file` or `CS_CODEQ_CREDENTIAL` reads it.
   - The tenants' own keys do not need the scope.
   - Without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope, and existing schedules are not registered.
4. Check `cs_invoker_pool.retry.max_attempts`. The server does not start with more than `10`.
5. Replace the five binaries or Deployments with `cs-server`, in one of two layouts. The ports do not change.
   - **One process:** `cs-server --config <file>` is a whole installation: control plane, gateway and invoker.
   - **Separate processes:** start one kind with `--roles invoker`, another with `--roles control,gateway`, and one with `--roles cadence` if you use Cadence. Give all of them the same configuration. Set `cs_invoker_pool.url` to where the invokers are reached, for example `http://cs-invoker-pool:8082` or a load balancer in front of them. A process without the `invoker` role does not start without it.
   - **Containers:** the image contains only `/app/cs-server`, and its arguments choose the roles. The `SOUS_COMPONENT` build argument is gone.
   - **Helm:** the chart does all of this. It keeps its Deployment names and sets `cs_invoker_pool.url`.
6. Let the other processes reach the invoker's port, 8082 by default. They send synchronous calls to `POST /internal/v1/invoke`, with a Tikti token of the installation's codeQ key. Every process must therefore read the same `plugins.messaging.codeq.credential`. You need no new secret or setting.
7. Do nothing about existing schedules. The control plane compares them with codeQ's rules once a minute, so each is registered within a minute of the first start. `cs_schedule_ticks_total` on the invoker shows the ticks arriving.
8. Update your Prometheus configuration. Scrape each process once, on one port: a process serves the same metrics on every port it listens on, and scraping two counts everything twice. Remove the scheduler's target and import both dashboards again (version 1.1.0 at this step). They show the schedule ticks and the invoker's load by tenant. See [Observability](Operators-Observability#metrics).
9. On a local stack, run `make stack-reset` once, because its codeQ key was created without `codeq:admin`. Then `./bin/cs-server --config .stack/run/sous.yaml` starts Sous.

The settings under `cs_scheduler` (`tick_ms`, `max_catchup_ticks`, `leader_election`) are ignored; a file that has them still loads. See [Deployment: Kubernetes](Operators-Deployment-Kubernetes) and the [command line](Operators-Configuration-Reference#command-line).

**What changes:**

- **A synchronous call over a limit fails at once.** It used to wait on the queue until its deadline.

  | Condition | Response |
  |---|---|
  | The tenant runs as many functions as it may | `429 CS_TENANT_INFLIGHT_LIMIT` with `Retry-After: 1` |
  | The invoker is full | `429 CS_CONCURRENCY_LIMIT` with `Retry-After: 1` |
  | The function runs `max_concurrency` times | The call waits until its deadline, then `429 CS_CONCURRENCY_LIMIT` |
  | No invoker can be reached | `503 CS_INVOKER_UNAVAILABLE` |

  After a `429` nothing ran, so the client may repeat the request. `CS_CODEQ_CORRELATION_TIMEOUT` is no longer returned.
- **A function stops when its caller disconnects.** `cs-js` records the activation with status `error` and error type `Canceled`. A gateway request with an `Idempotency-Key` still runs to its end, so that a repeated request gets its response.
- **A synchronous call's activation is written once**, before the caller gets the response. You can then read it with its log. There is no `running` record while the function runs. If the write fails, the caller gets the storage error instead of the function's response.
- **`tick_seq` is gone.** A scheduled run's trigger source has `schedule_name` and `tick_id`. Use `tick_id` to tell ticks apart.
- **Schedules follow codeQ's cron:**
  - The first tick comes at the first slot, not when you create the schedule.
  - Slots missed while codeQ was down are not made up one by one. Nothing replaces `max_catchup_ticks`.
  - Ticks produced while Sous was down wait on the queue and run when it is back.
  - `overlap_policy: skip` is decided when a tick is taken.
  - A cron expression that codeQ refuses fails the create with `400 CS_VALIDATION_FAILED`. The codeQ of this step refused `7` for Sunday; codeQ v1.0.0 accepts both `0` and `7`.
- **Retries run the function again, and every attempt is an activation.** The policy in `cs_invoker_pool.retry` applies to asynchronous API calls, schedule ticks and subscription messages. A failed attempt returns the message to codeQ for the policy's wait.
  - The first attempt has the activation ID the caller got. Later ones have IDs derived from it and carry `trigger.source.attempt` and `trigger.source.retry_of`.
  - `GET /v1/tenants/{tenant}/activations/{id}/tree` lists the later attempts as children of the first.
  - Sous never retries a synchronous call or a Cadence activity. See [Retries](Managing-Functions-Retries).
- **A subscription's task returns the function's outcome.** Whoever created the codeQ task reads an object with `activation_id`, `request_id`, `status`, `duration_ms`, `result` and `error`. If the function failed permanently, the task ends as failed. A message the binding's filter rejects returns `{"skipped":"filter"}`. See [codeQ Topics](Event-Sources-codeQ-Topics).
- **Functions see where a run came from.** `ctx.trigger.source` is an object next to `ctx.trigger.type` in every runtime. It has `schedule_name` and `tick_id` for a schedule, `binding`, `topic`, `envelope_id` and `delivery` for a subscription, `path` for HTTP, and `attempt` for queued work.
- **The scheduler's metrics are gone:** `cs_scheduler_ticks_total` and `cs_scheduler_publish_errors_total`. `cs_schedule_ticks_total{outcome}` counts ticks as `ran`, `retry`, `failed` or `skipped`.

**Going back** takes more than the previous image, and has not been tested. The schedule rules stay on codeQ and keep producing ticks on `cs.schedule`, which the older version does not consume, so they pile up.

1. Remove the rules through codeQ's schedules API (`/v1/codeq/admin/schedules`), with the installation's codeQ credential. Their names start with `cs-`.
2. Start the old scheduler again.

## The CLI logs in with a Tikti API key

**Who is affected:** everyone who uses `cs`. `cs auth login` used to store any token without checking it. It now uses a Tikti API key of the tenant, asks the control plane where Tikti is, checks that the control plane accepts the token, and renews the token while the key is valid. See [Logging in](Developers-CLI#logging-in).

**What to do:**

1. In Tikti, give each tenant a `sous` client that accepts API keys. A `sous` client created by `tikti-bootstrap` does not accept them and cannot be changed. See [Tikti IAM](Enabled-Services-Tikti-IAM#api-keys-for-the-cli).
2. Create a key for every person or job that uses the CLI.
3. Set `plugins.authn.tikti.issuer_url` to an address the CLI's users can reach. The control plane now gives it to them.
4. Log each CLI in again with `cs auth login --credential-file <file>`.
5. On a local stack, run `make stack-reset` once, for the reason in step 1.

**What changes:**

- **`--token` and `CS_TOKEN` still work** with a token issued elsewhere, but the control plane checks the token. A login without a running control plane fails.
- **`--tenant` is optional.** It only checks the token's tenant.
- **`cs auth whoami` prints other lines:** `subject:`, `tenant:`, `api_url:`, `login:` and `roles:`, read from the control plane. Change scripts that parse `tenant=... api_url=... token_prefix=...`.
- **Flags after the name now count**, in every command. They used to be ignored silently. A script with `cs fn create <name> --namespace <ns>` acted on the `default` namespace and now acts on `<ns>`.
- **A session stored by an earlier version keeps working** until its token expires.

## CefasDB replaces KVRocks

**Who is affected:** every installation that stored its state in KVRocks. Sous now stores it in [CefasDB](Enabled-Services-CefasDB), opened with the same credential mechanism as codeQ.

> **Warning:** No data is carried over, and there is no tool that copies a KVRocks installation. Plan this upgrade as a new installation.

**What to do:**

1. Set up CefasDB and its credential.
2. Replace the configuration:

   | Before | Now |
   |---|---|
   | `plugins.persistence.kvrocks` and the top-level `kvrocks:` block | `plugins.persistence.cefasdb` |
   | `CS_KVROCKS_ADDR`, `CS_KVROCKS_PASSWORD` | `CS_CEFASDB_ADDR`, `CS_CEFASDB_CREDENTIAL` |

   The server does not start with the driver `kvrocks`.
3. Check the limits. The server does not start with `max_result_bytes` above 512 KiB or `max_log_bytes` above 3 MiB.
4. Start the new Sous next to the old one, with its own platform tenant in codeQ.
5. Publish every function again from its source.
6. Create the aliases, schedules, bindings, egress policies and signing keys again. Functions that keep data with `cs.kv` must write it again.
7. Move the traffic, and stop the old installation.

**What changes:**

- **Error codes have new names.** Their HTTP statuses are the same.

  | Before | Now |
  |---|---|
  | `CS_KVROCKS_UNAVAILABLE` | `CS_STORAGE_UNAVAILABLE` |
  | `CS_KVROCKS_READ_FAILED` | `CS_STORAGE_READ_FAILED` |
  | `CS_KVROCKS_WRITE_FAILED` | `CS_STORAGE_WRITE_FAILED` |
  | `CS_KVROCKS_CAS_FAILED` | `CS_STORAGE_CAS_FAILED` |

- **You can repeat a publish that failed halfway.** With the same draft, it finishes under the same version number. With other code or configuration, it fails with `409 CS_IDEMPOTENCY_CONFLICT`. The number of an abandoned publish is skipped, so versions can have gaps.
- **Every gateway replica recognizes an `Idempotency-Key`.** The responses are stored in the database. They used to be in one gateway's memory, until it restarted.

## codeQ replaces the Kafka transport

**Who is affected:** every installation that used Kafka. Asynchronous work now runs on codeQ over HTTP, authenticated by Tikti. There is no compatibility mode.

> **Warning:** Messages still on Kafka are not carried over. Drain `cs.invoke` before the upgrade.

**What to do:**

1. Drain `cs.invoke`.
2. Install codeQ and create the credentials: see [codeQ](Enabled-Services-codeQ).
3. Replace the settings:
   - Remove `brokers`, `producer_token`, `worker_token`, `topics.results` and `topics.dlq_results` under `plugins.messaging.codeq`.
   - Remove the top-level `codeq:` block, and the variables `CS_CODEQ_BROKERS`, `CS_CODEQ_PRODUCER_TOKEN` and `CS_CODEQ_WORKER_TOKEN`.
   - Set `base_url`, and `credential` or `credential_file`.
   - With the Helm chart, create the Secret named in `codeqCredentialSecret`.
4. Store a codeQ credential for every tenant whose functions publish messages or that has subscriptions. Without it, those calls fail with `CS_CODEQ_NOT_CONNECTED`.
5. Delete the subscriptions that no longer work: those to `cs.` topics, and all but one of those that share a topic in one tenant.
6. Change what read results from `cs.results`. Read the activation from the API instead.
7. Change services that wrote to `cs.invoke`. Nothing else can write to it now. Publish to a tenant topic with a subscription, or call the invoke API.

**What changes:**

- **A topic belongs to its tenant.** A function publishes to its own tenant's queue, and a subscription reads only that queue. Before, a subscription received every message of its topic, whoever published it.
- **Subscriptions to `cs.` topics are refused**, and existing ones stop consuming.
- **A topic has one subscription per tenant.** A second one is refused. Existing duplicates split the messages between them.
- **`group_id` is gone** from the subscription API. A request that sends it is refused.

## Tenant isolation hardening

**Who is affected:** every installation. This change closes several ways a function could reach outside its tenant. No flag brings the old behaviour back.

**What to do:**

1. Move or seed again the secrets stored at other paths. The Vault driver reads `{kv_mount}/data/sous/{tenant}/{path}`, and the memory driver reads the seed key `{tenant}/{path}`. See [Vault Secrets](Enabled-Services-Vault-Secrets).
2. Make sure the identity provider returns a tenant for every caller.
3. Find functions that read the caller's token from `event.headers`. A function that needs to know its caller reads `ctx.principal`. One that calls another service uses its own credential, from a secret.
4. Find manifests with a `publishTopics` entry that starts with `cs.`, and change it.
5. Check the functions against the changes below.

**What changes:**

- **Each tenant has its own `cs.kv` key space.** Before, two tenants with the same prefix shared data, and a function could address platform records. `cs.kv.get` on a missing key now returns `null` on the server, as it did under `cs fn test`; it used to throw.
- **The `cs.` topic names are reserved.** A manifest that lists one in `publishTopics` is rejected. `cs.codeq.publish` refuses one at run time, even when the manifest uses a wildcard. The invoker also refuses the invoke and dead-letter topics set under `plugins.messaging.codeq.topics`, whatever their names.
- **A published message carries the invoking tenant.** A `tenant` field in the payload does not override it.
- **Functions do not receive the caller's access token.** The `Authorization` header stays in the gateway. Before, a function's author could act as anyone who called it.
- **A stored response needs the function's authorization.** For a request with an `Idempotency-Key`, the gateway now authorizes the caller first, before it looks for a stored response or counts the request against the tenant's rate limit. Before, a caller of another tenant who knew the key and the body got the response.
- **An `Idempotency-Key` belongs to its caller.** It identifies the method, path and query too. Using it again with another one fails with `409 CS_IDEMPOTENCY_CONFLICT`.
- **A principal without a tenant is refused** with `403 CS_AUTHZ_RESOURCE_MISMATCH`, on the control plane and the gateway. Such a token used to act on every tenant.
- **`cs.http.fetch` checks the address when it connects:**
  - It refuses link-local addresses (including the cloud metadata endpoint), carrier-grade NAT and reserved ranges, besides loopback and private ranges.
  - It applies the allowlist to every redirect target, and follows at most five redirects.
  - It ignores proxy variables such as `HTTP_PROXY`.
  - It fails a response body over 16 MiB.
  - The cs-wasm runtime applies the tenant's egress policy too.
- **An egress policy that cannot be read or compiled blocks all outbound calls** of that activation, until it is readable again. It used to count as no policy.
- **Bundle paths must stay inside the bundle.** Absolute paths, `.` and `..` segments and backslashes are rejected when a bundle is built and when it is unpacked.

## Next steps

- [Configuration Reference](Operators-Configuration-Reference): every setting and its default.
- [Runbooks](Operators-Runbooks): rollback procedures by symptom.
- [Observability](Operators-Observability): the signals that show whether a rollout made things worse.
- [Signing and SBOM](Managing-Functions-Signing-and-SBOM): how signatures and keys work.
- [Administrative Operations](Operators-Administrative-Operations): backups and credential rotation.
