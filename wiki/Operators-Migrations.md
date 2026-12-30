# Operators: Migrations

Sous follows a strict versioning discipline so an operator can roll a cluster forward, roll it back, or run a mixed-version fleet during a release without losing data or breaking tenants. The discipline rests on three commitments: every public surface carries a version field, every breaking change ships behind an additive transition, and every release is testable against the parity harness before it goes out. This page covers what each surface guarantees, how additive changes coexist with the prior shape, what is reversible in a rollback, and what is not.

## Release versioning

Sous follows semantic versioning at the release level. The version applies to the server `cs-server` and the CLI `cs` jointly — they ship from the same monorepo and carry the same tag. Operators pin every process of an installation to the same release, whatever roles it runs; running mixed versions is supported only for the rollout window of a single minor release.

- **Major** (`v2.0.0`) — a breaking change is removed (a deprecated field disappears, a schema-version bump becomes mandatory, an error code is renamed). Operators upgrade only after every tenant has migrated off the deprecated surface.
- **Minor** (`v1.4.0`) — additive features land. New configuration knobs are introduced with safe defaults; new error codes appear; new metric series are emitted. Existing tenants observe no change unless they opt in.
- **Patch** (`v1.4.3`) — bug fixes only. The patch level never changes a schema, a wire format, or a metric label.

Deprecated surfaces remain functional for at least one minor release after the deprecation note lands in the release notes. The release notes name the replacement and the target removal release. The pre-deprecation cycle gives tenants and operators a window long enough to plan a migration without scheduling pressure.

## codeQ's Go clients: an account for the consumers, and the codeQ of today

Sous now talks to codeQ with codeQ's own Go clients, where it had an HTTP driver of its own, and runs on the codeQ those clients are of: the version of `github.com/osvaldoandrade/codeq` in `go.mod`, which `hack/stack/versions.env` repeats as `CODEQ_REF`. It ran on v0.6.0 until now. That codeQ has no `allowProducerAsWorker`: it lets a token work on tasks only when the token lists their commands in the claim `eventTypes`, which Tikti writes into the token it exchanges for the sign-in of an account, and not into the token of an API key. So the consumers of Sous now sign in as an account, and the API keys only create tasks and keep the schedules ([codeQ](Enabled-Services-codeQ#creating-the-credentials)).

1. In Tikti, for the installation's tenant and for every tenant that has subscriptions, create the client `codeq-worker` and an account for the consumers, as [The account of the consumers](Enabled-Services-codeQ#the-account-of-the-consumers) describes. The account signs in with a password, belongs to the tenant, and has a role that allows `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`.
2. Store the accounts, each as `address:password`. The installation's goes to `plugins.messaging.codeq.worker.account_file` or the variable `CS_CODEQ_WORKER_ACCOUNT`; with the Helm chart, to the Secret named in `.Values.codeqWorkerAccountSecret` (`cs-codeq-worker`, key `account`). A tenant's goes to its secret `codeq/worker`, beside `codeq/credential`.
3. Give the invoker the API key of the Tikti installation, which Tikti asks of every sign-in: `plugins.authn.tikti.api_key_file` or the variable `CS_TIKTI_API_KEY`; with the Helm chart, the Secret named in `.Values.tiktiApiKeySecret` (`cs-tikti`, key `api_key`). Only a process with the `invoker` role needs the account and this key, and the chart gives them to the invoker's Deployment only. The version of Sous before this one ignores all of it, so steps 1 to 3 can be done ahead.
4. Upgrade codeQ to the version in `go.mod`, following its `UPGRADING.md` from the release you run. For a codeQ that serves Sous:
   - Run `codeq-server --validate` of the new version with the file and the environment of your server first.
   - Delete `allowProducerAsWorker`. codeQ does not start with a configuration that has it.
   - Keep the settings of both audiences: `identityAudience: codeq-producer` for the tokens of the API keys and `workerAudience: codeq-worker` for those of the accounts, each with its issuer and its key set.
   - Open the gRPC streams, `workerStreamAddr` and `producerStreamAddr`, if Sous is to use them. The invokers have to reach the worker stream, and every process of Sous the producer stream. Without the streams Sous goes on using the HTTP API.
   - Keep `limits.maxBodyBytes`.
5. Upgrade Sous right after codeQ, every process, and give its configuration the addresses of the streams, if codeQ has them: `plugins.messaging.codeq.worker_stream_addr` and `producer_stream_addr`. The version before this one does not work against the new codeQ: codeQ refuses its tokens for the work of a consumer, so it consumes nothing, and `/readyz` of its control plane and of its Cadence poller fail meanwhile. This version does not work against codeQ v0.6 either: codeQ's clients talk to a server of their own release. What was queued waits on codeQ and runs when the new invokers consume.
6. Keep the API keys as they are, or issue narrower ones. The installation's key needs `codeq:schedules:manage` and no longer the worker scopes; a tenant's key needs any one scope of its client, because Tikti issues no token without one. Keys that carry the worker scopes keep working.

A process with the `invoker` role does not start without the account and the API key of the Tikti installation, and says which is missing. A tenant that has subscriptions and no secret `codeq/worker` consumes nothing until it stores one: the invoker logs `no tasks can be claimed` with the reason, and the tenant's publishes go on.

The local stack needs `make stack-reset` and `make stack-up` once: the codeQ it builds now does not take the data of the one before, and Tikti cannot change the clients it has. The same holds for the Compose stack (`make compose-reset`).

Going back takes the older Sous and a codeQ of v0.6 with `allowProducerAsWorker`; codeQ's own notes say whether its data goes back. It has not been tested.

What changes for operators and users:

- **A subscription's message that finds no room goes back to its topic**, as the work of the installation's queues does, for a wait that doubles from about a second up to five minutes, and without a delivery counted. It used to wait in the subscription's own consumer, which held the message meanwhile. A later message of the topic can now run before one that went back, and the message runs when its wait is over, not within a second of the room it waited for.
- **Starting an invoker takes sign-ins, and Tikti allows few.** Five a minute from one address and for one account, ten token exchanges a minute for one account, and no setting of Tikti raises them. An invoker signs in once for the installation and once for each tenant with an enabled subscription, so with more than four such tenants the consumers of the later ones start a minute or more after the others; so do the invokers that start beside five others in the same minute. The log says `Tikti allows no more sign-ins for now` and, when it is over, `tasks can be claimed again` ([What Tikti allows an account](Enabled-Services-codeQ#what-tikti-allows-an-account)).
- **`/readyz` no longer fails for a consumer that cannot consume.** That of the control plane and of the Cadence poller takes a codeQ that answers and accepts the installation's API key. Whether the consumers have their tokens is in the log of the invoker and in a line of its `/readyz`, which stays 200: `queue consumers: signed in`, or `queue consumers: not signed in:` with the reason.
- **A consumer holds one connection.** With the streams, the consumers of an invoker no longer keep one request each open with codeQ: a consumer of `cs.invoke` has one connection for all its handlers.
- **A consumer that stops gives back what it has not begun.** A message that codeQ had handed to a consumer that stops, and that no handler had begun, goes back without a delivery counted. The message in hand runs to its end, as before.
- **The lines of codeQ's clients are in the log**, under the service `codeq`: `workerclient: no tasks can be claimed, the worker keeps trying` when a consumer gets no token or no answer, and `workerclient: tasks can be claimed again` when that is over.

## codeQ v0.6: a key for schedules alone, and waiting for room without deliveries

This step took Sous from codeQ v0.5.14 to v0.6.0: v0.6 counts one attempt for each delivery of a task, takes a task back without counting the delivery (`defer`), has a scope for the schedules of a tenant alone, and names its refusals with codes. An installation that still runs codeQ v0.5 takes this step first, with the version of Sous that it belongs to, and then the one above, which leaves codeQ v0.6 and `allowProducerAsWorker` behind.

1. Upgrade codeQ to v0.6.0, following the sections 0.5.16, 0.5.17 and 0.6.0 of its `UPGRADING.md`, and no further. It opens the data directory of v0.5 as it is, and a task in progress keeps the attempts it has. For a codeQ that serves Sous:
   - Run `codeq-server --validate` of v0.6.0 with the file and the environment of your server first. v0.6 does not start with a setting it does not know, where v0.5 ignored it.
   - Keep `allowProducerAsWorker: true`. codeQ v0.6 logs at every start that the setting is deprecated; the Sous of this step needs it all the same.
   - Set `limits.maxBodyBytes`. codeQ v0.6 refuses a task or a result larger than 1 MiB unless it is told otherwise, where v0.5 took any size. The event of an asynchronous invocation and the payload a function publishes are such tasks: `34603008` covers the 32 MiB that the control plane reads of a request. See [codeQ](Enabled-Services-codeQ#setting-up-codeq).
   - Look at the names of the topics your tenants use, in their subscriptions and in the `publishTopics` of their functions. codeQ v0.6 creates a task only under a name of 1 to 200 characters from `A-Z a-z 0-9 . _ : @ + -` that starts with a letter or a digit. Tasks already stored under another name are still delivered, so a subscription drains what is there, but a publish to such a topic fails from now on with `500 CS_CODEQ_PUBLISH_FAILED`. The topics of Sous itself conform.
2. Upgrade Sous right after codeQ, every process. The version before this one works against codeQ v0.6 for the time between, with two differences: it reads the attempts of a task as two for each delivery, so it takes the second delivery of a message for its first, and the tasks it creates, registered schedules included, may be delivered 100 times. Do not run this version against codeQ v0.5: a task would get half its deliveries, and work without room would stay leased until its lease ran out.
3. Keep the installation's codeQ key, or issue a narrower one. With this step the key needs `codeq:schedules:manage` besides the worker scopes `codeq:claim`, `codeq:heartbeat`, `codeq:nack` and `codeq:result`, and a tenant's key the four worker scopes; the step above takes the worker scopes off the keys. A key issued with `codeq:admin` keeps working, because that scope includes the schedules, and so does one with `codeq:abandon`, which Sous never used. A new installation should be given the narrower key: `codeq:admin` opens every administrative route of the installation's tenant on codeQ. An existing one can be given it only through a client in Tikti that allows `codeq:schedules:manage`, and Tikti keeps a client as it was created, so until Tikti can change a client such an installation keeps the key it has. Without either scope, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names `codeq:schedules:manage`.
4. Look at the alerts on codeQ's dead letters. codeQ v0.6 keeps every task that ended as failed among the dead letters of its topic, also the ones Sous answered as failed because their function failed for good. The dead letters of `cs.invoke`, `cs.schedule` and the tenants' topics therefore count the failures of functions too, and no longer only messages that ran out of deliveries.
5. Do nothing about the queued work or the schedules. A task that the older version created keeps its 100 attempts, which are now 100 deliveries, until it is done. The rule of a schedule registered before the upgrade has them too, for each of its ticks, until the control plane of this version reconciles the schedules, which it does when it starts and then once a minute: it registers such a rule again with the 20 deliveries of now. The schedule keeps its next slot, and a tick that is already queued keeps the attempts it was created with.

The local stack needs `make stack-reset` and `make stack-up` once: the client of its codeQ key in Tikti was created without `codeq:schedules:manage`, and Tikti cannot change a client. The same holds for the Compose stack (`make compose-reset`).

Going back to the version before takes the older Sous first and then, if at all, the older codeQ; codeQ's own notes say what a way back from v0.6 keeps. It has not been tested.

What changes for users:

- **Waiting for room uses no deliveries.** Queued work whose tenant runs its share of the invoker, or whose function runs `max_concurrency` times, goes back to the queue as before, for a wait that doubles from about a second up to five minutes. codeQ no longer counts such a return, so a message of the installation's topics has 20 deliveries again, where it had 50 to leave room for the waiting, and work that really fails reaches the dead letters sooner. A message may wait for room this way for more than three days. With this step a subscription's message still waited for room in its own consumer; the step above sends it back to its topic too.
- **A message of a tenant's topic has five deliveries where it had three**, with codeQ's own setting: codeQ counts an attempt for a delivery and none for its return. The retries of a subscription have that much more room.
- **A message whose function failed for good is a dead letter of its topic on codeQ**, where the producers and the administrators of the tenant see it. Requeued there, it is answered with its stored outcome and does not run again ([Retries and dead letters](Managing-Functions-Retries#a-dead-letter-that-is-requeued-on-codeq)).
- **`trigger.source.delivery` counts as before**: 1 for the first delivery of a message of a subscription, one more for each that follows.
- **After an invoker dies, its message comes again a little later.** codeQ v0.6 makes a task whose lease ran out wait for a time it draws at random, up to ten seconds after a first delivery and longer after later ones, before another invoker gets it.
- **A schedule whose rule codeQ refuses says why in codeQ's words**: the message of the `400 CS_VALIDATION_FAILED` reads, for example, `the schedule is not valid: invalid cron: expected exactly 5 fields, found 6: [* * * * * *]`.
- **Topic names and sizes are bounded by codeQ**, as step 1 says.

## A tenant binds only its Cadence domains

Cadence keeps nothing apart but its domains, so a worker binding now names only a domain that the new setting `cs_cadence_poller.tenant_domains` gives its tenant ([Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). The change breaks every installation with Cadence until its operator lists the domains of each tenant: a tenant left out of the setting has no domain, so none of its bindings is polled, and none can be created or changed.

Before the upgrade, list the domains of each tenant. Read the domain of every binding, as `GET /v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers` answers it in each namespace, and give each domain to the tenant whose bindings name it: `tenant_domains: {acme: [orders, billing]}`. With the Helm chart, the setting goes in `.Values.config`. A domain belongs to one tenant at most, and a file that gives one to two tenants does not load: a domain that the bindings of two tenants share is split first, between the workflows that use it.

After the upgrade:

- **The poller leaves out every binding whose tenant does not own its domain.** It takes no task of it, logs it once (`worker binding <tenant>/<namespace>/<name> is not polled: ...`) and counts it in `cs_cadence_bindings_unowned`, which is `0` once every tenant has its domains. A process reads the setting when it starts: give the domain and restart the processes, and the binding is polled again.
- **The control plane refuses a binding of a domain its tenant does not own**, with `403 CS_AUTHZ_DENIED`, on a create and on an update, which is also how a paused binding is enabled again. A binding stored with such a domain is updated to a domain of its tenant, or deleted.
- **Nothing stored changes.** The routes and the records of bindings stay as they were.

The local stack gives `acme-dev` the domain `sous-test`, which `make cadence-up` registers, and `admin-dev` the domain `sous-admin-test`: run `make stack-config` again to write them into its configuration.

## A publish keeps to the runtime of its function

The control plane now refuses a publish whose draft names another runtime in its manifest than the function's: `400 CS_VALIDATION_FAILED` for `manifest.runtime`, and nothing is stored ([REST API](Developers-REST-API)). It used to accept it: the version ran on the runtime of its manifest while the function said another. `cs fn deploy`, `cs publish` and the three SDKs already refused such a deploy before they sent anything, so only a client that calls the API itself meets the change.

- **A function keeps the runtime it was created with.** To move a function to another runtime, create a function of that runtime, or delete this one and create it again. A delete takes its versions, its aliases and what triggers it with it.
- **A manifest that names no runtime is `cs-js`**, as before, and so is a function created without one.
- **Versions published before keep running**, whatever their runtime.

## A deploy takes the name of the manifest before the name of the directory

`cs fn deploy <dir>` and `Functions.Deploy` of the Go SDK named a function after its directory, unless `--name` or `DeployOptions.Name` named it. They now read the `name` of `manifest.json` first: the function is the one that `--name` or the options name, or else the one the manifest names, or else the one named as the directory. The three SDKs follow this one rule (see [Deploy](https://github.com/osvaldoandrade/sous/blob/main/sdk/README.md#deploy)). The Rust SDK already did; `deploy` of `@osvaldoandrade/sous/node`, which failed for a manifest without a `name`, now takes the name of the directory too.

`cs fn init` writes the name of the directory into the manifest, so the two agree until a directory is copied or renamed. What changes is the deploy of a directory whose manifest names another function:

- **A copy, or a directory that was renamed, deploys under the name in its manifest.** `cs fn deploy hello2`, where `hello2/manifest.json` still says `"name": "hello"`, used to create the function `hello2`, and now publishes a new version of `hello`. Before the upgrade, compare the `name` of each manifest with the name of its directory. Where they differ, set the `name` of the manifest to the function meant, or deploy with `--name`. The command prints the function it deployed.
- **A manifest without a `name`, or with a blank one, deploys as before**, under the name of the directory. A `name` that is not a string is refused before anything is sent.
- **`cs publish <function> [<dir>]` does not change**: it is given the function.
- **`cs fn init .` names the function after the working directory.** It used to write `"name": "."`, which a deploy did not read. A deploy now refuses that manifest, as it refuses every name that is `.` or `..`: give it the name of its function.

Nothing changes on the server, which does not read the `name` of a manifest.

## Changing a schedule takes a new action

A schedule is now changed in place: `PUT /v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}` replaces its rule, its overlap policy, its function and its payload ([REST API](Developers-REST-API#195-update-schedule)), and `cs schedule update` and `Schedules.Update` of the SDKs call it. Deleting a schedule and creating it again still works, and is the way to rename one.

The route takes an action of its own, `cs:schedule:update`, which no principal holds until the installation grants it: Tikti does not add a new action to a client, a role or a key by itself. An installation grants it as it grants the others ([Tikti IAM](Enabled-Services-Tikti-IAM#authorization)):

1. Add `cs:schedule:update` to the default scopes of the `sous` client of each tenant. The scopes of an API key cannot exceed them.
2. Add it to the roles and the API keys of whoever should change schedules: as a rule, those that hold `cs:schedule:create`. A principal with `role:admin` needs nothing.

A token carries the scopes it was issued with, so a session has the action from its next token on. Until then a `PUT` of a schedule is answered `403 CS_AUTHZ_DENIED`, and the other routes of schedules work as before. The schedules that exist need nothing: their records and their rules on codeQ stay as they are. A local stack takes its actions when it is created, so `make stack-reset` and `make stack-up` give its user and its keys the new one.

The same release settles requests that cross each other on one name by what the storage holds, where the later write used to win. Of creates of one schedule, subscription or worker binding at the same time, one is answered `201` and the others `409 CS_ALREADY_EXISTS`. A `PUT` of any of the three, and an `:enable` or a `:disable` of a subscription, that crosses the `DELETE` of its target is answered `404 CS_NOT_FOUND`, and the target stays deleted.

## The Helm chart has no Cadence by default

The chart used to start two `cs-cadence-poller` replicas pointed at `cadence-frontend:7833`, so an installation without Cadence ran pollers that could not connect until it set `replicas.cadencePoller` to 0. Now the defaults are `replicas.cadencePoller: 0` and an empty `config.cs_cadence_poller.cadence.addr`. An installation with Cadence that relied on the old defaults sets both in its values before it upgrades, for example `replicas.cadencePoller: 2` and `cadence.addr: cadence-frontend:7833`; without the address, the poller Deployment is left out and the invokers fail heartbeats with `CS_CADENCE_HEARTBEAT_FAILED` (see [Kubernetes](Operators-Deployment-Kubernetes#cs-cadence-poller)).

## The scratch directory of cs-python has a quota

A cs-python function writes to a scratch directory, which is its working directory and its `/tmp`. Nothing held it to a size: it was a directory on the disk of the invoker, which a function could fill at once, or a little with every invocation of an interpreter that a function process kept. A new setting of the invoker bounds it: `cs_invoker_pool.limits.python_scratch_mb`, how many megabytes the scratch directory of one interpreter may hold besides the files of its bundle. The default is `64`. A missing value or `0` means the default, a value below `0` or above `65536` fails the load of the file, and a file without the setting loads as before. Nothing stored changes. [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) describes the limit.

What changes for an installation:

1. **With `isolation.python: namespaces` on Linux, the default, the scratch directory moves from disk to memory.** It is now a tmpfs of each interpreter, which holds a copy of the files of the bundle and what the function writes, up to the quota. Add it to the memory of every process with the `invoker` role: for each cs-python function that runs, and each one a kept process keeps, up to `python_scratch_mb` plus the files of its bundle, at most `(workers.max_inflight + isolation.keep) * (python_scratch_mb + largest bundle)`. That memory is not part of the function's `memory_mb`; the bound and how to lower it are in [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function). The temporary directory of the invoker now holds only the files of the bundles, so a volume or an ephemeral-storage limit that was sized for what functions wrote can shrink.
2. **The pod needs nothing new.** The tmpfs is mounted in the namespaces the invoker creates already, with the system call that mounts the root of the interpreter, so a pod where cs-python runs isolated today runs it so after the upgrade; `/readyz` and `cs_python_isolation_available` say so as before. Only an AppArmor profile of your own that names each mount of the sandbox, instead of allowing `mount`, needs one rule more: a tmpfs on the `/work` of the interpreter's root, `nosuid`, `nodev` and `noexec`.
3. **Check the functions that write much.** A function that writes more than the quota to its working directory or `/tmp` now fails at the write, with `OSError` (`ENOSPC`), and so does one that kept more than that from one invocation to the next. Raise `python_scratch_mb` for the invoker, since a version cannot ask for more, or have the function remove what it is done with.
4. **Without namespaces** — `isolation.python: none`, and every system other than Linux, such as macOS — the scratch directory stays on disk, and one invocation may still write what the disk takes. A function process now measures the directory after each answer, and replaces an interpreter that left more than the quota there: its directory is removed, and the next invocation starts an interpreter again, with an empty `/tmp` and a fresh import. For a function with many files in its bundle the measure takes milliseconds, after each answer.
5. **No file a cs-python function writes grows beyond the quota**, or beyond the version's `memory_mb` when that is less; it was `memory_mb` alone. The write fails with `OSError` (`EFBIG`), also under `cs fn test`, whose quota is the default.

There is no setting that brings the unbounded directory back. A large `python_scratch_mb` comes closest, with its memory. The previous release ignores the setting, and nothing stored depends on it.

## cs-python functions are handlers

Sous is not in production yet, so this change to cs-python lands without a deprecation window. A cs-python function was a script: `function.py` read `{"event", "ctx"}` from standard input and printed its response on the last line of standard output, so a `print` left at the end could break it, and it had no host calls but the builtin `cs_log`. It is now `handler(event, ctx)`, a function at the top level of `function.py`, and the runtime talks to it over a bridge of its own ([Creating Functions: Python](Creating-Functions-Python#handler-contract)):

- **What the handler returns is the response**, by the rule of every runtime; what the function prints, on standard output or standard error, is its log, at `info` and `error`.
- **The module `cs` has the host calls of cs-js**: `cs.log`, `cs.kv` (`get`, `set`, `delete`, `incr`, `set_if`), `cs.codeq.publish`, `cs.http.fetch`, `cs.env` and `cs.cadence.heartbeat`, checked against the manifest's `capabilities` as for cs-js, and `cs.CsError` for a failure the function chooses. A manifest whose `capabilities` a cs-python function did not need before, because nothing checked them, now holds it to them.
- **A script no longer runs.** One without a handler fails with `Exception` and the message `function.py defines no handler`; one that reads standard input fails at the read with a message that says the request is the arguments of the handler. `cs_log` is gone.
- **A caller that goes away fails the invocation with `Canceled`**, as in cs-js; it was `Exception`. `ResponseDecodeError` now means an interpreter that broke its bridge.

To move a function, put the body of its script in `def handler(event, ctx):`, take the event and the ctx from the arguments instead of `json.load(sys.stdin)`, return the dict it printed instead of printing it, and replace `cs_log(level, message)` with `cs.log.info(message)`, `cs.log.warn(message)` or `cs.log.error(message)`; then publish a new version and move its aliases. Versions published before keep their code, and fail until they are replaced. `cs fn init --runtime python` writes the new shape, with `cs.pyi` for an editor.
## Durations in seconds

The histograms of durations are in seconds, with buckets down to a quarter of a millisecond (see [Durations](Operators-Observability#durations)), and so are the two gauges of the invoker's lag. Their names say so:

| Before | Now |
| --- | --- |
| `cs_invocation_duration_ms` | `cs_invocation_duration_seconds` |
| `cs_api_request_duration_ms` | `cs_api_request_duration_seconds` |
| `cs_invoker_queue_lag_ms{topic}` | `cs_invoker_queue_lag_seconds{topic}` |
| `cs_invoker_activation_lag_ms` | `cs_invoker_activation_lag_seconds` |

A query of a bucket changes its bound with the unit: `le="3000"` becomes `le="3"`. So does a threshold on a lag: `cs_invoker_queue_lag_ms > 5000` becomes `cs_invoker_queue_lag_seconds > 5`. The lag gauges now keep fractions of a second, where they were whole milliseconds. The execution dashboard (version 3.0.0) reads the new names.

New series: `cs_invocation_stage_seconds{stage}`, `cs_cache_hits_total{cache}` and `cs_cache_misses_total{cache}`. New settings: `server.metrics.function_labels` and `server.tracing`, off by default; with tracing on, the envelopes of the platform's codeQ messages carry an optional `trace` field, which consumers of an earlier version ignore.

`cs_invocations_total` and `cs_invocation_duration_seconds` no longer carry `namespace` and `function` unless `server.metrics.function_labels: true` says so: their series grew with the functions of the installation (see [Cardinality](Operators-Observability#cardinality)). A query that groups or filters by `function` needs the setting. The rules in `deploy/observability/alerts.rules.yaml` and `slo.yaml`, and both dashboards (version 2.0.0), read the new names; load them again. Recording rules or alerts of your own that read the old names find no series after the upgrade.

## Every list pages with a cursor

The control plane lists functions, namespaces, versions, aliases, schedules and activations, reads one version, alias or schedule, and deletes an alias. Every list takes `limit` (1 to 500, 100 by default) and `cursor`, and answers `{"items": [...], "next_cursor": "..."}`; see [REST API](Developers-REST-API#32-pagination-model). Two answers change shape, and so does the audit history:

- **`GET .../functions/{name}/aliases`** answered `{"aliases": [...]}`. It answers a page, sorted by name, and a function that does not exist, or whose delete has started, is `404 CS_NOT_FOUND`.
- **`GET /v1/tenants/{tenant}/audit`** answered `{"events": [...]}`, the latest `limit` matches oldest first, and left out the events between `since` and them. It answers a page, newest first, whose cursor reaches every event the history keeps. `plugins.audit.history_limit` now bounds how many stored events one page looks at, not which events can be read. A stored event that cannot be decoded is left out instead of failing the request.
- **A bad `limit`, `since` or `cursor` is `400 CS_VALIDATION_FAILED`.** The audit history used to ignore an invalid `since` or `limit`.

The new actions `cs:function:alias:delete` and `cs:schedule:read` guard the delete of an alias and the reads of schedules. Add them to the `defaultScopes` of the `sous` client in Tikti for the people who need them ([Tikti IAM](Enabled-Services-Tikti-IAM#api-keys-for-the-cli)); `role:admin` grants them already.

What is stored stays as it is, but the lists need rows that earlier releases did not write:

1. Functions created by an earlier release are not listed until their create is repeated: `POST .../functions` with the same name, runtime, entry and handler answers 200 and lists the function. A script that creates every function of a project, as a deploy does, lists them all.
2. Activations recorded by an earlier release are not listed. They expire after `cs_control.limits.activation_ttl_seconds`, and the list is complete from then on.

## The error model, idempotency and key revocation of API v1

Sous is not in production yet, so these changes to the API v1 land without a deprecation window. Nothing changes in storage: stored records keep their format, and keys and versions stored before keep working. What clients see:

- **A record that holds the place of another is `409 CS_ALREADY_EXISTS`.** Creating a function of an existing name with another runtime, entry or handler, or while its delete has not finished, and a subscription to a topic another one consumes, answered `409 CS_IDEMPOTENCY_CONFLICT`. `CS_IDEMPOTENCY_CONFLICT` is now for an `Idempotency-Key` used with another request or in progress, and for a draft published before with other code or configuration. Clients that branched on it for an existing record branch on `CS_ALREADY_EXISTS`.
- **A function that does not end by its deadline is `504 CS_RUNTIME_TIMEOUT`** at the gateway, which answered `500 CS_RUNTIME_TIMEOUT`, and on a synchronous `:invoke` of the control plane, which answered `200` with `status: timeout`. The message names the activation.
- **A delete of a function or a schedule answers `204 No Content`**, without the body `{"status": "deleted"}`. `cs schedule delete` prints an empty line.
- **A JSON body of the control plane larger than 32 MiB is `413 CS_BODY_TOO_LARGE`**; it was cut and refused as `400 CS_VALIDATION_FAILED`. An invalid request names the fields at fault in the new `details` of the error envelope.
- **A path that no route has is `404 CS_NOT_FOUND`, and a method a path does not serve `405 CS_METHOD_NOT_ALLOWED`**, in the error envelope, on both roles, instead of a text answer.
- **A publish repeated with a consumed draft answers `200` with the version it made**, instead of `400 CS_VALIDATION_FAILED` ("draft already consumed").
- **Every `POST` and `PUT` of the control plane takes an `Idempotency-Key`**, but the rotation of a signing key. Requests without one behave as before.
- **`GET /v1/info`**, without a token, tells the release, the API version, the limits and the features.
- **A signing key can be revoked**, with `POST /v1/tenants/{tenant}/signing-keys/{kid}:revoke` and the new action `cs:tenant:signing-key:revoke`; grant it to the administrators of a tenant. The versions a revoked key signed stop running. See [Security](Operators-Security#revoking-a-signing-key).

## Functions in processes of their own, with memory and processor-time limits

The invoker runs every function in a process of its own unless the configuration says otherwise. The process is `cs-server` started again by the invoker, and it runs one version of one function of one tenant. The memory of a version (`memory_mb`, from the manifest's `limits.memoryMb`) is now a limit, functions have a limit of processor time, a cs-js function may nest at most 10,000 calls, and the values of a version's secrets are replaced by `[redacted]` in activation logs and errors. Stored functions, versions, activations and the rest are kept as they are. [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function) describes the limits; [Security](Operators-Security#a-process-for-each-function) describes what the process isolates and what it does not.

1. Install nothing. The function processes are the server's own program, started from the path of the running `cs-server`, as children of the invoker in the same machine or container. The server image needs no change. A configuration file without `cs_invoker_pool.isolation` runs functions in processes of their own (on Windows, where that is not available, inside the invoker). To keep functions inside the invoker, as before, set `cs_invoker_pool.isolation.mode: none`.
2. Size the memory of every process with the `invoker` role. Each running function holds a process, with up to its version's `memory_mb`, and `isolation.spare` (default 4) and `isolation.keep` (default 32) add processes that wait. Lower `workers.max_inflight` or raise the memory limit of the container until the bound in [Capacity and Limits](Operators-Capacity-and-Limits#sizing-with-a-process-per-running-function) fits. The example configuration and the Helm chart keep `max_inflight: 2048`, which is a number of places, not an amount of memory.
3. Check the `memory_mb` of the versions in use. It used to be stored and not enforced, and the publish of the CLI gave a version 64 MB unless `--memory-mb` said otherwise; it now leaves the limit to the manifest unless the flag is given. A cs-js or cs-wasm function that needs more now fails with `MemoryLimitExceeded`, and so does a cs-python function on Linux. A version's limit cannot be changed: tenants whose functions need more publish a new version with a larger `memoryMb` and move their aliases to it.
4. Leave `SOUS_FUNCTION_PROCESS` unset in every environment. The invoker sets it for the processes it starts; a `cs-server` started with it does not become a server.
5. Review `cs_invoker_pool.retry.retryable_errors`. Queued work that fails with one of the new error types is repeated only if the list names it, or names `CS_RUNTIME_EXCEPTION`, which covers every failure with status `error`.
6. Update monitoring. `cs_invoker_function_processes_total{start}` and `cs_invoker_functions_stopped_total{reason}` are new, and the bundled dashboards do not show them; see [Observability](Operators-Observability#invocations) and runbooks 12 and 13 in [Runbooks](Operators-Runbooks). Alerts or clients that read `CS_RUNTIME_EXCEPTION` as "the function timed out" now get `CS_RUNTIME_TIMEOUT` for that.

Going back is a matter of configuration: set `cs_invoker_pool.isolation.mode: none` and restart the invokers. Functions then run inside the invoker as before, and a cs-js function has no memory limit again. The other parts of this change do not depend on the mode and stay: the memory limit of cs-wasm, the limits of cs-python, the call depth of cs-js, the redaction of secrets and the codes of the gateway. To go back to the previous release, deploy its image; it ignores the `isolation` block, and nothing stored has changed.

What changes for users:

- **A function is held to its memory.** A function that holds more than its version's `memory_mb` fails with status `error` and error type `MemoryLimitExceeded`, and the HTTP gateway answers `500 CS_RUNTIME_MEMORY_LIMIT`. The limit applies to cs-js in a function process, to the linear memory of cs-wasm in both modes, and to cs-python on Linux. A cs-wasm module or a cs-python function that handles the refusal of memory goes on.
- **A function is held to its processor time.** A function process, and the Python interpreter of a cs-python function, have a limit of processor time derived from the timeout. A function that passes it fails with `CPULimitExceeded`; in practice this is a cs-python function that keeps several threads busy.
- **Deep recursion fails in cs-js.** A cs-js function that nests more than 10,000 calls fails with `StackOverflow`, which a `try`/`catch` in the function does not catch. Such a function used to grow the stack of the invoker until the invoker died.
- **A function whose process ends fails alone.** When the process of a function ends without an answer for another reason, the invocation fails with `RuntimeCrashed`, and the invoker and the other functions go on.
- **cs-python functions cannot lift their limits.** `resource.setrlimit` and `resource.prlimit` are refused with `CS_RUNTIME_CAPABILITY_DENIED`.
- **The gateway tells timeouts and memory failures apart.** A failed function is answered `500 CS_RUNTIME_TIMEOUT` when it timed out, `500 CS_RUNTIME_MEMORY_LIMIT` when it passed its memory limit, and `500 CS_RUNTIME_EXCEPTION` otherwise. All three used to be `CS_RUNTIME_EXCEPTION`. A synchronous `:invoke` call through the control plane still answers `200` with the status and the error.
- **Secrets are redacted.** The values of a version's secrets appear as `[redacted]` in the activation's log lines and in the message and stack of its error. The result a function returns is not touched.
- **State still does not survive.** An invocation may run in a process that ran the same version before, but every invocation starts with a fresh interpreter: nothing a function left in global variables is there for the next.
- **A call takes a little longer.** Handing the invocation to a process and reading the outcome back adds to every call; the measurements of both modes are in [Capacity and Limits](Operators-Capacity-and-Limits#latency-of-a-synchronous-call).

## One server binary, direct invocation and schedules on codeQ

The five server binaries (`cs-control`, `cs-http-gateway`, `cs-invoker-pool`, `cs-scheduler`, `cs-cadence-poller`) are replaced by one, `cs-server`, whose `--roles` flag chooses what a process does. A call whose caller waits no longer goes through codeQ: the role that takes it hands it straight to an invoker. Schedules are no longer fired by a scheduler of Sous: codeQ's cron produces their ticks, and the invoker runs them. Stored functions, versions, aliases, schedules and bindings are kept as they are.

1. Replace the five binaries or Deployments by `cs-server`. Started as `cs-server --config <file>`, one process is a whole installation: control plane, HTTP gateway and invoker. To keep running the functions apart from the APIs, start one kind of process with `--roles invoker` and another with `--roles control,gateway` (and one with `--roles cadence` if the installation uses Cadence), all with the same configuration, and set `cs_invoker_pool.url` in it to where the invoker processes are reached, for example `http://cs-invoker-pool:8082` or the address of a load balancer in front of several. A process without the `invoker` role refuses to start without it. The ports are the same as before. The container image contains only `/app/cs-server`, and the `SOUS_COMPONENT` build argument is gone: the roles of a container are its arguments. The Helm chart keeps its Deployment names and does all of this, with `cs_invoker_pool.url` set in its values. See [Deployment: Kubernetes](Operators-Deployment-Kubernetes) and [Configuration Reference](Operators-Configuration-Reference#command-line).
2. Let the other processes reach the invoker's port (8082 by default). They send it the calls whose callers wait, on `POST /internal/v1/invoke`, and show a Tikti token of the installation's codeQ key, so every process must read the same `plugins.messaging.codeq.credential`. No new secret or setting is needed.
3. Give the installation's codeQ key the scope `codeq:admin`, besides `codeq:claim`, `codeq:heartbeat`, `codeq:nack`, `codeq:abandon` and `codeq:result`. codeQ v0.5 lets only administrators of a tenant manage its schedules; on codeQ v0.6 the scope `codeq:schedules:manage` is enough, as the note [above](#codeq-v06-a-key-for-schedules-alone-and-waiting-for-room-without-deliveries) says. With Tikti, that means a key of a client whose scopes include `codeq:admin`; store the key where `plugins.messaging.codeq.credential`, `credential_file` or `CS_CODEQ_CREDENTIAL` takes it from. Tenants' own codeQ keys do not need the scope. Without it, creating a schedule fails with `503 CS_CODEQ_UNAVAILABLE` and a message that names the scope, and the existing schedules are not registered.
4. Drain `cs.invoke` before the upgrade. Stop the old gateway, control plane, scheduler and Cadence poller, and let the old invoker empty the topic. The new invoker drops a queued invocation whose caller waited (an HTTP request, a synchronous API call, a Cadence activity): it answers the message as failed and runs nothing, because such invocations are no longer queued and their callers gave up long ago. Queued invocations that nobody waited for still run.
5. Remove the `cs-scheduler` Deployment, its Service and whatever probes or scrapes port 8083; nothing listens there any more. Stop the old scheduler before the new version starts: an old scheduler that still runs fires every schedule a second time. The settings under `cs_scheduler` (`tick_ms`, `max_catchup_ticks`, `leader_election`) are ignored, and a file that has them still loads.
6. Do nothing about the existing schedules. Once a minute the control plane compares the schedules on record with the rules on codeQ, so every existing schedule is registered on codeQ within a minute of the first start of the new control plane. `cs_schedule_ticks_total` on the invoker shows the ticks arriving.
7. Check `cs_invoker_pool.retry.max_attempts`. The value is validated when the file is loaded, and the server does not start with more than `10`.
8. Update the Prometheus scrape configuration. `/metrics` now serves real measurements, and a process serves the same set on every port it listens on: scrape each process once, on one port, or everything is counted twice. Remove the scheduler's target, and import both dashboards again (version 1.1.0): the control-plane one reads `cs_schedule_ticks_total`, and the execution one shows the invoker's load by tenant. See [Observability](Operators-Observability#metrics).

The local stack needs `make stack-reset` once, because its codeQ key was created without `codeq:admin`. After it, one command starts Sous: `./bin/cs-server --config .stack/run/sous.yaml`.

Going back to the version before this change takes more than the previous image. The rules that the control plane registered stay on codeQ and keep producing ticks on `cs.schedule`, which the older version does not consume, so they pile up on the queue. Remove the rules through codeQ's schedules API (`/v1/codeq/admin/schedules`; their names start with `cs-`) with the installation's codeQ credential, then start the old scheduler again. This way back has not been tested.

What changes for users:

- **A call at the tenant's limit is refused, not held.** A caller that waits gets `429 CS_TENANT_INFLIGHT_LIMIT` at once when its tenant runs as many functions as it may, and `429 CS_CONCURRENCY_LIMIT` when the invoker itself is full. Both carry `Retry-After: 1`; nothing ran, so the client may repeat the request. Such a call used to wait on the queue until its deadline. Only a function's own `max_concurrency` still makes callers wait in line, until the deadline of their invocation, and then answers `429 CS_CONCURRENCY_LIMIT`. When no invoker can be reached the answer is `503 CS_INVOKER_UNAVAILABLE`. `CS_CODEQ_CORRELATION_TIMEOUT` is no longer returned.
- **A function stops when its caller goes away.** When the client of a synchronous call disconnects, the function is interrupted; `cs-js` records the activation with status `error` and error type `Canceled`. A gateway request with an `Idempotency-Key` is the exception and runs to its end, so that the repeated request gets its answer.
- **The activation of a synchronous call is written once.** It can be read, with its logs, as soon as the caller has its answer, and there is no `running` record of it while the function runs. If the write fails, the caller gets the storage error and not the function's answer.
- **`tick_seq` is gone.** The trigger source of a scheduled invocation carries `schedule_name` and `tick_id`. Functions that used `tick_seq` to tell ticks apart use `tick_id`.
- **Schedules behave as codeQ's cron does.** The first tick of a new schedule comes at its first slot, not at creation. Slots missed while codeQ was down are not made up for one by one, so `max_catchup_ticks` has no successor; ticks produced while Sous was down wait on the queue and run when it is back. `overlap_policy: skip` is decided when a tick is taken. A cron expression that codeQ refuses, such as one with `7` for Sunday (use `0`), is a `400 CS_VALIDATION_FAILED` when the schedule is created.
- **Retries run the function again, and every attempt is an activation.** The policy in `cs_invoker_pool.retry` applies to asynchronous API calls, ticks of schedules and messages of subscriptions. A failed attempt returns the message to codeQ for the wait of the policy. The first attempt has the activation ID the caller was given; later ones have IDs derived from it, are listed as its children in `GET /v1/tenants/{tenant}/activations/{id}/tree`, and carry `trigger.source.attempt` and `trigger.source.retry_of`. Callers that wait, Cadence activities included, are never retried by Sous. See [Retries and dead letters](Managing-Functions-Retries).
- **The result of a subscription's task is the function's outcome.** The function bound to a topic is the worker of that topic. Whoever created the codeQ task reads, as its result, an object with `activation_id`, `request_id`, `status`, `duration_ms`, `result` and `error`; a task whose function failed for good is answered as failed, and a message the binding's filter rejects is answered `{"skipped":"filter"}`. See [codeQ Topics](Event-Sources-codeQ-Topics).
- **Functions see where an invocation came from.** `ctx.trigger.source` is an object next to `ctx.trigger.type`, in every runtime: for example `schedule_name` and `tick_id` for a schedule, `binding`, `topic`, `envelope_id` and `delivery` for a subscription, `path` for HTTP, and `attempt` for queued work.
- **The scheduler's metrics are gone.** `cs_scheduler_ticks_total` and `cs_scheduler_publish_errors_total` no longer exist. `cs_schedule_ticks_total{outcome}` counts ticks as `ran`, `retry`, `failed` or `skipped`.

## CefasDB replaces KVRocks

Sous no longer uses KVRocks. Its state is in [CefasDB](Enabled-Services-CefasDB), and the same credential mechanism that opens codeQ opens the database.

**Nothing is carried over.** There is no tool that copies a KVRocks installation, so plan the upgrade as a new installation:

1. Set up CefasDB and its credential.
2. Start the new Sous next to the old one, with its own platform tenant in codeQ, and publish every function again from its source.
3. Create aliases, schedules, bindings, egress policies and signing keys again. Functions that keep data with `cs.kv` have to write it again.
4. Move the traffic, and stop the old installation.

**Configuration.** Replace `plugins.persistence.kvrocks` and the top-level `kvrocks:` block with `plugins.persistence.cefasdb`. The driver `kvrocks` is refused at start. `CS_KVROCKS_ADDR` and `CS_KVROCKS_PASSWORD` are gone; `CS_CEFASDB_ADDR` and `CS_CEFASDB_CREDENTIAL` take their place.

**Error codes.** `CS_KVROCKS_UNAVAILABLE`, `CS_KVROCKS_READ_FAILED`, `CS_KVROCKS_WRITE_FAILED` and `CS_KVROCKS_CAS_FAILED` are now `CS_STORAGE_UNAVAILABLE`, `CS_STORAGE_READ_FAILED`, `CS_STORAGE_WRITE_FAILED` and `CS_STORAGE_CAS_FAILED`. HTTP statuses are the same.

**Publishing.** A publish that fails halfway can be repeated with the same draft and finishes under the same version number. Repeating it with other code or configuration answers `409 CS_IDEMPOTENCY_CONFLICT`. A number whose publish is abandoned is skipped, so versions can have gaps.

**Idempotency keys.** The gateway keeps the answers to requests with an `Idempotency-Key` in the database. They used to be in the memory of one gateway, so a repeated request was recognized only by the replica that answered the first one, and only until it restarted.

**Limits.** `max_result_bytes` can be at most 512 KiB and `max_log_bytes` at most 3 MiB. The server refuses to start above that.

## Records and upgrades

Records are JSON documents. A release that adds an optional field writes it with the next change of the record, and readers ignore fields they do not know. Release notes say when a change needs more than that.

## Tenant isolation hardening

One release closes several ways a function could reach outside its own tenant. The fixes change observable behaviour, so an operator upgrading an existing installation must check each item below. None of them is behind a flag: the previous behaviour was the defect.

**Function KV is stored per tenant.** Each tenant has its own key space for `cs.kv`. Before, the key went to the store verbatim, so two tenants using the same prefix shared data and a function could address platform records. `cs.kv.get` on a key that does not exist now returns `null` on the server, as it always did under `cs fn test`; it used to throw.

**The `cs.` topic namespace is reserved.** A manifest that lists a `publishTopics` entry starting with `cs.` is rejected, and `cs.codeq.publish` refuses such a topic at run time even when the manifest uses a wildcard. The invoker also refuses the invoke and dead-letter topics configured under `plugins.messaging.codeq.topics`, whatever their names. The envelope tenant of a published message is the invoking tenant; a `tenant` field in the payload no longer overrides it.

**Functions no longer receive the caller's access token.** The gateway used to copy the `Authorization` header into `event.headers`, so the author of a function could act as anyone who called it. The header now stays in the gateway. A function that needs to know its caller reads `ctx.principal`; one that calls another service uses its own credential from a secret.

**Stored answers need the same authorization as the function.** For a request with an `Idempotency-Key`, the gateway used to look for a stored answer before it checked whether the caller may invoke the function. A caller of another tenant who knew the key and the body got the answer, and could also claim keys in the tenant's name. Callers are now authorized first, also before a request counts against the tenant's rate limit. Keys belong to the caller who sent them, and the method, the path and the query are part of the request that a key identifies: reusing a key with another one of these answers `409 CS_IDEMPOTENCY_CONFLICT`.

**Secrets resolve inside the tenant subtree.** The Vault driver reads `{kv_mount}/data/sous/{tenant}/{path}` and the memory driver reads the seed key `{tenant}/{path}`. Secrets stored at other paths must be moved or re-seeded. See [Vault Secrets](Enabled-Services-Vault-Secrets).

**A principal without a tenant is refused.** The control plane and the gateway used to skip the tenant check when the identity provider returned no tenant, which let such a token act on every tenant. They now answer `403 CS_AUTHZ_RESOURCE_MISMATCH`. Make sure the identity provider returns a tenant for every caller.

**Outbound HTTP is checked on the connection.** `cs.http.fetch` now refuses link-local addresses (including the cloud metadata endpoint), carrier-grade NAT and reserved ranges in addition to loopback and private ranges, checks the address at connection time rather than only before resolving, applies the allowlist to every redirect target, follows at most five redirects, ignores `HTTP_PROXY`-style environment proxies and fails a response body larger than 16 MiB. The cs-wasm runtime applies the tenant egress policy too.

**An unreadable egress policy denies all egress.** A tenant policy that exists but cannot be read or compiled used to be treated as "no policy". It now blocks outbound calls for that activation until the policy is readable again.

**Bundle file paths must stay inside the bundle.** Absolute paths, `.`/`..` segments and backslashes are rejected when a bundle is built and when it is unpacked.

## The CLI follows the services of the SDK

`cs` is now a shell over the Go SDK, on cobra, with a command for each service of the SDK. Scripts that call it change as follows:

| Before | Now |
| --- | --- |
| `cs fn draft upload <name> --path <dir>`, then `cs fn publish <name> --draft <id>` | `cs publish <name> <dir>`, or `cs fn deploy <dir>`, which also creates the function |
| `cs fn invoke <ref> --mode async` | `cs invoke <ref> --async`, with `--wait` to wait for the activation |
| `cs fn logs --activation <id>` | `cs logs <id>`, with `--follow` that ends when the activation does |
| `cs fn alias set <name> <alias> --version <n>` | `cs alias set <name> <alias> <n>` |
| `cs fn test --path <dir>` | `cs fn test <dir>` |
| `cs schedule create <name> --fn <ref> --every 30` | `cs schedule create <name> --function <ref> --every 30s` |
| `cs cadence worker create` | `cs worker create`; the old name stays |
| `cs http invoke <path>` | the command of the route, or `curl` with `cs auth token`; `cs http` now sends a request to a function through the gateway |
| `--format json`, `--json`, `cs help -o json` | `-o json` on every command; `cs <command> --help` and [Reference: CLI](Reference-CLI) describe the commands |

The exit statuses keep their meaning, with one change: an answer of the API with a `4xx` status now exits `1`, as a request the API refused, and `2` is kept for what may work if repeated: a `5xx`, a `429` and no answer.

The session of `code-sous/auth.json` becomes the profile `default`, in `sous/config.json` and `sous/credentials.json` of the same configuration directory, the first time the new `cs` runs, and the old file is removed. `cs fn test` no longer gives a function an in-memory `cs.kv` and a `cs.codeq` that sends nothing: a call to either, or to `cs.http`, fails and says so, unless `--stack` gives the run the real services of a stack.

## The CLI logs in with a Tikti API key

`cs auth login` used to store whatever token it was given and check nothing. It now takes a Tikti API key of the tenant, asks the control plane where Tikti is and whether it accepts the token, and renews the token while the key is valid. See [Developers: CLI](Developers-CLI#logging-in).

1. In Tikti, give each tenant a `sous` client that accepts API keys, and create a key for every person or job that uses the CLI, as described in [Tikti IAM](Enabled-Services-Tikti-IAM#api-keys-for-the-cli). A `sous` client created by `tikti-bootstrap` does not accept API keys and cannot be changed.
2. Make sure `plugins.authn.tikti.issuer_url` is an address that the users of the CLI reach: the control plane now hands it to them.
3. Log each CLI in again with `cs auth login --credential-file <file>`.

What changes for users and scripts:

- **`--token` and `CS_TOKEN` still log in**, with a token issued elsewhere, but the token is now checked against the control plane, so a login without a running control plane fails. `--tenant` is optional and only checks the tenant of the token.
- **`cs auth whoami` prints other lines**, read from the control plane: `subject:`, `tenant:`, `api_url:`, `login:` and `roles:`. Scripts that parsed `tenant=... api_url=... token_prefix=...` need the new form.
- **Flags are accepted after the name** in every command. They used to be ignored there without a word, so a script with `cs fn create <name> --namespace <ns>` acted on the `default` namespace and now acts on `<ns>`.
- **A session stored by an earlier version keeps working** until its token expires.

The local stack needs `make stack-reset` once, for the reason in step 1.

## codeQ replaces the Kafka transport

Sous no longer speaks the Kafka protocol. Asynchronous work runs on codeQ over HTTP, authenticated by Tikti. There is no compatibility mode, and messages still on Kafka are not carried over, so drain `cs.invoke` before the upgrade.

1. Install codeQ and create the credentials as described in [Enabled Services: codeQ](Enabled-Services-codeQ).
2. Replace the settings. Removed: `brokers`, `producer_token`, `worker_token`, `topics.results` and `topics.dlq_results` under `plugins.messaging.codeq`, the top-level `codeq:` block, and the variables `CS_CODEQ_BROKERS`, `CS_CODEQ_PRODUCER_TOKEN` and `CS_CODEQ_WORKER_TOKEN`. Required: `base_url` and `credential` or `credential_file`. With the Helm chart, create the Secret named in `codeqCredentialSecret`.
3. Store a codeQ credential for every tenant whose functions publish messages or that has subscriptions. Without it those calls fail with `CS_CODEQ_NOT_CONNECTED`.

What changes for tenants:

- **A topic belongs to its tenant.** Messages used to share one broker, and a subscription received every message of its topic, whoever published it. Now a function publishes to its own tenant's queue and a subscription reads only that queue.
- **Subscriptions to `cs.` topics are refused.** Existing ones stop consuming. Delete them.
- **A topic has one subscription per tenant.** Creating a second one is refused. Existing duplicates split the messages between them, so delete all but one.
- **`group_id` is gone** from the subscription API. A request that sends it is refused.
- **Nothing else can write to `cs.invoke`.** Services that produced invocations directly must publish to a tenant topic with a subscription, or call the invoke API.

Anything that read results from `cs.results` has to read the activation from the API instead.

## codeQ message schema

Message envelopes carry a `schema` field, `cs.envelope.v1`. The schema is additive: fields can appear, never disappear within a major.

Two patterns coexist during a rollout:

- **Old producer / new consumer.** The new consumer tolerates the old shape because every field added in the newer release is optional. Operators upgrade consumers (the processes with the `invoker` role) before producers (the processes with the `control` role, which queue the asynchronous API calls).
- **New producer / old consumer.** The old consumer ignores unknown fields. Operators who must run a new producer against an old consumer (an unsupported configuration in production, but inevitable during a partial rollback) verify that no required field was added; release notes flag the rare cases where a new producer cannot talk to the previous minor's consumer.

Two messages of different schema versions can sit on the same codeQ topic during the rollout window. The platform never relies on a global flag-day cutover; consumers handle the version difference transparently. See [codeQ Topics](Event-Sources-codeQ-Topics) for the envelope shape.

The same order applies to the calls that do not use the queue. When the invoker runs in a process of its own, the other roles send it an `InvocationRequest` as JSON and read an `InvocationResult` back, so the invoker processes are upgraded first there as well.

## Manifest and trigger schemas

Function manifests carry a `schema` string. The only one accepted is `cs.function.script.v1`; it is fixed in the code (`Manifest.Validate` in `internal/domain/manifest.go`), not listed in the configuration. A manifest with another schema is refused at publish time with `400 CS_VALIDATION_MANIFEST_INVALID`, and a stored bundle whose manifest is refused at invoke time fails its activation with error type `ManifestError` and the same code. A future schema needs a release whose code accepts it.

The trigger of an invocation has no schema version of its own. The most recent additive change to it introduced the `sampling` block (E7.02). A trigger without `sampling` takes the sampling policy of its version, and a version without one records every activation, as `mode: always`; a policy flows through the per-mode `Decider`. The manifest and the configuration of a version gained an optional `sampling` the same way: versions published before have none and keep every activation, and their signatures still verify, since the canonical form names `sampling` only when a version has one. Asynchronous API calls are kept in full whatever a policy says, as calls with an `Idempotency-Key`, Cadence activities and queued work that may be retried are.

## Rollback rules

Sous separates reversible operations from irreversible ones explicitly.

**Always reversible.**

- **Alias updates.** `PUT /v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}` swaps the version an alias points at atomically. A rollback is a second `PUT` against the previous version. Old versions are immutable and remain executable.
- **Deployment image rollback.** Operators pin the previous image digest in `deploy/helm/code-sous/values.yaml` and re-apply. This does not work across the change from KVRocks to CefasDB, and across the change to one server binary it leaves the schedules' rules on codeQ; see the end of the steps of that change.
- **Configuration rollback.** A YAML change rolls back by reverting the ConfigMap and restarting the affected deployment. No persisted state remembers the previous configuration.
- **Schedule and binding changes.** Schedules and worker bindings change only through their create and delete calls; each is a control-plane mutation, and the audit history says who made it.

**Irreversible (or hard to reverse).**

- **Signing-key rotation.** Rotating a tenant's signing key invalidates every signature produced by the old private key. Old signed versions verify against the new key only if it happens to produce them (a freshly generated keypair never does). Operators re-publish affected versions under the new key; the previous key cannot be recovered.
- **Function deletion.** A deleted function cannot be created again under its name. Its versions and bundles stay in the database.
- **DLQ drain.** Envelopes drained from a DLQ topic without acknowledgement are gone. Operators that need a re-attempt copy the envelopes off the DLQ before draining.

A rollback that crosses a major release is unsupported. Operators that need to roll back across a major restore from a backup taken before the major upgrade ran.

## Pre-release testing

Every release passes through three gates before it cuts.

The **parity harness** under `internal/runtime/parity/` runs the fixtures in `test/parity/fixtures/` against every registered runtime for which a fixture carries code, and checks that each produces the expected outcome. The five fixtures (`simple-echo`, `kv-roundtrip`, `log-emission`, `capability-denied`, `timeout`) carry code for `cs-js` only, so the `cs-python` and `cs-wasm` cells are skipped: the harness does not compare the runtimes with each other today. It does not cover `cs.codeq.publish`, `cs.http.fetch` or `cs.env.get`.

The **contract tests** (introduced by E1.01) pin the wire shape of every cross-service exchange: REST API request/response pairs, codeQ envelopes.

The **stack tests** run the real `cs-server` against a real Tikti, CefasDB and codeQ. They publish, invoke, promote and roll back a function, kill every service in between, and check that nothing stored or queued is lost. They also run the roles in separate processes (a `429` at once at the limits, a client that hangs up, a `503` without an invoker), a function that fails once and succeeds on its retry, a codeQ task of another producer that is answered with the function's result, a schedule that ticks across a restart, and functions at their memory and call-depth limits that fail alone while other functions answer (the call depth also with functions inside the invoker). The storage driver is tested the same way, with the database killed while it writes. `make test-stack-long` adds the two tests that take minutes: a function that runs for 400 seconds and must run once, and a schedule that ticks every minute for ten minutes with a restart in the middle.

Operators preparing a custom build run the three suites in CI before any cluster picks up the new image:

```bash
go test ./internal/runtime/parity/...
go test ./internal/domain/... ./api/...
make stack-up && make test-stack
```

A clean run is a necessary condition for a deploy, not a sufficient one — the burn-rate alerts in production are the ultimate gate.

## Cross-references

- [Operators Configuration Reference](Operators-Configuration-Reference) — the YAML knobs whose defaults change between releases.
- [Operators Runbooks](Operators-Runbooks) — rollback procedures keyed off symptoms.
- [Operators Observability](Operators-Observability) — the signals that confirm a rollout did not regress an SLO.
- [Signing and SBOM](Managing-Functions-Signing-and-SBOM) — the canonical payload and key lifecycle behind irreversible key rotation.
- [codeQ Topics](Event-Sources-codeQ-Topics) — the envelope and its schema.
- `internal/runtime/parity/` — the parity harness.
