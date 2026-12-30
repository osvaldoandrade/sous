# Operators: Local Stack

The local stack is what Sous runs against on a developer's machine: Tikti (identity), CefasDB (database) and codeQ (queue), built from what `hack/stack/versions.env` pins: a release of Tikti and of CefasDB, and for codeQ the version whose Go clients Sous is built with, the one in `go.mod`. There are two ways to run it, and they use the same ports, so only one runs at a time unless one of them is given other ports:

- **As processes**, with `make stack-up`. Nothing here needs a container runtime. The Sous server (`cs-server`) is not part of this stack: it runs as a host process built from `cmd/cs-server`, so a change takes a `make build` and a restart. This is the stack the tests of `make test-stack` run against, and the one to use while changing Sous.
- **As containers**, with `make compose-up`, which also builds and runs the Sous server. This is the shortest way to a running Sous; see [With containers](#with-containers).

Both create the same tenants, keys and accounts with the same script, hack/stack/stack.sh. Production runs Sous as container images on Kubernetes; see [Operators: Deployment (Kubernetes)](Operators-Deployment-Kubernetes).

Sous does not start without an identity provider, a database and a queue, and it has no in-memory substitute for any of them, so local development uses the real ones. The optional dependencies are left out: secrets come from the `memory` driver instead of Vault, audit events go to stdout, and Cadence is needed only for Cadence triggers.

## Services

`make stack-up` runs hack/stack/stack.sh. It needs `git`, `go`, `redis-server`, `openssl`, `curl` and `python3` on the host. The first run takes a few minutes because it clones and compiles the three projects. Later runs reuse the binaries.

| Process | Address | Purpose |
| --- | --- | --- |
| Tikti | `127.0.0.1:18081` | Issues and signs access tokens |
| codeQ | `127.0.0.1:18082` (HTTP), `127.0.0.1:18085` (worker stream), `127.0.0.1:18086` (producer stream) | Task queue |
| CefasDB | `127.0.0.1:18083` (gRPC), `127.0.0.1:18084` (HTTP) | Database of Sous |
| Redis | `127.0.0.1:16379` | Tikti's own storage; Sous does not use it |

CefasDB runs as it should in production, as one node with `-fsync`, and accepts only tokens of the local Tikti. See [CefasDB](Enabled-Services-CefasDB).

The script also creates three tenants in Tikti: `sous-platform`, which holds the installation's credentials for CefasDB and codeQ (the codeQ key with the scope `codeq:schedules:manage`, which schedules need), and the development tenants `acme-dev` and `globex-dev`, each with the credentials for its own codeQ queues. For codeQ each of the three has two: an API key, with which tasks are created, and the account its consumers sign in with, for which the script creates the client `codeq-worker` in the tenant. The account is the user of the tenant that the stack has, and is written, as `address:password`, to `.stack/run/codeq-<tenant>.worker`. [codeQ](Enabled-Services-codeQ#creating-the-credentials) says why there are two. A development user belongs to `acme-dev` and holds the scopes Sous checks, except the one for rotating signing keys. An API key of `acme-dev` with the same scopes is written to `.stack/run/sous-acme-dev.credential`; it is what logs the CLI in:

```sh
./bin/cs auth login --credential-file .stack/run/sous-acme-dev.credential
```

Everything the script generates (sources, binaries, data, logs, keys) is under `.stack/`, which git ignores. The other targets are:

- `make stack-config`: writes a Sous configuration for the running stack and prints its path.
- `make stack-token`: prints an access token of the development user for `acme-dev`, valid for an hour. Once the CLI is logged in, `./bin/cs auth token` prints one of the API key.
- `make test-stack`: runs the tests that need the real services. They start Sous themselves, in one process and with the roles in separate processes, and fail, rather than skip, when the stack is not up.
- `make test-stack-long`: runs the two acceptance tests that take minutes: a function that runs for 400 seconds and must run once, and a schedule that ticks every minute for ten minutes with a restart of Sous in the middle.
- `make bench-sync`: measures the latency of a synchronous web call through the gateway on the running stack, with functions in processes of their own, with functions inside the invoker, with the invoker apart from the gateway, and with a function whose durability is `async`, and the time of one durable write, and prints p50, p95 and p99. `SOUS_BENCH_MAX_P95_MS` makes it fail when the p95 of one caller at a time, in the first layout, is above a limit, and `SOUS_BENCH_MAX_ASYNC_P95_MS` the same for the function whose durability is `async`.
- `make stack-down`: stops the four processes and keeps their data.
- `make stack-reset`: stops them and deletes their data.

## Running the Sous server on the host

Start the stack, build the server and the CLI, and write the configuration:

```sh
make stack-up
make build
make stack-config
```

`make build` writes `bin/cs-server` and `bin/cs`. Then start Sous with one command:

```sh
./bin/cs-server --config .stack/run/sous.yaml
```

This one process is a whole installation: the control plane on `:8080`, the HTTP gateway on `:8081` and the invoker on `:8082`. Schedules need no process of their own, because codeQ produces their ticks. The invoker runs each function in a process of its own, which it starts from `bin/cs-server` itself, so there is nothing else to build; `ps` shows these as children of the server. The configuration that `make stack-config` writes takes `cs_invoker_pool.isolation.mode: process` from config.example.yaml; set `mode: none` there to run the functions inside the invoker. See [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function).

`--roles` chooses what a process does. The roles are `control`, `gateway`, `invoker` and `cadence`, and the default is `control,gateway,invoker`. A name the server does not know is refused before anything starts. To run the Cadence poller, name it, alone or added to the list; it listens on `cs_cadence_poller.http.addr`, `:8084` in the example, and needs a Cadence at `cs_cadence_poller.cadence.addr`:

```sh
./bin/cs-server --config .stack/run/sous.yaml --roles control,gateway,invoker,cadence
```

To run the functions apart from the APIs, as a production installation may, start two processes with the same configuration, in which `cs_invoker_pool.url` says where the invoker is reached. Add `url: http://127.0.0.1:8082` under `cs_invoker_pool` in `.stack/run/sous.yaml`, then:

```sh
./bin/cs-server --config .stack/run/sous.yaml --roles invoker
./bin/cs-server --config .stack/run/sous.yaml --roles control,gateway
```

A process without the `invoker` role refuses to start without `cs_invoker_pool.url`. The two processes recognize each other by a Tikti token of the installation's codeQ key, which both read from the same configuration; no other secret is involved.

`make stack-config` copies config.example.yaml, sets the addresses of the running stack and adds the codeQ credentials and the Cadence domains of the development tenants. The settings that tie the server to the stack are:

- `plugins.authn.tikti.issuer_url: http://127.0.0.1:18081` and `audience: sous`
- `plugins.authn.tikti.api_key_file`: the API key of the stack's Tikti itself, which the consumers of codeQ need to sign in
- `plugins.persistence.cefasdb.addr: 127.0.0.1:18083`
- `plugins.persistence.cefasdb.credential_file`: the API key of `sous-platform` for CefasDB
- `plugins.messaging.codeq.base_url: http://127.0.0.1:18082`, `worker_stream_addr: 127.0.0.1:18085` and `producer_stream_addr: 127.0.0.1:18086`
- `plugins.messaging.codeq.credential_file`: the API key of `sous-platform` for codeQ
- `plugins.messaging.codeq.worker.account_file`: the account of `sous-platform` that the consumers of the installation's queues sign in with
- `plugins.secrets.driver: memory`, with the key (`codeq/credential`) and the account (`codeq/worker`) of `acme-dev` and of `globex-dev` in the seed
- `cs_cadence_poller.tenant_domains`: `acme-dev` has `sous-test`, the domain that `make cadence-up` registers, and `admin-dev` has `sous-admin-test`
- `plugins.audit.sink: stdout`

The file holds credentials, so it is readable only by its owner. Run `make stack-config` again after changing config.example.yaml or resetting the stack.

## Running a function on the stack without deploying it

The same file lets the CLI run a function on the developer's machine against the storage and the queue of the stack, without a deploy, and without a Sous server:

```sh
./bin/cs fn test examples/hello --stack .stack/run/sous.yaml --tenant acme-dev
```

The function runs in the process of `cs`, as `acme-dev`: its `cs.kv` calls read and write the keys that the deployed functions of `acme-dev` see, and its `cs.codeq.publish` calls put messages on the topics of `acme-dev`, which a subscription of a running Sous then handles. `cs` reads from the file what the server reads: where CefasDB and codeQ are, the installation's API keys for them, and the codeQ keys of the tenants. It consumes nothing, so it does not sign in as the account of any consumer. See [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack). This works with the stack as processes. The Compose stack does not publish its CefasDB and its codeQ to the host, and keeps its configuration in a volume, so a function is tested there deployed.

## Health checks

`make stack-up` returns only when Tikti, CefasDB and codeQ answer. Once Sous runs, each role serves `/healthz`, `/readyz` and `/metrics` on its own port, and `/readyz` tells whether the role can use all three services. It returns 200 only when CefasDB and codeQ both accept the tokens of the installation's API keys, which Tikti has to issue. It does not say whether the consumers of the invoker have signed in: that is in the log of the server (see [codeQ](Enabled-Services-codeQ#troubleshooting)).

```sh
for port in 8080 8081 8082; do curl -s "http://localhost:$port/readyz"; echo; done
```

Port 8084 answers as well when the `cadence` role runs. Nothing listens on 8083.

## State and reset

The data of all processes is in `.stack/run` and survives `make stack-down` and `make stack-up`. Sous keeps nothing on disk. To start over, stop Sous, then:

```sh
make stack-reset && make stack-up && make stack-config
```

This removes the functions, activations, queues, schedules, accounts and generated keys. Start Sous with the new configuration and log the CLI in again, with the new key.

A stack created before the CLI logged in with an API key has a `sous` client in Tikti that cannot have keys, and Tikti has no way to change a client. `make stack-up` says so and asks for this reset.

A stack created before Sous moved to codeQ's Go clients needs the same reset, for two reasons. The codeQ it builds now does not take the data of the one it built before. And its codeQ clients in Tikti allow other scopes than the script now gives the keys: Tikti cannot change a client, so the setup step stops and says that Tikti gave no API key.

## Troubleshooting

**A port is taken**: `make stack-up` stops with `port ... is in use by another process` when one of the addresses above is not free. Stop that process, or choose other ports with `SOUS_STACK_TIKTI_PORT`, `SOUS_STACK_CODEQ_PORT`, `SOUS_STACK_CODEQ_WORKER_PORT`, `SOUS_STACK_CODEQ_PRODUCER_PORT`, `SOUS_STACK_CEFASDB_PORT`, `SOUS_STACK_CEFASDB_HTTP_PORT` and `SOUS_STACK_REDIS_PORT`, set for every `make stack-*` command. `make stack-config` writes the addresses in use. The port of Tikti is part of the name in its tokens, so choose it before the first `make stack-up`, or reset.

**A second stack on the same machine**: give it ports of its own, as above, and a directory of its own with `SOUS_STACK_DIR`, which takes the place of `.stack`. The two then share nothing.

**Queued work does not start for a minute**: the log of the server says `Tikti allows no more sign-ins for now`. Tikti takes five sign-ins a minute from one address, and on a developer's machine everything has the same one: `make stack-up` signs in the users it creates, and every `cs-server` that starts signs in the account of its consumers, and that of each tenant with an enabled subscription. The server waits a minute and signs in again by itself; calls whose callers wait are not held up. See [What Tikti allows an account](Enabled-Services-codeQ#what-tikti-allows-an-account).

**The first run fails while building**: `make stack-up` needs access to GitHub and to the Go module proxy until the binaries are built.

**Sous is not ready**: the answer of `/readyz` names the cause.

| Answer | Cause |
| --- | --- |
| `CS_STORAGE_UNAVAILABLE` | CefasDB is not running (see `.stack/run/cefasdb.log`), or the message says that a credential was refused. |
| `CS_CODEQ_UNAVAILABLE` | codeQ is not running (see `.stack/run/codeq.log`). |
| `CS_IDENTITY_UNAVAILABLE` | Tikti is not running (see `.stack/run/tikti.log`). |
| `CS_CODEQ_NOT_CONNECTED` | codeQ's credential was refused. |

A refused credential usually comes from before a reset. Run `make stack-config` and restart Sous, which reads its credentials at start.

**A call is answered `503 CS_INVOKER_UNAVAILABLE`**: the process that took the call has no invoker role and cannot reach one at `cs_invoker_pool.url`. Start the process with `--roles invoker`, or run every role in one process. With the message `the invoker could not give the invocation to a process`, the invoker could not start a function process; its log says why.

**The server does not start**: `this process does not have the invoker role, so it needs cs_invoker_pool.url` means what it says; `unknown role` names a role that `--roles` does not know. An error that starts with `cs_invoker_pool.isolation.mode "process"` means the invoker could not start its first function process; the rest of the message says why.

## With containers

`make compose-up` runs deploy/compose/compose.yaml. It needs Docker with Compose v2, and `make`; `make compose-login` also needs `go`, to build the CLI. The first run builds the images from source and takes several minutes; later runs take the time of a rebuild check and a start, one to two minutes.

```sh
make compose-up       # build, start, and wait until every service is up
make compose-login    # log ./bin/cs in as acme-dev
./bin/cs auth whoami
```

| Container | Reached from the host at | Built from |
| --- | --- | --- |
| `sous` | `127.0.0.1:8080` (control plane), `127.0.0.1:8081` (HTTP gateway) | this checkout |
| `tikti` | `127.0.0.1:18081` | the pinned Tikti release |
| `cefasdb`, `codeq`, `redis` | not published | the pinned CefasDB release and the codeQ of `go.mod`; Redis from its public image |
| `prepare`, `setup` | run once and exit | this checkout and the pinned Tikti release |

The container `sous` runs the server with its default roles: control plane, HTTP gateway and invoker in one process. Its image, built from deploy/codecloud-local.Dockerfile, contains only `/app/cs-server`; the roles of a container are chosen by its arguments. The invoker's port 8082 is not published. The function processes are `/app/cs-server` started again by the invoker, in the same container, and they count against its memory; the container sets no memory limit. The image has no `python3`, so cs-python functions do not run in it.

`prepare` and `setup` run hack/stack/stack.sh in a container. The first writes the secrets and the configuration of Tikti and codeQ before they start. The second creates the tenants, their API keys and the accounts of their consumers in Tikti, writes the configuration of Sous, and waits for CefasDB and codeQ, so that Sous starts with everything in place. What they write is in the volume `stack`, readable only by the user the services run as. Nothing secret is in the compose file or in an image. The `cadence` role is not started in this stack, since there is no Cadence in it.

Tokens name Tikti by the address it has on the host, `http://127.0.0.1:18081`, because that is where the CLI reaches it. Inside the Compose network that address leads nowhere, so each service is told the issuer and, separately, where to reach Tikti: `plugins.authn.tikti.jwks_url`, the two `token_url` settings and `plugins.messaging.codeq.worker.accounts_url` in the configuration of Sous, and the matching settings of CefasDB and codeQ. An installation whose Tikti has one address for everyone needs none of this.

The other targets are:

- `make compose-login`: pipes the API key of `acme-dev` from the volume into `cs auth login`. The key does not touch a file on the host.
- `make compose-credential`: prints that key.
- `make test-compose`: logs in, publishes a function and calls it through the control plane and the gateway. CI runs it after `make compose-up`.
- `make compose-down`: stops and removes the containers and keeps the volumes, so functions, queues, identities and keys are there at the next `make compose-up`.
- `make compose-reset`: also deletes the volumes.

`SOUS_STACK_TIKTI_PORT`, `SOUS_CONTROL_PORT` and `SOUS_GATEWAY_PORT` change the ports on the host, and `COMPOSE_PROJECT_NAME` the name of the stack, which its containers, volumes and images carry: a second stack on the same machine takes a name and ports of its own, set for every `make compose-*` command. As in the process stack, the port of Tikti is part of the name in its tokens: choose it before the first start, or reset. The ports are open on the loopback interface only; the stack has development secrets and is not meant to be reached from another machine.

To see why a service is not up, read its log with `docker compose --env-file hack/stack/versions.env -f deploy/compose/compose.yaml logs <service>`. The answers of `/readyz` are the ones in the table above.
