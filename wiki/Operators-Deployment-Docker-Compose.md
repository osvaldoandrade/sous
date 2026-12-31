# Operators: Local Stack

The local stack runs everything Sous needs on one machine: Tikti (identity), CefasDB (database) and codeQ (queue). Use it to develop functions, to try Sous, or to work on Sous itself. For production, see [Deployment: Kubernetes](Operators-Deployment-Kubernetes).

There are two ways to run it:

| | With containers | As processes |
|---|---|---|
| Command | `make compose-up` | `make stack-up` |
| Needs | Docker with Compose v2, `make` | Go and a few tools, no Docker |
| The Sous server | Included, runs in a container | You build it and start it yourself |
| Best for | The shortest way to a running Sous | Changing Sous, running its tests, running a function against the stack with `cs fn test --stack` |

Both create the same development tenants, and both use the same ports. Run one at a time, or [give one of them other ports](#run-a-second-stack).

Sous has no in-memory substitute for these services: it does not start without them. The local stack leaves out what is optional. Secrets come from the `memory` driver instead of Vault, audit events go to standard output, and there is no Cadence.

## With containers

`make compose-login` also needs Go, to build the CLI.

1. Build and start everything:

   ```bash
   make compose-up
   ```

   The first run builds the images from source and takes several minutes. Later runs take one to two minutes. The command returns when every service is up.

2. Log the CLI in as the tenant `acme-dev`, and check the session:

   ```bash
   make compose-login
   ./bin/cs auth whoami
   ```

3. Publish a function and call it, as in [Getting Started](Developers-Getting-Started) from step 5.

`make quickstart` does all of this in one command, with `examples/hello`.

### The containers

| Container | Address on your machine | Built from |
|---|---|---|
| `sous` | `127.0.0.1:8080` (control plane), `127.0.0.1:8081` (HTTP gateway) | This checkout |
| `tikti` | `127.0.0.1:18081` | The Tikti release in `hack/stack/versions.env` |
| `cefasdb`, `codeq` | Not published | The releases in `hack/stack/versions.env` |
| `redis` | Not published | The public Redis image. Tikti uses it; Sous does not |
| `prepare`, `setup` | Run once and exit | This checkout and the Tikti release |

`prepare` writes the secrets and the configuration of Tikti and codeQ. `setup` creates the tenants and their API keys, writes the configuration of Sous, and waits for CefasDB and codeQ. They keep all of this in the volume `stack`. The Compose file and the images contain no secrets.

Things to know:

- **Roles.** The `sous` container runs the control plane, the HTTP gateway and the invoker in one process. It has no Cadence poller. The invoker's port 8082 is not published.
- **Memory.** Functions run as processes in the `sous` container and count against its memory. The container has no memory limit.
- **Python.** The image has no `python3`, so `cs-python` functions do not run in it.
- **Local use only.** The stack uses development secrets, and its ports open only on the loopback interface. Do not expose it to other machines.
- **Two addresses for Tikti.** Tokens name Tikti as `http://127.0.0.1:18081`, where the CLI reaches it. Containers cannot use that address, so their configuration also says where to fetch the keys and the tokens: `plugins.authn.tikti.jwks_url` and the two `token_url` settings in Sous. An installation where everyone reaches Tikti at one address does not need them.

### Commands

| Command | Effect |
|---|---|
| `make compose-up` | Builds and starts the stack, and waits until it is up |
| `make compose-login` | Builds `bin/cs` and logs it in as `acme-dev`. The API key goes from the volume to the CLI without touching a file on your machine |
| `make compose-credential` | Prints that API key |
| `make test-compose` | Logs in, publishes a function, and calls it through the control plane and the gateway |
| `make compose-down` | Stops and removes the containers. Functions, queues, identities and keys stay in the volumes |
| `make compose-reset` | Also deletes the volumes |

To read a service's log:

```bash
docker compose --env-file hack/stack/versions.env -f deploy/compose/compose.yaml logs <service>
```

## As processes

You need `git`, `go`, `redis-server`, `openssl`, `curl` and `python3`. Until the binaries are built, you also need access to GitHub and the Go module proxy.

1. Start the services:

   ```bash
   make stack-up
   ```

   The first run clones and compiles the three projects, which takes a few minutes. Later runs reuse the binaries. The command returns when Tikti, CefasDB and codeQ all answer.

2. Build the server and the CLI, and write the configuration:

   ```bash
   make build
   make stack-config
   ```

3. Start Sous in a terminal of its own:

   ```bash
   ./bin/cs-server --config .stack/run/sous.yaml
   ```

4. In another terminal, check that every role is ready, and log in:

   ```bash
   for port in 8080 8081 8082; do curl -s "http://localhost:$port/readyz"; echo; done
   ./bin/cs auth login --api-url http://localhost:8080 --credential-file .stack/run/sous-acme-dev.credential
   ```

After you change Sous, run `make build` and restart the server.

### The services

| Process | Address | Purpose |
|---|---|---|
| Tikti | `127.0.0.1:18081` | Issues and signs access tokens |
| codeQ | `127.0.0.1:18082` (HTTP), `127.0.0.1:18085` (worker stream), `127.0.0.1:18086` (producer stream) | Task queue |
| CefasDB | `127.0.0.1:18083` (gRPC), `127.0.0.1:18084` (HTTP) | Sous's database |
| Redis | `127.0.0.1:16379` | Tikti's storage. Sous does not use it |

`hack/stack/versions.env` pins the versions. codeQ is the version in `go.mod`, whose Go clients Sous is built with. CefasDB runs as in production: one node, with `-fsync`, accepting only this Tikti's tokens.

Everything the stack generates is under `.stack/`, which git ignores: sources, binaries, data, logs and keys.

### Choose the roles

Without `--roles`, the server runs the control plane on `:8080`, the HTTP gateway on `:8081` and the invoker on `:8082`. That is a whole installation. Schedules need nothing more, because codeQ produces their ticks.

**To add the Cadence poller**, name all the roles:

```bash
./bin/cs-server --config .stack/run/sous.yaml --roles control,gateway,invoker,cadence
```

It listens on `:8084` and needs a Cadence at `cs_cadence_poller.cadence.addr`. `make cadence-up` starts one with Docker, at `localhost:7833`, the address in the generated configuration. It registers the domain `sous-test`, which the configuration gives to `acme-dev`.

**To run the functions apart from the APIs**, add `url: http://127.0.0.1:8082` under `cs_invoker_pool` in `.stack/run/sous.yaml`, and start two processes:

```bash
./bin/cs-server --config .stack/run/sous.yaml --roles invoker
./bin/cs-server --config .stack/run/sous.yaml --roles control,gateway
```

The two recognize each other by a token of the installation's codeQ key, which both read from the same file.

**Function processes.** The invoker runs each function in its own process, started from the same `cs-server` binary. `ps` shows them as children of the server. To run functions inside the invoker instead, set `cs_invoker_pool.isolation.mode: none`. See [Capacity and Limits](Operators-Capacity-and-Limits#limits-of-a-running-function).

### The configuration file

`make stack-config` copies `config.example.yaml` to `.stack/run/sous.yaml` and fills in what belongs to your stack:

| Setting | Value |
|---|---|
| `plugins.authn.tikti.issuer_url`, `audience` | `http://127.0.0.1:18081`, `sous` |
| `plugins.persistence.cefasdb.addr` | `127.0.0.1:18083` |
| `plugins.persistence.cefasdb.credential_file` | The CefasDB API key of `sous-platform` |
| `plugins.messaging.codeq.base_url` | `http://127.0.0.1:18082` |
| `plugins.messaging.codeq.worker_stream_addr`, `producer_stream_addr` | `127.0.0.1:18085`, `127.0.0.1:18086` |
| `plugins.messaging.codeq.credential_file` | The codeQ API key of `sous-platform` |
| `plugins.secrets.driver` | `memory`, with the secrets `acme-dev/codeq/credential` and `globex-dev/codeq/credential` |
| `cs_cadence_poller.tenant_domains` | `acme-dev`: `sous-test`; `admin-dev`: `sous-admin-test` |
| `plugins.audit.sink` | `stdout` |

The file contains credentials, so only you can read it. The command overwrites your edits. Run it again after you change `config.example.yaml` or reset the stack.

### Run a function without publishing it

With the stack running, the CLI can run a function on your machine against the stack's database and queue. You do not need a Sous server:

```bash
./bin/cs fn test examples/hello --stack .stack/run/sous.yaml --tenant acme-dev
```

The function runs as `acme-dev`. Its `cs.kv` calls read and write the same keys as that tenant's published functions. Its `cs.codeq.publish` calls put real messages on the tenant's topics, and a running Sous handles them if a subscription exists. See [`cs fn test`](Developers-CLI#on-the-services-of-a-stack---stack).

This does not work with the Compose stack, which does not publish CefasDB or codeQ to your machine. Publish the function there instead.

### Commands

| Command | Effect |
|---|---|
| `make stack-up` | Builds and starts the services |
| `make stack-config` | Writes the Sous configuration and prints its path |
| `make stack-token` | Prints an access token of the development user for `acme-dev`, valid for an hour. If the CLI is logged in, you can use `./bin/cs auth token` |
| `make stack-down` | Stops the four processes and keeps their data |
| `make stack-reset` | Stops them and deletes their data. The built binaries stay |

Tests and measurements:

| Command | Effect |
|---|---|
| `make test-stack` | Runs the tests that need the real services. They start Sous themselves, and fail if the stack is not up |
| `make test-stack-long` | Runs two tests that take minutes: a function that runs for 400 seconds and must run once, and a schedule that ticks every minute for ten minutes while Sous restarts |
| `make bench-sync` | Measures a synchronous call through the gateway and prints p50, p95 and p99 |

`make bench-sync` measures four setups: functions in their own processes, functions inside the invoker, the invoker apart from the gateway, and a function with `async` durability. It also measures one durable write. To make it fail above a limit, set `SOUS_BENCH_MAX_P95_MS` for one caller at a time in the first setup, or `SOUS_BENCH_MAX_ASYNC_P95_MS` for the `async` function.

## Tenants and keys

| Tenant | What it is for | Stack |
|---|---|---|
| `sous-platform` | The installation's own keys for CefasDB and codeQ | Both |
| `acme-dev` | Your development tenant, with a key for its codeQ queues | Both |
| `globex-dev` | A second tenant, to check that tenants are kept apart. It has a key for its codeQ queues | Both |
| `throttled-dev`, `admin-dev` | The SDK conformance tests | Processes only |

The API key that logs you in as `acme-dev` has every scope that Sous checks, except those that rotate and revoke signing keys. In the process stack it is in `.stack/run/sous-acme-dev.credential`. In the Compose stack, `make compose-credential` prints it.

## Start over

Data survives a stop and a start. Sous itself keeps nothing on disk.

To delete everything in the process stack, stop Sous and run:

```bash
make stack-reset && make stack-up && make stack-config
```

For the Compose stack:

```bash
make compose-reset && make compose-up
```

This deletes the functions, activations, queues, schedules, accounts and keys. Then log the CLI in again, because its old key no longer works.

## Run a second stack

Give the second stack its own ports and its own name. Set the variables for **every** command you run on it.

| Stack | Ports | Name or directory |
|---|---|---|
| Processes | `SOUS_STACK_TIKTI_PORT`, `SOUS_STACK_CODEQ_PORT`, `SOUS_STACK_CODEQ_WORKER_PORT`, `SOUS_STACK_CODEQ_PRODUCER_PORT`, `SOUS_STACK_CEFASDB_PORT`, `SOUS_STACK_CEFASDB_HTTP_PORT`, `SOUS_STACK_REDIS_PORT` | `SOUS_STACK_DIR`, instead of `.stack` |
| Containers | `SOUS_STACK_TIKTI_PORT`, `SOUS_CONTROL_PORT`, `SOUS_GATEWAY_PORT` | `COMPOSE_PROJECT_NAME`, which names the containers, volumes and images |

Tikti's port is part of its name in the tokens. Choose it before the first start, or reset the stack after you change it.

`make stack-config` writes the ports of the services, but not those of Sous. To run two Sous servers, also change `cs_control.http.addr`, `cs_http_gateway.http.addr` and `cs_invoker_pool.http.addr` in one of the files.

## Troubleshooting

### The stack does not start

| Symptom | Cause | Fix |
|---|---|---|
| `port ... is in use by another process` | Another program, or the other stack, uses the port | Stop it, or [choose other ports](#run-a-second-stack) |
| The first `make stack-up` fails while it builds | It cannot reach GitHub or the Go module proxy | Restore the connection and run it again |
| `Tikti gave no API key for the ... client` | An older version of the script created the stack, and Tikti cannot change a client | [Start over](#start-over) |
| `codeq stopped while it started`, with a message about the `data format` | Another codeQ release wrote the data | [Start over](#start-over) |

### Sous does not start

| Message | Cause | Fix |
|---|---|---|
| `this process does not have the invoker role, so it needs cs_invoker_pool.url` | `--roles` leaves out `invoker`, and the configuration does not say where the invoker is | Set `cs_invoker_pool.url`, or add the role |
| `unknown role` | `--roles` has a name the server does not know | Use `control`, `gateway`, `invoker` or `cadence` |
| Starts with `cs_invoker_pool.isolation.mode "process"` | The invoker could not start its first function process | The rest of the message says why |

### Sous is not ready

`/readyz` on each role's port names the cause. The control plane and the Cadence poller check all three services. The gateway and the invoker check CefasDB and Tikti only.

| `/readyz` returns | Cause |
|---|---|
| `CS_STORAGE_UNAVAILABLE` | CefasDB is not running (see `.stack/run/cefasdb.log`), or the message says that a credential was refused |
| `CS_CODEQ_UNAVAILABLE` | codeQ is not running (see `.stack/run/codeq.log`), or the message says that it does not accept the credential |
| `CS_IDENTITY_UNAVAILABLE` | Tikti is not running (see `.stack/run/tikti.log`) |
| `CS_CODEQ_NOT_CONNECTED` | Tikti refused the codeQ credential |

A refused credential is usually older than the last reset. Run `make stack-config` and restart Sous, which reads its credentials only when it starts.

### Calls fail or do not run

| Symptom | Cause | Fix |
|---|---|---|
| `503 CS_INVOKER_UNAVAILABLE` | The process that received the call has no invoker role and cannot reach one at `cs_invoker_pool.url` | Start a process with `--roles invoker`, or run every role in one process |
| The same code, with `the invoker could not give the invocation to a process` | The invoker could not start a function process | Read the invoker's log, which says why |
| Queued work does not run, and the server's log has `cannot consume topic ... retrying:` | codeQ refuses the consumers. The end of the line says why | If the stack's codeQ is older than the one in `go.mod`, [start over](#start-over). For other causes, see [codeQ](Enabled-Services-codeQ#troubleshooting) |

## Next steps

- [Getting Started](Developers-Getting-Started): publish and call your first function on this stack.
- [Local Test](Development-Tools-Local-Test): test functions with and without the stack.
- [Configuration Reference](Operators-Configuration-Reference): every setting in the generated file.
- [Runbooks](Operators-Runbooks): diagnose failures in more depth.
