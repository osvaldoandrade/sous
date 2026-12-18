# Operators: Local Stack

The local stack is what Sous runs against on a developer's machine: Tikti (identity), CefasDB (database) and codeQ (queue), built from the releases pinned in `hack/stack/versions.env`. There are two ways to run it, and they use the same ports, so only one runs at a time:

- **As processes**, with `make stack-up`. Nothing here needs a container runtime. The Sous services (cs-control, cs-http-gateway, cs-scheduler, cs-cadence-poller, cs-invoker-pool) are not part of this stack: they run as host processes built from `cmd/`, so a change takes a `make build` and a restart. This is the stack the tests of `make test-stack` run against, and the one to use while changing Sous.
- **As containers**, with `make compose-up`, which also builds and runs the Sous services. This is the shortest way to a running Sous; see [With containers](#with-containers).

Both create the same tenants and keys with the same script, hack/stack/stack.sh. Production runs Sous as container images on Kubernetes; see [Operators: Deployment (Kubernetes)](Operators-Deployment-Kubernetes).

Sous does not start without an identity provider, a database and a queue, and it has no in-memory substitute for any of them, so local development uses the real ones. The optional dependencies are left out: secrets come from the `memory` driver instead of Vault, audit events go to stdout, and Cadence is needed only for Cadence triggers.

## Services

`make stack-up` runs hack/stack/stack.sh. It needs `git`, `go`, `redis-server`, `openssl`, `curl` and `python3` on the host. The first run takes a few minutes because it clones and compiles the three projects. Later runs reuse the binaries.

| Process | Address | Purpose |
| --- | --- | --- |
| Tikti | `127.0.0.1:18081` | Issues and signs access tokens |
| codeQ | `127.0.0.1:18082` | Task queue |
| CefasDB | `127.0.0.1:18083` (gRPC), `127.0.0.1:18084` (HTTP) | Database of Sous |
| Redis | `127.0.0.1:16379` | Tikti's own storage; Sous does not use it |

CefasDB runs as it should in production, as one node with `-fsync`, and accepts only tokens of the local Tikti. See [CefasDB](Enabled-Services-CefasDB).

The script also creates three tenants in Tikti: `sous-platform`, which holds the installation's credentials for CefasDB and codeQ, and the development tenants `acme-dev` and `globex-dev`, each with a credential for its own codeQ queues. A development user belongs to `acme-dev` and holds the scopes Sous checks, except the one for rotating signing keys. An API key of `acme-dev` with the same scopes is written to `.stack/run/sous-acme-dev.credential`; it is what logs the CLI in:

```sh
./bin/cs auth login --credential-file .stack/run/sous-acme-dev.credential
```

Everything the script generates (sources, binaries, data, logs, keys) is under `.stack/`, which git ignores. The other targets are:

- `make stack-config`: writes a Sous configuration for the running stack and prints its path.
- `make stack-token`: prints an access token of the development user for `acme-dev`, valid for an hour. Once the CLI is logged in, `./bin/cs auth token` prints one of the API key.
- `make test-stack`: runs the tests that need the real services.
- `make stack-down`: stops the four processes and keeps their data.
- `make stack-reset`: stops them and deletes their data.

## Running the Sous services on the host

Start the stack, build the services and write the configuration:

```sh
make stack-up
make build
make stack-config
```

Then start each service in its own terminal:

```sh
./bin/cs-control --config .stack/run/sous.yaml
./bin/cs-http-gateway --config .stack/run/sous.yaml
./bin/cs-invoker-pool --config .stack/run/sous.yaml
./bin/cs-scheduler --config .stack/run/sous.yaml
./bin/cs-cadence-poller --config .stack/run/sous.yaml
```

`make stack-config` copies config.example.yaml, sets the addresses of the running stack and adds the codeQ credentials of the development tenants. The settings that tie the services to the stack are:

- `plugins.authn.tikti.issuer_url: http://127.0.0.1:18081` and `audience: sous`
- `plugins.persistence.cefasdb.addr: 127.0.0.1:18083`
- `plugins.persistence.cefasdb.credential_file`: the API key of `sous-platform` for CefasDB
- `plugins.messaging.codeq.base_url: http://127.0.0.1:18082`
- `plugins.messaging.codeq.credential_file`: the API key of `sous-platform` for codeQ
- `plugins.secrets.driver: memory`, with `acme-dev/codeq/credential` and `globex-dev/codeq/credential` in the seed
- `plugins.audit.sink: stdout`

The file holds credentials, so it is readable only by its owner. Run `make stack-config` again after changing config.example.yaml or resetting the stack.

## Health checks

`make stack-up` returns only when Tikti, CefasDB and codeQ answer. Once the Sous services run, `/readyz` on each of them tells whether it can use all three. It returns 200 only when CefasDB and codeQ both accept the installation's credentials, which Tikti has to exchange for tokens:

```sh
for port in 8080 8081 8082 8083 8084; do curl -s "http://localhost:$port/readyz"; echo; done
```

## State and reset

The data of all processes is in `.stack/run` and survives `make stack-down` and `make stack-up`. The Sous services keep nothing on disk. To start over, stop the Sous services, then:

```sh
make stack-reset && make stack-up && make stack-config
```

This removes the functions, activations, queues, accounts and generated keys. Start the services with the new configuration and log the CLI in again, with the new key.

A stack created before the CLI logged in with an API key has a `sous` client in Tikti that cannot have keys, and Tikti has no way to change a client. `make stack-up` says so and asks for this reset.

## Troubleshooting

**A port is taken**: `make stack-up` stops with `port ... is in use by another process` when one of the addresses above is not free. Stop that process, or choose other ports with `SOUS_STACK_TIKTI_PORT`, `SOUS_STACK_CODEQ_PORT`, `SOUS_STACK_CEFASDB_PORT`, `SOUS_STACK_CEFASDB_HTTP_PORT` and `SOUS_STACK_REDIS_PORT`, set for every `make stack-*` command. `make stack-config` writes the addresses in use. The port of Tikti is part of the name in its tokens, so choose it before the first `make stack-up`, or reset.

**The first run fails while building**: `make stack-up` needs access to GitHub and to the Go module proxy until the binaries are built.

**A service is not ready**: the answer of `/readyz` names the cause.

| Answer | Cause |
| --- | --- |
| `CS_STORAGE_UNAVAILABLE` | CefasDB is not running (see `.stack/run/cefasdb.log`), or the message says that a credential was refused. |
| `CS_CODEQ_UNAVAILABLE` | codeQ is not running (see `.stack/run/codeq.log`). |
| `CS_IDENTITY_UNAVAILABLE` | Tikti is not running (see `.stack/run/tikti.log`). |
| `CS_CODEQ_NOT_CONNECTED` | codeQ's credential was refused. |

A refused credential usually comes from before a reset. Run `make stack-config` and restart the services, which read their credentials at start.

## With containers

`make compose-up` runs deploy/compose/compose.yaml. It needs Docker with Compose v2, and `make`; `make compose-login` also needs `go`, to build the CLI. The first run builds the images from source and takes several minutes; later runs take the time of a rebuild check and a start, one to two minutes.

```sh
make compose-up       # build, start, and wait until every service is up
make compose-login    # log ./bin/cs in as acme-dev
./bin/cs auth whoami
```

| Container | Reached from the host at | Built from |
| --- | --- | --- |
| `cs-control` | `127.0.0.1:8080` | this checkout |
| `cs-http-gateway` | `127.0.0.1:8081` | this checkout |
| `cs-invoker-pool`, `cs-scheduler` | not published | this checkout |
| `tikti` | `127.0.0.1:18081` | the pinned Tikti release |
| `cefasdb`, `codeq`, `redis` | not published | the pinned releases; Redis from its public image |
| `prepare`, `setup` | run once and exit | this checkout and the pinned Tikti release |

`prepare` and `setup` run hack/stack/stack.sh in a container. The first writes the secrets and the configuration of Tikti and codeQ before they start. The second creates the tenants and their API keys in Tikti, writes the configuration of Sous, and waits for CefasDB and codeQ, so that the Sous services start with everything in place. What they write is in the volume `stack`, readable only by the user the services run as. Nothing secret is in the compose file or in an image. `cs-cadence-poller` is not part of this stack, since there is no Cadence in it.

Tokens name Tikti by the address it has on the host, `http://127.0.0.1:18081`, because that is where the CLI reaches it. Inside the Compose network that address leads nowhere, so each service is told the issuer and, separately, where to fetch the keys: `plugins.authn.tikti.jwks_url` and the two `token_url` settings in the configuration of Sous, and the matching settings of CefasDB and codeQ. An installation whose Tikti has one address for everyone needs none of this.

The other targets are:

- `make compose-login`: pipes the API key of `acme-dev` from the volume into `cs auth login`. The key does not touch a file on the host.
- `make compose-credential`: prints that key.
- `make test-compose`: logs in, publishes a function and calls it through the control plane and the gateway. CI runs it after `make compose-up`.
- `make compose-down`: stops and removes the containers and keeps the volumes, so functions, queues, identities and keys are there at the next `make compose-up`.
- `make compose-reset`: also deletes the volumes.

`SOUS_STACK_TIKTI_PORT`, `SOUS_CONTROL_PORT` and `SOUS_GATEWAY_PORT` change the ports on the host. As in the process stack, the port of Tikti is part of the name in its tokens: choose it before the first start, or reset. The ports are open on the loopback interface only; the stack has development secrets and is not meant to be reached from another machine.

To see why a service is not up, read its log with `docker compose --env-file hack/stack/versions.env -f deploy/compose/compose.yaml logs <service>`. The answers of `/readyz` are the ones in the table above.
