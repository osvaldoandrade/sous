# Operators: Local Stack

The local stack is what Sous runs against on a developer's machine: Tikti (identity), CefasDB (database) and codeQ (queue). `make stack-up` builds them from the releases pinned in `hack/stack/versions.env` and runs them as local processes. There is no compose file at the moment, and nothing here needs a container runtime.

The Sous services (cs-control, cs-http-gateway, cs-scheduler, cs-cadence-poller, cs-invoker-pool) are not part of the stack. They run as host processes built from `cmd/`, so a change takes a `make build` and a restart. Production runs them as container images; see [Operators: Deployment (Kubernetes)](Operators-Deployment-Kubernetes).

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

The script also creates three tenants in Tikti: `sous-platform`, which holds the installation's credentials for CefasDB and codeQ, and the development tenants `acme-dev` and `globex-dev`, each with a credential for its own codeQ queues. A development user belongs to `acme-dev` and holds the scopes Sous checks, except the one for rotating signing keys.

Everything it generates (sources, binaries, data, logs, keys) is under `.stack/`, which git ignores. The other targets are:

- `make stack-config`: writes a Sous configuration for the running stack and prints its path.
- `make stack-token`: prints an access token of the development user for `acme-dev`.
- `make test-stack`: runs the tests that need the real services.
- `make stack-down`: stops the four processes and keeps their data.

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

`make stack-config` copies config.example.yaml and adds the codeQ credentials of the development tenants. The settings that tie the services to the stack are:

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
make stack-down && rm -rf .stack/run && make stack-up && make stack-config
```

This removes the functions, activations, queues, accounts and generated keys. Start the services with the new configuration and log the CLI in again with a new token.

## Troubleshooting

**A port is taken**: `make stack-up` stops with `port ... is in use by another process` when one of the addresses above is not free. Stop that process, or choose other ports with `SOUS_STACK_TIKTI_PORT`, `SOUS_STACK_CODEQ_PORT`, `SOUS_STACK_CEFASDB_PORT`, `SOUS_STACK_CEFASDB_HTTP_PORT` and `SOUS_STACK_REDIS_PORT`. The generated configuration keeps the default addresses, so edit `issuer_url`, `addr` and `base_url` in it to match.

**The first run fails while building**: `make stack-up` needs access to GitHub and to the Go module proxy until the binaries are built.

**A service is not ready**: the answer of `/readyz` names the cause.

| Answer | Cause |
| --- | --- |
| `CS_STORAGE_UNAVAILABLE` | CefasDB is not running (see `.stack/run/cefasdb.log`), or the message says that a credential was refused. |
| `CS_CODEQ_UNAVAILABLE` | codeQ is not running (see `.stack/run/codeq.log`). |
| `CS_IDENTITY_UNAVAILABLE` | Tikti is not running (see `.stack/run/tikti.log`). |
| `CS_CODEQ_NOT_CONNECTED` | codeQ's credential was refused. |

A refused credential usually comes from before a reset. Run `make stack-config` and restart the services, which read their credentials at start.
