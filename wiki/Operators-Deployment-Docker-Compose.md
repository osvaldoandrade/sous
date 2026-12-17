# Operators: Deployment (Docker Compose)

The local development stack has two parts. The docker-compose.yml at the root of the repository brings up KVRocks, the storage. `make stack-up` builds Tikti (identity) and codeQ (queue) from the releases pinned in `hack/stack/versions.env` and runs them as local processes. The Sous services themselves (cs-control, cs-http-gateway, cs-scheduler, cs-cadence-poller, cs-invoker-pool) are in neither: local development runs them as host processes built from `cmd/`, pointing at the dependencies through `localhost`. This split keeps the dependency stack cheap to bring up while letting developers rebuild and restart Sous services with sub-second feedback.

Sous does not start without an identity provider and a queue, and it has no in-memory substitute for either, so local development uses the real ones. The optional dependencies are left out: secrets come from the `memory` driver instead of Vault, audit events go to stdout, and Cadence is needed only for Cadence triggers.

This page documents the services, how Sous host processes connect to them, and the operational troubleshooting checklist for the common failures: port conflicts, image pull failures, and stale-state symptoms.

## Services

docker-compose.yml defines one service, KVRocks. The others come from hack/stack/stack.sh, which `make stack-up` runs.

### kvrocks

The KVRocks service runs the official `apache/kvrocks:2.11.0` image and exposes port 6666 to the host. The container starts KVRocks with the bundled default configuration at `/etc/kvrocks/kvrocks.conf`, which enables the Redis wire protocol on 6666 and writes data to a container-local data directory.

Sous services configured for local dev point at `kvrocks://localhost:6666` (or `localhost:6666` depending on the driver). The KVRocks image accepts the standard Redis CLI as well, so a developer can debug state directly with `redis-cli -p 6666` once the container is up.

No volume mount is declared in the compose file. This means KVRocks state lives inside the container's writable layer and is destroyed when the container is removed (`docker compose down`). For most dev workflows this is correct — a fresh KVRocks per session is desirable. Developers who want persistence across sessions add a named volume:

```yaml
services:
  kvrocks:
    volumes:
      - kvrocks-data:/var/lib/kvrocks
volumes:
  kvrocks-data:
```

The path inside the container varies with the KVRocks image's default config; check `/etc/kvrocks/kvrocks.conf` in the running container if the data path matters.

### Tikti and codeQ

`make stack-up` clones, builds and starts the pinned releases. It needs `git`, `go`, `redis-server`, `openssl`, `curl` and `python3` on the host; no container runtime is involved. The first run takes a few minutes because it compiles both projects. Later runs reuse the binaries.

| Process | Address | Purpose |
| --- | --- | --- |
| Redis | `127.0.0.1:16379` | Tikti's storage |
| Tikti | `127.0.0.1:18081` | Issues and signs access tokens |
| codeQ | `127.0.0.1:18082` | Task queue |

It also creates three tenants in Tikti, each with an API key for codeQ: `sous-platform`, which owns the installation's queues, and the development tenants `acme-dev` and `globex-dev`. A development user belongs to `acme-dev` and holds the scopes Sous checks.

Everything it generates (sources, binaries, data, logs, keys) is under `.stack/`, which git ignores. The other targets are:

- `make stack-config`: writes a Sous configuration for the running stack and prints its path.
- `make stack-token`: prints an access token of the development user for `acme-dev`.
- `make test-stack`: runs the tests that need the real Tikti and codeQ.
- `make stack-down`: stops the three processes and keeps their data.

## Running the Sous services on the host

Start the dependencies, build the services and write the configuration:

```sh
docker compose up -d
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
- `plugins.persistence.kvrocks.addr: localhost:6666`
- `plugins.messaging.codeq.base_url: http://127.0.0.1:18082`
- `plugins.messaging.codeq.credential_file`: the API key of `sous-platform`
- `plugins.secrets.driver: memory`, with `acme-dev/codeq/credential` and `globex-dev/codeq/credential` in the seed
- `plugins.audit.sink: stdout`

The file holds credentials, so it is readable only by its owner; run `make stack-config` again after changing config.example.yaml or resetting the stack.

Why host processes rather than compose? Two reasons. First, iteration: changing a line in `cmd/cs-control/main.go`, running `go build`, and restarting the binary is faster than rebuilding a container image and recreating the compose service. Second, debugging: attaching a debugger or strace to a host process is straightforward; attaching to a container service requires extra setup. Production runs the services as container images (see [Operators: Deployment (Kubernetes)](Operators-Deployment-Kubernetes)); dev runs them as host processes against the local stack.

## Health checks

`make stack-up` returns only when Tikti and codeQ answer. The compose file does not declare a healthcheck for KVRocks, which starts in under a couple of seconds on modern hardware; automated workflows (CI, scripted bootstraps) wrap the compose-up with a wait loop:

```sh
docker compose up -d
until redis-cli -p 6666 ping >/dev/null 2>&1; do sleep 0.5; done
```

Once the Sous services run, `/readyz` on each of them tells whether it reaches all three dependencies. It returns 200 only when KVRocks answers and codeQ accepts the installation's credential, which Tikti has to exchange for a token:

```sh
for port in 8080 8081 8082 8083 8084; do curl -s "http://localhost:$port/readyz"; echo; done
```

## Persistence and volumes

The compose file declares no named volumes. KVRocks state lives in the container's writable layer and disappears on `docker compose down`. This is correct for most dev workflows — a fresh state per session prevents accumulation of stale data. Developers who need cross-session persistence (e.g., to demo a long-running scenario) declare the named volume shown under [kvrocks](#kvrocks); `docker compose down -v` then deletes it for a clean reset.

Tikti and codeQ keep their data in `.stack/run` across `make stack-down` and `make stack-up`.

## Troubleshooting

These problems are common in the local stack.

**Port conflicts**: if another process on the host is using 6666, compose fails to bind. The fix is either to stop the conflicting process or to remap the port:

```yaml
services:
  kvrocks:
    ports:
      - "16666:6666"
```

After remapping, update the Sous config to point at the new host port (e.g., `localhost:16666`). The most common conflict is a previous compose run that did not clean up: `docker ps` reveals stale containers, and `docker compose down` cleans them. `make stack-up` stops with `port ... is in use by another process` when 16379, 18081 or 18082 is taken; stop that process. The variables `SOUS_STACK_REDIS_PORT`, `SOUS_STACK_TIKTI_PORT` and `SOUS_STACK_CODEQ_PORT` choose other ports, but `issuer_url` and `base_url` in the generated configuration must then be edited to match.

**Image pull failures**: the KVRocks image is pulled from a public registry, but air-gapped or restricted-network workstations may need a proxy or a mirror. Setting `HTTP_PROXY` and `HTTPS_PROXY` in the Docker daemon configuration is the usual fix; alternatively, push the image to an internal registry and patch the compose file to reference the internal tag. The image tag is pinned at `2.11.0` and should be fetched once and cached locally. `make stack-up` needs access to GitHub and to the Go module proxy on its first run.

**Fresh-state reset**: when development state gets confusing (corrupted activations, stale schedules, leftover queue entries), the cleanest fix is to reset all dependencies. Stop the Sous services, then:

```sh
docker compose down -v && docker compose up -d
make stack-down && rm -rf .stack/run && make stack-up && make stack-config
```

Removing `.stack/run` also discards the generated keys, so log the CLI in again with a new token.

**A service is not ready**: the answer of `/readyz` names the dependency. `CS_CODEQ_UNAVAILABLE` means codeQ is not running (see `.stack/run/codeq.log`), `CS_IDENTITY_UNAVAILABLE` means Tikti is not (see `.stack/run/tikti.log`), and `CS_CODEQ_NOT_CONNECTED` means the configuration holds a key from before a reset; run `make stack-config` and restart the services.

**KVRocks connection refused**: if the Sous service logs `connection refused` against `localhost:6666`, KVRocks did not bind. Check `docker compose logs kvrocks` for a startup error; the most common cause is a corrupted data directory after a hard kill. `docker compose down -v && docker compose up -d` resets it.

For most dev sessions, the workflow is: `docker compose up -d` and `make stack-up`, run the Sous services, develop, `make stack-down` and `docker compose down` when finished. After the first build, bringing the stack up and down has negligible cost.
