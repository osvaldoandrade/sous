# Developers: Prerequisites

To run Sous on your machine you need Go, a few command-line tools, and three local services that one command starts. This page installs and checks them. [Getting Started](Developers-Getting-Started) then starts the server and publishes a function.

If you deploy Sous to a cluster, read [Deployment: Kubernetes](Operators-Deployment-Kubernetes) instead. The dependencies are the same, but production also needs TLS, a hardened Tikti and database backups.

## What you need

| Tool | Needed for |
|---|---|
| Go 1.26 or newer | Building the server, the `cs` CLI and the local services |
| `git`, `redis-server` (with `redis-cli`), `openssl`, `curl`, `python3` | `make stack-up`, which starts the local services |
| `python3` | Also for `cs fn test` of a `cs-python` function |
| Docker | Optional: only for `make cadence-up` and `make quickstart` |

`make stack-up` needs no container runtime: it runs the services as local processes.

### Go

`go.mod` requires Go 1.26.12. Check yours with `go version`. An older Go either downloads the required release on first use or refuses to build, depending on your `GOTOOLCHAIN` setting. Sous does not need CGO.

`make build` writes the server, `bin/cs-server`, and the CLI, `bin/cs`. Run them from there, or add `bin/` to your `PATH`.

### Memory and network

- 8 GB of free RAM is more than enough for Sous and its services. They use almost no CPU while no function runs.
- A function that calls an outside API needs outbound network access from your machine, usually HTTPS. No inbound port is needed.
- A function reaches only the hosts in its manifest's `capabilities.http.allowHosts`, and only those that the tenant's [egress policy](Operators-Security#egress-allowlists) allows, when the tenant has one. `cs.http.fetch` to any other host fails.

## Start the local services

Run these commands from the root of the repository.

1. Build and start the services:

   ```bash
   make stack-up
   ```

   The first run builds them from source and takes a few minutes. It ends with one line for each service that is ready, and one that names the file with your API key.

2. Write the configuration that connects Sous to them:

   ```bash
   make stack-config
   ```

   It prints the path of the file, `.stack/run/sous.yaml`.

3. Check that the services answer and that Tikti issues tokens:

   ```bash
   curl -fsS http://127.0.0.1:18081/readyz
   curl -fsS http://127.0.0.1:18084/readyz
   curl -fsS -o /dev/null http://127.0.0.1:18082/metrics && echo codeQ is up
   make -s stack-token
   ```

   The first two lines check Tikti and CefasDB. The last prints an access token.

If all of them succeed, go on to [Getting Started](Developers-Getting-Started). Once the server runs, its `/readyz` confirms that CefasDB and codeQ accept its credentials.

## What the stack runs

| Service | What Sous uses it for |
|---|---|
| [CefasDB](Enabled-Services-CefasDB) | The database: functions, drafts, versions, aliases, activations, trigger bindings, and what functions store with `cs.kv` |
| [Tikti](Enabled-Services-Tikti-IAM) | Identity: issues the access tokens that you present to Sous, and that Sous presents to CefasDB and codeQ. It keeps its own state in a local Redis |
| [codeQ](Enabled-Services-codeQ) | The task queue for asynchronous work: API calls in async mode, schedule ticks, and messages on the topics that functions subscribe to. A synchronous call, such as an HTTP request, does not use it |

`hack/stack/versions.env` pins the version of each service. codeQ is the version whose Go clients Sous is built with, the one in `go.mod`. You do not create codeQ topics: a topic exists as soon as something publishes to it.

### Your tenant and API key

Sous issues no credentials and stores no passwords. Every request to the control plane or the gateway carries a Tikti access token, which Sous verifies with Tikti's published signing keys.

`make stack-up` creates what you need in Tikti:

- the **tenant** `acme-dev`, which owns the functions you publish;
- an API key of that tenant, in `.stack/run/sous-acme-dev.credential`. The CLI logs in with it. Its tokens carry the actions you need to create, publish and invoke functions, but not those to rotate or revoke signing keys;
- a user with the same actions. `make stack-token` prints an access token for it.

[Logging in](Developers-CLI#logging-in) explains what the CLI does with the key and where it keeps it.

### Use a Tikti you already run

1. Set `plugins.authn.tikti.issuer_url` and `plugins.authn.tikti.audience` in the Sous configuration to your installation.
2. Ask an administrator of a tenant there for an API key for that audience.
3. Make CefasDB and codeQ trust the same Tikti.

## Ports

These ports must be free on your machine:

| Port | Used by | Change it with |
|---|---|---|
| `16379` | Redis, for Tikti | `SOUS_STACK_REDIS_PORT` |
| `18081` | Tikti | `SOUS_STACK_TIKTI_PORT` |
| `18082` | codeQ | `SOUS_STACK_CODEQ_PORT` |
| `18083` | CefasDB, gRPC | `SOUS_STACK_CEFASDB_PORT` |
| `18084` | CefasDB, HTTP | `SOUS_STACK_CEFASDB_HTTP_PORT` |
| `18085` | codeQ, gRPC stream for workers | `SOUS_STACK_CODEQ_WORKER_PORT` |
| `18086` | codeQ, gRPC stream for producers | `SOUS_STACK_CODEQ_PRODUCER_PORT` |
| `8080` | Sous control plane | `cs_control.http.addr` |
| `8081` | Sous HTTP gateway | `cs_http_gateway.http.addr` |
| `8082` | Sous invoker: health, metrics, and the endpoint that other processes call | `cs_invoker_pool.http.addr` |
| `8084` | Sous Cadence poller: health and metrics. Only with the `cadence` role | `cs_cadence_poller.http.addr` |

The `SOUS_STACK_*` names are environment variables of `make`. The others are settings of the Sous configuration, whose service addresses must match the stack's ports. Each role of the server keeps its own port, also when one process runs several roles, and serves `/healthz`, `/readyz` and `/metrics` there.

## Reset the stack

```bash
make stack-reset
make stack-up
make stack-config
```

> **Warning:** `make stack-reset` deletes `.stack/run`: every function, version and activation, the queues, the accounts and their keys.

Your API key is one of the deleted keys, so log in again with the new `.stack/run/sous-acme-dev.credential`. The Sous server keeps nothing on disk.

## Optional tools

### Cadence

You need Cadence only to run functions as Cadence activities or workflows. HTTP, schedules and subscriptions work without it.

1. Run `make cadence-up`. It starts a Cadence server and Postgres in Docker Compose and registers the domain `sous-test`. `make cadence-down` stops them and deletes the database.
2. Check `cs_cadence_poller.cadence.addr` in the Sous configuration. It is the address of Cadence's gRPC API, port 7833.
3. Give your tenant the domain in `cs_cadence_poller.tenant_domains`.
4. Start the server with `cadence` among its `--roles`. The role is not one of the defaults.

The domain, the task list, the worker identity and the number of pollers belong to each worker binding, not to the configuration. See [Cadence Activities](Event-Sources-Cadence-Activities).

### Vault

By default Sous reads function secrets from a map in its own configuration (`plugins.secrets.driver: memory`), which is enough for development. The driver `vault` reads them from the KV v2 engine of HashiCorp Vault and is the one for production.

To try it on your machine:

1. Run the official `vault` container in dev mode.
2. Store a few secrets under the mount that `plugins.secrets.vault.kv_mount` names.
3. Export `VAULT_TOKEN`.
4. Set `plugins.secrets.vault.addr`, and set `plugins.secrets.driver` to `vault`.

[Vault Secrets](Enabled-Services-Vault-Secrets) describes the paths and the settings.

### Editor and language tools

- **`cs-js` and `cs-python`:** any editor that writes UTF-8. The bundle is `manifest.json` and the source file, `function.js` or `function.py`. There is no build step.
- **`cs-wasm`:** also the toolchain of your source language, for example Rust or TinyGo, because the bundle carries a compiled `module.wasm`.

`cs fn init` writes type declarations for JavaScript and Python that editors can read.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| The build stops with `go.mod requires go >= 1.26.12` | Your Go is older and may not download a newer one | Install Go 1.26 or newer |
| `make stack-up` stops with `port ... is in use by another process` | Another program holds a port of the stack | Stop it, or choose [another port](#ports) |
| `make stack-up` stops with `Tikti gave no API key` | An older version of the script created the stack, with Tikti clients that do not allow what the keys need now | [Reset the stack](#reset-the-stack) |
| `make stack-up` stops and says that the stack holds what another release of codeQ stored | codeQ opens only the data of its own release | [Reset the stack](#reset-the-stack) |
| The server's `/readyz` returns `CS_STORAGE_UNAVAILABLE`, `CS_CODEQ_UNAVAILABLE` or `CS_IDENTITY_UNAVAILABLE` | CefasDB, codeQ or Tikti does not answer | Start the stack with `make stack-up` |
| A command stops with `the access token of profile ... expired at ...` | You logged in with `--token`. Only a login with an API key renews its token | `cs auth login --credential-file .stack/run/sous-acme-dev.credential` |
| A `curl` call returns `CS_AUTHN_EXPIRED_TOKEN` | The token you passed expired | Take a fresh one from `cs auth token` |
| `cs auth login --tenant <tenant>` fails | The key belongs to another tenant | Log in with a key of the tenant you want. `cs auth whoami` prints the tenant of your session |
| A request returns `CS_AUTHZ_RESOURCE_MISMATCH` | The URL names a tenant other than your token's | Use your own tenant in the URL, `acme-dev` on the local stack |

[Runbooks](Operators-Runbooks) covers the problems of a running installation.

## Next steps

- [Getting Started](Developers-Getting-Started): start the server, publish a function and call it.
- [Using Sous](Developers-Using-Sous): functions, versions, aliases and who may call them.
- [CLI](Developers-CLI): profiles, local tests and scripting.
