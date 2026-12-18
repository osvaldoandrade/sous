# code-sous

`code-sous` is a function execution layer for agent-built automation.

## Documentation

Complete documentation lives at the project's GitHub wiki:
https://github.com/osvaldoandrade/sous/wiki — start with the Home page for
role-based reading paths (developers, operators, contributors). The local
`wiki/` directory in this repository is the writable source for those pages;
see `wiki/README.md` for the publishing workflow.

## Repository layout

- Server: `cmd/cs-server`, one binary whose `--roles` choose what a process
  does. The roles are under `internal/roles/`: `control` (control plane API),
  `gateway` (HTTP gateway), `invoker` (runs the functions) and `poller`
  (Cadence).
- CLI: `cmd/cs-cli`
- Shared libraries under `internal/`

## Build and test

```bash
make test
make build
```

## Install CLI

Requires `git` and `go`.

macOS, Linux, and Windows via Git Bash/MSYS2/Cygwin/WSL:

```bash
curl -fsSL https://raw.githubusercontent.com/osvaldoandrade/sous/main/install.sh | sh
```

Or via npm, which installs a prebuilt binary from GitHub Releases:

```bash
npm install -g @osvaldoandrade/cs@latest
```

## Configuration

Copy and edit the example file, then point each service at it:

```bash
cp config.example.yaml config.yaml
```

Each service reads `--config config.yaml`. Plugin drivers are configured under
the `plugins` block (`plugins.authn.driver`, `plugins.persistence.driver`,
`plugins.messaging.driver`). The wiki's Operators-Configuration-Reference page
documents every field.

## Local dependencies

Sous runs with Tikti (identity), CefasDB (database) and codeQ (queue), and
does not become ready without any of them:

```bash
make stack-up
```

This builds the pinned release of each service, runs them as local processes
and creates a development tenant, `acme-dev`. No container runtime is needed,
only `git`, `go`, `redis-server` (Tikti's own storage), `openssl`, `curl` and
`python3`. `make stack-down` stops them.

With Docker, one command runs the same services and Sous itself as
containers, and the next section can be skipped:

```bash
make compose-up        # build and start everything; Sous answers on :8080 and :8081
make compose-login     # log the cs CLI in as acme-dev
```

The two stacks use the same ports, so run one at a time. See the wiki's
Operators-Deployment-Docker-Compose page for both.

## Run services locally

```bash
make build
make stack-config      # writes .stack/run/sous.yaml for the local stack
```

Then start the server:

```bash
./bin/cs-server --config .stack/run/sous.yaml
```

That is a whole installation in one process: the control plane on `:8080`,
the HTTP gateway on `:8081` and the invoker. `--roles` runs a part of it, for
example `--roles invoker` in one process and `--roles control,gateway` in
another, which then needs `cs_invoker_pool.url` in the configuration;
`--roles cadence` adds the Cadence poller.

A call whose caller waits runs the function directly, without a queue. What
nobody waits for (async calls, schedules, subscriptions) goes through codeQ.

`make test-stack` runs the tests that need these services, among them the
whole path from publishing a function to rolling it back. `make bench-sync`
measures the latency of a synchronous call on the running stack.

## CLI quickstart

```bash
./bin/cs auth login --credential-file .stack/run/sous-acme-dev.credential
./bin/cs auth whoami
./bin/cs fn init reconcile
./bin/cs fn test --path reconcile
```

`cs auth login` takes a Tikti API key of the tenant, here the one that
`make stack-up` created, asks `cs-control` where Tikti is, and keeps the
session alive by renewing its access token. See the wiki's Developers-CLI page
for the full command reference.
