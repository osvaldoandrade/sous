# Sous

Sous runs functions for automation that agents and people write. You
publish a JavaScript, Python or WebAssembly function with the `cs` CLI and
call it over HTTP, on a schedule, from a codeQ queue or as a Cadence
activity.

- **Versioned and recorded.** Versions are immutable, and aliases move
  between them. Every call is recorded with its logs.
- **Limited.** Each function runs in a process of its own, within its
  memory, time and output limits. It reaches the key-value store, queues and
  hosts only as its manifest allows.
- **No fake modes.** Sous runs with three services, locally as in
  production: [Tikti](https://github.com/osvaldoandrade/tikti) for identity,
  [CefasDB](https://github.com/CefasDB/cefasdb-core) for state and
  [codeQ](https://github.com/osvaldoandrade/codeq) for queues.

## Quickstart

With Docker and Go:

```bash
git clone https://github.com/osvaldoandrade/sous.git && cd sous
make quickstart
```

This builds and starts Tikti, CefasDB, codeQ and Sous in Docker Compose. It
logs `bin/cs` in as a development tenant, then publishes and invokes
[examples/hello](examples/hello). The first run builds every image and takes
several minutes. Then:

```bash
bin/cs --help                  # every command; each one takes -o json, yaml or table
bin/cs fn init myfn            # a new function from a template
bin/cs fn test myfn            # run it on this machine
make compose-down              # stop
```

[examples/](examples) has more functions to publish, and
[CONTRIBUTING.md](CONTRIBUTING.md) shows how to run the same services
without Docker.

## Install the CLI

- **Release:** download `cs-<os>-<arch>` from the
  [latest release](https://github.com/osvaldoandrade/sous/releases/latest)
  and check it against `SHA256SUMS.txt`.
- **npm:** `npm install -g @osvaldoandrade/cs` downloads the binary of the
  matching release.
- **From source,** with `git` and `go`:

  ```bash
  curl -fsSL https://raw.githubusercontent.com/osvaldoandrade/sous/main/install.sh | sh
  ```

`cs auth login` takes a Tikti API key of your tenant. See
[CLI](wiki/Developers-CLI.md).

## Run the server

`cs-server` is one binary, and `--roles` chooses what a process does:

- `control`: the API that publishes and manages functions, on `:8080`;
- `gateway`: HTTP calls to functions, on `:8081`;
- `invoker`: runs the functions;
- `cadence`: polls Cadence for activities.

The default is the first three in one process. Each release publishes the
binary and the image `ghcr.io/osvaldoandrade/sous/cs-server`.
[deploy/helm/code-sous](deploy/helm/code-sous) runs it on Kubernetes, and
[config.example.yaml](config.example.yaml) shows every setting. Start with
[Architecture](wiki/Operators-Architecture.md) and
[Configuration Reference](wiki/Operators-Configuration-Reference.md).

## Documentation

The [wiki](https://github.com/osvaldoandrade/sous/wiki) is the manual. Its
source is [wiki/](wiki/Home.md), and `make test` checks it like code.

- [Getting Started](wiki/Developers-Getting-Started.md)
- Functions in [JavaScript](wiki/Creating-Functions-JavaScript.md),
  [Python](wiki/Creating-Functions-Python.md) and
  [WebAssembly](wiki/Creating-Functions-WebAssembly.md). The types of what a
  function receives are in [internal/runtime/types](internal/runtime/types).
- [REST API](wiki/Developers-REST-API.md). The server also serves its
  OpenAPI document at `/v1/openapi.json`.
- [Security](wiki/Operators-Security.md): what Sous promises and what it
  does not.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the
[code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately, as
[SECURITY.md](SECURITY.md) explains.

## License

[MIT](LICENSE).
