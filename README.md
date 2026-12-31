# Sous

Sous runs your functions. Write one in JavaScript, Python or WebAssembly,
publish it with the `cs` CLI, and call it over HTTP, on a schedule, from a
queue or as a Cadence activity.

```js
// function.js
export default function hello(event, ctx) {
  const name = event.name || "world";
  return {
    statusCode: 200,
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ message: `hello, ${name}` }),
  };
}
```

- **Versioned.** Each publish creates an immutable version. An alias such as
  `prod` points at the one in use; move it to promote or roll back.
- **Limited.** A function runs in its own process, with the time, memory and
  access that its `manifest.json` gives it.
- **Recorded.** Sous keeps the result and the log of every call.

## Try it

You need Docker and Go.

```bash
git clone https://github.com/osvaldoandrade/sous.git && cd sous
make quickstart
```

This starts Sous and the three services it runs with
([Tikti](https://github.com/osvaldoandrade/tikti) for identity,
[CefasDB](https://github.com/CefasDB/cefasdb-core) for state,
[codeQ](https://github.com/osvaldoandrade/codeq) for queues), then publishes
and calls [examples/hello](examples/hello). The first run takes several
minutes.

Now write your own:

```bash
bin/cs fn init myfn      # a new function from a template
bin/cs fn test myfn      # run it on this machine, without the server
bin/cs fn deploy myfn --alias prod \
  --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http
bin/cs invoke myfn@prod  # call the published version; prints the ID of the call
bin/cs logs <id>         # the log of that call
make compose-down        # stop everything
```

## Install the CLI

- **npm:** `npm install -g @osvaldoandrade/cs`
- **Binary:** `cs-<os>-<arch>` from the
  [latest release](https://github.com/osvaldoandrade/sous/releases/latest)
- **Source:** `curl -fsSL https://raw.githubusercontent.com/osvaldoandrade/sous/main/install.sh | sh`

Then log in with a Tikti API key of your tenant: `cs auth login`.

## Run the server

`cs-server` is one binary, published with each release as a download and as
the image `ghcr.io/osvaldoandrade/sous/cs-server`. Its Helm chart is in
[deploy/helm/code-sous](deploy/helm/code-sous), and
[config.example.yaml](config.example.yaml) shows every setting. Start with
[Architecture](wiki/Operators-Architecture.md).

## Documentation

The [wiki](https://github.com/osvaldoandrade/sous/wiki) is the manual; its
source is in [wiki/](wiki/Home.md).

| To | Read |
|---|---|
| Publish your first function | [Getting Started](wiki/Developers-Getting-Started.md) |
| Write functions | [JavaScript](wiki/Creating-Functions-JavaScript.md), [Python](wiki/Creating-Functions-Python.md), [WebAssembly](wiki/Creating-Functions-WebAssembly.md) |
| Use the CLI, the API and the SDKs | [CLI](wiki/Developers-CLI.md), [REST API](wiki/Developers-REST-API.md), [Clients](wiki/Developers-Clients.md) |
| Run Sous in production | [Configuration](wiki/Operators-Configuration-Reference.md), [Security](wiki/Operators-Security.md) |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report vulnerabilities privately, as
[SECURITY.md](SECURITY.md) explains. Licensed under [MIT](LICENSE).
