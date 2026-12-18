# Examples

Functions to start from. Each directory is a bundle: `manifest.json`, the
entry file of its runtime, an `event.json` to call it with, and the
`expected.json` answer that `go test ./examples/` checks.

| Example | Runtime | Shows |
| --- | --- | --- |
| [hello](hello) | cs-js | the handler, its context, a log line and a JSON answer |
| [counter](counter) | cs-js | `cs.kv` limited by the manifest to keys under `count:` |
| [hello-python](hello-python) | cs-python | the request on standard input and the answer on standard output |

The JavaScript examples check their calls in an editor with
[cs.d.ts](../internal/runtime/types/cs.d.ts). The Python one is described by
[cs_python.pyi](../internal/runtime/types/cs_python.pyi).

## Run one on this machine

```bash
make build
bin/cs fn test --path examples/hello --event examples/hello/event.json
```

`cs fn test` runs the function without the platform. Its `cs.kv` lasts as
long as the command, and `cs.codeq.publish` sends nothing.

## Publish one

With the platform running and the CLI logged in (`make quickstart`, or see
[CONTRIBUTING.md](../CONTRIBUTING.md)):

```bash
bin/cs fn create counter
bin/cs fn draft upload counter --path examples/counter            # prints the draft_id
bin/cs fn publish counter --draft <draft_id> --alias prod \
  --invoke-http-roles cs:function:invoke:api,cs:function:invoke:http
bin/cs fn invoke counter@prod --event examples/counter/event.json
```

`--invoke-http-roles` names who may invoke the version, through the API
and the gateway. A version published without it cannot be invoked by
anyone. The development tenant's key carries the two roles above.

Invoke it twice and the count goes up: on the platform, `cs.kv` is the
tenant's store in CefasDB.

`cs fn create hello-python --runtime cs-python` creates a Python function
the same way. It runs only where `cs-server` finds `python3`: on the server
that `make stack-up` and [Getting Started](../wiki/Developers-Getting-Started.md)
run on this machine, but not in the server image of `make quickstart`, which
has no Python and answers `RuntimeUnavailable`.
