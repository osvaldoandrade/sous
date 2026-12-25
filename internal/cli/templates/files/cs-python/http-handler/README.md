HTTP handler in Python. Try it with `cs fn test . --event event.json`, which needs a `python3` on the `PATH`.

## Request and response

`handle(event, ctx)` in `function.py`, which `@cs.handler` marks, is called
with the event and the context of each invocation, and returns the response:
`{"statusCode", "headers", "body", "isBase64Encoded"}`, or any other value,
which answers 200 with the value as JSON. A function named `handler` needs no
mark. `cs.pyi` declares both, and the module `cs`. See
https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-Python.

## Platform

`import cs` gives the function the platform: `cs.log`, `cs.kv`,
`cs.codeq.publish`, `cs.http.fetch`, `cs.env`, `cs.invoke`, and `cs.cadence`
for a heartbeat and for the calls that start and talk to workflows, within
the capabilities of `manifest.json`. What the function prints is a
line of its log. A call that fails raises `cs.HostError`; raise
`cs.CsError(code, message, retryable=...)` to fail with a code of your own.

## Types

`cs.pyi`, next to `function.py`, declares the module `cs` for an editor or
a type checker. The distribution `sous-function` ships the same stubs:
`pip install sous-function` in the environment of the editor, and `cs.pyi`
may go.
