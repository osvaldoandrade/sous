HTTP handler in Python. Try it with `cs fn test . --event event.json`, which needs a `python3` on the `PATH`.

## Request and response

The function is a script: it reads `{"event": ..., "ctx": ...}` from standard
input and prints `{"statusCode", "headers", "body", "isBase64Encoded"}` on the
last line of standard output. `cs_python.pyi` declares both. See
https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-Python.

## Log

`cs_log(level, message)` writes a line to the log of the activation; it is a
builtin of the runtime, with no import.
