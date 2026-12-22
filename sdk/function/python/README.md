# sous-function

Types for functions written for cs-python, the Python runtime of [Sous](https://github.com/osvaldoandrade/sous).

A cs-python function is `function.py` with a top-level `handler(event, ctx)`, or a function of another name that `@cs.handler` marks. The runtime installs the module `cs` before `function.py` loads. Through `cs`, the function reaches the platform: the log, the key-value store, codeQ, HTTP, its secrets, Cadence and other functions.

This distribution only gives `import cs` its types, for mypy, pyright and editors. It is stub-only ([PEP 561](https://peps.python.org/pep-0561/)), so it installs `cs-stubs` and no module `cs`. Only the runtime has a `cs` module, and the function never ships this package.

```sh
pip install sous-function
```

```python
import cs


def handler(event, ctx: cs.Context) -> cs.Response:
    visits = cs.kv.incr("visits:" + ctx["function"])
    cs.log.info("visit", visits)
    try:
        cs.codeq.publish("visits.counted", {"n": visits})
    except cs.HostError as e:
        if not e.retryable:
            raise cs.CsError("PUBLISH_REFUSED", str(e), retryable=False)
        raise
    return {"statusCode": 200, "body": f"visit {visits}"}
```

`cs fn init --runtime python` writes the same declarations next to `function.py` as `cs.pyi`. Install the package to keep them in one place across functions, or keep `cs.pyi`; they are the same file.

The stubs are `internal/runtime/types/cs_python.pyi` of the repository. The tests there hold that file to the module the runtime installs, and hold this distribution to that file. See [Creating Functions: Python](https://github.com/osvaldoandrade/sous/wiki/Creating-Functions-Python).

The version of the distribution is the version of Sous it describes.
