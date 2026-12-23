# The module cs: the platform as a cs-python function sees it. The runtime of
# the interpreter (cs_runtime.py) runs this file as the module cs, which it
# installs in sys.modules before function.py loads, so that no file of the
# bundle takes its place; then it gives it its transport, _transport, which
# makes the host calls over the bridge to the runner and writes the lines of
# the log. Every call is checked by the runner, with the host of the
# invocation: what this module does in the interpreter decides nothing.
# internal/runtime/types/cs_python.pyi declares what it offers.
import base64 as _base64
import json as _json

# The transport of the interpreter, which the runtime sets: call(op, args)
# and log(level, values).
_transport = None
_MISSING = object()
# The functions handler marked, in the order function.py marked them, which
# the runtime reads once function.py loaded.
_marked = []


def handler(function):
    """Marks function as the handler, which the runtime calls with the event
    and the ctx of each invocation in place of a function named handler, and
    returns it as it is: @cs.handler on the line above its def. function.py
    marks one function at most."""
    if not callable(function):
        raise TypeError("cs.handler marks a function: write @cs.handler on the line above its def, not %s" % type(function).__name__)
    _marked.append(function)
    return function


class CsError(Exception):
    """A failure with a code: one the function chooses, a code of its own,
    what it says, and whether running the work again may succeed (None says
    nothing); or, as a HostError, the failure of a host call."""

    def __init__(self, code, message, retryable=None):
        super().__init__(code, message, retryable)
        self.code = str(code)
        self.message = str(message)
        self.retryable = None if retryable is None else bool(retryable)

    def __str__(self):
        return "%s: %s" % (self.code, self.message)


class HostError(CsError):
    """A host call failed: code is the code of the platform, message what
    happened, retryable whether making the call again may succeed. A call of
    invoke whose function failed on purpose has the failure that function
    chose as function_error, a CsError; any other has None."""

    def __init__(self, code, message, retryable=False, function_error=None):
        super().__init__(code, message, bool(retryable))
        self.function_error = function_error
        self._call = None


def _host_error(error, call):
    """The HostError of call, a host call the runner answered with error."""
    chosen = error.get("functionError")
    if chosen is not None:
        chosen = CsError(chosen.get("code"), chosen.get("message"), chosen.get("retryable"))
    failure = HostError(error.get("code"), error.get("message"), error.get("retryable"), chosen)
    failure._call = call
    return failure


def _call(op, args):
    return _transport.call(op, args)


def _log(level, values):
    _transport.log(level, values)


class log:
    """Lines of the activation's log: each value a string as it is and
    anything else as JSON, joined by spaces."""

    @staticmethod
    def info(*values):
        _log("info", values)

    @staticmethod
    def warn(*values):
        _log("warn", values)

    @staticmethod
    def error(*values):
        _log("error", values)


class kv:
    """The key-value store of the tenant, within the prefixes and ops of the
    manifest. Values are JSON."""

    @staticmethod
    def get(key):
        return _call("kv.get", {"key": key})

    @staticmethod
    def set(key, value, ttl_seconds=0):
        _call("kv.set", {"key": key, "value": value, "ttlSeconds": ttl_seconds})

    @staticmethod
    def delete(key):
        _call("kv.del", {"key": key})

    @staticmethod
    def incr(key, by=1, ttl_seconds=0):
        return _call("kv.incr", {"key": key, "by": by, "ttlSeconds": ttl_seconds})

    @staticmethod
    def set_if(key, value, *, if_absent=False, equals=_MISSING, ttl_seconds=0):
        args = {"key": key, "value": value, "ifAbsent": bool(if_absent), "ttlSeconds": ttl_seconds}
        if equals is not _MISSING:
            args["equals"] = equals
        return _call("kv.setIf", args)


class codeq:
    """Messages on the codeQ topics the manifest lists."""

    @staticmethod
    def publish(topic, payload):
        _call("codeq.publish", {"topic": topic, "payload": payload})


class FetchResponse:
    """The response of cs.http.fetch: its status, its headers by their names
    in lower case, and its body as bytes."""

    __slots__ = ("status", "headers", "body")

    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers
        self.body = body

    def text(self, encoding="utf-8", errors="strict"):
        return self.body.decode(encoding, errors)

    def json(self):
        return _json.loads(self.body)

    def __repr__(self):
        return "<cs.FetchResponse %s, %d bytes>" % (self.status, len(self.body))


class http:
    """Requests to the hosts the manifest allows and the tenant's egress
    policy lets through, made by the platform."""

    @staticmethod
    def fetch(url, *, method="GET", headers=None, body=None, json=_MISSING, timeout_ms=0):
        sent = {str(k): str(v) for k, v in (headers or {}).items()}
        args = {"url": url, "method": method, "headers": sent, "timeoutMs": timeout_ms}
        if json is not _MISSING:
            if body is not None:
                raise ValueError("cs.http.fetch takes body or json, not both")
            body = _json.dumps(json, separators=(",", ":"), allow_nan=False)
            if not any(k.lower() == "content-type" for k in sent):
                sent["content-type"] = "application/json"
        if isinstance(body, (bytes, bytearray, memoryview)):
            args["body"] = _base64.b64encode(bytes(body)).decode("ascii")
            args["isBase64Encoded"] = True
        elif body is not None:
            if not isinstance(body, str):
                raise TypeError("the body of cs.http.fetch is str or bytes, not %s" % type(body).__name__)
            args["body"] = body
        answer = _call("http.fetch", args)
        data = answer.get("body") or ""
        raw = _base64.b64decode(data) if answer.get("isBase64Encoded") else data.encode()
        return FetchResponse(answer.get("status"), answer.get("headers") or {}, raw)


class env:
    """The secrets the version's configuration names."""

    @staticmethod
    def get(name):
        return _call("env.get", {"name": name})

    @staticmethod
    def list():
        return _call("env.list", {})


class cadence:
    """The Cadence activity the invocation runs, if it runs one."""

    @staticmethod
    def heartbeat(details=None):
        _call("cadence.heartbeat", {"details": details})


class InvokeResponse(dict):
    """What a function that invoke called answered, under the response rule:
    activationId, statusCode, headers, body and isBase64Encoded, the response
    itself, which a function may return as its own. json() and text() read
    the body, as in cs-js."""

    def text(self):
        """The body as text, decoded from base64 when it is."""
        body = self.get("body") or ""
        if self.get("isBase64Encoded"):
            return _base64.b64decode(body).decode("utf-8", "replace")
        return body

    def json(self):
        """The body decoded from JSON, or None when there is none."""
        text = self.text()
        return _json.loads(text) if text else None


def invoke(ref, event=None, timeout_ms=0):
    """Calls the function ref names, [namespace/]function[@alias|@version],
    one of capabilities.invoke of the manifest, with event, and returns what
    it answered. A function that failed raises a HostError, CS_INVOKE_FAILED,
    with the failure it chose, if it chose one, as function_error."""
    return InvokeResponse(_call("invoke", {"ref": ref, "event": event, "timeoutMs": timeout_ms}))


# The documents a handler gets and returns, for annotations: cs_python.pyi
# declares their fields.
class Ref(dict):
    pass


class Trigger(dict):
    pass


class Principal(dict):
    pass


class Context(dict):
    pass


class Response(dict):
    pass


__all__ = ["CapabilityDenied", "Context", "CsError", "FetchResponse", "HostError", "InvokeResponse", "Principal", "Ref",
           "Response", "Trigger", "cadence", "codeq", "env", "handler", "http", "invoke", "kv", "log"]
