# The runtime of a cs-python interpreter. The runner writes it next to
# function.py, as __cs_runtime.py, and the bootstrap runs it once the limits
# of the process and the audit hook are in place (interpreter.go), before any
# code of the function. It makes the module cs, which a bundle cannot shadow,
# turns what the function prints into lines of its log, loads function.py and
# serves the requests of the runner.
#
# The runner and the interpreter talk over a bridge of two pipes: the
# interpreter reads the runner's frames on one descriptor and writes its own on
# another. A frame is the length of a JSON document, four bytes in network
# order, then the document. The interpreter says it is ready once function.py
# is loaded; the runner sends it a request; the interpreter calls the handler,
# sends the host calls of the function and the lines it logs while it runs,
# and answers the request with what the handler returned or how it failed. The
# runner then closes its side, which ends the interpreter. See protocol.go.
import io
import itertools
import json as _json
import os
import struct
import sys
import threading
import types

# The bridge of the interpreter, and the streams the function prints to, once
# serve set them up.
_bridge = None
_streams = ()
_MISSING = object()
# A line of the log longer than this goes out in parts.
_MAX_LINE = 64 << 10
# The file this runtime runs from, which tracebacks leave out.
_HERE = (lambda: None).__code__.co_filename


class _TooLarge(ValueError):
    """A message larger than a frame the runner reads."""

    __module__ = "cs"


class _Bridge:
    """The interpreter's side of the bridge.

    Frames are written whole under a lock. Whichever thread waits for a frame
    reads the next ones and keeps those meant for other threads, so that the
    threads of a function may make host calls at once."""

    def __init__(self, rfd, wfd, max_frame):
        # Read ahead, so that a frame's header and payload come in one read.
        self._rfile = io.BufferedReader(io.FileIO(rfd, "r", closefd=False), 64 << 10)
        self._wfd = wfd
        self._max = max_frame
        self._wlock = threading.Lock()
        self._rlock = threading.Lock()
        self._ids = itertools.count(1)
        self._answers = {}
        self._requests = []
        self._ended = False

    def encode(self, message):
        data = _json.dumps(message, separators=(",", ":"), allow_nan=False).encode()
        if len(data) > self._max:
            raise _TooLarge("it takes %d bytes as JSON, more than the %d the bridge carries" % (len(data), self._max))
        return data

    def write(self, data):
        frame = struct.pack(">I", len(data)) + data
        with self._wlock:
            view = memoryview(frame)
            while view:
                view = view[os.write(self._wfd, view):]

    def send(self, message):
        self.write(self.encode(message))

    def _read(self, n):
        buf = bytearray(n)
        view = memoryview(buf)
        got = 0
        while got < n:
            read = self._rfile.readinto(view[got:])
            if not read:
                raise EOFError
            got += read
        return buf

    def _receive(self):
        (size,) = struct.unpack(">I", self._read(4))
        return _json.loads(self._read(size))

    def wait(self, call=None):
        """The answer to call or, without one, the next request; None once
        the runner closed its side."""
        with self._rlock:
            while True:
                if call is None and self._requests:
                    return self._requests.pop(0)
                if call is not None and call in self._answers:
                    return self._answers.pop(call)
                if self._ended:
                    return None
                try:
                    message = self._receive()
                except EOFError:
                    self._ended = True
                    continue
                if message.get("type") == "answer":
                    self._answers[message.get("id")] = message
                else:
                    self._requests.append(message)

    def call(self, op, args):
        call = next(self._ids)
        # A value that cannot be sent raises here, before anything is.
        self.write(self.encode({"type": "call", "id": call, "op": op, "args": args}))
        answer = self.wait(call)
        if answer is None:
            raise HostError("CS_INTERNAL", "the invocation ended before %s answered" % op, False)
        error = answer.get("error")
        if error is not None:
            failure = HostError(error.get("code"), error.get("message"), bool(error.get("retryable")))
            failure._call = call
            raise failure
        return answer.get("value")

    def log(self, level, values):
        try:
            data = self.encode({"type": "log", "level": level, "values": list(values)})
        except (TypeError, ValueError, RecursionError):
            # A character takes at most 12 bytes in the JSON of a frame.
            text = " ".join(_text(v) for v in values)[: self._max // 16]
            data = self.encode({"type": "log", "level": level, "values": [text]})
        self.write(data)


def _text(value):
    if isinstance(value, str):
        return value
    try:
        return _json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        return str(value)


class _Stream(io.TextIOBase):
    """sys.stdout or sys.stderr of the function: each line written to it is
    a line of its log, at the level of the stream. Each thread writes lines
    of its own, so that the threads of a function that print at once do not
    mix their lines."""

    def __init__(self, level):
        super().__init__()
        self._level = level
        self._pending = {}
        self._lock = threading.Lock()

    @property
    def encoding(self):
        return "utf-8"

    @property
    def errors(self):
        return "strict"

    def writable(self):
        return True

    def isatty(self):
        return False

    def write(self, s):
        if not isinstance(s, str):
            raise TypeError("write() argument must be str, not %s" % type(s).__name__)
        me = threading.get_ident()
        with self._lock:
            lines = (self._pending.pop(me, "") + s).split("\n")
            rest = lines.pop()
            if len(rest) > _MAX_LINE:
                lines.append(rest)
            elif rest:
                self._pending[me] = rest
            for line in lines:
                if line:
                    _bridge.log(self._level, (line,))
        return len(s)

    def flush(self):
        # A line goes out when it ends, or when the request does.
        pass

    def drain(self):
        with self._lock:
            lines, self._pending = list(self._pending.values()), {}
            for line in lines:
                _bridge.log(self._level, (line,))


class _NoInput(io.TextIOBase):
    """sys.stdin of the function, which has nothing to read: the request is
    the arguments of the handler. A script written for the earlier protocol,
    which read its request here, is told so."""

    def readable(self):
        return True

    def read(self, size=-1):
        raise RuntimeError(
            "cs-python has no standard input: it calls handler(event, ctx), a function at the top level of "
            "function.py, with the event and the ctx of the request, and what the handler returns is the answer"
        )

    def readline(self, size=-1):
        return self.read()


def _drain():
    for stream in _streams:
        try:
            stream.drain()
        except Exception:
            pass


class CsError(Exception):
    """A failure with a code: one the function chooses, a code of its own,
    what it says, and whether running the work again may succeed (None says
    nothing); or, as a HostError, the failure of a host call."""

    __module__ = "cs"

    def __init__(self, code, message, retryable=None):
        super().__init__(code, message, retryable)
        self.code = str(code)
        self.message = str(message)
        self.retryable = None if retryable is None else bool(retryable)

    def __str__(self):
        return "%s: %s" % (self.code, self.message)


class HostError(CsError):
    """A host call failed: code is the code of the platform, message what
    happened, retryable whether making the call again may succeed."""

    __module__ = "cs"

    def __init__(self, code, message, retryable=False):
        super().__init__(code, message, bool(retryable))
        self._call = None


def _call(op, args):
    return _bridge.call(op, args)


class log:
    """Lines of the activation's log: each value a string as it is and
    anything else as JSON, joined by spaces."""

    __module__ = "cs"

    @staticmethod
    def info(*values):
        _bridge.log("info", values)

    @staticmethod
    def warn(*values):
        _bridge.log("warn", values)

    @staticmethod
    def error(*values):
        _bridge.log("error", values)


class kv:
    """The key-value store of the tenant, within the prefixes and ops of the
    manifest. Values are JSON."""

    __module__ = "cs"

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

    __module__ = "cs"

    @staticmethod
    def publish(topic, payload):
        _call("codeq.publish", {"topic": topic, "payload": payload})


class FetchResponse:
    """The response of cs.http.fetch: its status, its headers by their names
    in lower case, and its body as bytes."""

    __module__ = "cs"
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

    __module__ = "cs"

    @staticmethod
    def fetch(url, *, method="GET", headers=None, body=None, json=_MISSING, timeout_ms=0):
        import base64

        sent = {str(k): str(v) for k, v in (headers or {}).items()}
        args = {"url": url, "method": method, "headers": sent, "timeoutMs": timeout_ms}
        if json is not _MISSING:
            if body is not None:
                raise ValueError("cs.http.fetch takes body or json, not both")
            body = _json.dumps(json, separators=(",", ":"), allow_nan=False)
            if not any(k.lower() == "content-type" for k in sent):
                sent["content-type"] = "application/json"
        if isinstance(body, (bytes, bytearray, memoryview)):
            args["body"] = base64.b64encode(bytes(body)).decode("ascii")
            args["isBase64Encoded"] = True
        elif body is not None:
            if not isinstance(body, str):
                raise TypeError("the body of cs.http.fetch is str or bytes, not %s" % type(body).__name__)
            args["body"] = body
        answer = _call("http.fetch", args)
        data = answer.get("body") or ""
        raw = base64.b64decode(data) if answer.get("isBase64Encoded") else data.encode()
        return FetchResponse(answer.get("status"), answer.get("headers") or {}, raw)


class env:
    """The secrets the version's configuration names."""

    __module__ = "cs"

    @staticmethod
    def get(name):
        return _call("env.get", {"name": name})

    @staticmethod
    def list():
        return _call("env.list", {})


class cadence:
    """The Cadence activity the invocation runs, if it runs one."""

    __module__ = "cs"

    @staticmethod
    def heartbeat(details=None):
        _call("cadence.heartbeat", {"details": details})


# The documents a handler gets and returns, for annotations: cs_python.pyi
# declares their fields.
class Ref(dict):
    __module__ = "cs"


class Trigger(dict):
    __module__ = "cs"


class Principal(dict):
    __module__ = "cs"


class Context(dict):
    __module__ = "cs"


class Response(dict):
    __module__ = "cs"


_PUBLIC = ("log", "kv", "codeq", "http", "env", "cadence", "HostError", "CsError", "FetchResponse",
           "Ref", "Trigger", "Principal", "Context", "Response")


def _module(denied):
    cs = types.ModuleType("cs", "The platform as a cs-python function sees it.")
    for name in _PUBLIC:
        setattr(cs, name, globals()[name])
    cs.CapabilityDenied = denied
    cs.__all__ = sorted(_PUBLIC + ("CapabilityDenied",))
    return cs


def _traceback(e):
    import traceback

    report = traceback.TracebackException.from_exception(e)
    report.stack = traceback.StackSummary.from_list([f for f in report.stack if f.filename != _HERE])
    return "".join(report.format()).rstrip("\n")


def _failure(e):
    if isinstance(e, HostError) and e._call is not None:
        return {"kind": "host", "call": e._call, "message": _traceback(e)[: _bridge._max // 16]}
    if isinstance(e, CsError):
        return {"kind": "function", "code": e.code, "message": e.message, "retryable": e.retryable}
    return {"kind": "exception", "message": _traceback(e)[: _bridge._max // 16]}


def _load(path, denied):
    module = types.ModuleType("function")
    module.__file__ = path
    sys.modules["function"] = module
    try:
        with open(path, "rb") as f:
            code = compile(f.read(), path, "exec")
        exec(code, module.__dict__)
    except (denied, MemoryError):
        raise
    except Exception as e:
        _drain()
        _bridge.send({"type": "error", "id": 0, "error": _failure(e)})
        return None
    handler = module.__dict__.get("handler")
    if not callable(handler):
        _drain()
        message = "function.py defines no handler: cs-python calls handler(event, ctx), a function at the top level of function.py"
        _bridge.send({"type": "error", "id": 0, "error": {"kind": "exception", "message": message}})
        return None
    return handler


def _answer(handler, request, denied):
    rid = request.get("id")
    body = request.get("request") or {}
    try:
        value = handler(body.get("event"), body.get("ctx"))
        if isinstance(value, types.CoroutineType):
            value.close()
            raise TypeError("handler is a coroutine function: cs-python calls handler(event, ctx) and runs no event loop; define it with def")
    except (denied, MemoryError):
        raise
    except Exception as e:
        _drain()
        _bridge.send({"type": "error", "id": rid, "error": _failure(e)})
        return
    _drain()
    try:
        data = _bridge.encode({"type": "result", "id": rid, "value": value})
    except _TooLarge as e:
        _bridge.send({"type": "error", "id": rid, "error": {"kind": "answer", "message": "the answer is too large: %s" % e}})
        return
    except (TypeError, ValueError, RecursionError) as e:
        _bridge.send({"type": "error", "id": rid, "error": {"kind": "answer", "message": "the answer cannot be encoded as JSON: %s" % e}})
        return
    _bridge.write(data)


def serve(rfd, wfd, path, denied, max_frame):
    """Runs function.py for the requests of the runner, until it closes the
    bridge; then ends the interpreter. denied is the class of the audit hook's
    refusals, which end the interpreter as the bootstrap says."""
    global _bridge, _streams
    sys.dont_write_bytecode = True
    _bridge = _Bridge(rfd, wfd, max_frame)
    sys.modules["cs"] = _module(denied)
    real = sys.stdout, sys.stderr
    _streams = (_Stream("info"), _Stream("error"))
    sys.stdout, sys.stderr = _streams
    sys.stdin = _NoInput()
    try:
        handler = _load(path, denied)
        if handler is not None:
            _bridge.send({"type": "ready"})
            while True:
                request = _bridge.wait()
                if request is None:
                    break
                if request.get("type") == "invoke":
                    _answer(handler, request, denied)
    finally:
        _drain()
        sys.stdout, sys.stderr = real
        for stream in real:
            try:
                stream.flush()
            except Exception:
                pass
    os._exit(0)
