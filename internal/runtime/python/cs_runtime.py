# The runtime of a cs-python interpreter. The runner writes it next to
# function.py, as __cs_runtime.py, and the bootstrap runs it once the limits
# of the process and the audit hook are in place (interpreter.go), before any
# code of the function. It installs the module cs (cs_module.py, written as
# __cs_module.py), which a bundle cannot shadow, and gives it the bridge;
# turns what the function prints into lines of its log; loads function.py;
# and serves the requests of the runner.
#
# The runner and the interpreter talk over a bridge of two pipes: the
# interpreter reads the runner's frames on one descriptor and writes its own on
# another. A frame is the length of a JSON document, four bytes in network
# order, then the document. The interpreter says it is ready once function.py
# is loaded; the runner sends it a request; the interpreter calls the handler,
# sends the host calls of the function and the lines it logs while it runs,
# and answers the request with what the handler returned or how it failed, and
# the processor time it used. The runner then closes its side, which ends the
# interpreter, or, when it keeps the interpreter, sends it the next request of
# the same version, which finds the module as the last one left it and the
# process as function.py left it. See protocol.go and kept.go.
import io
import itertools
import json as _json
import os
import resource
import struct
import sys
import threading
import types

# The bridge of the interpreter, the module cs and the streams the function
# prints to, once serve set them up.
_bridge = None
_cs = None
_streams = ()
# A line of the log longer than this goes out in parts.
_MAX_LINE = 64 << 10
# The files of the runtime, which tracebacks leave out: this one, and the
# module cs once it is loaded.
_HIDDEN = {(lambda: None).__code__.co_filename}
# What the runtime measures the processor time of the interpreter with, taken
# before any code of the function runs. The runner goes by it only where it
# cannot measure the interpreter itself, on systems other than Linux.
_getrusage = resource.getrusage
_SELF = resource.RUSAGE_SELF


class _TooLarge(ValueError):
    """A message larger than a frame the runner reads."""

    __module__ = "cs"


class _Bridge:
    """The interpreter's side of the bridge.

    Frames are written whole under a lock. Whichever thread waits for a frame
    reads the next ones and keeps those meant for other threads, so that the
    threads of a function may make host calls at once."""

    def __init__(self, rfd, wfd, max_frame, cs):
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
        # The module cs, whose HostError a call that fails raises.
        self._cs = cs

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
            raise self._cs.HostError("CS_INTERNAL", "the invocation ended before %s answered" % op, False)
        error = answer.get("error")
        if error is not None:
            raise self._cs._host_error(error, call)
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


def _traceback(e):
    import traceback

    report = traceback.TracebackException.from_exception(e)
    report.stack = traceback.StackSummary.from_list([f for f in report.stack if f.filename not in _HIDDEN])
    return "".join(report.format()).rstrip("\n")


def _failure(e):
    if isinstance(e, _cs.HostError) and e._call is not None:
        return {"kind": "host", "call": e._call, "message": _traceback(e)[: _bridge._max // 16]}
    if isinstance(e, _cs.CsError):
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
    handler, why = _entry(module)
    if handler is None:
        _drain()
        _bridge.send({"type": "error", "id": 0, "error": {"kind": "exception", "message": why}})
    return handler


def _entry(module):
    """The handler of function.py, loaded as module: the function cs.handler
    marked, or else the function named handler; or None, and why there is
    none."""
    marked = _cs._marked
    if len(marked) > 1:
        names = ", ".join(getattr(f, "__qualname__", repr(f)) for f in marked)
        return None, "INVALID_HANDLER: function.py marks %d functions with @cs.handler (%s): mark one" % (len(marked), names)
    handler = marked[0] if marked else module.__dict__.get("handler")
    if not callable(handler):
        return None, ("INVALID_HANDLER: function.py defines no handler: cs-python calls handler(event, ctx), a function at the top "
                      "level of function.py, or the function @cs.handler marks")
    return handler, None


def _cpu():
    """The processor time the interpreter has used, in seconds: that of all
    its threads, in user and in system mode."""
    usage = _getrusage(_SELF)
    return usage.ru_utime + usage.ru_stime


def _spent(message, began):
    """message, an answer, with the processor time the interpreter has used
    and what of it went to the request, which began when it had used
    began."""
    used = _cpu()
    message["used"] = used
    message["spent"] = used - began
    return message


def _answer(handler, request, denied):
    rid = request.get("id")
    body = request.get("request") or {}
    began = _cpu()
    try:
        value = handler(body.get("event"), body.get("ctx"))
        if isinstance(value, types.CoroutineType):
            value.close()
            raise TypeError("handler is a coroutine function: cs-python calls handler(event, ctx) and runs no event loop; define it with def")
    except (denied, MemoryError):
        raise
    except Exception as e:
        _drain()
        _bridge.send(_spent({"type": "error", "id": rid, "error": _failure(e)}, began))
        return
    _drain()
    try:
        data = _bridge.encode(_spent({"type": "result", "id": rid, "value": value}, began))
    except _TooLarge as e:
        _bridge.send(_spent({"type": "error", "id": rid, "error": {"kind": "answer", "message": "the answer is too large: %s" % e}}, began))
        return
    except (TypeError, ValueError, RecursionError) as e:
        _bridge.send(_spent({"type": "error", "id": rid, "error": {"kind": "answer", "message": "the answer cannot be encoded as JSON: %s" % e}}, began))
        return
    _bridge.write(data)


def _settled():
    """What of the process a request may change and the next one must find as
    function.py left it: the environment, the working directory and the
    standard streams. What the module keeps stays as the last request left
    it."""
    return dict(os.environ), os.getcwd(), sys.stdout, sys.stderr, sys.stdin


def _restore(settled):
    """Puts back what _settled took."""
    environ, cwd, out, err, given = settled
    if os.environ != environ:
        os.environ.clear()
        os.environ.update(environ)
    os.chdir(cwd)
    sys.stdout, sys.stderr, sys.stdin = out, err, given


def _module(path, denied):
    """The module cs, run from path."""
    cs = types.ModuleType("cs")
    cs.__file__ = path
    with open(path, "rb") as f:
        exec(compile(f.read(), path, "exec"), cs.__dict__)
    cs.CapabilityDenied = denied
    _HIDDEN.add(path)
    return cs


def serve(rfd, wfd, path, module, denied, max_frame):
    """Runs function.py, at path, for the requests of the runner, one after
    another, until it closes the bridge; then ends the interpreter. module is
    the path of the module cs, and denied the class of the audit hook's
    refusals, which end the interpreter as the bootstrap says."""
    global _bridge, _cs, _streams
    sys.dont_write_bytecode = True
    _cs = _module(module, denied)
    _bridge = _Bridge(rfd, wfd, max_frame, _cs)
    _cs._transport = _bridge
    sys.modules["cs"] = _cs
    real = sys.stdout, sys.stderr
    _streams = (_Stream("info"), _Stream("error"))
    sys.stdout, sys.stderr = _streams
    sys.stdin = _NoInput()
    try:
        handler = _load(path, denied)
        if handler is not None:
            settled = _settled()
            _bridge.send({"type": "ready"})
            while True:
                request = _bridge.wait()
                if request is None:
                    break
                if request.get("type") == "invoke":
                    _restore(settled)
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
