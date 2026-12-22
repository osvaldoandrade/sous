# Types of the cs-python runtime of Sous: the module cs, which the runtime
# installs in every interpreter before function.py loads, and the documents a
# handler gets and returns. A function is function.py with a function
# handler(event, ctx) at its top level, or another function that @cs.handler
# marks: the runtime calls it with the event and the ctx of each invocation,
# and what it returns is the response. What it prints, on standard output or
# standard error, is the activation's log.
# `cs fn init --runtime python` writes this file next to function.py as
# cs.pyi, for an editor or a type checker, and the distribution sous-function
# installs it as the stubs of cs (cs-stubs). The source is
# internal/runtime/types/cs_python.pyi, and a test there fails when the
# runtime gives a function something this file does not declare.
#
#   import cs
#
#   def handler(event, ctx: cs.Context) -> cs.Response:
#       visits = cs.kv.incr("visits:" + ctx["function"])
#       cs.log.info("visit", visits)
#       return {"statusCode": 200, "body": "hello " + event["name"]}
import builtins
from typing import Any, Callable, TypedDict, TypeVar

_F = TypeVar("_F", bound=Callable[..., Any])

# Marks the function the runtime calls for each invocation, in place of a
# function named handler, and returns it as it is:
#
#   @cs.handler
#   def respond(event, ctx: cs.Context) -> cs.Response: ...
#
# function.py marks one function at most. One that marks two, or has neither
# a marked function nor one named handler, fails to load with an Exception
# that starts INVALID_HANDLER.
def handler(function: _F) -> _F: ...

class Ref(TypedDict):
    alias: str
    version: int

class Trigger(TypedDict):
    # "api", "http", "schedule", "subscription" or "cadence".
    type: str
    source: dict[str, Any]

class Principal(TypedDict):
    sub: str
    roles: list[str]

class Context(TypedDict):
    activation_id: str
    # When the invocation must end, in Unix milliseconds.
    deadline_ms: int
    tenant: str
    namespace: str
    function: str
    ref: Ref
    trigger: Trigger
    principal: Principal

# What a handler may return besides any other JSON value, which answers 200
# with the value as JSON: a dict whose statusCode is a number is the HTTP
# response itself.
class Response(TypedDict, total=False):
    statusCode: int
    headers: dict[str, str]
    body: str
    isBase64Encoded: bool

# Raise it to fail with a code of your own, such as CARD_DECLINED (not one
# that starts with CS_), and to say whether running the work again may
# succeed: queued work that fails with retryable=False never runs again.
# str(e) is "CODE: message".
class CsError(Exception):
    code: str
    message: str
    retryable: bool | None
    def __init__(self, code: str, message: str, retryable: bool | None = None) -> None: ...

# What a host call raises when it fails, a CsError: the code of the platform,
# such as CS_RUNTIME_CAPABILITY_DENIED, CS_INTERNAL for an error nothing gave
# a code to, what happened, and whether making the call again may succeed. A
# function that does not catch it, or raises it again, fails as the error
# would. A call of invoke whose function failed on purpose has the failure
# that function chose as function_error.
class HostError(CsError):
    retryable: bool
    function_error: CsError | None

# What the runtime raises when the function does what cs-python refuses, such
# as starting a process or opening a socket. A function that does not catch it
# fails with CapabilityDenied.
class CapabilityDenied(PermissionError): ...

# The response of http.fetch: the status, the headers by their names in lower
# case, and the body as bytes.
class FetchResponse:
    status: int
    headers: dict[str, str]
    body: bytes
    def text(self, encoding: str = "utf-8", errors: str = "strict") -> str: ...
    def json(self) -> Any: ...

# Lines of the activation's log: each value a string as it is and anything
# else as JSON, joined by spaces. print writes lines at info, and what goes to
# standard error at error.
class log:
    @staticmethod
    def info(*values: Any) -> None: ...
    @staticmethod
    def warn(*values: Any) -> None: ...
    @staticmethod
    def error(*values: Any) -> None: ...

# The key-value store of the tenant, within capabilities.kv of the manifest:
# a key starts with one of its prefixes, and each call needs its op. Values
# are JSON; get returns None for a key without one.
class kv:
    @staticmethod
    def get(key: str) -> Any: ...
    @staticmethod
    def set(key: str, value: Any, ttl_seconds: int = 0) -> None: ...
    @staticmethod
    def delete(key: str) -> None: ...
    # Adds by to the integer under key, 0 when it has none, and returns the
    # sum, atomically.
    @staticmethod
    def incr(key: str, by: int = 1, ttl_seconds: int = 0) -> int: ...
    # Stores value only where the key has none (if_absent=True) or holds a
    # value equal to equals, atomically, and says whether it did.
    @staticmethod
    def set_if(key: str, value: Any, *, if_absent: bool = False, equals: Any = ..., ttl_seconds: int = 0) -> bool: ...

# Messages on the codeQ topics of capabilities.codeq.publishTopics.
class codeq:
    @staticmethod
    def publish(topic: str, payload: Any) -> None: ...

# Requests to the hosts of capabilities.http.allowHosts that the tenant's
# egress policy lets through. The body is text or bytes; json= sends a value
# as JSON.
class http:
    @staticmethod
    def fetch(url: str, *, method: str = "GET", headers: dict[str, str] | None = None, body: str | bytes | None = None, json: Any = ..., timeout_ms: int = 0) -> FetchResponse: ...

# The secrets the version's configuration names.
class env:
    @staticmethod
    def get(name: str) -> str | None: ...
    @staticmethod
    def list() -> builtins.list[str]: ...

# The Cadence activity the invocation runs.
class cadence:
    @staticmethod
    def heartbeat(details: Any = None) -> None: ...

# What a function invoke called answered, under the response rule: a dict
# with activationId, statusCode, headers, body and isBase64Encoded, which a
# function may return as its own response. text() is the body as text,
# decoded from base64 when it is; json() the body decoded from JSON, or None
# when there is none.
class InvokeResponse(dict[str, Any]):
    def text(self) -> str: ...
    def json(self) -> Any: ...

# Calls a function of the tenant, [namespace/]function[@alias|@version], one
# of capabilities.invoke.functions of the manifest, with event, and returns
# what it answered. A function that failed raises HostError, CS_INVOKE_FAILED.
def invoke(ref: str, event: Any = None, timeout_ms: int = 0) -> InvokeResponse: ...
