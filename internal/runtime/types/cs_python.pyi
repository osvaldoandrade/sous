# Types of the cs-python runtime of Sous. A function is a script: it reads
# one Request as JSON from standard input and prints one Response as JSON
# on the last line of standard output. What it writes to standard error
# becomes the activation's log. `cs fn init --runtime python` writes this
# file next to function.py, for an editor or a type checker. The source is
# internal/runtime/types/cs_python.pyi, and a test there fails when the
# runtime gives a function something this file does not declare.
#
#   import json, sys
#   req = json.load(sys.stdin)
#   print(json.dumps({"statusCode": 200, "body": "hello " + req["event"]["name"]}))
from typing import Any, Literal, TypedDict

class Ref(TypedDict):
    alias: str
    version: int

class Trigger(TypedDict):
    # "api", "http", "schedule", "cadence", "codeq" or "subscription".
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

class Request(TypedDict):
    event: Any
    ctx: Context

class Response(TypedDict, total=False):
    statusCode: int
    headers: dict[str, str]
    body: str
    isBase64Encoded: bool

# Writes one line to the activation's log, like cs.log in cs-js. It is a
# builtin: no import is needed.
def cs_log(level: Literal["info", "warn", "error"] | str, message: str) -> None: ...
