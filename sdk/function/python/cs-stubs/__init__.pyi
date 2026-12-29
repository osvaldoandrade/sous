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

# A run of a workflow that a start started.
class WorkflowRun(TypedDict):
    workflowId: str
    runId: str

# What Cadence knows of a run. status is "OPEN" or "CLOSED"; closeStatus is
# how a closed run ended, "COMPLETED", "FAILED", "CANCELED", "TERMINATED",
# "CONTINUED_AS_NEW" or "TIMED_OUT", and None while it is open. Times are Unix
# milliseconds, closeTimeMs None while the run is open. searchAttributes are
# the search attributes of the run: those of its start, with what its workflow
# set since.
class WorkflowDescription(TypedDict):
    workflowId: str
    runId: str
    workflowType: str
    taskList: str
    status: str
    closeStatus: str | None
    startTimeMs: int
    closeTimeMs: int | None
    memo: dict[str, Any]
    searchAttributes: dict[str, Any]

# The Cadence activity the invocation runs, and the workflows of the domains
# of capabilities.cadence.domains, which must be domains of the tenant. A call
# to another domain raises HostError CS_RUNTIME_CAPABILITY_DENIED; one Cadence
# cannot serve CS_CADENCE_UNAVAILABLE, which calling again may cure; a domain,
# workflow or run Cadence does not have, or a run that closed already for a
# signal, a cancellation or a termination, CS_NOT_FOUND. A run is the one
# run_id names, or, without it, the open run of workflow_id, or else its last
# one. input, signal_input, args and details are any JSON value; None sends
# none. retry_policy is a dict of the members of the host contract:
# initialIntervalSeconds, backoffCoefficient, maximumIntervalSeconds,
# maximumAttempts, nonRetriableErrorReasons, expirationIntervalSeconds.
# search_attributes are the search attributes a run starts with, by name, each
# any JSON value: Cadence takes the names its cluster has registered, each with
# a value of the type of the attribute, and another raises
# CS_VALIDATION_FAILED.
class cadence:
    @staticmethod
    def heartbeat(details: Any = None) -> None: ...
    # Starts a run of a workflow and returns it. Raises CS_ALREADY_EXISTS when
    # an open run holds the workflow ID, or workflow_id_reuse_policy
    # ("AllowDuplicateFailedOnly", "AllowDuplicate", "RejectDuplicate" or
    # "TerminateIfRunning") refuses it.
    @staticmethod
    def start_workflow(domain: str, workflow_id: str, workflow_type: str, task_list: str, input: Any = None, *, execution_start_to_close_timeout_seconds: float, task_start_to_close_timeout_seconds: float = 0, workflow_id_reuse_policy: str | None = None, retry_policy: dict[str, Any] | None = None, cron_schedule: str | None = None, memo: dict[str, Any] | None = None, search_attributes: dict[str, Any] | None = None) -> WorkflowRun: ...
    @staticmethod
    def signal_workflow(domain: str, workflow_id: str, signal_name: str, input: Any = None, *, run_id: str | None = None) -> None: ...
    # Sends a signal to the open run of workflow_id, which it starts first
    # when the ID has none, and returns the run the signal went to.
    @staticmethod
    def signal_with_start_workflow(domain: str, workflow_id: str, workflow_type: str, task_list: str, signal_name: str, signal_input: Any = None, *, input: Any = None, execution_start_to_close_timeout_seconds: float, task_start_to_close_timeout_seconds: float = 0, workflow_id_reuse_policy: str | None = None, retry_policy: dict[str, Any] | None = None, cron_schedule: str | None = None, memo: dict[str, Any] | None = None, search_attributes: dict[str, Any] | None = None) -> WorkflowRun: ...
    # What the workflow answered, decoded from JSON, or None. Raises
    # CS_CADENCE_QUERY_FAILED when it answered with a failure.
    @staticmethod
    def query_workflow(domain: str, workflow_id: str, query_type: str, args: Any = None, *, run_id: str | None = None) -> Any: ...
    # Asking twice is no failure.
    @staticmethod
    def cancel_workflow(domain: str, workflow_id: str, *, run_id: str | None = None, cause: str | None = None) -> None: ...
    @staticmethod
    def terminate_workflow(domain: str, workflow_id: str, *, run_id: str | None = None, reason: str | None = None, details: Any = None) -> None: ...
    @staticmethod
    def describe_workflow(domain: str, workflow_id: str, *, run_id: str | None = None) -> WorkflowDescription: ...
    # Waits until the run closes, timeout_ms at the most and never past half a
    # second before the deadline of the invocation, and returns what it
    # completed with, decoded from JSON, or None. Raises
    # CS_CADENCE_WORKFLOW_FAILED when it failed, timed out, was canceled or
    # was terminated, and CS_RUNTIME_TIMEOUT when it is still open as the wait
    # ends.
    @staticmethod
    def workflow_result(domain: str, workflow_id: str, *, run_id: str | None = None, timeout_ms: int = 0) -> Any: ...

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
