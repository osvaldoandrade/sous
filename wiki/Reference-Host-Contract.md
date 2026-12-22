# Reference: Host Contract

The host contract says what a function gets from the platform, the same in every runtime: how what it answers becomes the response of the invocation, and more as the contract grows. Its source is `spec/cs.host.v1.json`, which this page transcribes verbatim; `spec/host_test.go` and the tests of each runtime keep it true to the code.

The contract is versioned by runtime: a runtime keeps to the version its key in `runtimes` names, `cs-js@1`, `cs-python@1` and `cs-wasm@1`. A change that would break a function written against a version is a new version of the runtime.

## Response

What a function answers becomes the response of the invocation by one rule, `runtime.ResponseOf`, in every runtime. cs-js applies it to the value the handler returns or resolves to; cs-python to the JSON on the last line of standard output; cs-wasm to the JSON that `handle` returns.

| The function answers | The response |
| --- | --- |
| Nothing: `undefined` or `null` in cs-js, JSON `null`, no output in cs-python, `0` or no bytes in cs-wasm | `200`, no headers, no body |
| An object whose `statusCode` is a number | That response: `statusCode` (an integer from 100 to 599), `headers` (an object of strings), `body` (a string), `isBase64Encoded`. Other fields are dropped. |
| Any other value: a string, a number, an array, an object without a numeric `statusCode` | `200`, `content-type: application/json`, the value as JSON in the body |
| An answer that breaks the rule, or a value JSON cannot hold | The invocation fails with error type `ValidationError` and code `CS_RUNTIME_EXCEPTION` |

Two edge cases follow from the rule. `{ "body": "x" }` has no `statusCode`, so it is a value: the response is `200` with the body `{"body":"x"}`, not `x`. `{ "statusCode": "200" }` has a status that is not a number, so it is a value too. A function that means an HTTP response always sets a numeric `statusCode`.

The runtimes that get their answer as bytes differ in one point. cs-wasm sends bytes that are not JSON as the body, with `200` and no headers, for guests without a JSON encoder. cs-python fails with `ResponseDecodeError` when the last line of standard output is not JSON, which is what an interpreter that crashed leaves.

A response larger than `max_result_bytes` of the invoker (256 KiB by default), encoded as JSON, keeps its status and headers and loses the end of its body, and the activation is marked truncated.

## Errors

A failed invocation records an `InvocationError`, which its caller gets too: `type`, `message`, `stack`, and, for a failure the function chose, `code` and `retryable`. The type says what happened, and is set where the platform detects it, never from the text of an error: a function that throws `Error("timeout")` fails with `Exception`.

| Type | Status | When |
| --- | --- | --- |
| `Exception` | `error` | The function threw, failed with an error of its own, or its cs-python interpreter exited with an error. |
| `Timeout` | `timeout` | The function did not finish by its deadline. |
| `Canceled` | `error` | The caller stopped waiting and the function was stopped. |
| `MemoryLimitExceeded` | `error` | The function held more memory than its `memory_mb`. |
| `CPULimitExceeded` | `error` | The process of the function used up its processor time. |
| `StackOverflow` | `error` | A cs-js function nested more than 10,000 calls, or the stack of a function process was full. |
| `RuntimeCrashed` | `error` | The process of the function ended without an answer for another reason. |
| `RuntimePanic` | `error` | The runtime itself failed while it ran the function. |
| `ValidationError` | `error` | The answer breaks the [response rule](#response). |
| `ResponseDecodeError` | `error` | cs-python: the last line of standard output is not JSON. |
| `ImportError` | `error` | cs-js: the function imported what its bundle does not have. |
| `EgressDenied` | `error` | A request the tenant's egress policy refused ended the function. |
| `CapabilityDenied` | `error` | cs-python: a refusal of the audit hook ended the function. |
| `ForbiddenImport` | `error` | cs-wasm: the module imports a function that is not a host call. |
| `ActivityCanceled` | `error` | The function ended on the cancellation of its Cadence activity that a heartbeat reported. |

### Failures a function chooses

A function may fail on purpose with a code of its own and say whether running the work again may succeed: `{"code": "CARD_DECLINED", "message": "the card was declined", "retryable": false}`. In Go this is `runtime.FunctionError`, which a runtime hands over in that shape. The invocation fails as an `Exception` whose error carries `code` and `retryable`. A code is a letter followed by up to 63 letters, digits, `_`, `.` or `-` (`domain.ValidateFunctionErrorCode`); codes that start with `CS_` are the platform's, and a function cannot choose one.

Queued work — an async API call, a tick of a schedule, a message of a subscription — honours `retryable`: `false` never runs again, `true` runs again while the retry policy has attempts left, and without it the policy decides by the names of the failure, the code the function chose among them (see [Retries](Managing-Functions-Retries#what-counts-as-a-failure)). Where a caller waits, repeating stays the caller's decision.

The surface each runtime gives a function to fail this way comes with a later version of each runtime; the platform already records, returns and honours what such a failure says.

## The contract

Source: `spec/cs.host.v1.json`.

```json
{
  "$id": "cs.host.v1",
  "title": "The host contract of Sous functions",
  "description": "What a function gets from the platform, the same in every runtime: the ctx it is called with, the event of each trigger, how what it answers becomes a response, how it fails, and the host calls it can make. spec/host_test.go and the tests of each runtime keep it true to the code. A runtime keeps to the version of this contract its key names (cs-js@1, cs-python@1, cs-wasm@1); a change that breaks a function written against it is a new version.",
  "runtimes": {
    "cs-js@1": {
      "runtime": "cs-js",
      "description": "JavaScript in goja. The handler is the default export of function.js, called as handler(event, ctx); the host calls are the functions of the global cs."
    },
    "cs-python@1": {
      "runtime": "cs-python",
      "description": "Python 3 in a process of its own. function.py reads {\"event\", \"ctx\"} as JSON on standard input and prints its answer as JSON on the last line of standard output; what it writes to standard error is its log. The host calls are builtins."
    },
    "cs-wasm@1": {
      "runtime": "cs-wasm",
      "description": "A WebAssembly module in wazero. Its export handle(ptr, len) gets {\"event\", \"ctx\"} as JSON in its memory and returns its answer packed as (ptr << 32) | len; the host calls are imports of the module env."
    }
  },
  "response": {
    "description": "How what a function answers becomes the response of the invocation, which the HTTP gateway sends and every other caller records. One rule for every runtime, runtime.ResponseOf: cs-js applies it to the value the handler returns or resolves to, cs-python to the JSON on the last line of standard output, cs-wasm to the JSON that handle returns.",
    "rules": [
      "Nothing answers 200 with no body: undefined or null in cs-js, JSON null, no output in cs-python, a result of 0 or of no bytes in cs-wasm.",
      "An object whose statusCode is a number is an HTTP response. statusCode must be an integer from 100 to 599; headers, when present, an object whose values are strings; body, when present, a string; isBase64Encoded, when present, a boolean that says body is base64. Its other fields are dropped.",
      "Any other value answers 200 with the value as JSON in the body and the header content-type: application/json. An object without a numeric statusCode is such a value, even when it has a body or headers: {\"body\": \"x\"} answers the JSON {\"body\":\"x\"}, and {\"statusCode\": \"200\"} answers itself as JSON.",
      "An answer that breaks these rules, or a value that cannot be encoded as JSON, fails the invocation with error type ValidationError and code CS_RUNTIME_EXCEPTION.",
      "cs-wasm only: bytes that are not JSON are the body as they are, with 200 and no headers, for guests without a JSON encoder. cs-python only: a last line of standard output that is not JSON fails the invocation with error type ResponseDecodeError.",
      "A response larger than max_result_bytes of the invoker, encoded as JSON, keeps its status and headers and loses the end of its body, and the invocation is marked truncated."
    ],
    "schema": {
      "type": "object",
      "required": ["statusCode"],
      "properties": {
        "statusCode": { "type": "integer", "minimum": 100, "maximum": 599 },
        "headers": { "type": "object", "additionalProperties": { "type": "string" } },
        "body": { "type": "string" },
        "isBase64Encoded": { "type": "boolean" }
      }
    },
    "limits": {
      "maxResultBytes": 262144
    },
    "examples": [
      {
        "name": "nothing",
        "response": { "statusCode": 200, "headers": {}, "body": "" }
      },
      {
        "name": "null",
        "value": null,
        "response": { "statusCode": 200, "headers": {}, "body": "" }
      },
      {
        "name": "an object",
        "value": { "ok": true },
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"ok\":true}" }
      },
      {
        "name": "a string",
        "value": "hello",
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "\"hello\"" }
      },
      {
        "name": "a number",
        "value": 7,
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "7" }
      },
      {
        "name": "an array",
        "value": [1, "two", false],
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "[1,\"two\",false]" }
      },
      {
        "name": "a body without a status",
        "value": { "body": "x" },
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"body\":\"x\"}" }
      },
      {
        "name": "a status that is not a number",
        "value": { "statusCode": "201", "body": "x" },
        "response": { "statusCode": 200, "headers": { "content-type": "application/json" }, "body": "{\"body\":\"x\",\"statusCode\":\"201\"}" }
      },
      {
        "name": "a response",
        "value": { "statusCode": 201, "headers": { "x-made": "1" }, "body": "made" },
        "response": { "statusCode": 201, "headers": { "x-made": "1" }, "body": "made" }
      },
      {
        "name": "a status alone",
        "value": { "statusCode": 204 },
        "response": { "statusCode": 204, "headers": {}, "body": "" }
      },
      {
        "name": "a response with other fields",
        "value": { "statusCode": 200, "body": "ok", "cookies": ["a=1"] },
        "response": { "statusCode": 200, "headers": {}, "body": "ok" }
      },
      {
        "name": "a body in base64",
        "value": { "statusCode": 200, "body": "aGk=", "isBase64Encoded": true },
        "response": { "statusCode": 200, "headers": {}, "body": "aGk=", "isBase64Encoded": true }
      },
      {
        "name": "a body that is not a string",
        "value": { "statusCode": 200, "body": { "a": 1 } },
        "error": "ValidationError"
      },
      {
        "name": "a header that is not a string",
        "value": { "statusCode": 200, "headers": { "x-n": 1 } },
        "error": "ValidationError"
      },
      {
        "name": "a status out of range",
        "value": { "statusCode": 700 },
        "error": "ValidationError"
      },
      {
        "name": "a status that is not an integer",
        "value": { "statusCode": 200.5 },
        "error": "ValidationError"
      }
    ]
  },
  "errors": {
    "description": "How an invocation fails. Its record and its caller get an InvocationError: the type of the failure, what it says and, for a failure the function chose, the code it chose and whether running the work again may succeed. The type is set where the platform detects what happened, never from the text of an error.",
    "invocation": {
      "type": "object",
      "properties": {
        "type": { "type": "string", "description": "One of types below." },
        "message": { "type": "string", "description": "What the function or the platform said, cut to max_error_bytes, with the values of the version's secrets replaced by [redacted]." },
        "stack": { "type": "string" },
        "code": { "type": "string", "description": "The code of a failure the function chose. A failure the platform detected has none." },
        "retryable": { "type": "boolean", "description": "Whether the function said its work may succeed when it runs again. Absent when it said nothing." }
      }
    },
    "types": {
      "Exception": { "status": "error", "description": "The function threw, failed with an error of its own, or its cs-python interpreter exited with an error." },
      "Timeout": { "status": "timeout", "description": "The function did not finish by its deadline. A request of the function that ran out of a shorter timeout of its own is not one." },
      "Canceled": { "status": "error", "description": "The caller stopped waiting and the function was stopped." },
      "MemoryLimitExceeded": { "status": "error", "description": "The function held more memory than its memory_mb." },
      "CPULimitExceeded": { "status": "error", "description": "The process of the function used up its processor time." },
      "StackOverflow": { "status": "error", "description": "A cs-js function nested more than 10000 calls, or the stack of a function process was full." },
      "RuntimeCrashed": { "status": "error", "description": "The process of the function ended without an answer for another reason." },
      "RuntimePanic": { "status": "error", "description": "The runtime itself failed while it ran the function." },
      "ValidationError": { "status": "error", "description": "The answer of the function breaks the response rule." },
      "ResponseDecodeError": { "status": "error", "description": "cs-python: the last line of standard output is not JSON." },
      "ImportError": { "status": "error", "description": "cs-js: the function imported what its bundle does not have." },
      "EgressDenied": { "status": "error", "description": "A request the tenant's egress policy refused ended the function." },
      "CapabilityDenied": { "status": "error", "description": "cs-python: a refusal of the audit hook ended the function." },
      "ForbiddenImport": { "status": "error", "description": "cs-wasm: the module imports a function that is not a host call." },
      "ActivityCanceled": { "status": "error", "description": "The function ended on the cancellation of its Cadence activity that a heartbeat reported." }
    },
    "functionError": {
      "description": "A failure the function chose: a code of its own, what it says, and whether running the work again may succeed (runtime.FunctionError). It fails the invocation as an Exception whose InvocationError carries code and retryable. A runtime hands one over in this shape.",
      "schema": {
        "type": "object",
        "required": ["code", "message"],
        "properties": {
          "code": {
            "type": "string",
            "pattern": "^[A-Za-z][A-Za-z0-9_.-]{0,63}$",
            "not": { "pattern": "^[Cc][Ss]_" },
            "description": "Codes that start with CS_ are the platform's."
          },
          "message": { "type": "string" },
          "retryable": { "type": "boolean" }
        }
      },
      "retry": "Queued work (an async API call, a tick of a schedule, a message of a subscription) honours retryable: false never runs again; true runs again while the retry policy has attempts left; without it the policy decides by the names of the failure, the code among them. Where a caller waits, repeating stays the caller's decision."
    }
  }
}
```
