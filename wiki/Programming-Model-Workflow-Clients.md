# Programming Model: Workflow Clients

Any function can act as a client of Cadence: it can start workflows, signal, query, cancel, terminate and describe their runs, and wait for their results. Use this to start a workflow from an HTTP request, a schedule or a message.

The workflows can be [Sous workflows](Programming-Model-Workflows) or those of any other worker of the domain. The calls work the same in `cs-js`, `cs-python` and `cs-wasm`. The function does not have to be a Cadence activity.

## Before you start

- The invoker reaches a Cadence: `cs_cadence_poller.cadence.addr` is set in its configuration. Without it, every call fails with `CS_CADENCE_UNAVAILABLE`.
- An operator has given your tenant a Cadence domain, in `cs_cadence_poller.tenant_domains` ([Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). A domain belongs to one tenant at most.

## Allow a function to use a domain

List the domains in the function's manifest:

```json
"capabilities": {
  "kv": { "prefixes": [], "ops": [] },
  "codeq": { "publishTopics": [] },
  "http": { "allowHosts": [], "timeoutMs": 1000 },
  "cadence": { "domains": ["orders"] }
}
```

A function that can use a domain can start, signal and end **any** workflow in it, because Cadence itself has no notion of tenants. Sous checks the domain twice:

| When | A domain that is refused | Error |
|---|---|---|
| At publish | One that is not your tenant's | `403 CS_AUTHZ_DENIED`, which names the domain |
| At every call | One that the manifest does not list, or that your tenant no longer has | `CS_RUNTIME_CAPABILITY_DENIED`. Cadence is not contacted |

A manifest without `capabilities.cadence` can use no domain.

## Start a workflow from cs-js

This function starts a run, signals it, queries it and waits up to two seconds for its result:

```js
export default async function (event) {
  const domain = "orders"
  const workflowId = "order-" + event.orderId
  const run = cs.cadence.startWorkflow({
    domain,
    workflowId,
    workflowType: "OrderFlow",
    taskList: "orders",
    input: { orderId: event.orderId, total: event.total },
    executionStartToCloseTimeoutSeconds: 3600,
    memo: { channel: "web" },
    searchAttributes: { CustomKeywordField: "web" },
  })
  cs.cadence.signalWorkflow({ domain, workflowId, runId: run.runId, signalName: "paid", input: { amount: event.total } })
  const state = cs.cadence.queryWorkflow({ domain, workflowId, queryType: "state" })
  try {
    const result = cs.cadence.workflowResult({ domain, workflowId, runId: run.runId, timeoutMs: 2000 })
    return { statusCode: 200, body: JSON.stringify({ run, state, result }) }
  } catch (e) {
    if (e.code !== "CS_RUNTIME_TIMEOUT") throw e
    return { statusCode: 202, body: JSON.stringify({ run, state }) }
  }
}
```

The calls are synchronous: they return their answer, and you do not need `await`. A call that fails throws a `CsError` whose `code` is the error code. `cs.d.ts` declares the types.

## Start a workflow from cs-python

```python
import cs


def handler(event, ctx):
    workflow_id = "order-%s" % event["orderId"]
    run = cs.cadence.start_workflow("orders", workflow_id, "OrderFlow", "orders", {"total": event["total"]},
                                    execution_start_to_close_timeout_seconds=3600)
    cs.cadence.signal_workflow("orders", workflow_id, "paid", {"amount": event["total"]}, run_id=run["runId"])
    try:
        return {"result": cs.cadence.workflow_result("orders", workflow_id, run_id=run["runId"], timeout_ms=2000)}
    except cs.HostError as e:
        if e.code != "CS_RUNTIME_TIMEOUT":
            raise
    described = cs.cadence.describe_workflow("orders", workflow_id, run_id=run["runId"])
    return {"status": described["status"], "startTimeMs": described["startTimeMs"]}
```

- The functions are `start_workflow`, `signal_workflow`, `signal_with_start_workflow`, `query_workflow`, `cancel_workflow`, `terminate_workflow`, `describe_workflow` and `workflow_result`, in `cs.cadence`.
- The domain and the workflow ID come first, then what the call needs. The rest are keyword arguments in snake_case, such as `run_id` and `search_attributes`.
- A run and a description are dicts, with the same member names as in the table below.
- A call that fails raises `cs.HostError`, whose `code` is the error code.

See [Python](Creating-Functions-Python).

## Start a workflow from cs-wasm

Each call is an import of the module `env`, from `cs_cadence_start_workflow` to `cs_cadence_workflow_result`. It takes the request as JSON and, when the call returns something, a `cs_buf` for the answer.

| Status | Meaning |
|---|---|
| `CS_NONE` | The query or the result is empty |
| `CS_ERR_CAP_DENIED` | The domain is refused |
| `CS_ERR_INVALID_ARG` | The host cannot accept an argument |
| `CS_ERR_HOST_FAILURE` | Cadence refused or failed the call. `cs_last_error` gives the code |

[WebAssembly](Creating-Functions-WebAssembly#starting-and-talking-to-workflows) lists the imports, with a module in C. The crate `sous-function` wraps them in its module `cadence`.

## The calls

The member names are the same in every runtime, except that `cs-python` writes its arguments in snake_case. The [Host Contract](Reference-Host-Contract#host-calls) gives their types.

| Call | Members | Returns |
| --- | --- | --- |
| `startWorkflow` | `domain`, `workflowId`, `workflowType`, `taskList`, `input`, `executionStartToCloseTimeoutSeconds`. Optional: `taskStartToCloseTimeoutSeconds` (default 10), `workflowIdReusePolicy`, `retryPolicy`, `cronSchedule`, `memo`, `searchAttributes` | `{workflowId, runId}` |
| `signalWorkflow` | `domain`, `workflowId`, `runId`, `signalName`, `input` | Nothing |
| `signalWithStartWorkflow` | The members of `startWorkflow`, `signalName`, `signalInput` | `{workflowId, runId}` of the run that got the signal |
| `queryWorkflow` | `domain`, `workflowId`, `runId`, `queryType`, `args` | What the workflow answered |
| `cancelWorkflow` | `domain`, `workflowId`, `runId`, `cause` | Nothing |
| `terminateWorkflow` | `domain`, `workflowId`, `runId`, `reason`, `details` | Nothing |
| `describeWorkflow` | `domain`, `workflowId`, `runId` | `{workflowId, runId, workflowType, taskList, status, closeStatus, startTimeMs, closeTimeMs, memo, searchAttributes}` |
| `workflowResult` | `domain`, `workflowId`, `runId`, `timeoutMs` | What the run completed with |

`runId` is always optional. Without it, the call acts on the open run of the workflow ID, or on its last run when none is open.

### Payloads

`input`, `signalInput`, `args`, `details` and the values of `memo` and `searchAttributes` can be any JSON value. Cadence receives compact JSON with sorted object keys, whichever runtime wrote it. A payload that is `null` or left out sends nothing.

What a workflow returns, from a query or as its result, reaches you decoded from JSON. It is text when it is not JSON, and `null` (`None` in Python) when there is nothing. A `cs-wasm` module gets the bytes. A workflow on another worker should therefore read and write JSON.

### Starting a run

A start is not idempotent by itself: calling it again starts another run, or fails, as `workflowIdReusePolicy` says.

| `workflowIdReusePolicy` | Starts a new run |
|---|---|
| `AllowDuplicateFailedOnly` (Cadence's default) | Only when the last run of the ID did not complete: it failed, timed out, was canceled or was terminated |
| `AllowDuplicate` | Whatever the last run did |
| `RejectDuplicate` | Never, for an ID that was used before |
| `TerminateIfRunning` | Always. It terminates the open run first |

While a run is open, any other start with its workflow ID fails with `CS_ALREADY_EXISTS`, unless the policy is `TerminateIfRunning`. The message names the run.

- `signalWithStartWorkflow` signals the open run, and starts one first when there is none.
- `retryPolicy` has the members of an [activity's retry policy](Programming-Model-Workflows#the-workflow-api): `{initialIntervalSeconds, backoffCoefficient, maximumIntervalSeconds, maximumAttempts, nonRetriableErrorReasons, expirationIntervalSeconds}`.
- With `cronSchedule`, Cadence starts a run at every time that it names.
- `memo` holds values that Cadence keeps with the run and `describeWorkflow` returns.

### Setting search attributes

`searchAttributes` is an object of the names and values that Cadence indexes the run by. Each name must be registered in the Cadence cluster, and each value must have the type of its attribute. [Search attributes](Programming-Model-Workflows#search-attributes) lists the default names and their types.

A start with a wrong attribute fails with `CS_VALIDATION_FAILED`, and no run starts. The message is Cadence's, such as `NoSuchField is not a valid search attribute key` or `"seven" is not a valid search attribute value for key CustomIntField`.

No call lists or counts runs. Use Cadence's own tools for that (see [Cadence Workflows](Event-Sources-Cadence-Workflows#search-attributes)).

### Querying a run

A worker of the workflow answers the query. The call waits ten seconds at most. When the workflow answers with a failure, for example because it has no handler for the query type, the call fails with `CS_CADENCE_QUERY_FAILED` and the workflow's message.

### Canceling or terminating a run

- `cancelWorkflow` asks the run to cancel itself, and the workflow decides what to do. Asking twice is not an error.
- `terminateWorkflow` ends the run at once. The workflow runs no more code, so it cannot clean up.

### Describing a run

| Member | Value |
|---|---|
| `status` | `OPEN` or `CLOSED` |
| `closeStatus` | `COMPLETED`, `FAILED`, `CANCELED`, `TERMINATED`, `CONTINUED_AS_NEW` or `TIMED_OUT`. `null` while the run is open |
| `startTimeMs`, `closeTimeMs` | Unix milliseconds. `closeTimeMs` is `null` while the run is open |
| `memo` | The memo of the start |
| `searchAttributes` | Those of the start and those the workflow has set since. An empty object when there are none |

### Waiting for a result

`workflowResult` waits until the run closes, for `timeoutMs` at most. It stops at the latest half a second before the invocation's deadline, so that your function can still respond.

| The run | The call |
|---|---|
| Completed | Returns its result |
| Continued as new | Follows the new run |
| Failed, timed out, was canceled or was terminated | Fails with `CS_CADENCE_WORKFLOW_FAILED`. The message gives how it closed, the reason and the details |
| Is still open when the wait ends | Fails with `CS_RUNTIME_TIMEOUT`. Call again later |

## Errors

| Code | Cause |
|---|---|
| `CS_RUNTIME_CAPABILITY_DENIED` | The manifest does not list the domain, or the tenant does not have it |
| `CS_VALIDATION_FAILED` | An argument is missing or wrong, or Cadence refused the request as invalid |
| `CS_ALREADY_EXISTS` | An open run has the workflow ID, or `workflowIdReusePolicy` refuses the start |
| `CS_NOT_FOUND` | Cadence does not have the domain, the workflow or the run. Also a signal, a cancellation or a termination of a run that has closed |
| `CS_CADENCE_QUERY_FAILED` | The workflow answered the query with a failure |
| `CS_CADENCE_WORKFLOW_FAILED` | The run whose result you wait for closed without completing |
| `CS_RUNTIME_TIMEOUT` | The run was still open when `workflowResult` stopped waiting |
| `CS_CADENCE_UNAVAILABLE` | Any other failure: Cadence could not be reached, did not answer in time, was too busy or failed. Calling again may succeed |

[Error Codes](Reference-Error-Codes) says what each code means for a caller.

## Test on your machine

`cs fn test` runs a function offline by default, and its calls to Cadence fail with `CS_CADENCE_UNAVAILABLE` and a message that explains why.

With `--stack`, the calls reach a real Cadence:

```bash
./bin/cs fn test <dir> --event <event.json> --stack <sous.yaml> --tenant <tenant>
```

The Cadence is the one in `cs_cadence_poller.cadence.addr` of the file, and the domains are those that the file gives the tenant. The workflows are real ones. A file that names no Cadence fails the calls with `CS_CADENCE_UNAVAILABLE`. See [Local Test](Development-Tools-Local-Test#on-the-services-of-a-stack).

## Next steps

- [Workflows](Programming-Model-Workflows): write a workflow that Sous runs.
- [Cadence Workflows](Event-Sources-Cadence-Workflows) and [Cadence Activities](Event-Sources-Cadence-Activities): the bindings that run workflows and activities.
- [Host Contract](Reference-Host-Contract#host-calls): the types and errors of every call.
