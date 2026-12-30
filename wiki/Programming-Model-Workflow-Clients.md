# Programming Model: Workflow Clients

A function may be a client of Cadence: it starts runs of workflows, signals them, queries them, cancels and terminates them, describes them and waits for their results. The workflows may be Sous workflows ([Workflows](Programming-Model-Workflows)) or those of any other worker of the domain: the calls are those of the workflow API of Cadence, which the invoker makes for the function, in cs-js, cs-python and cs-wasm alike.

## The domains a function may use

Cadence knows no tenants: a domain is what it keeps apart, and whoever may use a domain may start, signal and end any workflow of it. So a function lists in its manifest the domains it uses, and each must be a domain of its tenant.

```json
"capabilities": {
  "kv": { "prefixes": [], "ops": [] },
  "codeq": { "publishTopics": [] },
  "http": { "allowHosts": [], "timeoutMs": 1000 },
  "cadence": { "domains": ["orders"] }
}
```

- An operator gives each tenant its domains in `cs_cadence_poller.tenant_domains` ([Configuration Reference](Operators-Configuration-Reference#cs_cadence_poller)). A domain belongs to one tenant at most.
- The control plane refuses the publish of a version whose `capabilities.cadence.domains` names a domain that is not one of its tenant's, with `403 CS_AUTHZ_DENIED`, naming the domain.
- The invoker checks every call again: a domain the manifest does not list, or that the configuration no longer gives the tenant, is refused with `CS_RUNTIME_CAPABILITY_DENIED` before Cadence is asked. It checks the calls of a function in a process of its own too, which cross the pipe to the invoker.
- A manifest without `capabilities.cadence` uses no domain. The configuration of a version names `cadence` only when the manifest lists a domain, so a version that lists none keeps the configuration, and the signature, it had ([Schemas](Reference-Schemas)).

The invoker reaches the Cadence of `cs_cadence_poller.cadence.addr`, as it does to record heartbeats. An invoker without it fails every call with `CS_CADENCE_UNAVAILABLE`.

## The calls

Each call takes the members below, by these names in every runtime: one object in cs-js, arguments and keyword arguments in snake_case in cs-python, and a request as JSON in cs-wasm. The [host contract](Reference-Host-Contract#host-calls) has them all, with their types. A call names a run by `workflowId` and, optionally, `runId`; without `runId` it is the open run of the workflow ID, or else its last one.

| Call | Members | Answer |
| --- | --- | --- |
| `startWorkflow` | `domain`, `workflowId`, `workflowType`, `taskList`, `input`, `executionStartToCloseTimeoutSeconds`, and optionally `taskStartToCloseTimeoutSeconds` (10 when left out), `workflowIdReusePolicy`, `retryPolicy`, `cronSchedule`, `memo`, `searchAttributes` | `{workflowId, runId}` |
| `signalWorkflow` | `domain`, `workflowId`, `runId`, `signalName`, `input` | nothing |
| `signalWithStartWorkflow` | the members of a start, `signalName`, `signalInput` | `{workflowId, runId}` of the run the signal went to |
| `queryWorkflow` | `domain`, `workflowId`, `runId`, `queryType`, `args` | what the workflow answered |
| `cancelWorkflow` | `domain`, `workflowId`, `runId`, `cause` | nothing |
| `terminateWorkflow` | `domain`, `workflowId`, `runId`, `reason`, `details` | nothing |
| `describeWorkflow` | `domain`, `workflowId`, `runId` | `{workflowId, runId, workflowType, taskList, status, closeStatus, startTimeMs, closeTimeMs, memo, searchAttributes}` |
| `workflowResult` | `domain`, `workflowId`, `runId`, `timeoutMs` | what the run completed with |

- **Payloads.** `input`, `signalInput`, `args`, `details` and the values of `memo` and of `searchAttributes` are any JSON value. Cadence gets each as JSON, compact and with the keys of its objects in order, whatever the runtime wrote, as a value of `cs.kv` is stored; `null`, or a payload left out, sends none. What a workflow answers, to a query or as its result, reaches a cs-js or a cs-python function decoded from JSON, as text when it is not JSON, and as `null` (`None`) when there is none; a cs-wasm module gets the bytes. A workflow of another worker should read and write JSON.
- **A start** is a request of its own: a call made again starts another run, or is refused, as `workflowIdReusePolicy` says: `AllowDuplicateFailedOnly`, which Cadence applies when it is left out, `AllowDuplicate`, `RejectDuplicate` or `TerminateIfRunning`. A workflow ID that an open run holds is refused with `CS_ALREADY_EXISTS`, whose message names the run, but by `TerminateIfRunning`. `retryPolicy` is written as the retry policy of `cs.workflow.scheduleActivity`: `{initialIntervalSeconds, backoffCoefficient, maximumIntervalSeconds, maximumAttempts, nonRetriableErrorReasons, expirationIntervalSeconds}`. With `cronSchedule`, Cadence starts a run at every time it names.
- **Search attributes** are what Cadence indexes a run by: `searchAttributes`, in cs-python the keyword argument `search_attributes`, is an object of attribute names, each with its value, which the run starts with. Cadence takes the names registered in its cluster, each with a value of the type of the attribute: by default `CustomKeywordField` and `CustomStringField`, a string; `CustomIntField`, an integer; `CustomDoubleField`, a number; `CustomBoolField`, `true` or `false`; and `CustomDatetimeField`, a string in RFC 3339. It refuses a start that names another, or gives one a value of another type, and no run starts: the call fails with `CS_VALIDATION_FAILED` and what Cadence said, such as `NoSuchField is not a valid search attribute key` or `"seven" is not a valid search attribute value for key CustomIntField`. A description shows the search attributes of the run, those of its start with what its workflow set since ([Workflows](Programming-Model-Workflows#search-attributes)). No call lists or counts runs by them: that is done with the tools of Cadence, on a Cadence with advanced visibility ([Cadence Workflows](Event-Sources-Cadence-Workflows#search-attributes)).
- **A query** is answered by a worker of the workflow; the call waits ten seconds at the most for the answer. A query the workflow answers with a failure, such as one of a type it has no handler for, fails with `CS_CADENCE_QUERY_FAILED`, with the workflow's message.
- **A cancellation** asks the run to cancel itself; the workflow decides what it does. Asking twice is no failure.
- **A termination** ends the run at once; the workflow runs no more code.
- **A description** says whether the run is `OPEN` or `CLOSED`; how a closed run ended, `COMPLETED`, `FAILED`, `CANCELED`, `TERMINATED`, `CONTINUED_AS_NEW` or `TIMED_OUT`, and `null` while it is open; when it started and closed, in Unix milliseconds, `closeTimeMs` `null` while it is open; the memo of its start; and its search attributes, an empty object when it has none.
- **A result** is waited for until the run closes: `timeoutMs` at the most, and never past half a second before the deadline of the invocation, so that the function hears of a run still open and may answer. A run that continued as new is followed to the run it started. A run that failed, timed out, was canceled or was terminated fails the call with `CS_CADENCE_WORKFLOW_FAILED`, whose message says how it closed, with the reason and the details Cadence recorded. One still open when the wait ends fails it with `CS_RUNTIME_TIMEOUT`, and a later call may find it closed.
- **Failures.** A signal, a cancellation or a termination of a run that closed already, and a call to a domain, a workflow or a run that Cadence does not have, fail with `CS_NOT_FOUND`. An argument the host cannot take, and a request Cadence refuses as invalid, fail with `CS_VALIDATION_FAILED`. Any other failure of Cadence, which could not be reached, did not answer in time, was too busy or failed, is `CS_CADENCE_UNAVAILABLE`, and calling again may succeed. The [Error Codes](Reference-Error-Codes) say what each code means for a caller.

## In cs-js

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

The calls are in `cs.cadence`, beside `cs.cadence.heartbeat`, and return at once with their answer; `cs.d.ts` types them. A call that fails throws a `CsError` whose `code` is the code of the platform.

## In cs-python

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

The functions of `cs.cadence` take the domain and the workflow ID first, then what the call needs, and the rest as keyword arguments: `start_workflow`, `signal_workflow`, `signal_with_start_workflow`, `query_workflow`, `cancel_workflow`, `terminate_workflow`, `describe_workflow` and `workflow_result` ([Python](Creating-Functions-Python)). A run and a description are dicts with the members of the contract; a call that fails raises `cs.HostError`.

## In cs-wasm

Each call is an import of the module `env`, `cs_cadence_start_workflow` to `cs_cadence_workflow_result`, which takes the request as JSON and, for a call that answers, a `cs_buf` for the answer, in the ABI of the other imports. A refused domain returns `CS_ERR_CAP_DENIED`, an argument the host cannot take `CS_ERR_INVALID_ARG`, and whatever Cadence refused or failed `CS_ERR_HOST_FAILURE`, which `cs_last_error` tells apart by its code. A query or a result with nothing in it returns `CS_NONE`. [WebAssembly](Creating-Functions-WebAssembly#starting-and-talking-to-workflows) lists the imports, with a module in C; the crate `sous-function` wraps them in its module `cadence`.

## On a workstation

`cs fn test` runs a function offline by default, and its calls to Cadence fail with an error that says the run has none of the services of the platform. With `--stack`, they reach the Cadence that the configuration file names in `cs_cadence_poller.cadence.addr`, on the domains it gives the tenant of `--tenant` in `cs_cadence_poller.tenant_domains`, as the invoker of that installation makes them: the workflows are real ones. A file that names no Cadence fails the calls with `CS_CADENCE_UNAVAILABLE`. See [Local Test](Development-Tools-Local-Test).

## Related pages

- [Workflows](Programming-Model-Workflows): writing a workflow that Sous runs.
- [Cadence Workflows](Event-Sources-Cadence-Workflows) and [Cadence Activities](Event-Sources-Cadence-Activities): the bindings that run workflows and activities.
- [Host Contract](Reference-Host-Contract#host-calls): the calls, their members and their errors.
- [Error Codes](Reference-Error-Codes): `CS_CADENCE_UNAVAILABLE`, `CS_CADENCE_QUERY_FAILED`, `CS_CADENCE_WORKFLOW_FAILED`.
