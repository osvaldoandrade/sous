package runtime

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
)

// workflowsManifest is baseManifest with the Cadence domains of a function.
func workflowsManifest(domains ...string) domain.Manifest {
	m := baseManifest()
	m.Capabilities.Cadence = &domain.ManifestCadenceCaps{Domains: domains}
	return m
}

// runWorkflowCalls runs src as a function of the tenant of invocationReq
// whose manifest lists the domain orders, with workflows serving its calls,
// and returns the body it answered.
func runWorkflowCalls(t *testing.T, workflows CadenceWorkflows, src string) string {
	t.Helper()
	r := New(Wiring{Workflows: workflows}, nil)
	out := r.Execute(t.Context(), buildBundle(t, workflowsManifest("orders"), src), invocationReq("api", map[string]any{}, time.Now().Add(10*time.Second)))
	if out.Status != "success" {
		t.Fatalf("the function did not answer: %+v, %+v", out, out.Error)
	}
	return out.Result.Body
}

const callingWorkflows = `
export default function() {
  const run = cs.cadence.startWorkflow({
    domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "orders-tl",
    input: { sku: "a-1", qty: 2 }, executionStartToCloseTimeoutSeconds: 3600, taskStartToCloseTimeoutSeconds: 15,
    workflowIdReusePolicy: "RejectDuplicate", cronSchedule: "*/5 * * * *", memo: { owner: "shop" },
    retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 3, nonRetriableErrorReasons: ["bad"] },
  })
  const ref = { domain: "orders", workflowId: run.workflowId, runId: run.runId }
  const signaled = cs.cadence.signalWorkflow({ ...ref, signalName: "paid", input: { amount: 7 } })
  const withStart = cs.cadence.signalWithStartWorkflow({
    domain: "orders", workflowId: "cart-1", workflowType: "CartFlow", taskList: "carts",
    executionStartToCloseTimeoutSeconds: 60, signalName: "add", signalInput: ["b-2"],
  })
  const state = cs.cadence.queryWorkflow({ ...ref, queryType: "state", args: ["full"] })
  const canceled = cs.cadence.cancelWorkflow({ ...ref, cause: "customer left" })
  const terminated = cs.cadence.terminateWorkflow({ ...ref, reason: "stuck", details: { step: 3 } })
  const described = cs.cadence.describeWorkflow({ domain: "orders", workflowId: "order-7" })
  const result = cs.cadence.workflowResult({ ...ref, timeoutMs: 2000 })
  return {
    run, withStart, state, stateKeys: Object.keys(state), described, result,
    nothing: [signaled, canceled, terminated].every((v) => v === undefined),
  }
}
`

// Each call of the workflow API reaches what serves it with the tenant of the
// invocation and the members the function passed, and the function gets
// what Cadence answered: a run, what the workflow answered, decoded from JSON
// with its keys in their order, a description, and nothing for a signal, a
// cancellation and a termination.
func TestTheWorkflowCallsReachCadenceAsTheFunctionMadeThem(t *testing.T) {
	closed := domain.WorkflowCompleted
	closedAt := int64(1_798_000_060_000)
	workflows := &cadencefake.Workflows{
		Run:    domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Answer: []byte(`{"state":"paid","at":3}`),
		Description: domain.WorkflowDescription{
			WorkflowID: "order-7", RunID: "run-1", WorkflowType: "OrderFlow", TaskList: "orders-tl", Status: domain.WorkflowClosed,
			CloseStatus: &closed, StartTimeMS: 1_798_000_000_000, CloseTimeMS: &closedAt, Memo: map[string]json.RawMessage{"owner": json.RawMessage(`"shop"`)},
			SearchAttributes: map[string]json.RawMessage{},
		},
		Result: []byte(`{"total":9}`),
	}
	body := runWorkflowCalls(t, workflows, callingWorkflows)
	const want = `{"run":{"workflowId":"order-7","runId":"run-1"},"withStart":{"workflowId":"order-7","runId":"run-1"},` +
		`"state":{"state":"paid","at":3},"stateKeys":["state","at"],` +
		`"described":{"workflowId":"order-7","runId":"run-1","workflowType":"OrderFlow","taskList":"orders-tl","status":"CLOSED",` +
		`"closeStatus":"COMPLETED","startTimeMs":1798000000000,"closeTimeMs":1798000060000,"memo":{"owner":"shop"},"searchAttributes":{}},` +
		`"result":{"total":9},"nothing":true}`
	if !sameJSON(t, body, want) {
		t.Fatalf("the function answered\n %s\nwant\n %s", body, want)
	}
	ref := domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"}
	start := domain.WorkflowStart{
		Domain: "orders", WorkflowID: "order-7", WorkflowType: "OrderFlow", TaskList: "orders-tl", Input: json.RawMessage(`{"qty":2,"sku":"a-1"}`),
		ExecutionStartToCloseTimeoutSeconds: 3600, TaskStartToCloseTimeoutSeconds: 15, WorkflowIDReusePolicy: domain.WorkflowIDReuseRejectDuplicate,
		RetryPolicy:  &domain.WorkflowRetryPolicy{InitialIntervalSeconds: 1, BackoffCoefficient: 2, MaximumAttempts: 3, NonRetriableErrorReasons: []string{"bad"}},
		CronSchedule: "*/5 * * * *", Memo: map[string]json.RawMessage{"owner": json.RawMessage(`"shop"`)},
	}
	wantCalls := []cadencefake.Call{
		{Op: "StartWorkflow", Request: start},
		{Op: "SignalWorkflow", Request: domain.WorkflowSignal{WorkflowRef: ref, SignalName: "paid", Input: json.RawMessage(`{"amount":7}`)}},
		{Op: "SignalWithStartWorkflow", Request: domain.WorkflowSignalWithStart{
			WorkflowStart: domain.WorkflowStart{Domain: "orders", WorkflowID: "cart-1", WorkflowType: "CartFlow", TaskList: "carts", ExecutionStartToCloseTimeoutSeconds: 60},
			SignalName:    "add", SignalInput: json.RawMessage(`["b-2"]`),
		}},
		{Op: "QueryWorkflow", Request: domain.WorkflowQuery{WorkflowRef: ref, QueryType: "state", Args: json.RawMessage(`["full"]`)}},
		{Op: "CancelWorkflow", Request: domain.WorkflowCancel{WorkflowRef: ref, Cause: "customer left"}},
		{Op: "TerminateWorkflow", Request: domain.WorkflowTerminate{WorkflowRef: ref, Reason: "stuck", Details: json.RawMessage(`{"step":3}`)}},
		{Op: "DescribeWorkflow", Request: domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7"}},
		{Op: "WorkflowResult", Request: ref},
	}
	calls := workflows.Calls()
	if len(calls) != len(wantCalls) {
		t.Fatalf("calls = %+v", calls)
	}
	for i, call := range calls {
		if call.Tenant != "t_abc123" {
			t.Errorf("%s went for the tenant %q, not the invocation's", call.Op, call.Tenant)
		}
		call.Tenant, call.Wait = "", 0
		if !reflect.DeepEqual(call, wantCalls[i]) {
			t.Errorf("call %d\n got %#v\nwant %#v", i, call, wantCalls[i])
		}
	}
	if wait := calls[7].Wait; wait > 2*time.Second || wait < time.Second {
		t.Errorf("the result was waited for %v, not the 2s of timeoutMs", wait)
	}
}

// thrown runs src, which calls the workflow API inside a try, and returns
// the code, the message and the word on retrying of what the call threw.
func thrownByCall(t *testing.T, workflows CadenceWorkflows, call string) (code, message string, retryable bool) {
	t.Helper()
	body := runWorkflowCalls(t, workflows, `
export default function() {
  try {
    `+call+`
  } catch (e) {
    return { code: e.code, message: e.message, retryable: e.retryable, name: e.name }
  }
  return { code: "" }
}
`)
	var got struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		Retryable bool   `json:"retryable"`
		Name      string `json:"name"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatal(err)
	}
	if got.Code != "" && got.Name != "CsError" {
		t.Errorf("the call threw a %s, not a CsError", got.Name)
	}
	return got.Code, got.Message, got.Retryable
}

// A call to a domain the manifest does not list is refused before Cadence is
// asked; a call that cannot be made, for an argument it cannot take, too.
func TestAWorkflowCallIsCheckedBeforeCadenceIsAsked(t *testing.T) {
	for name, tc := range map[string]struct {
		call, code, says string
	}{
		"a domain not listed": {
			`cs.cadence.startWorkflow({domain: "billing", workflowId: "w", workflowType: "T", taskList: "t", executionStartToCloseTimeoutSeconds: 1})`,
			"CS_RUNTIME_CAPABILITY_DENIED", `cs.cadence.startWorkflow: the Cadence domain "billing" is not one of capabilities.cadence.domains`,
		},
		"a signal to a domain not listed": {
			`cs.cadence.signalWorkflow({domain: "Orders", workflowId: "w", signalName: "s"})`,
			"CS_RUNTIME_CAPABILITY_DENIED", `cs.cadence.signalWorkflow: the Cadence domain "Orders" is not one of capabilities.cadence.domains`,
		},
		"no argument":       {`cs.cadence.describeWorkflow()`, "CS_VALIDATION_FAILED", "cs.cadence.describeWorkflow takes an object"},
		"a string argument": {`cs.cadence.queryWorkflow("orders")`, "CS_VALIDATION_FAILED", "cs.cadence.queryWorkflow takes an object"},
		"a member of another type": {
			`cs.cadence.startWorkflow({domain: "orders", workflowId: 7})`,
			"CS_VALIDATION_FAILED", "cs.cadence.startWorkflow: its argument is not an object of the members of the call",
		},
		"no timeout of the run": {
			`cs.cadence.startWorkflow({domain: "orders", workflowId: "w", workflowType: "T", taskList: "t"})`,
			"CS_VALIDATION_FAILED", "cs.cadence.startWorkflow: executionStartToCloseTimeoutSeconds is required",
		},
		"no signal name":  {`cs.cadence.signalWorkflow({domain: "orders", workflowId: "w"})`, "CS_VALIDATION_FAILED", "cs.cadence.signalWorkflow: signalName is required"},
		"no workflow":     {`cs.cadence.cancelWorkflow({domain: "orders"})`, "CS_VALIDATION_FAILED", "cs.cadence.cancelWorkflow: workflowId is required"},
		"no query type":   {`cs.cadence.queryWorkflow({domain: "orders", workflowId: "w"})`, "CS_VALIDATION_FAILED", "cs.cadence.queryWorkflow: queryType is required"},
		"a negative wait": {`cs.cadence.workflowResult({domain: "orders", workflowId: "w", timeoutMs: -1})`, "CS_VALIDATION_FAILED", "cs.cadence.workflowResult: timeoutMs must not be negative"},
		"a policy Cadence has not": {
			`cs.cadence.signalWithStartWorkflow({domain: "orders", workflowId: "w", workflowType: "T", taskList: "t", executionStartToCloseTimeoutSeconds: 1, workflowIdReusePolicy: "Never", signalName: "s"})`,
			"CS_VALIDATION_FAILED", `cs.cadence.signalWithStartWorkflow: workflowIdReusePolicy "Never" is not one of`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			workflows := &cadencefake.Workflows{}
			code, message, retryable := thrownByCall(t, workflows, tc.call)
			if code != tc.code || !strings.Contains(message, tc.says) || retryable {
				t.Fatalf("threw %s %q retryable %v; want %s saying %q", code, message, retryable, tc.code, tc.says)
			}
			if calls := workflows.Calls(); len(calls) > 0 {
				t.Fatalf("Cadence was asked: %+v", calls)
			}
		})
	}
}

// What Cadence fails a call with reaches the function with its code, and
// the word on retrying the contract gives the code; a failure without a code
// is CS_CADENCE_UNAVAILABLE, named by the call, which calling again may
// cure. A runtime that reaches no Cadence fails the call so too.
func TestTheFailuresOfAWorkflowCallReachTheFunction(t *testing.T) {
	start := `cs.cadence.startWorkflow({domain: "orders", workflowId: "w", workflowType: "T", taskList: "t", executionStartToCloseTimeoutSeconds: 1})`
	result := `cs.cadence.workflowResult({domain: "orders", workflowId: "w"})`
	for name, tc := range map[string]struct {
		workflows  CadenceWorkflows
		call, code string
		says       string
		retryable  bool
	}{
		"an ID a run holds":        {&cadencefake.Workflows{Err: cserrors.New(cserrors.CSAlreadyExists, "Workflow execution is already running.")}, start, "CS_ALREADY_EXISTS", "Workflow execution is already running.", false},
		"a domain Cadence has not": {&cadencefake.Workflows{Err: cserrors.New(cserrors.CSNotFound, "Domain orders does not exist.")}, start, "CS_NOT_FOUND", "Domain orders does not exist.", false},
		"a failed query": {
			&cadencefake.Workflows{Err: cserrors.New(cserrors.CSCadenceQueryFailed, "no handler")},
			`cs.cadence.queryWorkflow({domain: "orders", workflowId: "w", queryType: "q"})`, "CS_CADENCE_QUERY_FAILED", "no handler", false,
		},
		"a run that failed":    {&cadencefake.Workflows{Err: cserrors.New(cserrors.CSCadenceWorkflowFailed, "the run r of workflow w failed")}, result, "CS_CADENCE_WORKFLOW_FAILED", "failed", false},
		"a run still open":     {&cadencefake.Workflows{Err: cserrors.New(cserrors.CSRuntimeTimeout, "the run of workflow w is still open")}, result, "CS_RUNTIME_TIMEOUT", "still open", true},
		"Cadence out of reach": {&cadencefake.Workflows{Err: errors.New("cadence start workflow execution: connection refused")}, start, "CS_CADENCE_UNAVAILABLE", "cs.cadence.startWorkflow: cadence start workflow execution: connection refused", true},
		"no Cadence":           {nil, start, "CS_CADENCE_UNAVAILABLE", "cs.cadence.startWorkflow: this runtime does not reach Cadence", true},
	} {
		t.Run(name, func(t *testing.T) {
			code, message, retryable := thrownByCall(t, tc.workflows, tc.call)
			if code != tc.code || !strings.Contains(message, tc.says) || retryable != tc.retryable {
				t.Fatalf("threw %s %q retryable %v; want %s saying %q, retryable %v", code, message, retryable, tc.code, tc.says, tc.retryable)
			}
		})
	}
}

// What a workflow answered that is not JSON reaches the function as text,
// and nothing as null. A payload of null sends none: it is how a function
// leaves one out in a runtime without undefined.
func TestPayloadsOfTheWorkflowCalls(t *testing.T) {
	workflows := &cadencefake.Workflows{Answer: []byte("plain text")}
	body := runWorkflowCalls(t, workflows, `
export default function() {
  const text = cs.cadence.queryWorkflow({domain: "orders", workflowId: "w", queryType: "q", args: null})
  const none = cs.cadence.workflowResult({domain: "orders", workflowId: "w"})
  cs.cadence.startWorkflow({domain: "orders", workflowId: "w", workflowType: "T", taskList: "t", executionStartToCloseTimeoutSeconds: 1, input: null})
  return { text, none }
}
`)
	if !sameJSON(t, body, `{"text":"plain text","none":null}`) {
		t.Fatalf("the function answered %s", body)
	}
	calls := workflows.Calls()
	if query := calls[0].Request.(domain.WorkflowQuery); query.Args != nil {
		t.Errorf("a query of null arguments sent %q", query.Args)
	}
	if start := calls[2].Request.(domain.WorkflowStart); start.Input != nil {
		t.Errorf("a start of null input sent %q", start.Input)
	}
}

// A wait for a result without timeoutMs ends WorkflowResultReserve before
// the deadline of the invocation, so that the function hears of a run still
// open; one with a shorter timeoutMs keeps to it, and one with too little
// time left still reads the run once.
func TestAWaitForAResultKeepsToTheDeadlineOfTheInvocation(t *testing.T) {
	for name, tc := range map[string]struct {
		left        time.Duration
		timeoutMS   int
		least, most time.Duration
	}{
		"no timeoutMs":        {5 * time.Second, 0, 4 * time.Second, 5*time.Second - WorkflowResultReserve},
		"a shorter timeoutMs": {5 * time.Second, 1000, 500 * time.Millisecond, time.Second},
		"a longer timeoutMs":  {5 * time.Second, 60_000, 4 * time.Second, 5*time.Second - WorkflowResultReserve},
		"no time left":        {300 * time.Millisecond, 0, 0, minWorkflowResultWait},
	} {
		t.Run(name, func(t *testing.T) {
			workflows := &cadencefake.Workflows{}
			h := NewHost(t.Context(), Services{Workflows: workflows}, workflowsManifest("orders").Capabilities, domain.InvocationRequest{
				Tenant: "t1", DeadlineMS: time.Now().Add(tc.left).UnixMilli(),
			})
			if _, err := h.WorkflowResult(t.Context(), WorkflowResultRequest{WorkflowRef: domain.WorkflowRef{Domain: "orders", WorkflowID: "w"}, TimeoutMS: tc.timeoutMS}); err != nil {
				t.Fatal(err)
			}
			if wait := workflows.Calls()[0].Wait; wait < tc.least || wait > tc.most {
				t.Fatalf("waited %v, want from %v to %v", wait, tc.least, tc.most)
			}
		})
	}
}

// sameJSON reports whether a and b are the same JSON value, whatever the order
// of the keys of their objects: the runtime writes the response of a
// function with its keys sorted.
func sameJSON(t *testing.T, a, b string) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal([]byte(a), &x); err != nil {
		t.Fatalf("%s: %v", a, err)
	}
	if err := json.Unmarshal([]byte(b), &y); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	return reflect.DeepEqual(x, y)
}

// The payloads of the calls of the workflow API reach Cadence in one form,
// whatever the runtime wrote: compact, with the keys of their objects in
// order and their numbers as written, as a value of cs.kv is stored. A memo
// field of null stays one, and bytes that are not JSON are refused.
func TestThePayloadsOfAWorkflowCallHaveOneForm(t *testing.T) {
	workflows := &cadencefake.Workflows{}
	h := NewHost(t.Context(), Services{Workflows: workflows}, workflowsManifest("orders").Capabilities, domain.InvocationRequest{Tenant: "t1", DeadlineMS: time.Now().Add(5 * time.Second).UnixMilli()})
	start := domain.WorkflowStart{
		Domain: "orders", WorkflowID: "w", WorkflowType: "T", TaskList: "t", ExecutionStartToCloseTimeoutSeconds: 1,
		Input: json.RawMessage(" {\"b\": [1, 2.50, 12345678901234567890],\n \"a\": \"<x>\"} "),
		Memo:  map[string]json.RawMessage{"m": json.RawMessage(`{"z": 1, "y": 2}`), "none": json.RawMessage(`null`)},
	}
	if _, err := h.StartWorkflow(t.Context(), start); err != nil {
		t.Fatal(err)
	}
	ref := domain.WorkflowRef{Domain: "orders", WorkflowID: "w"}
	if err := h.SignalWorkflow(t.Context(), domain.WorkflowSignal{WorkflowRef: ref, SignalName: "s", Input: json.RawMessage(`{ "k" : true }`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.QueryWorkflow(t.Context(), domain.WorkflowQuery{WorkflowRef: ref, QueryType: "q", Args: json.RawMessage(` [ 1 , 2 ] `)}); err != nil {
		t.Fatal(err)
	}
	if err := h.TerminateWorkflow(t.Context(), domain.WorkflowTerminate{WorkflowRef: ref, Details: json.RawMessage(` null `)}); err != nil {
		t.Fatal(err)
	}
	calls := workflows.Calls()
	sent := calls[0].Request.(domain.WorkflowStart)
	if string(sent.Input) != `{"a":"\u003cx\u003e","b":[1,2.50,12345678901234567890]}` || string(sent.Memo["m"]) != `{"y":2,"z":1}` || string(sent.Memo["none"]) != `null` {
		t.Errorf("the start sent %s and the memo %s", sent.Input, sent.Memo)
	}
	if signal := calls[1].Request.(domain.WorkflowSignal); string(signal.Input) != `{"k":true}` {
		t.Errorf("the signal sent %s", signal.Input)
	}
	if query := calls[2].Request.(domain.WorkflowQuery); string(query.Args) != `[1,2]` {
		t.Errorf("the query sent %s", query.Args)
	}
	if terminate := calls[3].Request.(domain.WorkflowTerminate); terminate.Details != nil {
		t.Errorf("a termination of null details sent %s", terminate.Details)
	}
	start.Input = json.RawMessage(`{"a":1}}`)
	if _, err := h.StartWorkflow(t.Context(), start); HostErrorCode(err) != cserrors.CSValidationFailed {
		t.Fatalf("an input that is not JSON: %v", err)
	}
}
