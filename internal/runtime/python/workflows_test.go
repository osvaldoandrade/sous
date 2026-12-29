package python

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
)

// workflowsManifest is defaultManifest with the Cadence domain orders.
func workflowsManifest() domain.Manifest {
	m := defaultManifest()
	m.Capabilities.Cadence = &domain.ManifestCadenceCaps{Domains: []string{"orders"}}
	return m
}

// workflowsHost is the host of an invocation whose manifest lists the domain
// orders, served by workflows.
func workflowsHost(t *testing.T, workflows rt.CadenceWorkflows) *rt.Host {
	t.Helper()
	return rt.NewHost(t.Context(), rt.Services{Workflows: workflows}, workflowsManifest().Capabilities, defaultInvocation(10*time.Second))
}

// Each call of the workflow API over the bridge is the call of the host, with
// the members the function sent, and answers what the host answers: what a
// workflow answered as the JSON it is, or as text, and None for nothing.
func TestTheBridgeDispatchesTheWorkflowCalls(t *testing.T) {
	closed := domain.WorkflowCanceled
	workflows := &cadencefake.Workflows{
		Run:    domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Answer: []byte(`{"state": "paid"}`),
		Description: domain.WorkflowDescription{
			WorkflowID: "order-7", RunID: "run-1", WorkflowType: "OrderFlow", TaskList: "tl", Status: domain.WorkflowClosed,
			CloseStatus: &closed, StartTimeMS: 5, Memo: map[string]json.RawMessage{}, SearchAttributes: map[string]json.RawMessage{},
		},
		Result: []byte("plain text"),
	}
	h := workflowsHost(t, workflows)
	steps := []struct{ op, args, want string }{
		{"cadence.startWorkflow", `{"domain":"orders","workflowId":"order-7","workflowType":"OrderFlow","taskList":"tl","input":{"n":1},"executionStartToCloseTimeoutSeconds":60,"memo":{"m":true}}`, `{"workflowId":"order-7","runId":"run-1"}`},
		{"cadence.signalWorkflow", `{"domain":"orders","workflowId":"order-7","runId":"run-1","signalName":"paid","input":7}`, `null`},
		{"cadence.signalWithStartWorkflow", `{"domain":"orders","workflowId":"cart-1","workflowType":"CartFlow","taskList":"tl","input":null,"executionStartToCloseTimeoutSeconds":60,"taskStartToCloseTimeoutSeconds":0,"signalName":"add","signalInput":["b-2"]}`, `{"workflowId":"order-7","runId":"run-1"}`},
		{"cadence.queryWorkflow", `{"domain":"orders","workflowId":"order-7","queryType":"state","args":null}`, `{"state":"paid"}`},
		{"cadence.cancelWorkflow", `{"domain":"orders","workflowId":"order-7","cause":"late"}`, `null`},
		{"cadence.terminateWorkflow", `{"domain":"orders","workflowId":"order-7","reason":"stuck","details":{"step":3}}`, `null`},
		{"cadence.describeWorkflow", `{"domain":"orders","workflowId":"order-7"}`, `{"workflowId":"order-7","runId":"run-1","workflowType":"OrderFlow","taskList":"tl","status":"CLOSED","closeStatus":"CANCELED","startTimeMs":5,"closeTimeMs":null,"memo":{},"searchAttributes":{}}`},
		{"cadence.workflowResult", `{"domain":"orders","workflowId":"order-7","timeoutMs":1000}`, `"plain text"`},
	}
	for _, s := range steps {
		got, err := call(t, h, s.op, s.args)
		if err != nil || got != s.want {
			t.Fatalf("%s %s: %s, %v; want %s", s.op, s.args, got, err, s.want)
		}
	}
	calls := workflows.Calls()
	if len(calls) != len(steps) {
		t.Fatalf("calls = %+v", calls)
	}
	ref := domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7"}
	wantRequests := []any{
		domain.WorkflowStart{
			Domain: "orders", WorkflowID: "order-7", WorkflowType: "OrderFlow", TaskList: "tl", Input: json.RawMessage(`{"n":1}`),
			ExecutionStartToCloseTimeoutSeconds: 60, Memo: map[string]json.RawMessage{"m": json.RawMessage(`true`)},
		},
		domain.WorkflowSignal{WorkflowRef: domain.WorkflowRef{Domain: "orders", WorkflowID: "order-7", RunID: "run-1"}, SignalName: "paid", Input: json.RawMessage(`7`)},
		domain.WorkflowSignalWithStart{
			WorkflowStart: domain.WorkflowStart{Domain: "orders", WorkflowID: "cart-1", WorkflowType: "CartFlow", TaskList: "tl", ExecutionStartToCloseTimeoutSeconds: 60},
			SignalName:    "add", SignalInput: json.RawMessage(`["b-2"]`),
		},
		domain.WorkflowQuery{WorkflowRef: ref, QueryType: "state"},
		domain.WorkflowCancel{WorkflowRef: ref, Cause: "late"},
		domain.WorkflowTerminate{WorkflowRef: ref, Reason: "stuck", Details: json.RawMessage(`{"step":3}`)},
		ref,
		ref,
	}
	for i, c := range calls {
		if c.Tenant != "t_abc123" || !reflect.DeepEqual(c.Request, wantRequests[i]) {
			t.Errorf("call %d went for %q as\n %#v\nwant\n %#v", i, c.Tenant, c.Request, wantRequests[i])
		}
	}
	if wait := calls[7].Wait; wait != time.Second {
		t.Errorf("the result was waited for %v, not the second of timeoutMs", wait)
	}
	workflows.Result = nil
	if got, err := call(t, h, "cadence.workflowResult", `{"domain":"orders","workflowId":"order-7"}`); err != nil || got != "null" {
		t.Fatalf("a result of nothing: %s, %v", got, err)
	}
}

// A call of the workflow API over the bridge is refused as the host refuses
// it: a domain the manifest does not list, and arguments it cannot take; and
// fails as Cadence fails it.
func TestTheBridgeRefusesWhatTheHostRefusesOfAWorkflowCall(t *testing.T) {
	for name, tc := range map[string]struct {
		workflows *cadencefake.Workflows
		op, args  string
		code      cserrors.Code
		says      string
	}{
		"another domain": {
			&cadencefake.Workflows{}, "cadence.startWorkflow", `{"domain":"billing","workflowId":"w","workflowType":"T","taskList":"t","executionStartToCloseTimeoutSeconds":1}`,
			cserrors.CSRuntimeCapDenied, `cs.cadence.startWorkflow: the Cadence domain "billing" is not one of capabilities.cadence.domains`,
		},
		"no timeout of the run": {
			&cadencefake.Workflows{}, "cadence.startWorkflow", `{"domain":"orders","workflowId":"w","workflowType":"T","taskList":"t"}`,
			cserrors.CSValidationFailed, "cs.cadence.startWorkflow: executionStartToCloseTimeoutSeconds is required",
		},
		"a member of another type": {
			&cadencefake.Workflows{}, "cadence.describeWorkflow", `{"domain":"orders","workflowId":7}`,
			cserrors.CSValidationFailed, "the arguments of cadence.describeWorkflow cannot be read",
		},
		"no signal name": {&cadencefake.Workflows{}, "cadence.signalWorkflow", `{"domain":"orders","workflowId":"w"}`, cserrors.CSValidationFailed, "signalName is required"},
		"a run Cadence has not": {
			&cadencefake.Workflows{Err: cserrors.New(cserrors.CSNotFound, "Workflow execution not found.")}, "cadence.cancelWorkflow",
			`{"domain":"orders","workflowId":"w"}`, cserrors.CSNotFound, "Workflow execution not found.",
		},
		"Cadence out of reach": {
			&cadencefake.Workflows{Err: errors.New("connection refused")}, "cadence.queryWorkflow",
			`{"domain":"orders","workflowId":"w","queryType":"q"}`, cserrors.CSCadenceUnavailable, "cs.cadence.queryWorkflow: connection refused",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := call(t, workflowsHost(t, tc.workflows), tc.op, tc.args)
			failed := callErrorOf(err)
			if err == nil || failed.Code != string(tc.code) || !strings.Contains(failed.Message, tc.says) || failed.Retryable != rt.HostCallRetryable(tc.code) {
				t.Fatalf("%s failed with %+v, want %s saying %q", tc.op, failed, tc.code, tc.says)
			}
		})
	}
}

// A cs-python function makes the calls of the workflow API with the functions
// of cs.cadence, in snake_case, with the arguments of its signatures, and
// gets what Cadence answered; a call that fails raises a cs.HostError with
// the code of the platform, as cs-js throws it.
func TestAPythonFunctionTalksToWorkflows(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs
def handler(event, ctx):
    out = {}
    run = cs.cadence.start_workflow("orders", "order-7", "OrderFlow", "tl", {"n": 1},
                                    execution_start_to_close_timeout_seconds=60, task_start_to_close_timeout_seconds=15,
                                    workflow_id_reuse_policy="RejectDuplicate", cron_schedule="*/5 * * * *",
                                    retry_policy={"maximumAttempts": 3}, memo={"owner": "py"})
    out["run"] = run
    cs.cadence.signal_workflow("orders", run["workflowId"], "paid", {"amount": 7}, run_id=run["runId"])
    out["with_start"] = cs.cadence.signal_with_start_workflow("orders", "cart-1", "CartFlow", "tl", "add", ["b-2"],
                                                              execution_start_to_close_timeout_seconds=60)
    out["state"] = cs.cadence.query_workflow("orders", "order-7", "state", ["full"])
    cs.cadence.cancel_workflow("orders", "order-7", cause="late")
    cs.cadence.terminate_workflow("orders", "order-7", reason="stuck", details={"step": 3})
    d = cs.cadence.describe_workflow("orders", "order-7")
    out["described"] = [d["status"], d["closeStatus"], d["closeTimeMs"]]
    out["result"] = cs.cadence.workflow_result("orders", "order-7", run_id="run-1", timeout_ms=1500)
    try:
        cs.cadence.describe_workflow("billing", "order-7")
    except cs.HostError as e:
        out["refused"] = [e.code, e.message, e.retryable]
    return out
`
	workflows := &cadencefake.Workflows{
		Run:         domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Answer:      []byte(`{"state":"paid"}`),
		Description: domain.WorkflowDescription{WorkflowID: "order-7", RunID: "run-1", Status: domain.WorkflowOpen, Memo: map[string]json.RawMessage{}},
		Result:      []byte(`{"total":9}`),
	}
	d := newDoubles(t)
	r := New(rt.Wiring{KV: d.kv, Workflows: workflows, AllowPrivateHosts: true, IsolatePython: isolation() == nil})
	out := r.Execute(t.Context(), buildPyBundle(t, workflowsManifest(), src), defaultInvocation(10*time.Second))
	var got map[string]any
	body(t, out, &got)
	want := map[string]any{
		"run": map[string]any{"workflowId": "order-7", "runId": "run-1"}, "with_start": map[string]any{"workflowId": "order-7", "runId": "run-1"},
		"state": map[string]any{"state": "paid"}, "described": []any{"OPEN", nil, nil}, "result": map[string]any{"total": 9.0},
		"refused": []any{"CS_RUNTIME_CAPABILITY_DENIED", `cs.cadence.describeWorkflow: the Cadence domain "billing" is not one of capabilities.cadence.domains`, false},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the function got\n %v\nwant\n %v", got, want)
	}
	calls := workflows.Calls()
	start := calls[0].Request.(domain.WorkflowStart)
	if string(start.Input) != `{"n": 1}` && string(start.Input) != `{"n":1}` || start.TaskStartToCloseTimeoutSeconds != 15 ||
		start.WorkflowIDReusePolicy != domain.WorkflowIDReuseRejectDuplicate || start.CronSchedule != "*/5 * * * *" ||
		start.RetryPolicy == nil || start.RetryPolicy.MaximumAttempts != 3 || string(start.Memo["owner"]) != `"py"` {
		t.Errorf("the start reached Cadence as %+v", start)
	}
	if signal := calls[1].Request.(domain.WorkflowSignal); signal.RunID != "run-1" || signal.SignalName != "paid" {
		t.Errorf("the signal reached Cadence as %+v", signal)
	}
	if withStart := calls[2].Request.(domain.WorkflowSignalWithStart); withStart.Input != nil || withStart.SignalName != "add" || withStart.ExecutionStartToCloseTimeoutSeconds != 60 {
		t.Errorf("the signal with a start reached Cadence as %+v", withStart)
	}
	if query := calls[3].Request.(domain.WorkflowQuery); query.QueryType != "state" || query.RunID != "" {
		t.Errorf("the query reached Cadence as %+v", query)
	}
	if wait := calls[7].Wait; wait != 1500*time.Millisecond {
		t.Errorf("the result was waited for %v", wait)
	}
}
