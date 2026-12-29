package wasm

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
	"github.com/osvaldoandrade/sous/internal/testutil/wasmmod"
)

// workflowsManifest is defaultManifest with the Cadence domain orders.
func workflowsManifest() domain.Manifest {
	m := defaultManifest()
	m.Capabilities.Cadence = &domain.ManifestCadenceCaps{Domains: []string{"orders"}}
	return m
}

// workflowsRunner is a runner whose calls of the workflow API go to
// workflows, and whose result holds the memory of a guest.
func workflowsRunner(workflows rt.CadenceWorkflows) *Runner {
	return New(rt.Wiring{Workflows: workflows, MaxResultBytes: 4 << 20})
}

// A module makes the calls of the workflow API with the imports of each, the
// request of a call as JSON, as a cs-js function passes it: each reaches what
// serves the workflows of the tenant, with the members the module passed,
// and the module finds what Cadence answered in its buffer, or StatusNone
// for a workflow that answered nothing.
func TestAModuleTalksToWorkflows(t *testing.T) {
	closed := domain.WorkflowTerminated
	workflows := &cadencefake.Workflows{
		Run:    domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Answer: []byte(`{"state":"paid"}`),
		Description: domain.WorkflowDescription{
			WorkflowID: "order-7", RunID: "run-1", WorkflowType: "OrderFlow", TaskList: "tl", Status: domain.WorkflowClosed,
			CloseStatus: &closed, StartTimeMS: 7, Memo: map[string]json.RawMessage{}, SearchAttributes: map[string]json.RawMessage{},
		},
	}
	g := newGuest()
	run, withStart, state, described, result := g.buffer(8), g.buffer(8), g.buffer(8), g.buffer(8), g.buffer(8)
	g.call("cs_cadence_start_workflow", append(g.text(`{"domain":"orders","workflowId":"order-7","workflowType":"OrderFlow","taskList":"tl","input":{"b":1,"a":[2]},"executionStartToCloseTimeoutSeconds":60}`), at(run))...)
	g.call("cs_cadence_signal_workflow", g.text(`{"domain":"orders","workflowId":"order-7","runId":"run-1","signalName":"paid","input":7}`)...)
	g.call("cs_cadence_signal_with_start_workflow", append(g.text(`{"domain":"orders","workflowId":"cart-1","workflowType":"CartFlow","taskList":"tl","executionStartToCloseTimeoutSeconds":60,"signalName":"add"}`), at(withStart))...)
	g.call("cs_cadence_query_workflow", append(g.text(`{"domain":"orders","workflowId":"order-7","queryType":"state","args":["full"]}`), at(state))...)
	g.call("cs_cadence_cancel_workflow", g.text(`{"domain":"orders","workflowId":"order-7","cause":"late"}`)...)
	g.call("cs_cadence_terminate_workflow", g.text(`{"domain":"orders","workflowId":"order-7","reason":"stuck","details":{"step":3}}`)...)
	g.call("cs_cadence_describe_workflow", append(g.text(`{"domain":"orders","workflowId":"order-7"}`), at(described))...)
	g.call("cs_cadence_workflow_result", append(g.text(`{"domain":"orders","workflowId":"order-7","timeoutMs":1500}`), at(result))...)
	out, mem := g.run(t.Context(), t, workflowsRunner(workflows), workflowsManifest())
	if mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	for n, want := range []int32{StatusOK, StatusOK, StatusOK, StatusOK, StatusOK, StatusOK, StatusOK, StatusNone} {
		if got := mem.returned(n); got != int64(want) {
			t.Errorf("call %d returned %d, want %d", n, got, want)
		}
	}
	for name, tc := range map[string]struct {
		at   int32
		want string
	}{
		"the start":             {run, `{"workflowId":"order-7","runId":"run-1"}`},
		"the signal with start": {withStart, `{"workflowId":"order-7","runId":"run-1"}`},
		"the query":             {state, `{"state":"paid"}`},
		"the description":       {described, `{"workflowId":"order-7","runId":"run-1","workflowType":"OrderFlow","taskList":"tl","status":"CLOSED","closeStatus":"TERMINATED","startTimeMs":7,"closeTimeMs":null,"memo":{},"searchAttributes":{}}`},
	} {
		if got, _ := mem.buf(t, tc.at); got != tc.want {
			t.Errorf("%s answered %s, want %s", name, got, tc.want)
		}
	}
	if _, empty := mem.buf(t, result); !empty {
		t.Error("a result of nothing answered bytes")
	}
	calls := workflows.Calls()
	var ops []string
	for _, c := range calls {
		ops = append(ops, c.Op)
		if c.Tenant != "t_abc123" {
			t.Errorf("%s went for the tenant %q", c.Op, c.Tenant)
		}
	}
	if want := "StartWorkflow SignalWorkflow SignalWithStartWorkflow QueryWorkflow CancelWorkflow TerminateWorkflow DescribeWorkflow WorkflowResult"; strings.Join(ops, " ") != want {
		t.Fatalf("the calls were %v", ops)
	}
	if start := calls[0].Request.(domain.WorkflowStart); string(start.Input) != `{"a":[2],"b":1}` || start.WorkflowType != "OrderFlow" {
		t.Errorf("the start reached Cadence as %+v", start)
	}
	if terminate := calls[5].Request.(domain.WorkflowTerminate); terminate.Reason != "stuck" || string(terminate.Details) != `{"step":3}` {
		t.Errorf("the termination reached Cadence as %+v", terminate)
	}
	if wait := calls[7].Wait; wait != 1500*time.Millisecond {
		t.Errorf("the result was waited for %v", wait)
	}
}

// A call of the workflow API that cannot be made, is refused or fails returns
// the status of its kind of failure, and leaves the failure for
// cs_last_error, as every import does: the same code and message a cs-js
// function gets.
func TestAWorkflowCallOfAModuleSaysWhyItFailed(t *testing.T) {
	start := `{"domain":"orders","workflowId":"w","workflowType":"T","taskList":"t","executionStartToCloseTimeoutSeconds":1}`
	for _, tc := range []struct {
		name      string
		workflows rt.CadenceWorkflows
		call      func(g *guest)
		status    int32
		code      cserrors.Code
		message   string
	}{
		{name: "a domain the manifest does not list", workflows: &cadencefake.Workflows{}, call: func(g *guest) {
			g.call("cs_cadence_describe_workflow", append(g.text(`{"domain":"billing","workflowId":"w"}`), at(g.buffer(8)))...)
		}, status: StatusErrCapDenied, code: cserrors.CSRuntimeCapDenied, message: `cs.cadence.describeWorkflow: the Cadence domain "billing" is not one of capabilities.cadence.domains`},
		{name: "a request out of the memory", workflows: &cadencefake.Workflows{}, call: func(g *guest) {
			g.call("cs_cadence_signal_workflow", wasmmod.I32Const(65000), wasmmod.I32Const(1000))
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed, message: "the request of the call is out of the memory"},
		{name: "a request that is not JSON", workflows: &cadencefake.Workflows{}, call: func(g *guest) {
			g.call("cs_cadence_cancel_workflow", g.text(`domain=orders`)...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed, message: "not a JSON object of the members of the call"},
		{name: "a request without what the call needs", workflows: &cadencefake.Workflows{}, call: func(g *guest) {
			g.call("cs_cadence_query_workflow", append(g.text(`{"domain":"orders","workflowId":"w"}`), at(g.buffer(8)))...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed, message: "cs.cadence.queryWorkflow: queryType is required"},
		{name: "no buffer for the answer", workflows: &cadencefake.Workflows{}, call: func(g *guest) {
			g.call("cs_cadence_start_workflow", append(g.text(start), at(0))...)
		}, status: StatusErrInvalidArg, code: cserrors.CSValidationFailed, message: "the address of the result is 0"},
		{name: "an ID an open run holds", workflows: &cadencefake.Workflows{Err: cserrors.New(cserrors.CSAlreadyExists, "Workflow execution is already running.")}, call: func(g *guest) {
			g.call("cs_cadence_start_workflow", append(g.text(start), at(g.buffer(8)))...)
		}, status: StatusErrHostFailure, code: cserrors.CSAlreadyExists, message: "Workflow execution is already running."},
		{name: "a run that failed", workflows: &cadencefake.Workflows{Err: cserrors.New(cserrors.CSCadenceWorkflowFailed, "the run r of workflow w failed")}, call: func(g *guest) {
			g.call("cs_cadence_workflow_result", append(g.text(`{"domain":"orders","workflowId":"w"}`), at(g.buffer(8)))...)
		}, status: StatusErrHostFailure, code: cserrors.CSCadenceWorkflowFailed, message: "failed"},
		{name: "Cadence out of reach", workflows: &cadencefake.Workflows{Err: errors.New("connection refused")}, call: func(g *guest) {
			g.call("cs_cadence_terminate_workflow", g.text(`{"domain":"orders","workflowId":"w"}`)...)
		}, status: StatusErrHostFailure, code: cserrors.CSCadenceUnavailable, message: "cs.cadence.terminateWorkflow: connection refused"},
		{name: "a runner that reaches no Cadence", call: func(g *guest) {
			g.call("cs_cadence_describe_workflow", append(g.text(`{"domain":"orders","workflowId":"w"}`), at(g.buffer(8)))...)
		}, status: StatusErrHostFailure, code: cserrors.CSCadenceUnavailable, message: "cs.cadence.describeWorkflow: this runtime does not reach Cadence"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newGuest()
			tc.call(g)
			last := g.buffer(8)
			g.call("cs_last_error", at(last))
			out, mem := g.run(t.Context(), t, workflowsRunner(tc.workflows), workflowsManifest())
			if mem == nil {
				t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
			}
			if got := mem.returned(0); got != int64(tc.status) {
				t.Errorf("the call returned %d, want %d", got, tc.status)
			}
			failure := mem.lastError(t, last)
			if failure.Code != string(tc.code) || failure.Retryable == nil || *failure.Retryable != rt.HostCallRetryable(tc.code) || !strings.Contains(failure.Message, tc.message) {
				t.Errorf("cs_last_error answered %+v (retryable %v), want %s saying %q", failure, deref(failure.Retryable), tc.code, tc.message)
			}
			if fake, ok := tc.workflows.(*cadencefake.Workflows); ok && fake.Err == nil && len(fake.Calls()) > 0 {
				t.Errorf("Cadence was asked %+v", fake.Calls())
			}
		})
	}
}

// What a module and a cs-js function send in the same call reaches Cadence the
// same.
func TestAModuleAndACsJSFunctionStartTheSameWorkflow(t *testing.T) {
	fromWasm, fromJS := &cadencefake.Workflows{}, &cadencefake.Workflows{}
	g := newGuest()
	g.call("cs_cadence_start_workflow", append(g.text(`{"domain":"orders","workflowId":"w","workflowType":"T","taskList":"t","input":{"n":1,"m":[true,null]},"executionStartToCloseTimeoutSeconds":60,"memo":{"k":"v"}}`), at(g.buffer(8)))...)
	if out, mem := g.run(t.Context(), t, workflowsRunner(fromWasm), workflowsManifest()); mem == nil {
		t.Fatalf("status = %s, error = %+v", out.Status, out.Error)
	}
	manifest := workflowsManifest()
	manifest.Runtime, manifest.Entry = domain.RuntimeCSJS, "function.js"
	js := rt.New(rt.Wiring{Workflows: fromJS}, nil).Execute(t.Context(), buildJS(t, manifest, `export default function () {
  cs.cadence.startWorkflow({ domain: "orders", workflowId: "w", workflowType: "T", taskList: "t", input: { n: 1, m: [true, null] },
    executionStartToCloseTimeoutSeconds: 60, memo: { k: "v" } })
}`), invocation(5*time.Second))
	if js.Status != "success" {
		t.Fatalf("cs-js: %s %+v", js.Status, js.Error)
	}
	if a, b := fromWasm.Calls()[0].Request, fromJS.Calls()[0].Request; !reflect.DeepEqual(a, b) {
		t.Fatalf("cs-wasm started %#v, cs-js %#v", a, b)
	}
}

// buildJS is the bundle of a cs-js function of source, under manifest.
func buildJS(t *testing.T, manifest domain.Manifest, source string) []byte {
	t.Helper()
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	js, _, _, err := bundle.BuildCanonical(map[string][]byte{"manifest.json": raw, "function.js": []byte(source)})
	if err != nil {
		t.Fatal(err)
	}
	return js
}
