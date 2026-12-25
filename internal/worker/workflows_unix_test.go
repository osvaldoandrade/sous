//go:build unix

package worker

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
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
)

// workflowJob is the job of tenant acme running source, a cs-js function
// whose manifest lists the Cadence domain orders.
func workflowJob(t *testing.T, source string) Job {
	t.Helper()
	m := manifestFor(domain.RuntimeCSJS, 64)
	m.Capabilities.Cadence = &domain.ManifestCadenceCaps{Domains: []string{"orders"}}
	manifest, _ := json.Marshal(m)
	raw, _, _, err := bundle.BuildCanonical(map[string][]byte{"function.js": []byte(source), "manifest.json": manifest})
	if err != nil {
		t.Fatal(err)
	}
	return jobFor("acme", raw, 64, 10*time.Second)
}

// The calls of a function in a process of its own to the workflow API cross
// to the invoker, which makes them for the tenant of the invocation and
// sends back what Cadence answered; the wait for a result crosses with them.
func TestTheWorkflowCallsCrossTheProcess(t *testing.T) {
	workflows := &cadencefake.Workflows{
		Run:         domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Answer:      []byte(`{"state":"paid"}`),
		Description: domain.WorkflowDescription{WorkflowID: "order-7", RunID: "run-1", Status: domain.WorkflowOpen, Memo: map[string]json.RawMessage{}},
		Result:      []byte("not JSON"),
	}
	h := newHarness(t, func(cfg *Config) { cfg.Workflows = workflows })
	out := h.run(t.Context(), t, workflowJob(t, `export default function() {
  const run = cs.cadence.startWorkflow({ domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "tl",
    input: { n: 1 }, executionStartToCloseTimeoutSeconds: 60 });
  const ref = { domain: "orders", workflowId: run.workflowId, runId: run.runId };
  cs.cadence.signalWorkflow({ ...ref, signalName: "paid", input: 7 });
  const withStart = cs.cadence.signalWithStartWorkflow({ domain: "orders", workflowId: "cart-1", workflowType: "CartFlow", taskList: "tl",
    executionStartToCloseTimeoutSeconds: 60, signalName: "add" });
  const state = cs.cadence.queryWorkflow({ ...ref, queryType: "state" });
  cs.cadence.cancelWorkflow({ ...ref, cause: "late" });
  cs.cadence.terminateWorkflow({ ...ref, reason: "stuck" });
  const described = cs.cadence.describeWorkflow(ref);
  const result = cs.cadence.workflowResult({ ...ref, timeoutMs: 1500 });
  return { run, withStart, state, status: described.status, result };
}`))
	if out.Status != "success" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"run": map[string]any{"workflowId": "order-7", "runId": "run-1"}, "withStart": map[string]any{"workflowId": "order-7", "runId": "run-1"},
		"state": map[string]any{"state": "paid"}, "status": "OPEN", "result": "not JSON",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the function answered %v, want %v", got, want)
	}
	var ops []string
	for _, call := range workflows.Calls() {
		ops = append(ops, call.Op)
		if call.Tenant != "acme" {
			t.Errorf("%s went for the tenant %q, not the invocation's", call.Op, call.Tenant)
		}
	}
	if want := "StartWorkflow SignalWorkflow SignalWithStartWorkflow QueryWorkflow CancelWorkflow TerminateWorkflow DescribeWorkflow WorkflowResult"; strings.Join(ops, " ") != want {
		t.Fatalf("the invoker made %v", ops)
	}
	calls := workflows.Calls()
	if start := calls[0].Request.(domain.WorkflowStart); string(start.Input) != `{"n":1}` || start.WorkflowType != "OrderFlow" {
		t.Errorf("the start crossed as %+v", start)
	}
	if wait := calls[7].Wait; wait != 1500*time.Millisecond {
		t.Errorf("the wait crossed as %v, want 1.5s", wait)
	}
}

// What the invoker fails a call with reaches the function as inside the
// invoker: a code of the platform with it, a failure without a code as
// CS_CADENCE_UNAVAILABLE named by the call, and an invoker without Cadence
// refuses the call.
func TestTheFailuresOfAWorkflowCallCrossTheProcess(t *testing.T) {
	const call = `export default function() {
  try {
    cs.cadence.describeWorkflow({ domain: "orders", workflowId: "order-7" });
  } catch (e) {
    return { code: e.code, message: e.message, retryable: e.retryable };
  }
  return { code: "" };
}`
	for name, tc := range map[string]struct {
		workflows *cadencefake.Workflows
		code      string
		says      string
		retryable bool
	}{
		"a run Cadence has not": {&cadencefake.Workflows{Err: cserrors.New(cserrors.CSNotFound, "Workflow execution not found.")}, "CS_NOT_FOUND", "Workflow execution not found.", false},
		"a domain no longer the tenant's": {
			&cadencefake.Workflows{Err: cserrors.New(cserrors.CSRuntimeCapDenied, `the Cadence domain "orders" is not one of the domains of tenant acme`)},
			"CS_RUNTIME_CAPABILITY_DENIED", "is not one of the domains of tenant acme", false,
		},
		"Cadence out of reach": {&cadencefake.Workflows{Err: errors.New("connection refused")}, "CS_CADENCE_UNAVAILABLE", "cs.cadence.describeWorkflow: connection refused", true},
		"no Cadence":           {nil, "CS_CADENCE_UNAVAILABLE", "cs.cadence.describeWorkflow: this invoker does not reach Cadence", true},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(cfg *Config) {
				if tc.workflows != nil {
					cfg.Workflows = tc.workflows
				}
			})
			out := h.run(t.Context(), t, workflowJob(t, call))
			if out.Status != "success" {
				t.Fatalf("outcome = %s %+v", out.Status, out.Error)
			}
			var got struct {
				Code      string `json:"code"`
				Message   string `json:"message"`
				Retryable bool   `json:"retryable"`
			}
			if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
				t.Fatal(err)
			}
			if got.Code != tc.code || !strings.Contains(got.Message, tc.says) || got.Retryable != tc.retryable {
				t.Fatalf("the function caught %+v, want %s saying %q, retryable %v", got, tc.code, tc.says, tc.retryable)
			}
		})
	}
}

// The invoker checks a call of the workflow API from a process against the
// manifest itself: a process that sends a call to a domain the manifest does
// not list, whatever its host did, is refused, and the call is not made.
func TestTheInvokerChecksTheDomainOfAWorkflowCall(t *testing.T) {
	job := workflowJob(t, `export default () => null`)
	for name, tc := range map[string]struct {
		op      string
		request string
		allowed bool
	}{
		"a domain of the manifest":       {opStartWorkflow, `{"domain":"orders","workflowId":"w"}`, true},
		"a result of a domain of it":     {opResultOfWorkflow, `{"domain":"orders","workflowId":"w"}`, true},
		"another domain":                 {opSignalWorkflow, `{"domain":"billing","workflowId":"w","signalName":"s"}`, false},
		"a domain in other capitals":     {opDescribeWorkflow, `{"domain":"ORDERS","workflowId":"w"}`, false},
		"no domain":                      {opTerminateWorkflow, `{"workflowId":"w"}`, false},
		"a request that is not JSON":     {opQueryWorkflow, `{"domain":`, false},
		"a call without a request":       {opCancelWorkflow, ``, false},
		"another domain, signal + start": {opSignalWithStartWorkflow, `{"domain":"billing"}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := allowed(job, callMessage{Op: tc.op, Workflow: json.RawMessage(tc.request)})
			if tc.allowed {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			var coded *cserrors.CSError
			if !errors.As(err, &coded) || coded.Code != cserrors.CSRuntimeCapDenied || !strings.Contains(coded.Message, "is not one of capabilities.cadence.domains") {
				t.Fatalf("allowed = %v, want %s", err, cserrors.CSRuntimeCapDenied)
			}
		})
	}
	noDomains := jobFor("acme", jsBundle(t, 64, `export default () => null`), 64, time.Second)
	if err := allowed(noDomains, callMessage{Op: opStartWorkflow, Workflow: json.RawMessage(`{"domain":"orders"}`)}); err == nil {
		t.Fatal("a manifest without capabilities.cadence let a process start a workflow")
	}
}
