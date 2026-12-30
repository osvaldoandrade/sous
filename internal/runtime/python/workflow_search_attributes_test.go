package python

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	rt "github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
)

// A start over the bridge reaches the host with the search attributes the
// function sent, and a description answers those of the run.
func TestTheBridgeCarriesTheSearchAttributesOfAWorkflow(t *testing.T) {
	workflows := &cadencefake.Workflows{
		Run: domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Description: domain.WorkflowDescription{
			WorkflowID: "order-7", RunID: "run-1", WorkflowType: "OrderFlow", TaskList: "tl", Status: domain.WorkflowOpen, StartTimeMS: 5,
			Memo: map[string]json.RawMessage{}, SearchAttributes: map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`)},
		},
	}
	h := workflowsHost(t, workflows)
	steps := []struct{ op, args, want string }{
		{"cadence.startWorkflow", `{"domain":"orders","workflowId":"order-7","workflowType":"OrderFlow","taskList":"tl","executionStartToCloseTimeoutSeconds":60,"searchAttributes":{"CustomKeywordField":"paid","CustomIntField":7}}`, `{"workflowId":"order-7","runId":"run-1"}`},
		{"cadence.signalWithStartWorkflow", `{"domain":"orders","workflowId":"cart-1","workflowType":"CartFlow","taskList":"tl","executionStartToCloseTimeoutSeconds":60,"signalName":"add","searchAttributes":{"CustomBoolField":true}}`, `{"workflowId":"order-7","runId":"run-1"}`},
		{"cadence.describeWorkflow", `{"domain":"orders","workflowId":"order-7"}`, `{"workflowId":"order-7","runId":"run-1","workflowType":"OrderFlow","taskList":"tl","status":"OPEN","closeStatus":null,"startTimeMs":5,"closeTimeMs":null,"memo":{},"searchAttributes":{"CustomIntField":7,"CustomKeywordField":"paid"}}`},
	}
	for _, s := range steps {
		got, err := call(t, h, s.op, s.args)
		if err != nil || got != s.want {
			t.Fatalf("%s %s: %s, %v; want %s", s.op, s.args, got, err, s.want)
		}
	}
	calls := workflows.Calls()
	if got, want := calls[0].Request.(domain.WorkflowStart).SearchAttributes, (map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`)}); !reflect.DeepEqual(got, want) {
		t.Errorf("the start reached Cadence with the search attributes %s, want %s", got, want)
	}
	if got, want := calls[1].Request.(domain.WorkflowSignalWithStart).SearchAttributes, (map[string]json.RawMessage{"CustomBoolField": json.RawMessage(`true`)}); !reflect.DeepEqual(got, want) {
		t.Errorf("the signal with a start reached Cadence with the search attributes %s, want %s", got, want)
	}
	_, err := call(t, h, "cadence.startWorkflow", `{"domain":"orders","workflowId":"w","workflowType":"T","taskList":"t","executionStartToCloseTimeoutSeconds":1,"searchAttributes":{"":1}}`)
	if failed := callErrorOf(err); err == nil || failed.Code != string(cserrors.CSValidationFailed) || failed.Message != "cs.cadence.startWorkflow: a search attribute has no name" {
		t.Fatalf("a search attribute without a name failed with %+v", failed)
	}
}

// A cs-python function names the search attributes of a start with the
// keyword argument search_attributes, of start_workflow and of
// signal_with_start_workflow, and reads those of a run in its description,
// under the name of the host contract.
func TestAPythonFunctionStartsAWorkflowWithSearchAttributes(t *testing.T) {
	skipIfNoPython3(t)
	src := `
import cs
def handler(event, ctx):
    cs.cadence.start_workflow("orders", "order-7", "OrderFlow", "tl", execution_start_to_close_timeout_seconds=60,
                              search_attributes={"CustomKeywordField": "paid", "CustomIntField": 7, "tags": ["a", "b"]})
    cs.cadence.signal_with_start_workflow("orders", "cart-1", "CartFlow", "tl", "add", execution_start_to_close_timeout_seconds=60,
                                          search_attributes={"CustomBoolField": True})
    cs.cadence.start_workflow("orders", "order-8", "OrderFlow", "tl", execution_start_to_close_timeout_seconds=60)
    return cs.cadence.describe_workflow("orders", "order-7")["searchAttributes"]
`
	workflows := &cadencefake.Workflows{
		Run: domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Description: domain.WorkflowDescription{
			WorkflowID: "order-7", RunID: "run-1", Status: domain.WorkflowOpen, Memo: map[string]json.RawMessage{},
			SearchAttributes: map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`)},
		},
	}
	d := newDoubles(t)
	r := New(rt.Wiring{KV: d.kv, Workflows: workflows, AllowPrivateHosts: true, IsolatePython: isolation() == nil})
	out := r.Execute(t.Context(), buildPyBundle(t, workflowsManifest(), src), defaultInvocation(10*time.Second))
	var got map[string]any
	body(t, out, &got)
	if want := map[string]any{"CustomKeywordField": "paid", "CustomIntField": 7.0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the function read the search attributes %v, want %v", got, want)
	}
	calls := workflows.Calls()
	if len(calls) != 4 {
		t.Fatalf("calls = %+v", calls)
	}
	started := map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`), "tags": json.RawMessage(`["a","b"]`)}
	if got := calls[0].Request.(domain.WorkflowStart).SearchAttributes; !reflect.DeepEqual(got, started) {
		t.Errorf("the start reached Cadence with the search attributes %s, want %s", got, started)
	}
	if got, want := calls[1].Request.(domain.WorkflowSignalWithStart).SearchAttributes, (map[string]json.RawMessage{"CustomBoolField": json.RawMessage(`true`)}); !reflect.DeepEqual(got, want) {
		t.Errorf("the signal with a start reached Cadence with the search attributes %s, want %s", got, want)
	}
	if got := calls[2].Request.(domain.WorkflowStart).SearchAttributes; got != nil {
		t.Errorf("a start without search attributes reached Cadence with %s", got)
	}
}
