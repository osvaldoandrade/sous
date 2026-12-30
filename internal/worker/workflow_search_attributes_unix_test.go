//go:build unix

package worker

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
)

// The search attributes of a start cross from a function in a process of its
// own to the invoker with the start, and those of a run cross back with its
// description.
func TestTheSearchAttributesOfAWorkflowCrossTheProcess(t *testing.T) {
	workflows := &cadencefake.Workflows{
		Run: domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Description: domain.WorkflowDescription{
			WorkflowID: "order-7", RunID: "run-1", Status: domain.WorkflowOpen, Memo: map[string]json.RawMessage{},
			SearchAttributes: map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`)},
		},
	}
	h := newHarness(t, func(cfg *Config) { cfg.Workflows = workflows })
	out := h.run(t.Context(), t, workflowJob(t, `export default function() {
  const start = { domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "tl", executionStartToCloseTimeoutSeconds: 60 };
  cs.cadence.startWorkflow({ ...start, searchAttributes: { CustomKeywordField: "paid", CustomIntField: 7 } });
  cs.cadence.signalWithStartWorkflow({ ...start, workflowId: "cart-1", signalName: "add", searchAttributes: { CustomBoolField: true } });
  return cs.cadence.describeWorkflow({ domain: "orders", workflowId: "order-7" }).searchAttributes;
}`))
	if out.Status != "success" {
		t.Fatalf("outcome = %s %+v", out.Status, out.Error)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(out.Result.Body), &got); err != nil {
		t.Fatal(err)
	}
	if want := map[string]any{"CustomKeywordField": "paid", "CustomIntField": 7.0}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the function read the search attributes %v, want %v", got, want)
	}
	calls := workflows.Calls()
	if len(calls) != 3 {
		t.Fatalf("the invoker made %+v", calls)
	}
	if got, want := calls[0].Request.(domain.WorkflowStart).SearchAttributes, (map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`)}); !reflect.DeepEqual(got, want) {
		t.Errorf("the start crossed with the search attributes %s, want %s", got, want)
	}
	if got, want := calls[1].Request.(domain.WorkflowSignalWithStart).SearchAttributes, (map[string]json.RawMessage{"CustomBoolField": json.RawMessage(`true`)}); !reflect.DeepEqual(got, want) {
		t.Errorf("the signal with a start crossed with the search attributes %s, want %s", got, want)
	}
}
