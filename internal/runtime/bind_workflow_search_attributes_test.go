package runtime

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil/cadencefake"
)

// A start, and a signal with a start, reach Cadence with the search
// attributes the function named, and a description gives the function those
// of the run, decoded from JSON, with their names in order.
func TestAFunctionStartsAWorkflowWithSearchAttributesAndReadsThem(t *testing.T) {
	workflows := &cadencefake.Workflows{
		Run: domain.WorkflowRun{WorkflowID: "order-7", RunID: "run-1"},
		Description: domain.WorkflowDescription{
			WorkflowID: "order-7", RunID: "run-1", Status: domain.WorkflowOpen, Memo: map[string]json.RawMessage{},
			SearchAttributes: map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`), "CustomBoolField": json.RawMessage(`true`)},
		},
	}
	body := runWorkflowCalls(t, workflows, `
export default function() {
  const start = { domain: "orders", workflowId: "order-7", workflowType: "OrderFlow", taskList: "tl", executionStartToCloseTimeoutSeconds: 60 }
  cs.cadence.startWorkflow({ ...start, searchAttributes: { CustomKeywordField: "paid", CustomIntField: 7, CustomDoubleField: 1.5, tags: ["a", "b"] } })
  cs.cadence.signalWithStartWorkflow({ ...start, workflowId: "cart-1", signalName: "add", searchAttributes: { CustomKeywordField: "cart" } })
  const described = cs.cadence.describeWorkflow({ domain: "orders", workflowId: "order-7" })
  return { attributes: described.searchAttributes, names: Object.keys(described.searchAttributes) }
}
`)
	const want = `{"attributes":{"CustomBoolField":true,"CustomIntField":7,"CustomKeywordField":"paid"},"names":["CustomBoolField","CustomIntField","CustomKeywordField"]}`
	if !sameJSON(t, body, want) {
		t.Fatalf("the function answered\n %s\nwant\n %s", body, want)
	}
	calls := workflows.Calls()
	if len(calls) != 3 {
		t.Fatalf("calls = %+v", calls)
	}
	started := map[string]json.RawMessage{
		"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`), "CustomDoubleField": json.RawMessage(`1.5`), "tags": json.RawMessage(`["a","b"]`),
	}
	if got := calls[0].Request.(domain.WorkflowStart).SearchAttributes; !reflect.DeepEqual(got, started) {
		t.Errorf("the start reached Cadence with the search attributes %s, want %s", got, started)
	}
	if got, want := calls[1].Request.(domain.WorkflowSignalWithStart).SearchAttributes, (map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"cart"`)}); !reflect.DeepEqual(got, want) {
		t.Errorf("the signal with a start reached Cadence with the search attributes %s, want %s", got, want)
	}
}

// The values of the search attributes of a start reach Cadence in the form of
// the other payloads, whatever the runtime wrote: compact, with the keys of
// their objects in order and their numbers as written. One of null stays
// null.
func TestTheSearchAttributesOfAStartHaveOneForm(t *testing.T) {
	workflows := &cadencefake.Workflows{}
	h := NewHost(t.Context(), Services{Workflows: workflows}, workflowsManifest("orders").Capabilities, domain.InvocationRequest{Tenant: "t1", DeadlineMS: time.Now().Add(5 * time.Second).UnixMilli()})
	start := domain.WorkflowStart{
		Domain: "orders", WorkflowID: "w", WorkflowType: "T", TaskList: "t", ExecutionStartToCloseTimeoutSeconds: 1,
		SearchAttributes: map[string]json.RawMessage{
			"tags": json.RawMessage(` [ "b" , "a" ] `), "CustomDoubleField": json.RawMessage(`2.50`), "nested": json.RawMessage(`{"z": 1, "y": 2}`), "none": json.RawMessage(`null`),
		},
	}
	if _, err := h.StartWorkflow(t.Context(), start); err != nil {
		t.Fatal(err)
	}
	if _, err := h.SignalWithStartWorkflow(t.Context(), domain.WorkflowSignalWithStart{WorkflowStart: start, SignalName: "s"}); err != nil {
		t.Fatal(err)
	}
	want := map[string]json.RawMessage{
		"tags": json.RawMessage(`["b","a"]`), "CustomDoubleField": json.RawMessage(`2.50`), "nested": json.RawMessage(`{"y":2,"z":1}`), "none": json.RawMessage(`null`),
	}
	calls := workflows.Calls()
	if got := calls[0].Request.(domain.WorkflowStart).SearchAttributes; !reflect.DeepEqual(got, want) {
		t.Errorf("the start sent the search attributes %s, want %s", got, want)
	}
	if got := calls[1].Request.(domain.WorkflowSignalWithStart).SearchAttributes; !reflect.DeepEqual(got, want) {
		t.Errorf("the signal with a start sent the search attributes %s, want %s", got, want)
	}
}

// A start whose search attributes the host cannot take is refused before
// Cadence is asked, and one whose search attributes Cadence refuses, for a
// name the cluster does not have, fails with what Cadence said: both with
// CS_VALIDATION_FAILED, which calling again does not cure.
func TestAStartWithSearchAttributesThatAreRefusedSaysWhy(t *testing.T) {
	const start = `domain: "orders", workflowId: "w", workflowType: "T", taskList: "t", executionStartToCloseTimeoutSeconds: 1`
	for name, tc := range map[string]struct {
		workflows *cadencefake.Workflows
		call      string
		says      string
		asked     bool
	}{
		"an attribute without a name": {
			&cadencefake.Workflows{}, `cs.cadence.startWorkflow({ ` + start + `, searchAttributes: { "": 1 } })`,
			"cs.cadence.startWorkflow: a search attribute has no name", false,
		},
		"attributes that are no object": {
			&cadencefake.Workflows{}, `cs.cadence.signalWithStartWorkflow({ ` + start + `, signalName: "s", searchAttributes: "CustomIntField" })`,
			"cs.cadence.signalWithStartWorkflow: its argument is not an object of the members of the call", false,
		},
		"a name Cadence does not have": {
			&cadencefake.Workflows{Err: cserrors.New(cserrors.CSValidationFailed, "NoSuchField is not a valid search attribute key")},
			`cs.cadence.startWorkflow({ ` + start + `, searchAttributes: { NoSuchField: 1 } })`,
			"NoSuchField is not a valid search attribute key", true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			code, message, retryable := thrownByCall(t, tc.workflows, tc.call)
			if code != string(cserrors.CSValidationFailed) || !strings.Contains(message, tc.says) || retryable {
				t.Fatalf("the call threw %s %q, retryable %v; want CS_VALIDATION_FAILED saying %q", code, message, retryable, tc.says)
			}
			if asked := len(tc.workflows.Calls()) > 0; asked != tc.asked {
				t.Fatalf("Cadence was asked: %v, want %v", asked, tc.asked)
			}
		})
	}
}
