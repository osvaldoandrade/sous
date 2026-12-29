package frontend

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// indexed are search attributes on the wire: each value the bytes Cadence
// keeps.
func indexed(fields map[string]string) *apiv1.SearchAttributes {
	out := &apiv1.SearchAttributes{IndexedFields: make(map[string]*apiv1.Payload, len(fields))}
	for name, value := range fields {
		out.IndexedFields[name] = &apiv1.Payload{Data: []byte(value)}
	}
	return out
}

// The search attributes a run started with, and those an upsert set, reach
// the executor by name, each value as Cadence keeps it; an event without any
// has none.
func TestTheSearchAttributesOfTheHistoryAreConverted(t *testing.T) {
	fields := map[string]string{"CustomKeywordField": `"paid"`, "CustomIntField": `7`, "note": `plain text`}
	want := map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`), "note": json.RawMessage(`plain text`)}
	for name, tc := range map[string]struct {
		ev   *apiv1.HistoryEvent
		want cadence.HistoryEvent
	}{
		"WorkflowExecutionStarted": {
			&apiv1.HistoryEvent{EventId: 1, Attributes: &apiv1.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &apiv1.WorkflowExecutionStartedEventAttributes{
				TaskList: &apiv1.TaskList{Name: "flows"}, SearchAttributes: indexed(fields),
			}}},
			cadence.HistoryEvent{ID: 1, Type: cadence.EventWorkflowExecutionStarted, Tasklist: "flows", SearchAttributes: want},
		},
		"UpsertWorkflowSearchAttributes": {
			&apiv1.HistoryEvent{EventId: 5, Attributes: &apiv1.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &apiv1.UpsertWorkflowSearchAttributesEventAttributes{
				DecisionTaskCompletedEventId: 4, SearchAttributes: indexed(fields),
			}}},
			cadence.HistoryEvent{ID: 5, Type: cadence.EventUpsertWorkflowSearchAttributes, SearchAttributes: want},
		},
		"a start without any": {
			&apiv1.HistoryEvent{EventId: 1, Attributes: &apiv1.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &apiv1.WorkflowExecutionStartedEventAttributes{
				SearchAttributes: &apiv1.SearchAttributes{},
			}}},
			cadence.HistoryEvent{ID: 1, Type: cadence.EventWorkflowExecutionStarted},
		},
	} {
		tc.want.Time = time.Unix(0, 0).UTC()
		if got := historyEvent(tc.ev); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s = %+v\nwant %+v", name, got, tc.want)
		}
	}
}

// The decisions that carry search attributes go on the wire with each value
// as the JSON it is: an upsert, the start of a child and a continuation. A
// decision without any names none, for Cadence to give the run none.
func TestTheSearchAttributesOfADecisionGoOnTheWire(t *testing.T) {
	fields := map[string]json.RawMessage{"CustomKeywordField": json.RawMessage(`"paid"`), "CustomIntField": json.RawMessage(`7`)}
	wire := indexed(map[string]string{"CustomKeywordField": `"paid"`, "CustomIntField": `7`})
	for _, tc := range []struct {
		name     string
		decision cadence.Decision
		want     *apiv1.Decision
	}{
		{
			"an upsert",
			cadence.Decision{Type: cadence.DecisionUpsertWorkflowSearchAttributes, UpsertWorkflowSearchAttributes: &cadence.UpsertWorkflowSearchAttributesDecision{SearchAttributes: fields}},
			&apiv1.Decision{Attributes: &apiv1.Decision_UpsertWorkflowSearchAttributesDecisionAttributes{
				UpsertWorkflowSearchAttributesDecisionAttributes: &apiv1.UpsertWorkflowSearchAttributesDecisionAttributes{SearchAttributes: wire},
			}},
		},
		{
			"a child",
			cadence.Decision{Type: cadence.DecisionStartChildWorkflowExecution, StartChildWorkflowExecution: &cadence.StartChildWorkflowDecision{
				WorkflowID: "run-1-child-0", WorkflowType: "Child", ParentClosePolicy: cadence.ParentCloseTerminate, Control: "child-0", SearchAttributes: fields,
			}},
			&apiv1.Decision{Attributes: &apiv1.Decision_StartChildWorkflowExecutionDecisionAttributes{StartChildWorkflowExecutionDecisionAttributes: &apiv1.StartChildWorkflowExecutionDecisionAttributes{
				WorkflowId: "run-1-child-0", WorkflowType: &apiv1.WorkflowType{Name: "Child"},
				ParentClosePolicy: apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_TERMINATE, Control: []byte("child-0"), SearchAttributes: wire,
			}}},
		},
		{
			"a continuation",
			cadence.Decision{Type: cadence.DecisionContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecution: &cadence.ContinueAsNewWorkflowDecision{WorkflowType: "Flow", SearchAttributes: fields}},
			&apiv1.Decision{Attributes: &apiv1.Decision_ContinueAsNewWorkflowExecutionDecisionAttributes{ContinueAsNewWorkflowExecutionDecisionAttributes: &apiv1.ContinueAsNewWorkflowExecutionDecisionAttributes{
				WorkflowType: &apiv1.WorkflowType{Name: "Flow"}, SearchAttributes: wire,
			}}},
		},
		{
			"a continuation without any",
			cadence.Decision{Type: cadence.DecisionContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecution: &cadence.ContinueAsNewWorkflowDecision{SearchAttributes: map[string]json.RawMessage{}}},
			&apiv1.Decision{Attributes: &apiv1.Decision_ContinueAsNewWorkflowExecutionDecisionAttributes{ContinueAsNewWorkflowExecutionDecisionAttributes: &apiv1.ContinueAsNewWorkflowExecutionDecisionAttributes{}}},
		},
	} {
		got, err := wireDecision(tc.decision)
		if err != nil || !proto.Equal(got, tc.want) {
			t.Errorf("%s = %v, %v\nwant %v", tc.name, got, err, tc.want)
		}
	}
	const want = `a "UpsertWorkflowSearchAttributes" decision without its attributes`
	if _, err := wireDecision(cadence.Decision{Type: cadence.DecisionUpsertWorkflowSearchAttributes}); err == nil || err.Error() != want {
		t.Errorf("an upsert without its attributes = %v, want %q", err, want)
	}
}
