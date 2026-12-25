package frontend

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The events of a signal or a cancel request to another run reach the
// executor with what it reads of them.
func TestTheEventsOfOtherRunsAreConverted(t *testing.T) {
	run := &apiv1.WorkflowExecution{WorkflowId: "child-wf", RunId: "child-run"}
	for _, tc := range []struct {
		name string
		ev   *apiv1.HistoryEvent
		want cadence.HistoryEvent
	}{
		{"SignalExternalWorkflowExecutionInitiated", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_SignalExternalWorkflowExecutionInitiatedEventAttributes{SignalExternalWorkflowExecutionInitiatedEventAttributes: &apiv1.SignalExternalWorkflowExecutionInitiatedEventAttributes{
			Domain: "orders", WorkflowExecution: run, SignalName: "go", Input: &apiv1.Payload{Data: []byte("1")}, Control: []byte("signal-0"), ChildWorkflowOnly: true,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", SignalName: "go", Control: "signal-0"}},
		{"SignalExternalWorkflowExecutionFailed", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_SignalExternalWorkflowExecutionFailedEventAttributes{SignalExternalWorkflowExecutionFailedEventAttributes: &apiv1.SignalExternalWorkflowExecutionFailedEventAttributes{
			Domain: "orders", WorkflowExecution: run, InitiatedEventId: 7, Control: []byte("signal-0"),
			Cause: apiv1.SignalExternalWorkflowExecutionFailedCause_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", InitiatedEventID: 7, Control: "signal-0", Reason: "UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION"}},
		{"ExternalWorkflowExecutionSignaled", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ExternalWorkflowExecutionSignaledEventAttributes{ExternalWorkflowExecutionSignaledEventAttributes: &apiv1.ExternalWorkflowExecutionSignaledEventAttributes{
			Domain: "orders", WorkflowExecution: run, InitiatedEventId: 7, Control: []byte("signal-0"),
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", InitiatedEventID: 7, Control: "signal-0"}},
		{"RequestCancelExternalWorkflowExecutionInitiated", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_RequestCancelExternalWorkflowExecutionInitiatedEventAttributes{RequestCancelExternalWorkflowExecutionInitiatedEventAttributes: &apiv1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes{
			Domain: "orders", WorkflowExecution: run, Control: []byte("cancel-0"), ChildWorkflowOnly: true,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", Control: "cancel-0"}},
		{"RequestCancelExternalWorkflowExecutionFailed", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_RequestCancelExternalWorkflowExecutionFailedEventAttributes{RequestCancelExternalWorkflowExecutionFailedEventAttributes: &apiv1.RequestCancelExternalWorkflowExecutionFailedEventAttributes{
			Domain: "orders", WorkflowExecution: run, InitiatedEventId: 9, Control: []byte("cancel-0"),
			Cause: apiv1.CancelExternalWorkflowExecutionFailedCause_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_COMPLETED,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", InitiatedEventID: 9, Control: "cancel-0", Reason: "WORKFLOW_ALREADY_COMPLETED"}},
		{"ExternalWorkflowExecutionCancelRequested", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ExternalWorkflowExecutionCancelRequestedEventAttributes{ExternalWorkflowExecutionCancelRequestedEventAttributes: &apiv1.ExternalWorkflowExecutionCancelRequestedEventAttributes{
			Domain: "orders", WorkflowExecution: run, InitiatedEventId: 9,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", InitiatedEventID: 9}},
	} {
		want := tc.want
		want.ID, want.Time, want.Type = 11, time.Unix(0, 0).UTC(), cadence.EventType(tc.name)
		if got := historyEvent(tc.ev); !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %+v\nwant %+v", tc.name, got, want)
		}
	}
}

// The decisions that signal another run or ask Cadence to cancel one go on
// the wire as Cadence reads them.
func TestTheDecisionsOfOtherRunsGoOnTheWire(t *testing.T) {
	run := &apiv1.WorkflowExecution{WorkflowId: "peer", RunId: "peer-run"}
	for _, tc := range []struct {
		name     string
		decision cadence.Decision
		want     *apiv1.Decision
	}{
		{"a signal", cadence.Decision{Type: cadence.DecisionSignalExternalWorkflowExecution, SignalExternalWorkflowExecution: &cadence.SignalExternalWorkflowDecision{
			Domain: "orders", WorkflowID: "peer", RunID: "peer-run", SignalName: "go", Input: []byte("1"), ChildWorkflowOnly: true, Control: "signal-0",
		}}, &apiv1.Decision{Attributes: &apiv1.Decision_SignalExternalWorkflowExecutionDecisionAttributes{SignalExternalWorkflowExecutionDecisionAttributes: &apiv1.SignalExternalWorkflowExecutionDecisionAttributes{
			Domain: "orders", WorkflowExecution: run, SignalName: "go", Input: &apiv1.Payload{Data: []byte("1")}, Control: []byte("signal-0"), ChildWorkflowOnly: true,
		}}}},
		{"a cancel request", cadence.Decision{Type: cadence.DecisionRequestCancelExternalWorkflowExecution, RequestCancelExternalWorkflowExecution: &cadence.RequestCancelExternalWorkflowDecision{
			Domain: "orders", WorkflowID: "peer", RunID: "peer-run", Control: "cancel-0",
		}}, &apiv1.Decision{Attributes: &apiv1.Decision_RequestCancelExternalWorkflowExecutionDecisionAttributes{RequestCancelExternalWorkflowExecutionDecisionAttributes: &apiv1.RequestCancelExternalWorkflowExecutionDecisionAttributes{
			Domain: "orders", WorkflowExecution: run, Control: []byte("cancel-0"),
		}}}},
	} {
		got, err := wireDecision(tc.decision)
		if err != nil || !proto.Equal(got, tc.want) {
			t.Errorf("%s = %v, %v\nwant %v", tc.name, got, err, tc.want)
		}
	}
	for want, d := range map[string]cadence.Decision{
		`a "SignalExternalWorkflowExecution" decision without its attributes`: {Type: cadence.DecisionSignalExternalWorkflowExecution},
	} {
		if _, err := wireDecision(d); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("wireDecision(%+v) = %v, want %q", d, err, want)
		}
	}
}
