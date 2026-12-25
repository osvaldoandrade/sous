package frontend

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The events that start a run, start or end a child workflow, or deliver a
// signal or a cancel request to another run, reach the executor with what it
// reads of them.
func TestTheEventsOfOtherRunsAreConverted(t *testing.T) {
	run := &apiv1.WorkflowExecution{WorkflowId: "child-wf", RunId: "child-run"}
	childType := &apiv1.WorkflowType{Name: "Child"}
	for _, tc := range []struct {
		name string
		ev   *apiv1.HistoryEvent
		want cadence.HistoryEvent
	}{
		{"WorkflowExecutionStarted", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &apiv1.WorkflowExecutionStartedEventAttributes{
			Input: &apiv1.Payload{Data: []byte(`{"n":1}`)}, TaskList: &apiv1.TaskList{Name: "flows"},
			ExecutionStartToCloseTimeout: durationpb.New(time.Hour), TaskStartToCloseTimeout: durationpb.New(10 * time.Second),
		}}}, cadence.HistoryEvent{Payload: []byte(`{"n":1}`), Tasklist: "flows", ExecutionStartToCloseTimeout: time.Hour, TaskStartToCloseTimeout: 10 * time.Second}},
		{"StartChildWorkflowExecutionInitiated", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_StartChildWorkflowExecutionInitiatedEventAttributes{StartChildWorkflowExecutionInitiatedEventAttributes: &apiv1.StartChildWorkflowExecutionInitiatedEventAttributes{
			Domain: "orders", WorkflowId: "child-wf", WorkflowType: childType, Control: []byte("child-0"),
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", WorkflowType: "Child", Control: "child-0"}},
		{"StartChildWorkflowExecutionFailed", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_StartChildWorkflowExecutionFailedEventAttributes{StartChildWorkflowExecutionFailedEventAttributes: &apiv1.StartChildWorkflowExecutionFailedEventAttributes{
			Domain: "orders", WorkflowId: "child-wf", WorkflowType: childType, Control: []byte("child-0"), InitiatedEventId: 5,
			Cause: apiv1.ChildWorkflowExecutionFailedCause_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_RUNNING,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", WorkflowType: "Child", Control: "child-0", InitiatedEventID: 5, Reason: "WORKFLOW_ALREADY_RUNNING"}},
		{"ChildWorkflowExecutionStarted", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ChildWorkflowExecutionStartedEventAttributes{ChildWorkflowExecutionStartedEventAttributes: &apiv1.ChildWorkflowExecutionStartedEventAttributes{
			Domain: "orders", WorkflowExecution: run, WorkflowType: childType, InitiatedEventId: 5,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", WorkflowType: "Child", InitiatedEventID: 5}},
		{"ChildWorkflowExecutionCompleted", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ChildWorkflowExecutionCompletedEventAttributes{ChildWorkflowExecutionCompletedEventAttributes: &apiv1.ChildWorkflowExecutionCompletedEventAttributes{
			Domain: "orders", WorkflowExecution: run, WorkflowType: childType, InitiatedEventId: 5, Result: &apiv1.Payload{Data: []byte(`"r"`)},
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", WorkflowType: "Child", InitiatedEventID: 5, Payload: []byte(`"r"`)}},
		{"ChildWorkflowExecutionFailed", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ChildWorkflowExecutionFailedEventAttributes{ChildWorkflowExecutionFailedEventAttributes: &apiv1.ChildWorkflowExecutionFailedEventAttributes{
			Domain: "orders", WorkflowExecution: run, WorkflowType: childType, InitiatedEventId: 5, Failure: &apiv1.Failure{Reason: "out of stock", Details: []byte(`{"sku":"x"}`)},
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", WorkflowType: "Child", InitiatedEventID: 5, Reason: "out of stock", Payload: []byte(`{"sku":"x"}`)}},
		{"ChildWorkflowExecutionCanceled", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ChildWorkflowExecutionCanceledEventAttributes{ChildWorkflowExecutionCanceledEventAttributes: &apiv1.ChildWorkflowExecutionCanceledEventAttributes{
			Domain: "orders", WorkflowExecution: run, WorkflowType: childType, InitiatedEventId: 5, Details: &apiv1.Payload{Data: []byte(`"asked"`)},
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", WorkflowType: "Child", InitiatedEventID: 5, Payload: []byte(`"asked"`)}},
		{"ChildWorkflowExecutionTimedOut", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ChildWorkflowExecutionTimedOutEventAttributes{ChildWorkflowExecutionTimedOutEventAttributes: &apiv1.ChildWorkflowExecutionTimedOutEventAttributes{
			Domain: "orders", WorkflowExecution: run, WorkflowType: childType, InitiatedEventId: 5, TimeoutType: apiv1.TimeoutType_TIMEOUT_TYPE_START_TO_CLOSE,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", WorkflowType: "Child", InitiatedEventID: 5, Reason: "START_TO_CLOSE"}},
		{"ChildWorkflowExecutionTerminated", &apiv1.HistoryEvent{EventId: 11, Attributes: &apiv1.HistoryEvent_ChildWorkflowExecutionTerminatedEventAttributes{ChildWorkflowExecutionTerminatedEventAttributes: &apiv1.ChildWorkflowExecutionTerminatedEventAttributes{
			Domain: "orders", WorkflowExecution: run, WorkflowType: childType, InitiatedEventId: 5,
		}}}, cadence.HistoryEvent{Domain: "orders", WorkflowID: "child-wf", RunID: "child-run", WorkflowType: "Child", InitiatedEventID: 5}},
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

// The decisions that start a child, signal another run, ask Cadence to
// cancel one, or continue the run as new go on the wire as Cadence reads
// them; what a decision leaves empty is left out, for Cadence to take from
// the run.
func TestTheDecisionsOfOtherRunsGoOnTheWire(t *testing.T) {
	run := &apiv1.WorkflowExecution{WorkflowId: "peer", RunId: "peer-run"}
	for _, tc := range []struct {
		name     string
		decision cadence.Decision
		want     *apiv1.Decision
	}{
		{"a child with every option", cadence.Decision{Type: cadence.DecisionStartChildWorkflowExecution, StartChildWorkflowExecution: &cadence.StartChildWorkflowDecision{
			Domain: "orders", WorkflowID: "run-1-child-0", WorkflowType: "Child", Tasklist: "children", Input: []byte(`{"n":1}`),
			ExecutionStartToCloseTimeout: time.Hour, TaskStartToCloseTimeout: 10 * time.Second,
			ParentClosePolicy: cadence.ParentCloseRequestCancel, WorkflowIDReusePolicy: cadence.WorkflowIDReuseRejectDuplicate,
			RetryPolicy: &cadence.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumAttempts: 3}, CronSchedule: "* * * * *", Control: "child-0",
		}}, &apiv1.Decision{Attributes: &apiv1.Decision_StartChildWorkflowExecutionDecisionAttributes{StartChildWorkflowExecutionDecisionAttributes: &apiv1.StartChildWorkflowExecutionDecisionAttributes{
			Domain: "orders", WorkflowId: "run-1-child-0", WorkflowType: &apiv1.WorkflowType{Name: "Child"},
			TaskList: &apiv1.TaskList{Name: "children", Kind: apiv1.TaskListKind_TASK_LIST_KIND_NORMAL}, Input: &apiv1.Payload{Data: []byte(`{"n":1}`)},
			ExecutionStartToCloseTimeout: durationpb.New(time.Hour), TaskStartToCloseTimeout: durationpb.New(10 * time.Second),
			ParentClosePolicy: apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_REQUEST_CANCEL, Control: []byte("child-0"),
			WorkflowIdReusePolicy: apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			RetryPolicy:           &apiv1.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: 3}, CronSchedule: "* * * * *",
		}}}},
		{"a child that takes the parent's", cadence.Decision{Type: cadence.DecisionStartChildWorkflowExecution, StartChildWorkflowExecution: &cadence.StartChildWorkflowDecision{
			WorkflowID: "run-1-child-1", WorkflowType: "Child", ParentClosePolicy: cadence.ParentCloseTerminate, Control: "child-1",
		}}, &apiv1.Decision{Attributes: &apiv1.Decision_StartChildWorkflowExecutionDecisionAttributes{StartChildWorkflowExecutionDecisionAttributes: &apiv1.StartChildWorkflowExecutionDecisionAttributes{
			WorkflowId: "run-1-child-1", WorkflowType: &apiv1.WorkflowType{Name: "Child"},
			ParentClosePolicy: apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_TERMINATE, Control: []byte("child-1"),
		}}}},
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
		{"a continuation", cadence.Decision{Type: cadence.DecisionContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecution: &cadence.ContinueAsNewWorkflowDecision{
			WorkflowType: "Flow", Tasklist: "flows", Input: []byte(`{"n":2}`), ExecutionStartToCloseTimeout: time.Hour, TaskStartToCloseTimeout: 10 * time.Second,
		}}, &apiv1.Decision{Attributes: &apiv1.Decision_ContinueAsNewWorkflowExecutionDecisionAttributes{ContinueAsNewWorkflowExecutionDecisionAttributes: &apiv1.ContinueAsNewWorkflowExecutionDecisionAttributes{
			WorkflowType: &apiv1.WorkflowType{Name: "Flow"}, TaskList: &apiv1.TaskList{Name: "flows", Kind: apiv1.TaskListKind_TASK_LIST_KIND_NORMAL},
			Input: &apiv1.Payload{Data: []byte(`{"n":2}`)}, ExecutionStartToCloseTimeout: durationpb.New(time.Hour), TaskStartToCloseTimeout: durationpb.New(10 * time.Second),
		}}}},
		{
			"a continuation that takes the run's",
			cadence.Decision{Type: cadence.DecisionContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecution: &cadence.ContinueAsNewWorkflowDecision{}},
			&apiv1.Decision{Attributes: &apiv1.Decision_ContinueAsNewWorkflowExecutionDecisionAttributes{ContinueAsNewWorkflowExecutionDecisionAttributes: &apiv1.ContinueAsNewWorkflowExecutionDecisionAttributes{}}},
		},
	} {
		got, err := wireDecision(tc.decision)
		if err != nil || !proto.Equal(got, tc.want) {
			t.Errorf("%s = %v, %v\nwant %v", tc.name, got, err, tc.want)
		}
	}
	for want, d := range map[string]cadence.Decision{
		`unknown parent close policy "LATER"`: {Type: cadence.DecisionStartChildWorkflowExecution, StartChildWorkflowExecution: &cadence.StartChildWorkflowDecision{ParentClosePolicy: "LATER"}},
		`unknown workflow ID reuse policy "SOMETIMES"`: {Type: cadence.DecisionStartChildWorkflowExecution, StartChildWorkflowExecution: &cadence.StartChildWorkflowDecision{
			ParentClosePolicy: cadence.ParentCloseTerminate, WorkflowIDReusePolicy: "SOMETIMES",
		}},
		`a "SignalExternalWorkflowExecution" decision without its attributes`: {Type: cadence.DecisionSignalExternalWorkflowExecution},
		`a "ContinueAsNewWorkflowExecution" decision without its attributes`:  {Type: cadence.DecisionContinueAsNewWorkflowExecution},
	} {
		if _, err := wireDecision(d); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("wireDecision(%+v) = %v, want %q", d, err, want)
		}
	}
}
