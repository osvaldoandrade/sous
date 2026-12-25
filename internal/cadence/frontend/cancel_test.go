package frontend

import (
	"context"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The events of cancellation reach the executor with what it reads of them:
// the timer or the activity a cancel decision named, and why the run was
// asked to cancel and who asked.
func TestTheEventsOfCancellationAreRead(t *testing.T) {
	cases := []struct {
		event *apiv1.HistoryEvent
		want  cadence.HistoryEvent
	}{
		{
			&apiv1.HistoryEvent{Attributes: &apiv1.HistoryEvent_TimerCanceledEventAttributes{TimerCanceledEventAttributes: &apiv1.TimerCanceledEventAttributes{
				TimerId: "timer-1", StartedEventId: 5, Identity: "sous",
			}}},
			cadence.HistoryEvent{Type: cadence.EventTimerCanceled, TimerID: "timer-1"},
		},
		{
			&apiv1.HistoryEvent{Attributes: &apiv1.HistoryEvent_CancelTimerFailedEventAttributes{CancelTimerFailedEventAttributes: &apiv1.CancelTimerFailedEventAttributes{
				TimerId: "timer-2", Cause: "TIMER_ID_UNKNOWN",
			}}},
			cadence.HistoryEvent{Type: cadence.EventCancelTimerFailed, TimerID: "timer-2"},
		},
		{
			&apiv1.HistoryEvent{Attributes: &apiv1.HistoryEvent_ActivityTaskCancelRequestedEventAttributes{ActivityTaskCancelRequestedEventAttributes: &apiv1.ActivityTaskCancelRequestedEventAttributes{
				ActivityId: "act-0", DecisionTaskCompletedEventId: 4,
			}}},
			cadence.HistoryEvent{Type: cadence.EventActivityTaskCancelRequested, ActivityID: "act-0"},
		},
		{
			&apiv1.HistoryEvent{Attributes: &apiv1.HistoryEvent_RequestCancelActivityTaskFailedEventAttributes{RequestCancelActivityTaskFailedEventAttributes: &apiv1.RequestCancelActivityTaskFailedEventAttributes{
				ActivityId: "act-1", Cause: "ACTIVITY_ID_UNKNOWN",
			}}},
			cadence.HistoryEvent{Type: cadence.EventRequestCancelActivityTaskFailed, ActivityID: "act-1"},
		},
		{
			&apiv1.HistoryEvent{Attributes: &apiv1.HistoryEvent_WorkflowExecutionCancelRequestedEventAttributes{WorkflowExecutionCancelRequestedEventAttributes: &apiv1.WorkflowExecutionCancelRequestedEventAttributes{
				Cause: "the order was withdrawn", Identity: "ops@console", RequestId: "r-1",
			}}},
			cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionCancelRequested, Cause: "the order was withdrawn", Identity: "ops@console"},
		},
	}
	events := []*apiv1.HistoryEvent{event(1, &apiv1.WorkflowExecutionStartedEventAttributes{})}
	for i, tc := range cases {
		id := int64(i + 2)
		tc.event.EventId, tc.event.EventTime = id, timestamppb.New(time.Unix(id, 0))
		events = append(events, tc.event)
	}
	f := &fakeFrontend{decision: &apiv1.PollForDecisionTaskResponse{
		TaskToken:         []byte("dtok"),
		WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: "wf", RunId: "run"},
		WorkflowType:      &apiv1.WorkflowType{Name: "Flow"},
		History:           &apiv1.History{Events: events},
	}}
	task, err := serve(t, f).PollDecisionTask(context.Background(), cadence.PollRequest{Domain: "d", Tasklist: "wf-tl"})
	if err != nil {
		t.Fatal(err)
	}
	if len(task.History) != len(events) {
		t.Fatalf("history = %+v", task.History)
	}
	for i, tc := range cases {
		want := tc.want
		want.ID, want.Time = int64(i+2), time.Unix(int64(i+2), 0).UTC()
		if got := task.History[i+1]; !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %+v, want %+v", want.Type, got, want)
		}
	}
}

// The decisions of cancellation go on the wire with their attributes, and one
// without them is refused.
func TestTheDecisionsOfCancellationGoOnTheWire(t *testing.T) {
	cases := []struct {
		decision cadence.Decision
		want     *apiv1.Decision
	}{
		{
			cadence.Decision{Type: cadence.DecisionCancelTimer, CancelTimer: &cadence.CancelTimerDecision{TimerID: "timer-1"}},
			&apiv1.Decision{Attributes: &apiv1.Decision_CancelTimerDecisionAttributes{
				CancelTimerDecisionAttributes: &apiv1.CancelTimerDecisionAttributes{TimerId: "timer-1"},
			}},
		},
		{
			cadence.Decision{Type: cadence.DecisionRequestCancelActivityTask, RequestCancelActivityTask: &cadence.RequestCancelActivityTaskDecision{ActivityID: "act-2"}},
			&apiv1.Decision{Attributes: &apiv1.Decision_RequestCancelActivityTaskDecisionAttributes{
				RequestCancelActivityTaskDecisionAttributes: &apiv1.RequestCancelActivityTaskDecisionAttributes{ActivityId: "act-2"},
			}},
		},
		{
			cadence.Decision{Type: cadence.DecisionCancelWorkflowExecution, CancelWorkflowExecution: &cadence.CancelWorkflowDecision{Details: []byte(`{"cleaned":true}`)}},
			&apiv1.Decision{Attributes: &apiv1.Decision_CancelWorkflowExecutionDecisionAttributes{
				CancelWorkflowExecutionDecisionAttributes: &apiv1.CancelWorkflowExecutionDecisionAttributes{Details: &apiv1.Payload{Data: []byte(`{"cleaned":true}`)}},
			}},
		},
		{
			cadence.Decision{Type: cadence.DecisionCancelWorkflowExecution, CancelWorkflowExecution: &cadence.CancelWorkflowDecision{}},
			&apiv1.Decision{Attributes: &apiv1.Decision_CancelWorkflowExecutionDecisionAttributes{
				CancelWorkflowExecutionDecisionAttributes: &apiv1.CancelWorkflowExecutionDecisionAttributes{},
			}},
		},
	}
	f := &fakeFrontend{}
	client := serve(t, f)
	decisions := make([]cadence.Decision, 0, len(cases))
	for _, tc := range cases {
		decisions = append(decisions, tc.decision)
	}
	if err := client.RespondDecisionTaskCompleted(context.Background(), []byte("dtok"), decisions, nil); err != nil {
		t.Fatal(err)
	}
	wire := f.last().(*apiv1.RespondDecisionTaskCompletedRequest).GetDecisions()
	if len(wire) != len(cases) {
		t.Fatalf("%d decisions on the wire, want %d", len(wire), len(cases))
	}
	for i, tc := range cases {
		if !proto.Equal(wire[i], tc.want) {
			t.Errorf("%s went on the wire as %v, want %v", tc.decision.Type, wire[i], tc.want)
		}
	}
	for _, decisionType := range []cadence.DecisionType{cadence.DecisionCancelTimer, cadence.DecisionRequestCancelActivityTask, cadence.DecisionCancelWorkflowExecution} {
		if err := client.RespondDecisionTaskCompleted(context.Background(), []byte("dtok"), []cadence.Decision{{Type: decisionType}}, nil); err == nil {
			t.Errorf("a %s decision without its attributes was sent", decisionType)
		}
	}
}
