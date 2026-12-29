package frontend

import (
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// historyEvents converts the events of a history.
func historyEvents(events []*apiv1.HistoryEvent) []cadence.HistoryEvent {
	out := make([]cadence.HistoryEvent, 0, len(events))
	for _, ev := range events {
		out = append(out, historyEvent(ev))
	}
	return out
}

// historyEvent converts one event: the fields the executor reads for the
// types it knows, and the Cadence name alone for any other.
func historyEvent(ev *apiv1.HistoryEvent) cadence.HistoryEvent {
	out := cadence.HistoryEvent{ID: ev.GetEventId(), Time: ev.GetEventTime().AsTime(), Type: eventType(ev)}
	switch a := ev.GetAttributes().(type) {
	case *apiv1.HistoryEvent_WorkflowExecutionStartedEventAttributes:
		attrs := a.WorkflowExecutionStartedEventAttributes
		out.Payload, out.Tasklist = attrs.GetInput().GetData(), attrs.GetTaskList().GetName()
		out.ExecutionStartToCloseTimeout = attrs.GetExecutionStartToCloseTimeout().AsDuration()
		out.TaskStartToCloseTimeout = attrs.GetTaskStartToCloseTimeout().AsDuration()
		out.SearchAttributes = searchAttributesOf(attrs.GetSearchAttributes())
	case *apiv1.HistoryEvent_WorkflowExecutionSignaledEventAttributes:
		attrs := a.WorkflowExecutionSignaledEventAttributes
		out.SignalName, out.Payload = attrs.GetSignalName(), attrs.GetInput().GetData()
	case *apiv1.HistoryEvent_ActivityTaskScheduledEventAttributes:
		attrs := a.ActivityTaskScheduledEventAttributes
		out.ActivityID, out.ActivityType, out.Payload = attrs.GetActivityId(), attrs.GetActivityType().GetName(), attrs.GetInput().GetData()
	case *apiv1.HistoryEvent_ActivityTaskCompletedEventAttributes:
		attrs := a.ActivityTaskCompletedEventAttributes
		out.ScheduledEventID, out.Payload = attrs.GetScheduledEventId(), attrs.GetResult().GetData()
	case *apiv1.HistoryEvent_ActivityTaskFailedEventAttributes:
		attrs := a.ActivityTaskFailedEventAttributes
		out.ScheduledEventID, out.Reason, out.Payload = attrs.GetScheduledEventId(), attrs.GetFailure().GetReason(), attrs.GetFailure().GetDetails()
	case *apiv1.HistoryEvent_ActivityTaskTimedOutEventAttributes:
		attrs := a.ActivityTaskTimedOutEventAttributes
		out.ScheduledEventID, out.Payload = attrs.GetScheduledEventId(), attrs.GetDetails().GetData()
		out.Reason = strings.TrimPrefix(attrs.GetTimeoutType().String(), "TIMEOUT_TYPE_")
	case *apiv1.HistoryEvent_ActivityTaskCanceledEventAttributes:
		attrs := a.ActivityTaskCanceledEventAttributes
		out.ScheduledEventID, out.Payload = attrs.GetScheduledEventId(), attrs.GetDetails().GetData()
	case *apiv1.HistoryEvent_TimerStartedEventAttributes:
		out.TimerID = a.TimerStartedEventAttributes.GetTimerId()
	case *apiv1.HistoryEvent_TimerFiredEventAttributes:
		out.TimerID = a.TimerFiredEventAttributes.GetTimerId()
	case *apiv1.HistoryEvent_MarkerRecordedEventAttributes:
		attrs := a.MarkerRecordedEventAttributes
		out.MarkerName, out.Payload = attrs.GetMarkerName(), attrs.GetDetails().GetData()
	case *apiv1.HistoryEvent_TimerCanceledEventAttributes:
		out.TimerID = a.TimerCanceledEventAttributes.GetTimerId()
	case *apiv1.HistoryEvent_CancelTimerFailedEventAttributes:
		out.TimerID = a.CancelTimerFailedEventAttributes.GetTimerId()
	case *apiv1.HistoryEvent_ActivityTaskCancelRequestedEventAttributes:
		out.ActivityID = a.ActivityTaskCancelRequestedEventAttributes.GetActivityId()
	case *apiv1.HistoryEvent_RequestCancelActivityTaskFailedEventAttributes:
		out.ActivityID = a.RequestCancelActivityTaskFailedEventAttributes.GetActivityId()
	case *apiv1.HistoryEvent_WorkflowExecutionCancelRequestedEventAttributes:
		attrs := a.WorkflowExecutionCancelRequestedEventAttributes
		out.Cause, out.Identity = attrs.GetCause(), attrs.GetIdentity()
	case *apiv1.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes:
		out.SearchAttributes = searchAttributesOf(a.UpsertWorkflowSearchAttributesEventAttributes.GetSearchAttributes())
	default:
		otherRunEvent(ev, &out)
	}
	return out
}

// eventType is the Cadence name of an event's type: the name of its
// attributes without the EventAttributes suffix.
func eventType(ev *apiv1.HistoryEvent) cadence.EventType {
	if ev.GetAttributes() == nil {
		return ""
	}
	name := fmt.Sprintf("%T", ev.GetAttributes())
	name = strings.TrimPrefix(name[strings.LastIndex(name, ".")+1:], "HistoryEvent_")
	return cadence.EventType(strings.TrimSuffix(name, "EventAttributes"))
}

// wireDecisions converts the decisions of a workflow.
func wireDecisions(decisions []cadence.Decision) ([]*apiv1.Decision, error) {
	out := make([]*apiv1.Decision, 0, len(decisions))
	for i, d := range decisions {
		wire, err := wireDecision(d)
		if err != nil {
			return nil, fmt.Errorf("decision %d: %w", i, err)
		}
		out = append(out, wire)
	}
	return out, nil
}

// wireDecision converts one decision. A decision without the attributes of
// its type is an error.
func wireDecision(d cadence.Decision) (*apiv1.Decision, error) {
	switch {
	case d.Type == cadence.DecisionScheduleActivityTask && d.ScheduleActivityTask != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_ScheduleActivityTaskDecisionAttributes{
			ScheduleActivityTaskDecisionAttributes: scheduleActivity(d.ScheduleActivityTask),
		}}, nil
	case d.Type == cadence.DecisionStartTimer && d.StartTimer != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_StartTimerDecisionAttributes{
			StartTimerDecisionAttributes: &apiv1.StartTimerDecisionAttributes{
				TimerId:            d.StartTimer.TimerID,
				StartToFireTimeout: durationpb.New(d.StartTimer.StartToFire),
			},
		}}, nil
	case d.Type == cadence.DecisionRecordMarker && d.RecordMarker != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_RecordMarkerDecisionAttributes{
			RecordMarkerDecisionAttributes: &apiv1.RecordMarkerDecisionAttributes{
				MarkerName: d.RecordMarker.MarkerName,
				Details:    payload(d.RecordMarker.Details),
			},
		}}, nil
	case d.Type == cadence.DecisionCompleteWorkflowExecution && d.CompleteWorkflowExecution != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_CompleteWorkflowExecutionDecisionAttributes{
			CompleteWorkflowExecutionDecisionAttributes: &apiv1.CompleteWorkflowExecutionDecisionAttributes{
				Result: payload(d.CompleteWorkflowExecution.Result),
			},
		}}, nil
	case d.Type == cadence.DecisionFailWorkflowExecution && d.FailWorkflowExecution != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_FailWorkflowExecutionDecisionAttributes{
			FailWorkflowExecutionDecisionAttributes: &apiv1.FailWorkflowExecutionDecisionAttributes{
				Failure: &apiv1.Failure{Reason: d.FailWorkflowExecution.Reason, Details: d.FailWorkflowExecution.Details},
			},
		}}, nil
	case d.Type == cadence.DecisionCancelTimer && d.CancelTimer != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_CancelTimerDecisionAttributes{
			CancelTimerDecisionAttributes: &apiv1.CancelTimerDecisionAttributes{TimerId: d.CancelTimer.TimerID},
		}}, nil
	case d.Type == cadence.DecisionRequestCancelActivityTask && d.RequestCancelActivityTask != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_RequestCancelActivityTaskDecisionAttributes{
			RequestCancelActivityTaskDecisionAttributes: &apiv1.RequestCancelActivityTaskDecisionAttributes{ActivityId: d.RequestCancelActivityTask.ActivityID},
		}}, nil
	case d.Type == cadence.DecisionCancelWorkflowExecution && d.CancelWorkflowExecution != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_CancelWorkflowExecutionDecisionAttributes{
			CancelWorkflowExecutionDecisionAttributes: &apiv1.CancelWorkflowExecutionDecisionAttributes{Details: payload(d.CancelWorkflowExecution.Details)},
		}}, nil
	case d.Type == cadence.DecisionUpsertWorkflowSearchAttributes && d.UpsertWorkflowSearchAttributes != nil:
		return &apiv1.Decision{Attributes: &apiv1.Decision_UpsertWorkflowSearchAttributesDecisionAttributes{
			UpsertWorkflowSearchAttributesDecisionAttributes: &apiv1.UpsertWorkflowSearchAttributesDecisionAttributes{
				SearchAttributes: searchAttributes(d.UpsertWorkflowSearchAttributes.SearchAttributes),
			},
		}}, nil
	}
	if wire, ok, err := wireOtherRunDecision(d); ok {
		return wire, err
	}
	return nil, fmt.Errorf("a %q decision without its attributes", d.Type)
}

// scheduleActivity converts the attributes of a ScheduleActivityTask
// decision. An empty task list is left out: Cadence then uses the workflow's.
func scheduleActivity(s *cadence.ScheduleActivityTaskDecision) *apiv1.ScheduleActivityTaskDecisionAttributes {
	return &apiv1.ScheduleActivityTaskDecisionAttributes{
		ActivityId:             s.ActivityID,
		ActivityType:           &apiv1.ActivityType{Name: s.ActivityType},
		TaskList:               optionalTaskList(s.Tasklist),
		Input:                  payload(s.Input),
		ScheduleToCloseTimeout: duration(s.ScheduleToCloseTimeout),
		ScheduleToStartTimeout: duration(s.ScheduleToStartTimeout),
		StartToCloseTimeout:    duration(s.StartToCloseTimeout),
		HeartbeatTimeout:       duration(s.HeartbeatTimeout),
		RetryPolicy:            retryPolicy(s.RetryPolicy),
	}
}

// optionalTaskList is the task list named, or nothing when the name is
// empty: Cadence then uses the workflow's.
func optionalTaskList(name string) *apiv1.TaskList {
	if name == "" {
		return nil
	}
	return &apiv1.TaskList{Name: name, Kind: apiv1.TaskListKind_TASK_LIST_KIND_NORMAL}
}

func retryPolicy(p *cadence.RetryPolicy) *apiv1.RetryPolicy {
	if p == nil {
		return nil
	}
	return &apiv1.RetryPolicy{
		InitialInterval:          duration(p.InitialInterval),
		BackoffCoefficient:       p.BackoffCoefficient,
		MaximumInterval:          duration(p.MaximumInterval),
		MaximumAttempts:          p.MaximumAttempts,
		NonRetryableErrorReasons: p.NonRetriableErrorReasons,
		ExpirationInterval:       duration(p.ExpirationInterval),
	}
}

// duration is d on the wire, or nothing when d is zero.
func duration(d time.Duration) *durationpb.Duration {
	if d <= 0 {
		return nil
	}
	return durationpb.New(d)
}
