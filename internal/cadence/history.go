package cadence

import "time"

// EventType names an event of a workflow history as Cadence does, without
// the EventAttributes suffix of its attributes.
type EventType string

// The events the workflow executor reads. A history holds others too; they
// keep their Cadence name and carry nothing else.
const (
	EventWorkflowExecutionStarted  EventType = "WorkflowExecutionStarted"
	EventWorkflowExecutionSignaled EventType = "WorkflowExecutionSignaled"
	EventDecisionTaskStarted       EventType = "DecisionTaskStarted"
	EventActivityTaskScheduled     EventType = "ActivityTaskScheduled"
	EventActivityTaskCompleted     EventType = "ActivityTaskCompleted"
	EventActivityTaskFailed        EventType = "ActivityTaskFailed"
	EventActivityTaskTimedOut      EventType = "ActivityTaskTimedOut"
	EventActivityTaskCanceled      EventType = "ActivityTaskCanceled"
	EventTimerStarted              EventType = "TimerStarted"
	EventTimerFired                EventType = "TimerFired"
	EventMarkerRecorded            EventType = "MarkerRecorded"
)

// The events of cancellation: what Cadence records for a decision that
// cancels a timer or an activity, and the request to cancel the run.
const (
	EventTimerCanceled                    EventType = "TimerCanceled"
	EventCancelTimerFailed                EventType = "CancelTimerFailed"
	EventActivityTaskCancelRequested      EventType = "ActivityTaskCancelRequested"
	EventRequestCancelActivityTaskFailed  EventType = "RequestCancelActivityTaskFailed"
	EventWorkflowExecutionCancelRequested EventType = "WorkflowExecutionCancelRequested"
)

// HistoryEvent is one event of a workflow run. The fields besides ID, Time and
// Type are set by the types they belong to, as their comments say; the rest
// stay empty.
type HistoryEvent struct {
	ID   int64
	Time time.Time
	Type EventType
	// ActivityID and ActivityType: ActivityTaskScheduled. ActivityID alone:
	// ActivityTaskCancelRequested and RequestCancelActivityTaskFailed.
	ActivityID   string
	ActivityType string
	// ScheduledEventID is the ActivityTaskScheduled event an activity's
	// outcome belongs to: ActivityTaskCompleted, ActivityTaskFailed,
	// ActivityTaskTimedOut and ActivityTaskCanceled.
	ScheduledEventID int64
	// TimerID: TimerStarted, TimerFired, TimerCanceled and
	// CancelTimerFailed.
	TimerID string
	// MarkerName: MarkerRecorded.
	MarkerName string
	// SignalName: WorkflowExecutionSignaled.
	SignalName string
	// Cause and Identity: WorkflowExecutionCancelRequested, why the run was
	// asked to cancel and who asked.
	Cause    string
	Identity string
	// Reason is why an activity failed (ActivityTaskFailed), or which of
	// its timeouts passed (ActivityTaskTimedOut: START_TO_CLOSE,
	// SCHEDULE_TO_START, SCHEDULE_TO_CLOSE or HEARTBEAT).
	Reason string
	// Payload is the input of WorkflowExecutionStarted, ActivityTaskScheduled
	// and WorkflowExecutionSignaled, the result of ActivityTaskCompleted, and
	// the details of ActivityTaskFailed, ActivityTaskTimedOut,
	// ActivityTaskCanceled and MarkerRecorded.
	Payload []byte
}
