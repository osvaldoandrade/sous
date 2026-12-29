package cadence

import (
	"encoding/json"
	"time"
)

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

	// The events of child workflows, and of the signals and cancel
	// requests a workflow sends to other runs.
	EventStartChildWorkflowExecutionInitiated            EventType = "StartChildWorkflowExecutionInitiated"
	EventStartChildWorkflowExecutionFailed               EventType = "StartChildWorkflowExecutionFailed"
	EventChildWorkflowExecutionStarted                   EventType = "ChildWorkflowExecutionStarted"
	EventChildWorkflowExecutionCompleted                 EventType = "ChildWorkflowExecutionCompleted"
	EventChildWorkflowExecutionFailed                    EventType = "ChildWorkflowExecutionFailed"
	EventChildWorkflowExecutionCanceled                  EventType = "ChildWorkflowExecutionCanceled"
	EventChildWorkflowExecutionTimedOut                  EventType = "ChildWorkflowExecutionTimedOut"
	EventChildWorkflowExecutionTerminated                EventType = "ChildWorkflowExecutionTerminated"
	EventSignalExternalWorkflowExecutionInitiated        EventType = "SignalExternalWorkflowExecutionInitiated"
	EventSignalExternalWorkflowExecutionFailed           EventType = "SignalExternalWorkflowExecutionFailed"
	EventExternalWorkflowExecutionSignaled               EventType = "ExternalWorkflowExecutionSignaled"
	EventRequestCancelExternalWorkflowExecutionInitiated EventType = "RequestCancelExternalWorkflowExecutionInitiated"
	EventRequestCancelExternalWorkflowExecutionFailed    EventType = "RequestCancelExternalWorkflowExecutionFailed"
	EventExternalWorkflowExecutionCancelRequested        EventType = "ExternalWorkflowExecutionCancelRequested"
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

// EventUpsertWorkflowSearchAttributes is what Cadence records for a decision
// that sets search attributes of the run.
const EventUpsertWorkflowSearchAttributes EventType = "UpsertWorkflowSearchAttributes"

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
	// SignalName: WorkflowExecutionSignaled and
	// SignalExternalWorkflowExecutionInitiated.
	SignalName string
	// Cause and Identity: WorkflowExecutionCancelRequested, why the run was
	// asked to cancel and who asked.
	Cause    string
	Identity string
	// Reason is why an activity failed (ActivityTaskFailed), or which of
	// its timeouts passed (ActivityTaskTimedOut: START_TO_CLOSE,
	// SCHEDULE_TO_START, SCHEDULE_TO_CLOSE or HEARTBEAT). For the events of
	// other runs it is why a child failed (ChildWorkflowExecutionFailed),
	// which of its timeouts passed (ChildWorkflowExecutionTimedOut), and
	// the cause Cadence gives when it could not start a child
	// (StartChildWorkflowExecutionFailed: WORKFLOW_ALREADY_RUNNING) or reach
	// another run (SignalExternalWorkflowExecutionFailed and
	// RequestCancelExternalWorkflowExecutionFailed:
	// UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION or WORKFLOW_ALREADY_COMPLETED).
	Reason string
	// Payload is the input of WorkflowExecutionStarted, ActivityTaskScheduled
	// and WorkflowExecutionSignaled, the result of ActivityTaskCompleted and
	// ChildWorkflowExecutionCompleted, and the details of ActivityTaskFailed,
	// ActivityTaskTimedOut, ActivityTaskCanceled, MarkerRecorded,
	// ChildWorkflowExecutionFailed and ChildWorkflowExecutionCanceled.
	Payload []byte

	// Tasklist, ExecutionStartToCloseTimeout and TaskStartToCloseTimeout are
	// what the run started with: WorkflowExecutionStarted.
	Tasklist                     string
	ExecutionStartToCloseTimeout time.Duration
	TaskStartToCloseTimeout      time.Duration
	// Domain, WorkflowID, RunID and WorkflowType name the other run of the
	// events of child workflows and of signals and cancel requests to other
	// runs. RunID is empty until a child started, and when a signal or a
	// cancel request named no run; WorkflowType is the child's.
	Domain       string
	WorkflowID   string
	RunID        string
	WorkflowType string
	// Control is what the decision of the workflow carried, for it to know
	// the event as the outcome of its call. The Initiated events of child
	// workflows, signals and cancel requests carry it, and so do
	// StartChildWorkflowExecutionFailed, ExternalWorkflowExecutionSignaled,
	// SignalExternalWorkflowExecutionFailed and
	// RequestCancelExternalWorkflowExecutionFailed.
	Control string
	// InitiatedEventID is the Initiated event that an outcome of a child
	// workflow, a signal or a cancel request belongs to: every event of
	// those but the Initiated ones.
	InitiatedEventID int64
	// SearchAttributes are search attributes by name, each value as Cadence
	// keeps it, the JSON its client gave: those the run started with
	// (WorkflowExecutionStarted) and those an upsert set
	// (UpsertWorkflowSearchAttributes).
	SearchAttributes map[string]json.RawMessage
}
