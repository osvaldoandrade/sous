package cadence

import (
	"encoding/json"
	"time"
)

// DecisionType names a decision a workflow worker can make.
type DecisionType string

// The decisions the workflow executor makes.
const (
	// DecisionScheduleActivityTask schedules an activity (a workflow's
	// scheduleActivity).
	DecisionScheduleActivityTask DecisionType = "ScheduleActivityTask"
	// DecisionStartTimer starts a timer (a workflow's sleep).
	DecisionStartTimer DecisionType = "StartTimer"
	// DecisionRecordMarker records a value in the history, which a replay
	// reads back instead of computing it again (a workflow's sideEffect).
	DecisionRecordMarker DecisionType = "RecordMarker"
	// DecisionCompleteWorkflowExecution closes the run with the value the
	// workflow returned.
	DecisionCompleteWorkflowExecution DecisionType = "CompleteWorkflowExecution"
	// DecisionFailWorkflowExecution closes the run as failed (a workflow's
	// fail).
	DecisionFailWorkflowExecution DecisionType = "FailWorkflowExecution"
	// DecisionStartChildWorkflowExecution starts a child workflow (a
	// workflow's executeChild).
	DecisionStartChildWorkflowExecution DecisionType = "StartChildWorkflowExecution"
	// DecisionSignalExternalWorkflowExecution signals another run (a
	// workflow's signalExternal, or the signal of a child).
	DecisionSignalExternalWorkflowExecution DecisionType = "SignalExternalWorkflowExecution"
	// DecisionRequestCancelExternalWorkflowExecution asks Cadence to cancel
	// another run (a workflow's cancelExternal, or the cancel of a child).
	DecisionRequestCancelExternalWorkflowExecution DecisionType = "RequestCancelExternalWorkflowExecution"
	// DecisionContinueAsNewWorkflowExecution closes the run and starts a new
	// run of the workflow under the same workflow ID (a workflow's
	// continueAsNew).
	DecisionContinueAsNewWorkflowExecution DecisionType = "ContinueAsNewWorkflowExecution"
)

// The decisions of cancellation: of a timer or an activity, and of the run.
const (
	// DecisionCancelTimer cancels a timer a decision before started.
	DecisionCancelTimer DecisionType = "CancelTimer"
	// DecisionRequestCancelActivityTask asks Cadence to cancel an activity
	// a decision before scheduled.
	DecisionRequestCancelActivityTask DecisionType = "RequestCancelActivityTask"
	// DecisionCancelWorkflowExecution closes the run as canceled.
	DecisionCancelWorkflowExecution DecisionType = "CancelWorkflowExecution"
)

// DecisionUpsertWorkflowSearchAttributes sets search attributes of the run (a
// workflow's upsertSearchAttributes).
const DecisionUpsertWorkflowSearchAttributes DecisionType = "UpsertWorkflowSearchAttributes"

// Decision is one decision of a workflow. Exactly one of the attribute
// pointers is set, the one of Type.
type Decision struct {
	Type                                   DecisionType
	ScheduleActivityTask                   *ScheduleActivityTaskDecision
	StartTimer                             *StartTimerDecision
	RecordMarker                           *RecordMarkerDecision
	CompleteWorkflowExecution              *CompleteWorkflowDecision
	FailWorkflowExecution                  *FailWorkflowDecision
	CancelTimer                            *CancelTimerDecision
	RequestCancelActivityTask              *RequestCancelActivityTaskDecision
	CancelWorkflowExecution                *CancelWorkflowDecision
	StartChildWorkflowExecution            *StartChildWorkflowDecision
	SignalExternalWorkflowExecution        *SignalExternalWorkflowDecision
	RequestCancelExternalWorkflowExecution *RequestCancelExternalWorkflowDecision
	ContinueAsNewWorkflowExecution         *ContinueAsNewWorkflowDecision
	UpsertWorkflowSearchAttributes         *UpsertWorkflowSearchAttributesDecision
}

// ScheduleActivityTaskDecision schedules an activity. ActivityID is unique in
// the run: the executor numbers activities in the order the workflow
// schedules them ("act-0", "act-1", ...), so that a replay gives each the ID
// it had.
type ScheduleActivityTaskDecision struct {
	ActivityID   string
	ActivityType string
	// Tasklist is the task list the activity goes to. Empty means the task
	// list of the workflow.
	Tasklist string
	Input    []byte
	// The timeouts of the activity. Cadence needs ScheduleToClose, or both
	// ScheduleToStart and StartToClose; it derives what is missing.
	ScheduleToCloseTimeout time.Duration
	ScheduleToStartTimeout time.Duration
	StartToCloseTimeout    time.Duration
	// HeartbeatTimeout is how long Cadence waits between two heartbeats;
	// zero means the activity need not send any.
	HeartbeatTimeout time.Duration
	// RetryPolicy is how Cadence retries the activity when it fails; nil
	// means it does not.
	RetryPolicy *RetryPolicy
}

// RetryPolicy is how Cadence retries an activity that failed or timed out.
type RetryPolicy struct {
	InitialInterval    time.Duration
	BackoffCoefficient float64
	MaximumInterval    time.Duration
	// MaximumAttempts counts the first attempt; 0 means no limit, in which
	// case ExpirationInterval must be set.
	MaximumAttempts          int32
	NonRetriableErrorReasons []string
	ExpirationInterval       time.Duration
}

// StartTimerDecision starts a timer that fires after StartToFire.
type StartTimerDecision struct {
	TimerID     string
	StartToFire time.Duration
}

// RecordMarkerDecision records Details under MarkerName in the history.
type RecordMarkerDecision struct {
	MarkerName string
	Details    []byte
}

// CompleteWorkflowDecision closes the run with Result.
type CompleteWorkflowDecision struct {
	Result []byte
}

// FailWorkflowDecision closes the run as failed, with a reason and details.
type FailWorkflowDecision struct {
	Reason  string
	Details []byte
}

// CancelTimerDecision cancels the timer TimerID. Cadence records
// TimerCanceled, or CancelTimerFailed when the timer is not running: it
// fired before the decision task started, or no timer has that ID.
type CancelTimerDecision struct {
	TimerID string
}

// RequestCancelActivityTaskDecision asks Cadence to cancel the activity
// ActivityID. Cadence records ActivityTaskCancelRequested; it cancels an
// activity that no worker started at once (ActivityTaskCanceled), and tells
// the worker of one that runs in the answer to its next heartbeat. For an
// activity that is not running any more it records
// RequestCancelActivityTaskFailed too.
type RequestCancelActivityTaskDecision struct {
	ActivityID string
}

// CancelWorkflowDecision closes the run as canceled, with details. Cadence
// takes it whether or not someone asked to cancel the run.
type CancelWorkflowDecision struct {
	Details []byte
}

// StartChildWorkflowDecision starts a child workflow: a run of WorkflowType
// under WorkflowID, whose closing Cadence reports to the parent. Control is
// what the events of the child carry back, for the workflow to know them as
// the outcome of its call.
type StartChildWorkflowDecision struct {
	// Domain is the domain of the child. Empty means the parent's.
	Domain       string
	WorkflowID   string
	WorkflowType string
	// Tasklist is the task list of the child. Empty means the parent's.
	Tasklist string
	Input    []byte
	// The timeouts of the child's run and of each of its decision tasks.
	// Zero means the parent's.
	ExecutionStartToCloseTimeout time.Duration
	TaskStartToCloseTimeout      time.Duration
	// ParentClosePolicy is what becomes of the child when the parent
	// closes first. Empty means Cadence's default, abandon.
	ParentClosePolicy ParentClosePolicy
	// WorkflowIDReusePolicy says whether the child may start under the ID
	// of a closed run. Empty means Cadence's default, which allows it when
	// that run did not complete.
	WorkflowIDReusePolicy WorkflowIDReusePolicy
	// RetryPolicy is how Cadence retries the child when it fails; nil means
	// it does not.
	RetryPolicy *RetryPolicy
	// CronSchedule starts the child again on that schedule; empty means
	// once.
	CronSchedule string
	Control      string
	// SearchAttributes are the search attributes the child starts with, by
	// name, each value as JSON. A child has none unless its start names
	// them: it does not take its parent's.
	SearchAttributes map[string]json.RawMessage
}

// ParentClosePolicy is what Cadence does with a child that is still open
// when its parent closes.
type ParentClosePolicy string

// The parent close policies.
const (
	// ParentCloseTerminate terminates the child.
	ParentCloseTerminate ParentClosePolicy = "TERMINATE"
	// ParentCloseRequestCancel asks Cadence to cancel the child.
	ParentCloseRequestCancel ParentClosePolicy = "REQUEST_CANCEL"
	// ParentCloseAbandon leaves the child running.
	ParentCloseAbandon ParentClosePolicy = "ABANDON"
)

// WorkflowIDReusePolicy says whether a run may start under the workflow ID
// of a run that closed.
type WorkflowIDReusePolicy string

// The workflow ID reuse policies.
const (
	// WorkflowIDReuseAllowDuplicateFailedOnly allows it when the closed run
	// did not complete.
	WorkflowIDReuseAllowDuplicateFailedOnly WorkflowIDReusePolicy = "ALLOW_DUPLICATE_FAILED_ONLY"
	// WorkflowIDReuseAllowDuplicate allows it however the closed run ended.
	WorkflowIDReuseAllowDuplicate WorkflowIDReusePolicy = "ALLOW_DUPLICATE"
	// WorkflowIDReuseRejectDuplicate never allows it.
	WorkflowIDReuseRejectDuplicate WorkflowIDReusePolicy = "REJECT_DUPLICATE"
	// WorkflowIDReuseTerminateIfRunning terminates a run of the ID that is
	// still open, and starts.
	WorkflowIDReuseTerminateIfRunning WorkflowIDReusePolicy = "TERMINATE_IF_RUNNING"
)

// SignalExternalWorkflowDecision sends the signal SignalName, with Input, to
// another run. ChildWorkflowOnly makes Cadence refuse it unless that run is a
// child of the workflow. Control is what the events of the signal carry back.
type SignalExternalWorkflowDecision struct {
	// Domain is the domain of the run. Empty means the workflow's.
	Domain     string
	WorkflowID string
	// RunID names the run; empty means the current run of WorkflowID.
	RunID             string
	SignalName        string
	Input             []byte
	ChildWorkflowOnly bool
	Control           string
}

// RequestCancelExternalWorkflowDecision asks Cadence to cancel another run,
// which then decides how to end. ChildWorkflowOnly makes Cadence refuse it
// unless that run is a child of the workflow. Control is what the events of
// the request carry back.
type RequestCancelExternalWorkflowDecision struct {
	// Domain is the domain of the run. Empty means the workflow's.
	Domain     string
	WorkflowID string
	// RunID names the run; empty means the current run of WorkflowID.
	RunID             string
	ChildWorkflowOnly bool
	Control           string
}

// ContinueAsNewWorkflowDecision closes the run and starts a new run of
// WorkflowType under the same workflow ID, with Input. Empty fields mean the
// closing run's, but for SearchAttributes.
type ContinueAsNewWorkflowDecision struct {
	WorkflowType                 string
	Tasklist                     string
	Input                        []byte
	ExecutionStartToCloseTimeout time.Duration
	TaskStartToCloseTimeout      time.Duration
	// SearchAttributes are the search attributes the new run starts with,
	// by name, each value as JSON. Cadence gives the new run none of the
	// closing run's: it has those the decision names, and no other.
	SearchAttributes map[string]json.RawMessage
}

// UpsertWorkflowSearchAttributesDecision sets the search attributes it names,
// each to its value as JSON, and leaves the others of the run as they are.
// Cadence fails the decision task for a name its cluster has not registered,
// for a value of another type than the attribute's, and for a decision that
// names none.
type UpsertWorkflowSearchAttributesDecision struct {
	SearchAttributes map[string]json.RawMessage
}
