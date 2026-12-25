package cadence

import "time"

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

// Decision is one decision of a workflow. Exactly one of the attribute
// pointers is set, the one of Type.
type Decision struct {
	Type                      DecisionType
	ScheduleActivityTask      *ScheduleActivityTaskDecision
	StartTimer                *StartTimerDecision
	RecordMarker              *RecordMarkerDecision
	CompleteWorkflowExecution *CompleteWorkflowDecision
	FailWorkflowExecution     *FailWorkflowDecision
	CancelTimer               *CancelTimerDecision
	RequestCancelActivityTask *RequestCancelActivityTaskDecision
	CancelWorkflowExecution   *CancelWorkflowDecision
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
