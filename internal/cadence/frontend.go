package cadence

import (
	"context"
	"errors"
)

// Frontend is the Cadence frontend as the poller and the invoker use it: the
// long polls for tasks, the answers to them, queries included, and the
// heartbeats of activities.
// The gRPC client of internal/cadence/frontend implements it; tests use fakes.
type Frontend interface {
	// PollActivityTask long-polls a task list for an activity. A nil task
	// with a nil error means the long poll ended without one.
	PollActivityTask(ctx context.Context, req PollRequest) (*ActivityTask, error)
	// RespondActivityCompleted answers an activity with its result.
	RespondActivityCompleted(ctx context.Context, taskToken, result []byte) error
	// RespondActivityFailed answers an activity as failed, with a reason,
	// which a retry policy may name as not retriable, and details.
	RespondActivityFailed(ctx context.Context, taskToken []byte, reason string, details []byte) error
	// RespondActivityCanceled answers an activity whose cancellation the
	// workflow requested as canceled.
	RespondActivityCanceled(ctx context.Context, taskToken, details []byte) error
	// RecordActivityTaskHeartbeat tells Cadence that an activity is still
	// running, with details of its progress. It reports whether the
	// workflow requested the cancellation of the activity.
	RecordActivityTaskHeartbeat(ctx context.Context, taskToken, details []byte) (cancelRequested bool, err error)
	// PollDecisionTask long-polls a task list for a decision or a query,
	// with the whole history of its run. A nil task with a nil error means
	// the long poll ended without one.
	PollDecisionTask(ctx context.Context, req PollRequest) (*DecisionTask, error)
	// RespondDecisionTaskCompleted answers a decision task with the
	// decisions of the workflow, in order, and the answers to the queries
	// Cadence attached to the task, by query ID.
	RespondDecisionTaskCompleted(ctx context.Context, taskToken []byte, decisions []Decision, queryResults map[string]QueryResult) error
	// RespondQueryTaskCompleted answers a query task (a DecisionTask with
	// a Query) with the answer to its query, or with why it failed.
	RespondQueryTaskCompleted(ctx context.Context, taskToken []byte, result QueryResult) error
	// RespondDecisionTaskFailed answers a decision task whose workflow could
	// not decide, because it failed, with details of why. Cadence retries
	// the decision.
	RespondDecisionTaskFailed(ctx context.Context, taskToken, details []byte) error
}

// ErrTaskNotFound is the error of an answer or a heartbeat for a task Cadence
// no longer has: it was answered already, it timed out, or its run closed.
var ErrTaskNotFound = errors.New("cadence: the task is not there any more")
