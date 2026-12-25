package workflow

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// defaultActivityTimeout is how long an activity may wait for a worker, and
// then run, when the workflow sets none of its timeouts.
const defaultActivityTimeout = 5 * time.Minute

// activityOptions are the options of cs.workflow.scheduleActivity, as the
// workflow writes them. Durations are in seconds.
type activityOptions struct {
	// TaskList is the task list the activity goes to; empty means the
	// workflow's.
	TaskList                      string       `json:"taskList"`
	ScheduleToCloseTimeoutSeconds float64      `json:"scheduleToCloseTimeoutSeconds"`
	ScheduleToStartTimeoutSeconds float64      `json:"scheduleToStartTimeoutSeconds"`
	StartToCloseTimeoutSeconds    float64      `json:"startToCloseTimeoutSeconds"`
	HeartbeatTimeoutSeconds       float64      `json:"heartbeatTimeoutSeconds"`
	RetryPolicy                   *retryPolicy `json:"retryPolicy"`
	// WaitForCancellation makes the promise of an activity the workflow
	// canceled settle by how the activity ends, and not at the cancel. It
	// is the workflow's own: the decision does not carry it.
	WaitForCancellation bool `json:"waitForCancellation"`
}

// retryPolicy is the retry policy of an activity, as the workflow writes it.
type retryPolicy struct {
	InitialIntervalSeconds    float64  `json:"initialIntervalSeconds"`
	BackoffCoefficient        float64  `json:"backoffCoefficient"`
	MaximumIntervalSeconds    float64  `json:"maximumIntervalSeconds"`
	MaximumAttempts           int32    `json:"maximumAttempts"`
	NonRetriableErrorReasons  []string `json:"nonRetriableErrorReasons"`
	ExpirationIntervalSeconds float64  `json:"expirationIntervalSeconds"`
}

// activityOptionsOf reads the options a workflow passed, an object or
// nothing.
func activityOptionsOf(v any) (activityOptions, error) {
	return optionsOf[activityOptions](v)
}

// optionsOf reads the options a workflow passed to a call, an object or
// nothing, into the options of that call.
func optionsOf[T any](v any) (T, error) {
	var opts T
	if v == nil {
		return opts, nil
	}
	raw, err := json.Marshal(v)
	if err == nil {
		err = json.Unmarshal(raw, &opts)
	}
	if err != nil {
		return opts, fmt.Errorf("the options are not valid: %w", err)
	}
	return opts, nil
}

// decision is the ScheduleActivityTask decision of an activity scheduled with
// these options. An activity with no timeout gets defaultActivityTimeout to
// wait for a worker and as much to run.
func (o activityOptions) decision(id, activityType string, input []byte) cadence.ScheduleActivityTaskDecision {
	d := cadence.ScheduleActivityTaskDecision{
		ActivityID:             id,
		ActivityType:           activityType,
		Tasklist:               o.TaskList,
		Input:                  input,
		ScheduleToCloseTimeout: seconds(o.ScheduleToCloseTimeoutSeconds),
		ScheduleToStartTimeout: seconds(o.ScheduleToStartTimeoutSeconds),
		StartToCloseTimeout:    seconds(o.StartToCloseTimeoutSeconds),
		HeartbeatTimeout:       seconds(o.HeartbeatTimeoutSeconds),
	}
	if d.ScheduleToCloseTimeout == 0 {
		if d.ScheduleToStartTimeout == 0 {
			d.ScheduleToStartTimeout = defaultActivityTimeout
		}
		if d.StartToCloseTimeout == 0 {
			d.StartToCloseTimeout = defaultActivityTimeout
		}
	}
	d.RetryPolicy = o.RetryPolicy.policy()
	return d
}

// policy is the retry policy of a decision, or nil when the workflow gave
// none.
func (p *retryPolicy) policy() *cadence.RetryPolicy {
	if p == nil {
		return nil
	}
	return &cadence.RetryPolicy{
		InitialInterval:          seconds(p.InitialIntervalSeconds),
		BackoffCoefficient:       p.BackoffCoefficient,
		MaximumInterval:          seconds(p.MaximumIntervalSeconds),
		MaximumAttempts:          p.MaximumAttempts,
		NonRetriableErrorReasons: p.NonRetriableErrorReasons,
		ExpirationInterval:       seconds(p.ExpirationIntervalSeconds),
	}
}

func seconds(s float64) time.Duration {
	if s <= 0 {
		return 0
	}
	return time.Duration(s * float64(time.Second))
}
