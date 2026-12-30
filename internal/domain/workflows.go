package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// The policies a start of a workflow may have for a workflow ID that an
// earlier run of the domain used (WorkflowStart.WorkflowIDReusePolicy), by
// the names Cadence gives them. Left empty, Cadence applies its default,
// WorkflowIDReuseAllowDuplicateFailedOnly. Whatever the policy, an ID that
// a run holds while it is open is refused, but by
// WorkflowIDReuseTerminateIfRunning.
const (
	// WorkflowIDReuseAllowDuplicateFailedOnly starts a run only when the
	// last run of the ID did not complete: it failed, timed out, was
	// canceled or was terminated.
	WorkflowIDReuseAllowDuplicateFailedOnly = "AllowDuplicateFailedOnly"
	// WorkflowIDReuseAllowDuplicate starts a run whatever the last run did.
	WorkflowIDReuseAllowDuplicate = "AllowDuplicate"
	// WorkflowIDReuseRejectDuplicate starts no run for an ID that was ever
	// used.
	WorkflowIDReuseRejectDuplicate = "RejectDuplicate"
	// WorkflowIDReuseTerminateIfRunning terminates the open run of the ID,
	// if there is one, and starts a new one.
	WorkflowIDReuseTerminateIfRunning = "TerminateIfRunning"
)

// WorkflowIDReusePolicies are the policies WorkflowStart takes.
var WorkflowIDReusePolicies = []string{
	WorkflowIDReuseAllowDuplicateFailedOnly, WorkflowIDReuseAllowDuplicate,
	WorkflowIDReuseRejectDuplicate, WorkflowIDReuseTerminateIfRunning,
}

// The states of a run of a workflow (WorkflowDescription.Status).
const (
	WorkflowOpen   = "OPEN"
	WorkflowClosed = "CLOSED"
)

// How a closed run ended (WorkflowDescription.CloseStatus), by the names
// Cadence gives the statuses.
const (
	WorkflowCompleted      = "COMPLETED"
	WorkflowFailed         = "FAILED"
	WorkflowCanceled       = "CANCELED"
	WorkflowTerminated     = "TERMINATED"
	WorkflowContinuedAsNew = "CONTINUED_AS_NEW"
	WorkflowTimedOut       = "TIMED_OUT"
)

// WorkflowRetryPolicy is how Cadence starts a run of a workflow again after
// it failed or timed out, as the retry policy of an activity of
// cs.workflow.scheduleActivity is written. Durations are in seconds.
type WorkflowRetryPolicy struct {
	InitialIntervalSeconds    float64  `json:"initialIntervalSeconds,omitempty"`
	BackoffCoefficient        float64  `json:"backoffCoefficient,omitempty"`
	MaximumIntervalSeconds    float64  `json:"maximumIntervalSeconds,omitempty"`
	MaximumAttempts           int32    `json:"maximumAttempts,omitempty"`
	NonRetriableErrorReasons  []string `json:"nonRetriableErrorReasons,omitempty"`
	ExpirationIntervalSeconds float64  `json:"expirationIntervalSeconds,omitempty"`
}

// WorkflowStart is the start of a run of a workflow: its domain, its ID and
// type, the task list its decisions go to, its input and its timeouts, and
// what Cadence does with an ID an earlier run used. Durations are in
// seconds.
type WorkflowStart struct {
	Domain       string `json:"domain"`
	WorkflowID   string `json:"workflowId"`
	WorkflowType string `json:"workflowType"`
	TaskList     string `json:"taskList"`
	// Input is the input of the run as JSON; none when it is empty.
	Input json.RawMessage `json:"input,omitempty"`
	// ExecutionStartToCloseTimeoutSeconds is how long the run may take,
	// retries and cron runs apart; it is required.
	ExecutionStartToCloseTimeoutSeconds float64 `json:"executionStartToCloseTimeoutSeconds"`
	// TaskStartToCloseTimeoutSeconds is how long a decision task of the run
	// may take; zero is DefaultWorkflowTaskTimeoutSeconds.
	TaskStartToCloseTimeoutSeconds float64 `json:"taskStartToCloseTimeoutSeconds,omitempty"`
	// WorkflowIDReusePolicy is one of WorkflowIDReusePolicies, or empty for
	// the default of Cadence.
	WorkflowIDReusePolicy string               `json:"workflowIdReusePolicy,omitempty"`
	RetryPolicy           *WorkflowRetryPolicy `json:"retryPolicy,omitempty"`
	// CronSchedule, when set, makes the workflow a cron workflow: Cadence
	// starts a run at every time it names.
	CronSchedule string `json:"cronSchedule,omitempty"`
	// Memo are fields Cadence keeps with the run, each a JSON value, which a
	// description of the run shows.
	Memo map[string]json.RawMessage `json:"memo,omitempty"`
	// SearchAttributes are the search attributes the run starts with, by
	// name, each a JSON value. Cadence takes the names its cluster has
	// registered, each with a value of the type of the attribute, and
	// refuses a start that names another.
	SearchAttributes map[string]json.RawMessage `json:"searchAttributes,omitempty"`
}

// DefaultWorkflowTaskTimeoutSeconds is how long a decision task of a run
// may take when its start sets no time: what the clients of Cadence default
// to.
const DefaultWorkflowTaskTimeoutSeconds = 10

// Validate refuses a start without a domain, an ID, a type, a task list or a
// timeout of the run, with a timeout or a retry policy out of range, a
// policy of reuse Cadence does not have, a memo field or a search attribute
// without a name, or an input, a memo or a search attribute that is not
// JSON. The error has the code CS_VALIDATION_FAILED and names the member at
// fault.
func (s WorkflowStart) Validate() error {
	for _, required := range []struct{ name, value string }{
		{"domain", s.Domain}, {"workflowId", s.WorkflowID}, {"workflowType", s.WorkflowType}, {"taskList", s.TaskList},
	} {
		if strings.TrimSpace(required.value) == "" {
			return invalidWorkflowCall("%s is required", required.name)
		}
	}
	if !positiveSeconds(s.ExecutionStartToCloseTimeoutSeconds) {
		return invalidWorkflowCall("executionStartToCloseTimeoutSeconds is required: how long the run may take, in seconds")
	}
	if !seconds(s.TaskStartToCloseTimeoutSeconds) {
		return invalidWorkflowCall("taskStartToCloseTimeoutSeconds must be a number of seconds, 0 or more")
	}
	if p := s.WorkflowIDReusePolicy; p != "" && !contains(WorkflowIDReusePolicies, p) {
		return invalidWorkflowCall("workflowIdReusePolicy %q is not one of %s", p, strings.Join(WorkflowIDReusePolicies, ", "))
	}
	if p := s.RetryPolicy; p != nil {
		if !seconds(p.InitialIntervalSeconds) || !seconds(p.MaximumIntervalSeconds) || !seconds(p.ExpirationIntervalSeconds) ||
			!seconds(p.BackoffCoefficient) || p.MaximumAttempts < 0 {
			return invalidWorkflowCall("the retry policy has a negative value")
		}
	}
	if err := jsonValue("input", s.Input); err != nil {
		return err
	}
	for name, value := range s.Memo {
		if strings.TrimSpace(name) == "" {
			return invalidWorkflowCall("a field of the memo has no name")
		}
		if err := jsonValue("the memo field "+name, value); err != nil {
			return err
		}
	}
	for name, value := range s.SearchAttributes {
		if strings.TrimSpace(name) == "" {
			return invalidWorkflowCall("a search attribute has no name")
		}
		if err := jsonValue("the search attribute "+name, value); err != nil {
			return err
		}
	}
	return nil
}

// WorkflowRef names a run of a workflow of a domain: by its workflow ID and
// its run ID, or by its workflow ID alone for the run of the ID that is
// open, or else the last one.
type WorkflowRef struct {
	Domain     string `json:"domain"`
	WorkflowID string `json:"workflowId"`
	RunID      string `json:"runId,omitempty"`
}

// Validate refuses a ref without a domain or a workflow ID, with the code
// CS_VALIDATION_FAILED.
func (r WorkflowRef) Validate() error {
	if strings.TrimSpace(r.Domain) == "" {
		return invalidWorkflowCall("domain is required")
	}
	if strings.TrimSpace(r.WorkflowID) == "" {
		return invalidWorkflowCall("workflowId is required")
	}
	return nil
}

// WorkflowRun is a run of a workflow, by its workflow ID and its run ID: the
// one a start started.
type WorkflowRun struct {
	WorkflowID string `json:"workflowId"`
	RunID      string `json:"runId"`
}

// WorkflowSignal is a signal to a run of a workflow, with its input as JSON.
type WorkflowSignal struct {
	WorkflowRef
	SignalName string          `json:"signalName"`
	Input      json.RawMessage `json:"input,omitempty"`
}

// Validate refuses a signal without a run or a name, or with an input that
// is not JSON.
func (s WorkflowSignal) Validate() error {
	if err := s.WorkflowRef.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(s.SignalName) == "" {
		return invalidWorkflowCall("signalName is required")
	}
	return jsonValue("input", s.Input)
}

// WorkflowSignalWithStart is a signal to the open run of a workflow ID,
// which a start makes first when the ID has no open run.
type WorkflowSignalWithStart struct {
	WorkflowStart
	SignalName  string          `json:"signalName"`
	SignalInput json.RawMessage `json:"signalInput,omitempty"`
}

// Validate refuses what WorkflowStart.Validate refuses, a signal without a
// name and a signal input that is not JSON.
func (s WorkflowSignalWithStart) Validate() error {
	if err := s.WorkflowStart.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(s.SignalName) == "" {
		return invalidWorkflowCall("signalName is required")
	}
	return jsonValue("signalInput", s.SignalInput)
}

// WorkflowQuery is a query of a run of a workflow: its type and its
// arguments as JSON.
type WorkflowQuery struct {
	WorkflowRef
	QueryType string          `json:"queryType"`
	Args      json.RawMessage `json:"args,omitempty"`
}

// Validate refuses a query without a run or a type, or with arguments that
// are not JSON.
func (q WorkflowQuery) Validate() error {
	if err := q.WorkflowRef.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(q.QueryType) == "" {
		return invalidWorkflowCall("queryType is required")
	}
	return jsonValue("args", q.Args)
}

// WorkflowCancel asks a run of a workflow to cancel itself, for cause.
type WorkflowCancel struct {
	WorkflowRef
	Cause string `json:"cause,omitempty"`
}

// WorkflowTerminate ends a run of a workflow at once, for reason, with
// details as JSON.
type WorkflowTerminate struct {
	WorkflowRef
	Reason  string          `json:"reason,omitempty"`
	Details json.RawMessage `json:"details,omitempty"`
}

// Validate refuses a termination without a run, or with details that are
// not JSON.
func (t WorkflowTerminate) Validate() error {
	if err := t.WorkflowRef.Validate(); err != nil {
		return err
	}
	return jsonValue("details", t.Details)
}

// WorkflowDescription is what Cadence says of a run: its workflow, its task
// list, whether it is open and how it closed, when it started and closed,
// in Unix milliseconds, its memo and its search attributes.
type WorkflowDescription struct {
	WorkflowID   string `json:"workflowId"`
	RunID        string `json:"runId"`
	WorkflowType string `json:"workflowType"`
	TaskList     string `json:"taskList"`
	// Status is WorkflowOpen or WorkflowClosed.
	Status string `json:"status"`
	// CloseStatus is how a closed run ended, one of WorkflowCompleted and
	// the statuses beside it; nil while the run is open.
	CloseStatus *string `json:"closeStatus"`
	StartTimeMS int64   `json:"startTimeMs"`
	// CloseTimeMS is nil while the run is open.
	CloseTimeMS *int64 `json:"closeTimeMs"`
	// Memo are the fields the start kept with the run, each a JSON value.
	Memo map[string]json.RawMessage `json:"memo"`
	// SearchAttributes are the search attributes of the run, by name, each a
	// JSON value: those of its start, with what its workflow set since.
	SearchAttributes map[string]json.RawMessage `json:"searchAttributes"`
}

// invalidWorkflowCall is the failure of a call to the workflow API whose
// argument breaks a rule.
func invalidWorkflowCall(format string, args ...any) error {
	return cserrors.New(cserrors.CSValidationFailed, fmt.Sprintf(format, args...))
}

// jsonValue refuses raw, the member name of a call, unless it is empty or
// one JSON value.
func jsonValue(name string, raw json.RawMessage) error {
	if len(raw) > 0 && !json.Valid(raw) {
		return invalidWorkflowCall("%s is not JSON", name)
	}
	return nil
}

// seconds reports whether s is a number of seconds a call may give: finite,
// and 0 or more.
func seconds(s float64) bool {
	return s >= 0 && !math.IsInf(s, 0) && !math.IsNaN(s)
}

// positiveSeconds reports whether s is a number of seconds above 0.
func positiveSeconds(s float64) bool {
	return seconds(s) && s > 0
}

// contains reports whether list holds s.
func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}
