// Package cadence is what Sous knows of a Cadence workflow service: the tasks
// it hands out, the history of a workflow run, the decisions and answers a
// worker gives back, the port the poller and the invoker reach it through
// (Frontend), the port of the workflow API that the calls of functions use
// (Workflows), and the codecs of activity payloads. It does no I/O itself:
// the gRPC client of the Cadence frontend (internal/cadence/frontend)
// implements the ports.
package cadence

import "time"

// PollRequest says which task list a long poll takes a task from.
type PollRequest struct {
	Domain   string
	Tasklist string
	// Identity names the poller to Cadence. Empty means the identity of the
	// client.
	Identity string
}

// ActivityTask is an activity Cadence hands to a worker to run. The worker
// answers it, by its TaskToken, as completed, failed or canceled.
type ActivityTask struct {
	// TaskToken is opaque to Sous and identifies the task in every answer
	// and heartbeat. Any process may use it: the answer need not come from
	// the one that polled.
	TaskToken    []byte
	Domain       string
	Tasklist     string
	WorkflowID   string
	RunID        string
	WorkflowType string
	ActivityID   string
	ActivityType string
	// Attempt counts from 0, as Cadence does: 0 is the first attempt.
	Attempt int
	// Input is the payload the workflow scheduled the activity with.
	Input []byte
	// HeartbeatTimeout is how long Cadence waits between two heartbeats
	// before it times the activity out; zero when the workflow set none.
	HeartbeatTimeout time.Duration
	// Local says that Cadence did not hand the task out: it is a local
	// activity of a workflow, which the poller runs in the decision task
	// that asks for it. It has no TaskToken, and nobody answers it.
	Local bool
}

// DecisionTask is a decision Cadence asks a workflow worker to make: the
// history of the run so far, from which the worker replays the workflow and
// decides what comes next.
type DecisionTask struct {
	// TaskToken is opaque bytes from Cadence, returned verbatim with the
	// answer.
	TaskToken    []byte
	Domain       string
	WorkflowType string
	WorkflowID   string
	RunID        string
	// Attempt counts the attempts at this decision, from 0.
	Attempt int64
	// History is every event of the run, in order: the client reads all the
	// pages of a long history before it hands the task over.
	History []HistoryEvent
	// PreviousStartedEventID is the ID of the DecisionTaskStarted event of
	// the last decision that was completed; 0 when none was.
	PreviousStartedEventID int64
	// StartedEventID is the ID of the DecisionTaskStarted event of this
	// decision, the last event of History.
	StartedEventID int64
	// Query makes the task a query task: Cadence asks the workflow a
	// question and wants no decision. The worker replays the history,
	// answers with RespondQueryTaskCompleted and drops the decisions. nil
	// for a decision task.
	Query *Query
	// Queries are the queries Cadence attached to a decision task, by
	// their ID, so that they see every event before them: the worker
	// answers them with its decisions, in RespondDecisionTaskCompleted.
	Queries map[string]Query
}
