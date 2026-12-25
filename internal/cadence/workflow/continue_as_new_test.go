package workflow

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

const loopFlow = `export default async function(input) {
	if (input.n < 3) cs.workflow.continueAsNew({ n: input.n + 1 });
	return input.n;
}`

// continueAsNew closes the run with a new run of the same workflow type, on
// the task list and with the timeouts the run started with, and the input
// it gives; the last run completes.
func TestContinueAsNewStartsTheRunAgain(t *testing.T) {
	decisions := decided(t, loopFlow, runStarted(`{"n":1}`), decisionStarted())
	want := []cadence.Decision{{Type: cadence.DecisionContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecution: &cadence.ContinueAsNewWorkflowDecision{
		WorkflowType: "Flow", Tasklist: "flows", Input: []byte(`{"n":2}`), ExecutionStartToCloseTimeout: time.Hour, TaskStartToCloseTimeout: 10 * time.Second,
	}}}
	if !reflect.DeepEqual(decisions, want) {
		t.Fatalf("decisions = %+v", decisions)
	}
	if got := completion(t, decided(t, loopFlow, runStarted(`{"n":3}`), decisionStarted())); got != float64(3) {
		t.Fatalf("the last run completed with %v", got)
	}
}

// The options of continueAsNew name another workflow type, task list or
// timeouts for the new run.
func TestTheOptionsOfContinueAsNewReachItsDecision(t *testing.T) {
	decisions := decided(t, `export default function() {
		cs.workflow.continueAsNew(null, { workflowType: "Next", taskList: "elsewhere", executionStartToCloseTimeoutSeconds: 60, taskStartToCloseTimeoutSeconds: 5 });
	}`, runStarted(`{}`), decisionStarted())
	want := &cadence.ContinueAsNewWorkflowDecision{WorkflowType: "Next", Tasklist: "elsewhere", ExecutionStartToCloseTimeout: time.Minute, TaskStartToCloseTimeout: 5 * time.Second}
	if len(decisions) != 1 || !reflect.DeepEqual(decisions[0].ContinueAsNewWorkflowExecution, want) {
		t.Fatalf("decisions = %+v", decisions)
	}
}

// The run continues as new only when the function ends with what
// continueAsNew threw: after the decisions made before, also once it
// awaited; not when it caught it; and not for an Error of its own with the
// same message.
func TestTheRunContinuesWhenTheFunctionEndsWithContinueAsNew(t *testing.T) {
	after := decided(t, `export default async function() {
		cs.workflow.sideEffect(() => 1);
		await cs.workflow.sleep(1000);
		cs.workflow.continueAsNew({ round: 2 });
	}`, runStarted(`{}`), decisionStarted(), cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: "SideEffect", Payload: []byte(`{"id":0,"value":1}`)},
		cadence.HistoryEvent{Type: cadence.EventTimerStarted, TimerID: "timer-0"}, cadence.HistoryEvent{Type: cadence.EventTimerFired, TimerID: "timer-0"}, decisionStarted())
	if len(after) != 1 || after[0].Type != cadence.DecisionContinueAsNewWorkflowExecution || string(after[0].ContinueAsNewWorkflowExecution.Input) != `{"round":2}` {
		t.Fatalf("after a timer: %+v", after)
	}
	first := decided(t, `export default function() { cs.workflow.sideEffect(() => 1); cs.workflow.continueAsNew() }`, runStarted(`{}`), decisionStarted())
	if len(first) != 2 || first[0].Type != cadence.DecisionRecordMarker || first[1].Type != cadence.DecisionContinueAsNewWorkflowExecution {
		t.Fatalf("after a side effect: %+v", first)
	}
	caught := decided(t, `export default function() { try { cs.workflow.continueAsNew() } catch (e) { return e.message } }`, runStarted(`{}`), decisionStarted())
	if got := completion(t, caught); got != "the run continues as new" {
		t.Fatalf("a caught continuation completed with %v", got)
	}
	_, err := inDomain(t, &Executor{}, `export default function() { throw new Error("the run continues as new") }`, runStarted(`{}`), decisionStarted())
	if err == nil || !strings.Contains(err.Error(), "handler error") {
		t.Fatalf("an Error of the workflow's own = %v, want the decision task to fail", err)
	}
}
