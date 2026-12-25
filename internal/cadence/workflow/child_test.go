package workflow

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

func childInitiated(id, workflowType string) cadence.HistoryEvent {
	return cadence.HistoryEvent{
		Type: cadence.EventStartChildWorkflowExecutionInitiated, Control: id,
		Domain: "orders", WorkflowID: "run-1-" + id, WorkflowType: workflowType,
	}
}

// childEvent is an event of the child that the Initiated event at initiated
// started, which Cadence gave the run ID child-run.
func childEvent(eventType cadence.EventType, initiated int64) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: eventType, InitiatedEventID: initiated, Domain: "orders", WorkflowID: "run-1-child-0", RunID: "child-run"}
}

const childFlow = `export default async function(input) {
	const child = cs.workflow.executeChild("Child", { n: input.n });
	const started = await child.started;
	return { started, result: await child };
}`

// The first decision of a workflow that starts a child starts it, in the
// run's domain, on its task list and with its timeouts, under a workflow ID
// made of the run ID and the child's name, with the parent close policy
// terminate.
func TestAChildStartsInTheRunsDomainWithItsTimeouts(t *testing.T) {
	decisions := decided(t, childFlow, runStarted(`{"n":2}`), decisionStarted())
	want := []cadence.Decision{{Type: cadence.DecisionStartChildWorkflowExecution, StartChildWorkflowExecution: &cadence.StartChildWorkflowDecision{
		Domain: "orders", WorkflowID: "run-1-child-0", WorkflowType: "Child", Tasklist: "flows", Input: []byte(`{"n":2}`),
		ExecutionStartToCloseTimeout: time.Hour, TaskStartToCloseTimeout: 10 * time.Second,
		ParentClosePolicy: cadence.ParentCloseTerminate, Control: "child-0",
	}}}
	if !reflect.DeepEqual(decisions, want) {
		t.Fatalf("decisions = %+v\nwant %+v", decisions[0].StartChildWorkflowExecution, want[0].StartChildWorkflowExecution)
	}
}

// The options of executeChild reach the decision.
func TestTheOptionsOfAChildReachItsDecision(t *testing.T) {
	decisions := decided(t, `export default function() {
		return cs.workflow.executeChild("Child", null, {
			workflowId: "order-7", domain: "orders", taskList: "children",
			executionStartToCloseTimeoutSeconds: 60, taskStartToCloseTimeoutSeconds: 5,
			parentClosePolicy: "abandon", workflowIdReusePolicy: "rejectDuplicate",
			retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 3, nonRetriableErrorReasons: ["bad"] },
			cronSchedule: "*/5 * * * *",
		});
	}`, runStarted(`{}`), decisionStarted())
	want := &cadence.StartChildWorkflowDecision{
		Domain: "orders", WorkflowID: "order-7", WorkflowType: "Child", Tasklist: "children",
		ExecutionStartToCloseTimeout: time.Minute, TaskStartToCloseTimeout: 5 * time.Second,
		ParentClosePolicy: cadence.ParentCloseAbandon, WorkflowIDReusePolicy: cadence.WorkflowIDReuseRejectDuplicate,
		RetryPolicy:  &cadence.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumAttempts: 3, NonRetriableErrorReasons: []string{"bad"}},
		CronSchedule: "*/5 * * * *", Control: "child-0",
	}
	if len(decisions) != 1 || !reflect.DeepEqual(decisions[0].StartChildWorkflowExecution, want) {
		t.Fatalf("decisions = %+v\nwant %+v", decisions, want)
	}
	for name, policy := range map[string]cadence.ParentClosePolicy{
		"terminate": cadence.ParentCloseTerminate, "requestCancel": cadence.ParentCloseRequestCancel, "abandon": cadence.ParentCloseAbandon,
	} {
		d := decided(t, `export default function() { return cs.workflow.executeChild("Child", null, { parentClosePolicy: "`+name+`" }) }`, runStarted(`{}`), decisionStarted())
		if got := d[0].StartChildWorkflowExecution.ParentClosePolicy; got != policy {
			t.Errorf("parentClosePolicy %s = %q, want %q", name, got, policy)
		}
	}
	for name, policy := range map[string]cadence.WorkflowIDReusePolicy{
		"allowDuplicateFailedOnly": cadence.WorkflowIDReuseAllowDuplicateFailedOnly, "allowDuplicate": cadence.WorkflowIDReuseAllowDuplicate,
		"rejectDuplicate": cadence.WorkflowIDReuseRejectDuplicate, "terminateIfRunning": cadence.WorkflowIDReuseTerminateIfRunning,
	} {
		d := decided(t, `export default function() { return cs.workflow.executeChild("Child", null, { workflowIdReusePolicy: "`+name+`" }) }`, runStarted(`{}`), decisionStarted())
		if got := d[0].StartChildWorkflowExecution.WorkflowIDReusePolicy; got != policy {
			t.Errorf("workflowIdReusePolicy %s = %q, want %q", name, got, policy)
		}
	}
}

// The start of a child and its result reach the workflow as the history has
// them, and a replay decides nothing it decided before.
func TestTheStartAndTheResultOfAChildReachTheWorkflow(t *testing.T) {
	initiated := []cadence.HistoryEvent{runStarted(`{"n":1}`), decisionStarted(), childInitiated("child-0", "Child")}
	if waiting := decided(t, childFlow, initiated...); len(waiting) != 0 {
		t.Fatalf("a child started already was decided again: %+v", waiting)
	}
	childStarted := append(append([]cadence.HistoryEvent{}, initiated...), childEvent(cadence.EventChildWorkflowExecutionStarted, 3), decisionStarted())
	if waiting := decided(t, childFlow, childStarted...); len(waiting) != 0 {
		t.Fatalf("a workflow waiting for its child decided %+v", waiting)
	}
	done := childEvent(cadence.EventChildWorkflowExecutionCompleted, 3)
	done.Payload = []byte(`{"doubled":2}`)
	completed := append(append([]cadence.HistoryEvent{}, childStarted...), done, decisionStarted())
	want := map[string]any{"started": map[string]any{"workflowId": "run-1-child-0", "runId": "child-run"}, "result": map[string]any{"doubled": float64(2)}}
	if got := completion(t, decided(t, childFlow, completed...)); !reflect.DeepEqual(got, want) {
		t.Fatalf("completed with %v, want %v", got, want)
	}
}

// A child that does not complete rejects its promise with an Error that
// names it and says how it ended; one that could not start rejects its start
// too. Uncaught, the rejection fails the decision task.
func TestAChildThatDoesNotCompleteRejects(t *testing.T) {
	const caught = `export default async function() {
		const child = cs.workflow.executeChild("Child", null);
		const started = await child.started.then(() => "started", (e) => e.kind);
		try {
			await child;
		} catch (e) {
			return { started, message: e.message, workflowId: e.workflowId, runId: e.runId, workflowType: e.workflowType,
				kind: e.kind, reason: e.reason, details: e.details === undefined ? null : e.details };
		}
	}`
	for _, tc := range []struct {
		name  string
		end   cadence.HistoryEvent
		start bool
		want  map[string]any
	}{
		{
			"could not start",
			cadence.HistoryEvent{Type: cadence.EventStartChildWorkflowExecutionFailed, InitiatedEventID: 3, Reason: "WORKFLOW_ALREADY_RUNNING"},
			false,
			map[string]any{"started": "startFailed", "message": "child workflow run-1-child-0 startFailed: WORKFLOW_ALREADY_RUNNING", "runId": "", "kind": "startFailed", "reason": "WORKFLOW_ALREADY_RUNNING", "details": nil},
		},
		{
			"failed",
			cadence.HistoryEvent{Type: cadence.EventChildWorkflowExecutionFailed, InitiatedEventID: 3, RunID: "child-run", Reason: "out of stock", Payload: []byte(`{"sku":"x"}`)},
			true,
			map[string]any{"started": "started", "message": "child workflow run-1-child-0 failed: out of stock", "runId": "child-run", "kind": "failed", "reason": "out of stock", "details": map[string]any{"sku": "x"}},
		},
		{
			"canceled",
			cadence.HistoryEvent{Type: cadence.EventChildWorkflowExecutionCanceled, InitiatedEventID: 3, RunID: "child-run", Payload: []byte(`"asked"`)},
			true,
			map[string]any{"started": "started", "message": "child workflow run-1-child-0 canceled: canceled", "runId": "child-run", "kind": "canceled", "reason": "canceled", "details": "asked"},
		},
		{
			"timed out",
			cadence.HistoryEvent{Type: cadence.EventChildWorkflowExecutionTimedOut, InitiatedEventID: 3, RunID: "child-run", Reason: "START_TO_CLOSE"},
			true,
			map[string]any{"started": "started", "message": "child workflow run-1-child-0 timedOut: START_TO_CLOSE", "runId": "child-run", "kind": "timedOut", "reason": "START_TO_CLOSE", "details": nil},
		},
		{
			"terminated",
			cadence.HistoryEvent{Type: cadence.EventChildWorkflowExecutionTerminated, InitiatedEventID: 3, RunID: "child-run"},
			true,
			map[string]any{"started": "started", "message": "child workflow run-1-child-0 terminated: terminated", "runId": "child-run", "kind": "terminated", "reason": "terminated", "details": nil},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted(), childInitiated("child-0", "Child")}
			if tc.start {
				events = append(events, childEvent(cadence.EventChildWorkflowExecutionStarted, 3))
			}
			events = append(events, tc.end, decisionStarted())
			tc.want["workflowId"], tc.want["workflowType"] = "run-1-child-0", "Child"
			if got := completion(t, decided(t, caught, events...)); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("completed with %v\nwant %v", got, tc.want)
			}
			if _, err := inDomain(t, &Executor{}, childFlow, events...); err == nil || !strings.Contains(err.Error(), tc.want["message"].(string)) {
				t.Fatalf("uncaught: %v, want the decision task to fail with %q", err, tc.want["message"])
			}
		})
	}
}

// A history that has another workflow type at a child's name contradicts
// the code.
func TestAChildOfAnotherTypeIsNondeterministic(t *testing.T) {
	_, err := inDomain(t, &Executor{}, childFlow, runStarted(`{}`), decisionStarted(), childInitiated("child-0", "Other"), decisionStarted())
	if err == nil || !strings.Contains(err.Error(), `nondeterministic child workflow at child-0: history had "Other", code requested "Child"`) {
		t.Fatalf("a contradicting history = %v", err)
	}
}

// The signal and the cancel request of a child go once it started, to it
// alone, and their promises resolve once Cadence delivered them.
func TestTheSignalAndTheCancelOfAChildWaitForItsStart(t *testing.T) {
	src := `export default async function() {
		const child = cs.workflow.executeChild("Child", null);
		await child.signal("go", { by: "parent" });
		await child.cancel();
		return "sent";
	}`
	events := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted()}
	if first := decided(t, src, events...); len(first) != 1 || first[0].Type != cadence.DecisionStartChildWorkflowExecution {
		t.Fatalf("before the child started: %+v", first)
	}
	events = append(events, childInitiated("child-0", "Child"), decisionStarted())
	if waiting := decided(t, src, events...); len(waiting) != 0 {
		t.Fatalf("a child not yet started was signaled: %+v", waiting)
	}
	events = append(events, childEvent(cadence.EventChildWorkflowExecutionStarted, 3), decisionStarted())
	signal := decided(t, src, events...)
	wantSignal := &cadence.SignalExternalWorkflowDecision{
		Domain: "orders", WorkflowID: "run-1-child-0", SignalName: "go", Input: []byte(`{"by":"parent"}`), ChildWorkflowOnly: true, Control: "signal-0",
	}
	if len(signal) != 1 || !reflect.DeepEqual(signal[0].SignalExternalWorkflowExecution, wantSignal) {
		t.Fatalf("once the child started: %+v", signal)
	}
	events = append(events,
		cadence.HistoryEvent{Type: cadence.EventSignalExternalWorkflowExecutionInitiated, Control: "signal-0", SignalName: "go", Domain: "orders", WorkflowID: "run-1-child-0"},
		cadence.HistoryEvent{Type: cadence.EventExternalWorkflowExecutionSignaled, InitiatedEventID: 7, Control: "signal-0"},
		decisionStarted())
	cancel := decided(t, src, events...)
	wantCancel := &cadence.RequestCancelExternalWorkflowDecision{Domain: "orders", WorkflowID: "run-1-child-0", ChildWorkflowOnly: true, Control: "cancel-0"}
	if len(cancel) != 1 || !reflect.DeepEqual(cancel[0].RequestCancelExternalWorkflowExecution, wantCancel) {
		t.Fatalf("once the signal went: %+v", cancel)
	}
	events = append(events,
		cadence.HistoryEvent{Type: cadence.EventRequestCancelExternalWorkflowExecutionInitiated, Control: "cancel-0", Domain: "orders", WorkflowID: "run-1-child-0"},
		cadence.HistoryEvent{Type: cadence.EventExternalWorkflowExecutionCancelRequested, InitiatedEventID: 10},
		decisionStarted())
	if got := completion(t, decided(t, src, events...)); got != "sent" {
		t.Fatalf("completed with %v", got)
	}
}

// A child that could not start rejects its signal as it rejects its start,
// and sends none.
func TestAChildThatCouldNotStartIsNotSignaled(t *testing.T) {
	src := `export default async function() {
		const child = cs.workflow.executeChild("Child", null);
		try { await child.signal("go") } catch (e) { return e.kind }
	}`
	decisions := decided(t, src, runStarted(`{}`), decisionStarted(), childInitiated("child-0", "Child"),
		cadence.HistoryEvent{Type: cadence.EventStartChildWorkflowExecutionFailed, InitiatedEventID: 3, Reason: "WORKFLOW_ALREADY_RUNNING"}, decisionStarted())
	if len(decisions) != 1 || completion(t, decisions) != "startFailed" {
		t.Fatalf("decisions = %+v", decisions)
	}
}
