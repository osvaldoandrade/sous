package workflow

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// signal() and cancel() of a child decide, so a handler that calls them fails
// its query, and adds no decision to those of the task it is answered with.
func TestAHandlerMayNotSignalOrCancelAChild(t *testing.T) {
	src := `export default async function() {
		const child = cs.workflow.executeChild("Child", null);
		cs.workflow.setQueryHandler("signal-child", () => child.signal("go", null));
		cs.workflow.setQueryHandler("cancel-child", () => child.cancel());
		await child;
	}`
	events := history(runStarted(`{}`), decisionStarted(), childInitiated("child-0", "Child"),
		childEvent(cadence.EventChildWorkflowExecutionStarted, 3), decisionStarted())
	queries := map[string]cadence.Query{"1": {Type: "signal-child"}, "2": {Type: "cancel-child"}}
	task := &cadence.DecisionTask{Domain: "orders", RunID: "run-1", History: events, Queries: queries}
	res, err := (&Executor{}).Execute(context.Background(), []byte(src), task)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{
		"1": `query "signal-child" failed: TypeError: signal: a query handler may not decide or wait`,
		"2": `query "cancel-child" failed: TypeError: cancel: a query handler may not decide or wait`,
	} {
		if got := res.QueryResults[id]; got.Error != want {
			t.Errorf("query %s answered %+v, want the error %q", id, got, want)
		}
	}
	if len(res.Decisions) != 0 {
		t.Fatalf("a handler decided %v", decisionTypes(res.Decisions))
	}
}

// __stack_trace names the calls to other runs the workflow waits for: a child
// and its start, with the child's type, a signal, with its name and the run
// it goes to, and a cancel request, with its run, whether a decision of the
// task or the history made them.
func TestTheStackTraceNamesTheCallsToOtherRuns(t *testing.T) {
	src := `export default async function() {
		const child = cs.workflow.executeChild("Payment", null);
		await child.started;
		await Promise.all([child, cs.workflow.signalExternal("other-wf", "", "nudge", null), cs.workflow.cancelExternal("stale-wf", "")]);
	}`
	stackTrace := cadence.Query{Type: "__stack_trace"}
	begun := []cadence.HistoryEvent{runStarted(`{}`), decisionStarted()}
	childStarted := append(append([]cadence.HistoryEvent{}, begun...), childInitiated("child-0", "Payment"),
		childEvent(cadence.EventChildWorkflowExecutionStarted, 3), decisionStarted())
	sent := append(append([]cadence.HistoryEvent{}, childStarted...),
		cadence.HistoryEvent{Type: cadence.EventSignalExternalWorkflowExecutionInitiated, Control: "signal-0", SignalName: "nudge", WorkflowID: "other-wf"},
		cadence.HistoryEvent{Type: cadence.EventRequestCancelExternalWorkflowExecutionInitiated, Control: "cancel-0", WorkflowID: "stale-wf"},
		decisionStarted())
	calls := "cancel request cancel-0 to stale-wf\nchild workflow child-0 (Payment)\nsignal signal-0 (nudge) to other-wf"
	for name, tc := range map[string]struct {
		events []cadence.HistoryEvent
		want   string
	}{
		"a child this task starts":           {begun, "child workflow child-0 (Payment)\nthe start of child workflow child-0 (Payment)"},
		"calls this task decides":            {childStarted, calls},
		"calls the history has made already": {sent, calls},
	} {
		t.Run(name, func(t *testing.T) {
			if got := answerOf(t, ask(t, src, stackTrace, tc.events...).QueryResult); got != tc.want {
				t.Fatalf("the stack trace is %q, want %q", got, tc.want)
			}
		})
	}
}
