package workflow

import (
	"context"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// A handler may ask whether someone asked to cancel the run, which neither
// decides nor waits, and sees the request the history has.
func TestAHandlerMayAskWhetherTheRunWasAskedToCancel(t *testing.T) {
	src := `export default async function() {
		cs.workflow.setQueryHandler("asked", () => cs.workflow.isCancelRequested());
		await cs.workflow.waitForSignal("never");
	}`
	asked := cadence.Query{Type: "asked"}
	if got := answerOf(t, ask(t, src, asked, started(`{}`), decisionStarted()).QueryResult); got != false {
		t.Fatalf("before any request the handler answered %v", got)
	}
	if got := answerOf(t, ask(t, src, asked, started(`{}`), decisionStarted(), cancelRequested("done", "ops"), decisionStarted()).QueryResult); got != true {
		t.Fatalf("after the request the handler answered %v", got)
	}
}

// The cancel() of a promise decides, so a handler that calls it fails its
// query, and adds no decision to those of the task it is answered with.
func TestAHandlerMayNotCancelATimerOrAnActivity(t *testing.T) {
	src := `export default async function() {
		const timer = cs.workflow.sleep(60000);
		const charged = cs.workflow.scheduleActivity("Charge", null);
		cs.workflow.setQueryHandler("stop-timer", () => timer.cancel());
		cs.workflow.setQueryHandler("stop-activity", () => charged.cancel());
		await Promise.all([timer, charged]);
	}`
	events := history(started(`{}`), decisionStarted(), timerEvent(cadence.EventTimerStarted, "timer-0"), scheduled("act-0", "Charge"), decisionStarted())
	queries := map[string]cadence.Query{"1": {Type: "stop-timer"}, "2": {Type: "stop-activity"}}
	task := &cadence.DecisionTask{RunID: "run-1", History: events, Queries: queries}
	res, err := (&Executor{}).Execute(context.Background(), []byte(src), task)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{
		"1": `query "stop-timer" failed: TypeError: cancel: a query handler may not decide or wait`,
		"2": `query "stop-activity" failed: TypeError: cancel: a query handler may not decide or wait`,
	} {
		if got := res.QueryResults[id]; got.Error != want {
			t.Errorf("query %s answered %+v, want the error %q", id, got, want)
		}
	}
	if len(res.Decisions) != 0 {
		t.Fatalf("a handler's cancel decided %v", decisionTypes(res.Decisions))
	}
}

// __stack_trace lists a wait for the request to cancel the run, until the
// request comes.
func TestTheStackTraceListsTheWaitForTheRequestToCancel(t *testing.T) {
	src := `export default async function() {
		await cs.workflow.cancelRequested();
		await cs.workflow.waitForSignal("after");
	}`
	stackTrace := cadence.Query{Type: "__stack_trace"}
	if got := answerOf(t, ask(t, src, stackTrace, started(`{}`), decisionStarted()).QueryResult); got != "the request to cancel the run" {
		t.Fatalf("before the request the stack trace is %q", got)
	}
	if got := answerOf(t, ask(t, src, stackTrace, started(`{}`), decisionStarted(), cancelRequested("done", "ops"), decisionStarted()).QueryResult); got != "signal after" {
		t.Fatalf("after the request the stack trace is %q", got)
	}
}
