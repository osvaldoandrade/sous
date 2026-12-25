package workflow

import (
	"reflect"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

func timerEvent(eventType cadence.EventType, id string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: eventType, TimerID: id}
}

func signaled(name, input string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionSignaled, SignalName: name, Payload: []byte(input)}
}

// decisionTypes are the types of decisions, in order.
func decisionTypes(decisions []cadence.Decision) []cadence.DecisionType {
	types := make([]cadence.DecisionType, 0, len(decisions))
	for _, d := range decisions {
		types = append(types, d.Type)
	}
	return types
}

// A timer canceled in the decision task that starts it is never started: its
// promise rejects at once with an Error that names it, and neither that task
// nor a replay of it decides anything for the timer.
func TestATimerCanceledWhereItStartsIsNotStarted(t *testing.T) {
	src := `export default async function() {
		const timer = cs.workflow.sleep(60000);
		timer.cancel();
		let caught;
		try { await timer } catch (e) { caught = [e.message, e.kind, e.timerId, e instanceof Error] }
		await cs.workflow.waitForSignal("go");
		return caught;
	}`
	if first := mustRun(t, src, started(`{}`), decisionStarted()); len(first) != 0 {
		t.Fatalf("the task that canceled the timer decided %+v", first)
	}
	done := mustRun(t, src, started(`{}`), decisionStarted(), signaled("go", ""), decisionStarted())
	want := []any{"timer timer-0 canceled", "canceled", "timer-0", true}
	if len(done) != 1 || !reflect.DeepEqual(completion(t, done), want) {
		t.Fatalf("the replay decided %+v, want the completion with %v", done, want)
	}
}

// longTimerFlow cancels a timer that a decision task before started, once a
// shorter one fired, and waits for a signal before it returns what the
// canceled timer did.
const longTimerFlow = `export default async function() {
	const long = cs.workflow.sleep(3600 * 1000);
	await cs.workflow.sleep(1000);
	long.cancel();
	long.cancel();
	let outcome = "fired";
	try { await long } catch (e) { outcome = e.kind + " " + e.timerId }
	await cs.workflow.waitForSignal("go");
	return outcome;
}`

// A timer the history started is canceled with one CancelTimer decision, and
// its promise rejects at once. The same history gives the same decisions, and
// a history that has what Cadence recorded for the cancel, TimerCanceled or
// CancelTimerFailed, gives no second one.
func TestATimerTheHistoryStartedIsCanceledOnce(t *testing.T) {
	first := mustRun(t, longTimerFlow, started(`{}`), decisionStarted())
	if got := decisionTypes(first); !reflect.DeepEqual(got, []cadence.DecisionType{cadence.DecisionStartTimer, cadence.DecisionStartTimer}) {
		t.Fatalf("the first task decided %v", got)
	}
	fired := []cadence.HistoryEvent{
		started(`{}`), decisionStarted(), timerEvent(cadence.EventTimerStarted, "timer-0"), timerEvent(cadence.EventTimerStarted, "timer-1"),
		timerEvent(cadence.EventTimerFired, "timer-1"), decisionStarted(),
	}
	canceling := mustRun(t, longTimerFlow, fired...)
	want := []cadence.Decision{{Type: cadence.DecisionCancelTimer, CancelTimer: &cadence.CancelTimerDecision{TimerID: "timer-0"}}}
	if !reflect.DeepEqual(canceling, want) {
		t.Fatalf("the task that canceled the timer decided %+v, want %+v", canceling, want)
	}
	if again := mustRun(t, longTimerFlow, fired...); !reflect.DeepEqual(again, canceling) {
		t.Fatalf("the same history decided %+v, then %+v", canceling, again)
	}
	for _, recorded := range []cadence.EventType{cadence.EventTimerCanceled, cadence.EventCancelTimerFailed} {
		events := append(append([]cadence.HistoryEvent{}, fired...), timerEvent(recorded, "timer-0"), signaled("go", ""), decisionStarted())
		done := mustRun(t, longTimerFlow, events...)
		if len(done) != 1 || completion(t, done) != "canceled timer-0" {
			t.Fatalf("with %s in the history the replay decided %+v", recorded, done)
		}
	}
}

// A cancel after the timer fired, at that point of the replay, does nothing:
// the promise keeps its value and nothing is decided for the timer. A timer
// that fires in the history after the point where the workflow canceled it
// stays canceled, and is canceled with a decision, which Cadence answers with
// CancelTimerFailed.
func TestACancelAfterTheTimerFiredDoesNothing(t *testing.T) {
	src := `export default async function() {
		const timer = cs.workflow.sleep(1000);
		await timer;
		timer.cancel();
		return "woke";
	}`
	woke := mustRun(t, src, started(`{}`), decisionStarted(), timerEvent(cadence.EventTimerStarted, "timer-0"),
		timerEvent(cadence.EventTimerFired, "timer-0"), decisionStarted())
	if len(woke) != 1 || completion(t, woke) != "woke" {
		t.Fatalf("decisions = %+v", woke)
	}
	late := mustRun(t, longTimerFlow, started(`{}`), decisionStarted(), timerEvent(cadence.EventTimerStarted, "timer-0"),
		timerEvent(cadence.EventTimerStarted, "timer-1"), timerEvent(cadence.EventTimerFired, "timer-1"), timerEvent(cadence.EventTimerFired, "timer-0"),
		signaled("go", ""), decisionStarted())
	if got := decisionTypes(late); !reflect.DeepEqual(got, []cadence.DecisionType{cadence.DecisionCancelTimer, cadence.DecisionCompleteWorkflowExecution}) ||
		completion(t, late) != "canceled timer-0" {
		t.Fatalf("a timer that fired after its cancel decided %+v", late)
	}
}

// A timer the workflow does not await rejects unseen when it is canceled,
// and the workflow goes on.
func TestACanceledTimerNobodyAwaitsIsNoFailure(t *testing.T) {
	decisions := mustRun(t, `export default async function() {
		cs.workflow.sleep(1000).cancel();
		const next = cs.workflow.sleep(2000);
		return "on";
	}`, started(`{}`), decisionStarted())
	if len(decisions) != 2 || decisions[0].Type != cadence.DecisionStartTimer || decisions[0].StartTimer.TimerID != "timer-1" ||
		decisions[0].StartTimer.StartToFire != 2*time.Second || completion(t, decisions) != "on" {
		t.Fatalf("decisions = %+v", decisions)
	}
}
