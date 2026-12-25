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

func activityEvent(eventType cadence.EventType, id string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: eventType, ActivityID: id}
}

// An activity canceled in the decision task that schedules it is never
// scheduled: its promise rejects at once with the Error of a canceled
// activity, whether or not the workflow waits for the cancellation, and no
// decision is made for it.
func TestAnActivityCanceledWhereItIsScheduledIsNotScheduled(t *testing.T) {
	for _, wait := range []string{"false", "true"} {
		src := `export default async function() {
			const act = cs.workflow.scheduleActivity("Charge", { n: 1 }, { waitForCancellation: ` + wait + ` });
			act.cancel();
			try { await act } catch (e) { return [e.message, e.kind, e.reason, e.activityId, e.activityType] }
		}`
		decisions := mustRun(t, src, started(`{}`), decisionStarted())
		want := []any{"activity act-0 canceled: canceled", "canceled", "canceled", "act-0", "Charge"}
		if len(decisions) != 1 || !reflect.DeepEqual(completion(t, decisions), want) {
			t.Fatalf("waitForCancellation %s: decisions = %+v, want the completion with %v", wait, decisions, want)
		}
	}
}

// giveUpFlow cancels its activity once the signal give-up comes, and returns
// how the activity's promise settled once the signal finish comes.
const giveUpFlow = `export default async function(input) {
	const act = cs.workflow.scheduleActivity("Long", null, { waitForCancellation: input.wait });
	await cs.workflow.waitForSignal("give-up");
	act.cancel();
	act.cancel();
	let outcome;
	try { outcome = { completed: await act } } catch (e) { outcome = { kind: e.kind, details: e.details } }
	await cs.workflow.waitForSignal("finish");
	return outcome;
}`

// An activity the history scheduled is asked to cancel with one
// RequestCancelActivityTask decision, also when it ends in the history after
// the point where the workflow canceled it, and its promise rejects at once:
// how the activity ends after that reaches nobody. The same history gives
// the same decisions, and a history that has what Cadence recorded for the
// request, ActivityTaskCancelRequested or RequestCancelActivityTaskFailed,
// gives no second one.
func TestAnActivityTheHistoryScheduledIsAskedToCancelOnce(t *testing.T) {
	asked := []cadence.HistoryEvent{started(`{"wait":false}`), decisionStarted(), scheduled("act-0", "Long"), signaled("give-up", "")}
	late := append(append([]cadence.HistoryEvent{}, asked...), completed(3, `"done anyway"`))
	want := []cadence.Decision{{Type: cadence.DecisionRequestCancelActivityTask, RequestCancelActivityTask: &cadence.RequestCancelActivityTaskDecision{ActivityID: "act-0"}}}
	for name, events := range map[string][]cadence.HistoryEvent{"running": asked, "ended after the cancel": late} {
		events = append(append([]cadence.HistoryEvent{}, events...), decisionStarted())
		first := mustRun(t, giveUpFlow, events...)
		if !reflect.DeepEqual(first, want) {
			t.Fatalf("%s: the task that canceled the activity decided %+v, want %+v", name, first, want)
		}
		if again := mustRun(t, giveUpFlow, events...); !reflect.DeepEqual(again, first) {
			t.Fatalf("%s: the same history decided %+v, then %+v", name, first, again)
		}
	}
	requested := activityEvent(cadence.EventActivityTaskCancelRequested, "act-0")
	for name, events := range map[string][]cadence.HistoryEvent{
		"canceled":  append(append([]cadence.HistoryEvent{}, asked...), decisionStarted(), requested, cadence.HistoryEvent{Type: cadence.EventActivityTaskCanceled, ScheduledEventID: 3}),
		"completed": append(append([]cadence.HistoryEvent{}, asked...), decisionStarted(), requested, completed(3, `"done anyway"`)),
		"refused":   append(append([]cadence.HistoryEvent{}, late...), decisionStarted(), requested, activityEvent(cadence.EventRequestCancelActivityTaskFailed, "act-0")),
	} {
		events = append(events, signaled("finish", ""), decisionStarted())
		done := mustRun(t, giveUpFlow, events...)
		if want := map[string]any{"kind": "canceled", "details": nil}; len(done) != 1 || !reflect.DeepEqual(completion(t, done), want) {
			t.Fatalf("%s: the replay decided %+v, want the completion with %v", name, done, want)
		}
	}
}

// An activity the workflow cancels and waits for (waitForCancellation) is
// asked to cancel, and its promise settles by how the activity ends after
// the request: canceled, completed, failed or timed out.
func TestAnActivityTheWorkflowWaitsForSettlesByItsEnd(t *testing.T) {
	asked := []cadence.HistoryEvent{started(`{"wait":true}`), decisionStarted(), scheduled("act-0", "Long"), signaled("give-up", ""), decisionStarted()}
	if got := mustRun(t, giveUpFlow, asked...); !reflect.DeepEqual(decisionTypes(got), []cadence.DecisionType{cadence.DecisionRequestCancelActivityTask}) {
		t.Fatalf("the task that canceled the activity decided %+v", got)
	}
	requested := activityEvent(cadence.EventActivityTaskCancelRequested, "act-0")
	waiting := append(append([]cadence.HistoryEvent{}, asked...), requested, signaled("finish", ""), decisionStarted())
	if got := mustRun(t, giveUpFlow, waiting...); len(got) != 0 {
		t.Fatalf("a workflow that waits for the end of its canceled activity decided %+v", got)
	}
	for _, tc := range []struct {
		end  cadence.HistoryEvent
		want map[string]any
	}{
		{
			cadence.HistoryEvent{Type: cadence.EventActivityTaskCanceled, ScheduledEventID: 3, Payload: []byte("ACTIVITY_ID_NOT_STARTED")},
			map[string]any{"kind": "canceled", "details": "ACTIVITY_ID_NOT_STARTED"},
		},
		{completed(3, `"done anyway"`), map[string]any{"completed": "done anyway"}},
		{
			cadence.HistoryEvent{Type: cadence.EventActivityTaskFailed, ScheduledEventID: 3, Reason: "error", Payload: []byte(`{"message":"boom"}`)},
			map[string]any{"kind": "failed", "details": map[string]any{"message": "boom"}},
		},
		{cadence.HistoryEvent{Type: cadence.EventActivityTaskTimedOut, ScheduledEventID: 3, Reason: "HEARTBEAT"}, map[string]any{"kind": "timedOut", "details": nil}},
	} {
		events := append(append([]cadence.HistoryEvent{}, asked...), requested, tc.end, signaled("finish", ""), decisionStarted())
		done := mustRun(t, giveUpFlow, events...)
		if len(done) != 1 || !reflect.DeepEqual(completion(t, done), tc.want) {
			t.Fatalf("after %s the workflow decided %+v, want the completion with %v", tc.end.Type, done, tc.want)
		}
	}
}

// A cancel after the activity ended, at that point of the replay, does
// nothing: the promise keeps its result and nothing is decided.
func TestACancelAfterTheActivityEndedDoesNothing(t *testing.T) {
	done := mustRun(t, `export default async function() {
		const act = cs.workflow.scheduleActivity("A", null);
		const result = await act;
		act.cancel();
		return result;
	}`, started(`{}`), decisionStarted(), scheduled("act-0", "A"), completed(3, `"r"`), decisionStarted())
	if len(done) != 1 || completion(t, done) != "r" {
		t.Fatalf("decisions = %+v", done)
	}
}

func cancelRequested(cause, identity string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionCancelRequested, Cause: cause, Identity: identity}
}

// The request to cancel the run reaches the workflow at its point of the
// replay: cancelRequested resolves with why and who asked, and
// isCancelRequested says false before that point, though the history has the
// request at its end, and true after it.
func TestTheRequestToCancelTheRunReachesTheWorkflowInItsPlace(t *testing.T) {
	src := `export default async function() {
		const before = cs.workflow.isCancelRequested();
		await cs.workflow.sleep(1000);
		const afterTimer = cs.workflow.isCancelRequested();
		const request = await cs.workflow.cancelRequested();
		return [before, afterTimer, request.cause, request.identity, cs.workflow.isCancelRequested()];
	}`
	fired := []cadence.HistoryEvent{
		started(`{}`), decisionStarted(), timerEvent(cadence.EventTimerStarted, "timer-0"), timerEvent(cadence.EventTimerFired, "timer-0"), decisionStarted(),
	}
	if waiting := mustRun(t, src, fired...); len(waiting) != 0 {
		t.Fatalf("a workflow that waits for the request decided %+v", waiting)
	}
	asked := append(append([]cadence.HistoryEvent{}, fired...), cancelRequested("the order was withdrawn", "ops@console"), decisionStarted())
	want := []any{false, false, "the order was withdrawn", "ops@console", true}
	done := mustRun(t, src, asked...)
	if len(done) != 1 || !reflect.DeepEqual(completion(t, done), want) {
		t.Fatalf("decisions = %+v, want the completion with %v", done, want)
	}
	if again := mustRun(t, src, asked...); !reflect.DeepEqual(again, done) {
		t.Fatalf("the same history decided %+v, then %+v", done, again)
	}
}

// A request that came before the workflow asked resolves every wait for it
// at once.
func TestARequestToCancelBeforeTheWaitResolvesIt(t *testing.T) {
	done := mustRun(t, `export default async function() {
		const [a, b] = await Promise.all([cs.workflow.cancelRequested(), cs.workflow.cancelRequested()]);
		return [a.cause, b.identity, cs.workflow.isCancelRequested()];
	}`, started(`{}`), cancelRequested("stop", "ops"), decisionStarted())
	if want := []any{"stop", "ops", true}; len(done) != 1 || !reflect.DeepEqual(completion(t, done), want) {
		t.Fatalf("decisions = %+v, want the completion with %v", done, want)
	}
}

// canceled closes the run as canceled, with its details as JSON, after the
// decisions made before it, whether or not someone asked to cancel the run,
// as Cadence does. A catch that swallows it swallows the cancellation.
func TestCanceledClosesTheRunAsCanceled(t *testing.T) {
	cleanup := mustRun(t, `export default async function() {
		const timer = cs.workflow.sleep(60000);
		const request = await cs.workflow.cancelRequested();
		timer.cancel();
		cs.workflow.canceled({ cause: request.cause, cleaned: true });
	}`, started(`{}`), decisionStarted(), timerEvent(cadence.EventTimerStarted, "timer-0"), cancelRequested("stop", "ops"), decisionStarted())
	want := []cadence.Decision{
		{Type: cadence.DecisionCancelTimer, CancelTimer: &cadence.CancelTimerDecision{TimerID: "timer-0"}},
		{Type: cadence.DecisionCancelWorkflowExecution, CancelWorkflowExecution: &cadence.CancelWorkflowDecision{Details: []byte(`{"cause":"stop","cleaned":true}`)}},
	}
	if !reflect.DeepEqual(cleanup, want) {
		t.Fatalf("decisions = %+v, want %+v", cleanup, want)
	}
	for src, details := range map[string]string{
		`export default function() { cs.workflow.canceled() }`:                    "",
		`export default async function() { cs.workflow.canceled("unasked") }`:     `"unasked"`,
		`export default async function() { await null; cs.workflow.canceled(7) }`: "7",
	} {
		decisions := mustRun(t, src, started(`{}`), decisionStarted())
		if len(decisions) != 1 || decisions[0].Type != cadence.DecisionCancelWorkflowExecution || string(decisions[0].CancelWorkflowExecution.Details) != details {
			t.Fatalf("%s: decisions = %+v, want the cancellation with %q", src, decisions, details)
		}
	}
	swallowed := mustRun(t, `export default function() {
		try { cs.workflow.canceled({}) } catch (e) { return [e.message, e instanceof Error] }
	}`, started(`{}`), decisionStarted())
	if want := []any{"workflow canceled", true}; len(swallowed) != 1 || !reflect.DeepEqual(completion(t, swallowed), want) {
		t.Fatalf("a caught cancellation decided %+v", swallowed)
	}
}
