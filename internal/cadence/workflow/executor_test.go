package workflow

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// at is a time of the history of a test, seconds after a fixed start.
func at(s int) time.Time { return time.Unix(1_800_000_000+int64(s), 0) }

// history builds the history of a run from its events, numbering them from 1
// and timing them a second apart.
func history(events ...cadence.HistoryEvent) []cadence.HistoryEvent {
	for i := range events {
		events[i].ID = int64(i + 1)
		if events[i].Time.IsZero() {
			events[i].Time = at(i)
		}
	}
	return events
}

func started(input string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionStarted, Payload: []byte(input)}
}

func decisionStarted() cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventDecisionTaskStarted}
}

func scheduled(id, activityType string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventActivityTaskScheduled, ActivityID: id, ActivityType: activityType}
}

func completed(scheduledID int64, result string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventActivityTaskCompleted, ScheduledEventID: scheduledID, Payload: []byte(result)}
}

func run(t *testing.T, src string, events ...cadence.HistoryEvent) (Result, error) {
	t.Helper()
	task := &cadence.DecisionTask{WorkflowType: "Flow", WorkflowID: "wf-1", RunID: "run-1", History: history(events...)}
	return (&Executor{}).Execute(context.Background(), []byte(src), task)
}

func mustRun(t *testing.T, src string, events ...cadence.HistoryEvent) []cadence.Decision {
	t.Helper()
	got, err := run(t, src, events...)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	return got.Decisions
}

// completion is the value a run completed with, or fails the test.
func completion(t *testing.T, decisions []cadence.Decision) any {
	t.Helper()
	last := decisions[len(decisions)-1]
	if last.Type != cadence.DecisionCompleteWorkflowExecution {
		t.Fatalf("the last decision is %q, want the completion: %+v", last.Type, decisions)
	}
	var v any
	if err := json.Unmarshal(last.CompleteWorkflowExecution.Result, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

const echoFlow = `export default async function(input, ctx) {
	const r = await cs.workflow.scheduleActivity("EchoActivity", { msg: input.msg });
	return { echoed: r };
}`

// The first decision of a run schedules the activity the function awaits,
// with its input as JSON, and nothing else.
func TestTheFirstDecisionSchedulesTheActivity(t *testing.T) {
	decisions := mustRun(t, echoFlow, started(`{"msg":"hi"}`), decisionStarted())
	if len(decisions) != 1 || decisions[0].Type != cadence.DecisionScheduleActivityTask {
		t.Fatalf("decisions = %+v", decisions)
	}
	d := decisions[0].ScheduleActivityTask
	if d.ActivityID != "act-0" || d.ActivityType != "EchoActivity" || string(d.Input) != `{"msg":"hi"}` {
		t.Fatalf("schedule = %+v", d)
	}
	if d.ScheduleToStartTimeout != defaultActivityTimeout || d.StartToCloseTimeout != defaultActivityTimeout {
		t.Fatalf("an activity without timeouts got %v and %v", d.ScheduleToStartTimeout, d.StartToCloseTimeout)
	}
}

// Once the history has the activity's result, the function gets it and the
// run completes with what the function returned.
func TestTheResultOfAnActivityReachesTheWorkflow(t *testing.T) {
	decisions := mustRun(t, echoFlow,
		started(`{"msg":"hi"}`), decisionStarted(), scheduled("act-0", "EchoActivity"), completed(3, `"hello back"`), decisionStarted())
	if len(decisions) != 1 {
		t.Fatalf("decisions = %+v", decisions)
	}
	if got := completion(t, decisions); !reflect.DeepEqual(got, map[string]any{"echoed": "hello back"}) {
		t.Fatalf("completed with %v", got)
	}
	// An activity scheduled but not ended keeps the workflow waiting.
	if waiting := mustRun(t, echoFlow, started(`{}`), decisionStarted(), scheduled("act-0", "EchoActivity")); len(waiting) != 0 {
		t.Fatalf("a workflow that waits decided %+v", waiting)
	}
}

// An activity that failed rejects its promise: uncaught, the decision task
// fails; caught, the workflow goes on.
func TestAFailedActivityRejects(t *testing.T) {
	failed := cadence.HistoryEvent{Type: cadence.EventActivityTaskFailed, ScheduledEventID: 3, Reason: "error", Payload: []byte(`{"message":"boom"}`)}
	_, err := run(t, echoFlow, started(`{}`), decisionStarted(), scheduled("act-0", "EchoActivity"), failed, decisionStarted())
	if err == nil || !strings.Contains(err.Error(), "activity act-0 failed: error") {
		t.Fatalf("an uncaught failure = %v", err)
	}
	caught := mustRun(t, `export default async function() {
		try {
			await cs.workflow.scheduleActivity("EchoActivity", null);
		} catch (e) {
			return { kind: e.kind, reason: e.reason, message: e.details.message, type: e.activityType };
		}
	}`, started(`{}`), decisionStarted(), scheduled("act-0", "EchoActivity"), failed, decisionStarted())
	want := map[string]any{"kind": "failed", "reason": "error", "message": "boom", "type": "EchoActivity"}
	if got := completion(t, caught); !reflect.DeepEqual(got, want) {
		t.Fatalf("the caught failure = %v, want %v", got, want)
	}
	timedOut := cadence.HistoryEvent{Type: cadence.EventActivityTaskTimedOut, ScheduledEventID: 3, Reason: "HEARTBEAT"}
	if _, err := run(t, echoFlow, started(`{}`), decisionStarted(), scheduled("act-0", "EchoActivity"), timedOut); err == nil || !strings.Contains(err.Error(), "timedOut: HEARTBEAT") {
		t.Fatalf("a timed-out activity = %v", err)
	}
}

// A workflow that waits for an activity it catches the failure of does not
// end because the activity is pending: a pending activity is no failure.
func TestAPendingActivityIsNotCaught(t *testing.T) {
	decisions := mustRun(t, `export default async function() {
		try { await cs.workflow.scheduleActivity("A", null) } catch (e) { return "fallback" }
		return "done";
	}`, started(`{}`), decisionStarted())
	if len(decisions) != 1 || decisions[0].Type != cadence.DecisionScheduleActivityTask {
		t.Fatalf("decisions = %+v", decisions)
	}
}

// Activities started together are scheduled in one decision task, and the
// workflow goes on once both ended, in whatever order.
func TestActivitiesRunTogether(t *testing.T) {
	src := `export default async function() {
		const [a, b] = await Promise.all([
			cs.workflow.scheduleActivity("A", 1, { taskList: "acts", startToCloseTimeoutSeconds: 30, heartbeatTimeoutSeconds: 5,
				retryPolicy: { initialIntervalSeconds: 1, backoffCoefficient: 2, maximumAttempts: 3 } }),
			cs.workflow.scheduleActivity("B", 2),
		]);
		return a + b;
	}`
	first := mustRun(t, src, started(`{}`), decisionStarted())
	if len(first) != 2 || first[0].ScheduleActivityTask.ActivityID != "act-0" || first[1].ScheduleActivityTask.ActivityID != "act-1" {
		t.Fatalf("decisions = %+v", first)
	}
	a := first[0].ScheduleActivityTask
	if a.Tasklist != "acts" || a.StartToCloseTimeout != 30*time.Second || a.HeartbeatTimeout != 5*time.Second || a.ScheduleToStartTimeout != defaultActivityTimeout ||
		a.RetryPolicy == nil || a.RetryPolicy.MaximumAttempts != 3 || a.RetryPolicy.InitialInterval != time.Second || a.RetryPolicy.BackoffCoefficient != 2 {
		t.Fatalf("the options of A = %+v", a)
	}
	done := mustRun(t, src, started(`{}`), decisionStarted(), scheduled("act-0", "A"), scheduled("act-1", "B"),
		completed(4, "20"), decisionStarted(), completed(3, "10"), decisionStarted())
	if got := completion(t, done); got != float64(30) {
		t.Fatalf("completed with %v", got)
	}
}

// sleep starts a timer, rounded up to whole seconds, and the workflow goes
// on when it fires.
func TestSleepStartsATimer(t *testing.T) {
	src := `export default async function() {
		await cs.workflow.sleep(1500);
		return "woke";
	}`
	first := mustRun(t, src, started(`{}`), decisionStarted())
	if len(first) != 1 || first[0].Type != cadence.DecisionStartTimer || first[0].StartTimer.TimerID != "timer-0" || first[0].StartTimer.StartToFire != 2*time.Second {
		t.Fatalf("decisions = %+v", first)
	}
	if waiting := mustRun(t, src, started(`{}`), decisionStarted(), cadence.HistoryEvent{Type: cadence.EventTimerStarted, TimerID: "timer-0"}); len(waiting) != 0 {
		t.Fatalf("a workflow whose timer did not fire decided %+v", waiting)
	}
	woke := mustRun(t, src, started(`{}`), decisionStarted(), cadence.HistoryEvent{Type: cadence.EventTimerStarted, TimerID: "timer-0"},
		cadence.HistoryEvent{Type: cadence.EventTimerFired, TimerID: "timer-0"}, decisionStarted())
	if got := completion(t, woke); got != "woke" {
		t.Fatalf("completed with %v", got)
	}
}

// now is the time of the decision task in which the workflow reached the
// call, however late the replay runs.
func TestNowIsTheTimeOfTheDecision(t *testing.T) {
	src := `export default async function() {
		const before = cs.workflow.now();
		await cs.workflow.scheduleActivity("A", null);
		return [before, cs.workflow.now()];
	}`
	first, second := at(10), at(20)
	got := completion(t, mustRun(t, src, started(`{}`), cadence.HistoryEvent{Type: cadence.EventDecisionTaskStarted, Time: first},
		scheduled("act-0", "A"), completed(3, "1"), cadence.HistoryEvent{Type: cadence.EventDecisionTaskStarted, Time: second}))
	want := []any{float64(first.UnixMilli()), float64(second.UnixMilli())}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("now = %v, want %v", got, want)
	}
}

// random draws the same numbers in every replay of a run, and others in
// another run.
func TestRandomIsTheSameInEveryReplay(t *testing.T) {
	src := `export default function() { return [cs.workflow.random(), cs.workflow.random()] }`
	a := completion(t, mustRun(t, src, started(`{}`), decisionStarted()))
	b := completion(t, mustRun(t, src, started(`{}`), decisionStarted()))
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("two replays drew %v and %v", a, b)
	}
	task := &cadence.DecisionTask{RunID: "another-run", History: history(started(`{}`), decisionStarted())}
	other, err := (&Executor{}).Execute(context.Background(), []byte(src), task)
	if err != nil || reflect.DeepEqual(completion(t, other.Decisions), a) {
		t.Fatalf("another run drew the same numbers: %v", err)
	}
}

// sideEffect records its value in the history; a replay reads it back and
// does not call the function again.
func TestASideEffectIsRecordedOnce(t *testing.T) {
	first := mustRun(t, `export default function() { return cs.workflow.sideEffect(() => ({ id: "first" })) }`, started(`{}`), decisionStarted())
	if len(first) != 2 || first[0].Type != cadence.DecisionRecordMarker || first[0].RecordMarker.MarkerName != "SideEffect" ||
		string(first[0].RecordMarker.Details) != `{"id":0,"value":{"id":"first"}}` {
		t.Fatalf("decisions = %+v", first)
	}
	replayed := mustRun(t, `export default function() { return cs.workflow.sideEffect(() => ({ id: "second" })) }`, started(`{}`), decisionStarted(),
		cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: "SideEffect", Payload: first[0].RecordMarker.Details}, decisionStarted())
	if len(replayed) != 1 || !reflect.DeepEqual(completion(t, replayed), map[string]any{"id": "first"}) {
		t.Fatalf("the replay decided %+v", replayed)
	}
}

// A workflow waits for a signal until the history has one, received before
// or after it started to wait.
func TestAWorkflowWaitsForASignal(t *testing.T) {
	src := `export default async function() {
		const approval = await cs.workflow.waitForSignal("approve");
		return approval.by;
	}`
	if waiting := mustRun(t, src, started(`{}`), decisionStarted()); len(waiting) != 0 {
		t.Fatalf("a workflow without its signal decided %+v", waiting)
	}
	signaled := cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionSignaled, SignalName: "approve", Payload: []byte(`{"by":"ana"}`)}
	for name, events := range map[string][]cadence.HistoryEvent{
		"after":  {started(`{}`), decisionStarted(), signaled, decisionStarted()},
		"before": {started(`{}`), signaled, decisionStarted()},
	} {
		if got := completion(t, mustRun(t, src, events...)); got != "ana" {
			t.Fatalf("signaled %s: completed with %v", name, got)
		}
	}
}

// fail ends the run as failed, after the decisions made before it.
func TestFailEndsTheRunAsFailed(t *testing.T) {
	decisions := mustRun(t, `export default async function() {
		cs.workflow.sideEffect(() => 1);
		cs.workflow.fail("out of stock", { sku: "x" });
	}`, started(`{}`), decisionStarted())
	if len(decisions) != 2 || decisions[1].Type != cadence.DecisionFailWorkflowExecution {
		t.Fatalf("decisions = %+v", decisions)
	}
	if f := decisions[1].FailWorkflowExecution; f.Reason != "out of stock" || string(f.Details) != `{"sku":"x"}` {
		t.Fatalf("fail = %+v", f)
	}
}

// What the history contradicts, a function that throws or loops for ever,
// and a source without a default export fail the decision task.
func TestWhatCannotDecideIsAnError(t *testing.T) {
	if _, err := run(t, echoFlow, started(`{}`), decisionStarted(), scheduled("act-0", "OtherActivity")); err == nil || !strings.Contains(err.Error(), "nondeterministic") {
		t.Fatalf("a contradicting history = %v", err)
	}
	if _, err := run(t, `export default function() { throw new Error("bug") }`, started(`{}`)); err == nil || !strings.Contains(err.Error(), "bug") {
		t.Fatalf("a function that throws = %v", err)
	}
	if _, err := run(t, `export default async function() { await null; throw new Error("late bug") }`, started(`{}`)); err == nil || !strings.Contains(err.Error(), "late bug") {
		t.Fatalf("a function that rejects = %v", err)
	}
	if _, err := run(t, `const x = 1;`, started(`{}`)); err == nil {
		t.Fatal("a source without a default export ran")
	}
	looping := &Executor{Timeout: 100 * time.Millisecond}
	if _, err := looping.Execute(context.Background(), []byte(`export default function() { for (;;) {} }`), &cadence.DecisionTask{}); err == nil {
		t.Fatal("a function that loops for ever was not stopped")
	}
	steps := &Executor{MaxRunSteps: 3}
	if _, err := steps.Execute(context.Background(), []byte(`export default async function() { for (;;) { cs.workflow.sideEffect(() => 1) } }`), &cadence.DecisionTask{}); err == nil || !strings.Contains(err.Error(), "max run steps") {
		t.Fatalf("a function past its steps = %v", err)
	}
	if _, err := (&Executor{}).Execute(context.Background(), []byte(echoFlow), nil); err == nil {
		t.Fatal("a nil task ran")
	}
}

// The same history gives the same decisions, run after run.
func TestTheSameHistoryGivesTheSameDecisions(t *testing.T) {
	src := `export default async function() {
		const x = cs.workflow.random();
		await Promise.all([cs.workflow.scheduleActivity("A", x), cs.workflow.sleep(1000)]);
		return cs.workflow.now();
	}`
	a := mustRun(t, src, started(`{}`), decisionStarted())
	b := mustRun(t, src, started(`{}`), decisionStarted())
	if !reflect.DeepEqual(a, b) || len(a) != 2 {
		t.Fatalf("decisions diverged:\nA=%+v\nB=%+v", a, b)
	}
}

// The legacy name of scheduleActivity, cs.cadence.scheduleActivity, and a
// workflow written as a plain function that returns its promise both work.
func TestTheCadenceNameAndPlainFunctions(t *testing.T) {
	src := `export default function() { return cs.cadence.scheduleActivity("A", null) }`
	if first := mustRun(t, src, started(`{}`), decisionStarted()); len(first) != 1 || first[0].Type != cadence.DecisionScheduleActivityTask {
		t.Fatalf("decisions = %+v", first)
	}
	done := mustRun(t, src, started(`{}`), decisionStarted(), scheduled("act-0", "A"), completed(3, `"r"`), decisionStarted())
	if got := completion(t, done); got != "r" {
		t.Fatalf("completed with %v", got)
	}
}

// Every way of writing the default export loads: named or anonymous, async
// or not, with or without a space before the parameters, and arrows.
func TestEveryFormOfTheDefaultExportLoads(t *testing.T) {
	for _, src := range []string{
		`export default function flow(input) { return input.n }`,
		`export default async function flow (input) { return input.n }`,
		`export default function(input) { return input.n }`,
		`export default function (input) { return input.n }`,
		`export default async function (input) { return input.n }`,
		`export default async (input) => input.n`,
		`export default (input) => input.n`,
	} {
		if got := completion(t, mustRun(t, src, started(`{"n":7}`), decisionStarted())); got != float64(7) {
			t.Errorf("%s: completed with %v", src, got)
		}
	}
}
