//go:build stack && cadence

package stack

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The tests of this file cancel from Sous workflows: their timers, their
// activities and their runs, on the Cadence of make cadence-up.

// completedWith is the value a run completed with, or fails the test.
func completedWith(t *testing.T, events []*apiv1.HistoryEvent) any {
	t.Helper()
	last := events[len(events)-1]
	done := last.GetWorkflowExecutionCompletedEventAttributes()
	if done == nil {
		t.Fatalf("the run ended with %s: %v", eventName(last), last)
	}
	var v any
	if err := json.Unmarshal(done.GetResult().GetData(), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// awaitEnd waits until a run is closed, canceled included, and returns its
// history. A decision task that failed fails the test at once, since a
// workflow that cannot decide keeps its run open until the run times out.
func (c *cadenceTest) awaitEnd(run *apiv1.WorkflowExecution) []*apiv1.HistoryEvent {
	c.t.Helper()
	events := c.awaitHistory(run, "closed", func(ev *apiv1.HistoryEvent) bool {
		switch ev.GetAttributes().(type) {
		case *apiv1.HistoryEvent_WorkflowExecutionCompletedEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionFailedEventAttributes,
			*apiv1.HistoryEvent_WorkflowExecutionTimedOutEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionTerminatedEventAttributes,
			*apiv1.HistoryEvent_WorkflowExecutionCanceledEventAttributes, *apiv1.HistoryEvent_DecisionTaskFailedEventAttributes:
			return true
		}
		return false
	})
	for _, ev := range events {
		if failed := ev.GetDecisionTaskFailedEventAttributes(); failed != nil {
			c.t.Fatalf("a decision failed: %s %s", failed.GetFailure().GetReason(), failed.GetFailure().GetDetails())
		}
	}
	return events
}

// timerEvents are the names of the events of each timer of a history, in
// order, by timer ID.
func timerEvents(events []*apiv1.HistoryEvent) map[string][]string {
	out := map[string][]string{}
	for _, ev := range events {
		var id string
		switch {
		case ev.GetTimerStartedEventAttributes() != nil:
			id = ev.GetTimerStartedEventAttributes().GetTimerId()
		case ev.GetTimerFiredEventAttributes() != nil:
			id = ev.GetTimerFiredEventAttributes().GetTimerId()
		case ev.GetTimerCanceledEventAttributes() != nil:
			id = ev.GetTimerCanceledEventAttributes().GetTimerId()
		case ev.GetCancelTimerFailedEventAttributes() != nil:
			id = ev.GetCancelTimerFailedEventAttributes().GetTimerId()
		default:
			continue
		}
		out[id] = append(out[id], eventName(ev))
	}
	return out
}

// timerFlow cancels two timers: one in the decision task that starts it, and
// one that Cadence started, once a shorter timer fired.
const timerFlow = `export default async function() {
  const dropped = cs.workflow.sleep(1000);
  dropped.cancel();
  const long = cs.workflow.sleep(3600 * 1000);
  await cs.workflow.sleep(1000);
  long.cancel();
  const outcomes = [];
  for (const timer of [dropped, long]) {
    try { await timer; outcomes.push("fired") } catch (e) { outcomes.push(e.kind + " " + e.timerId) }
  }
  return outcomes;
}`

// A Sous workflow cancels its timers, and the run completes: the timer it
// canceled in the decision task that starts it is never started, and the one
// Cadence started is canceled and never fires.
func TestCadenceWorkflowCancelsATimer(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-timers"), unique("timers")
	in.publishCadence(flow, timerFlow, "workflow", 5_000)
	in.bind(unique("w-timers"), tasklist, "workflow", map[string]string{"TimerFlow": flow})

	run := c.start("TimerFlow", tasklist, nil)
	t.Cleanup(func() { c.terminate(run) })
	events := c.awaitEnd(run)
	if got, want := completedWith(t, events), []any{"canceled timer-0", "canceled timer-1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the run completed with %v, want %v", got, want)
	}
	want := map[string][]string{"timer-1": {"TimerStarted", "TimerCanceled"}, "timer-2": {"TimerStarted", "TimerFired"}}
	if got := timerEvents(events); !reflect.DeepEqual(got, want) {
		t.Fatalf("the timers of the history are %v, want %v", got, want)
	}
}
