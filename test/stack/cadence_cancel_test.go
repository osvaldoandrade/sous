//go:build stack && cadence

package stack

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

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

// awaitEvent waits until the history of a run has an event that matches, and
// returns the history. A decision task that failed fails the test at once,
// since a workflow that cannot decide keeps its run where it is until the run
// times out.
func (c *cadenceTest) awaitEvent(run *apiv1.WorkflowExecution, what string, match func(*apiv1.HistoryEvent) bool) []*apiv1.HistoryEvent {
	c.t.Helper()
	events := c.awaitHistory(run, what, func(ev *apiv1.HistoryEvent) bool {
		return match(ev) || ev.GetDecisionTaskFailedEventAttributes() != nil
	})
	for _, ev := range events {
		if failed := ev.GetDecisionTaskFailedEventAttributes(); failed != nil {
			c.t.Fatalf("a decision failed: %s %s", failed.GetFailure().GetReason(), failed.GetFailure().GetDetails())
		}
	}
	return events
}

// awaitEnd waits until a run is closed, canceled included, and returns its
// history.
func (c *cadenceTest) awaitEnd(run *apiv1.WorkflowExecution) []*apiv1.HistoryEvent {
	c.t.Helper()
	return c.awaitEvent(run, "closed", func(ev *apiv1.HistoryEvent) bool {
		switch ev.GetAttributes().(type) {
		case *apiv1.HistoryEvent_WorkflowExecutionCompletedEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionFailedEventAttributes,
			*apiv1.HistoryEvent_WorkflowExecutionTimedOutEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionTerminatedEventAttributes,
			*apiv1.HistoryEvent_WorkflowExecutionCanceledEventAttributes:
			return true
		}
		return false
	})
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

// longActivity sends heartbeats until the workflow cancels it, and then lets
// the error of the heartbeat, CS_CADENCE_CANCELED, end it as canceled.
const longActivity = `export default function() {
  const end = Date.now() + 60000;
  try {
    while (Date.now() < end) { cs.cadence.heartbeat({ working: true }) }
  } catch (e) {
    if (e.code !== "CS_CADENCE_CANCELED") throw new Error("the heartbeat failed with " + e.code);
    throw e;
  }
  return { statusCode: 200, body: "never canceled" };
}`

// cancelingFlow cancels its activity when the signal give-up comes, records
// a side effect once its promise settled, and, when it does not wait for the
// cancellation, waits for the signal finish before it returns.
const cancelingFlow = `export default async function(input) {
  const long = cs.workflow.scheduleActivity("Long", null, {
    startToCloseTimeoutSeconds: 120, heartbeatTimeoutSeconds: 10, waitForCancellation: input.wait,
  });
  await cs.workflow.waitForSignal("give-up");
  long.cancel();
  let outcome;
  try {
    await long;
    outcome = { kind: "completed" };
  } catch (e) {
    outcome = { kind: e.kind, details: e.details };
  }
  cs.workflow.sideEffect(() => "went on");
  if (!input.wait) await cs.workflow.waitForSignal("finish");
  return outcome;
}`

// awaitActivityStarted waits until a worker started an activity of a run:
// Cadence cancels by itself an activity that no worker started.
func (c *cadenceTest) awaitActivityStarted(run *apiv1.WorkflowExecution, activityID string) {
	c.t.Helper()
	c.eventually("the activity "+activityID+" started", time.Minute, func() error {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.DescribeWorkflowExecutionResponse, error) {
			return c.workflow.DescribeWorkflowExecution(ctx, &apiv1.DescribeWorkflowExecutionRequest{Domain: testDomain, WorkflowExecution: run})
		})
		if err != nil {
			return err
		}
		for _, pending := range resp.GetPendingActivities() {
			if pending.GetActivityId() == activityID && pending.GetState() == apiv1.PendingActivityState_PENDING_ACTIVITY_STATE_STARTED {
				return nil
			}
		}
		return errNotYet
	})
}

// A Sous workflow cancels an activity that runs: the function of the
// activity learns of it from a heartbeat (CS_CADENCE_CANCELED) and ends
// canceled. A workflow that waits for the cancellation goes on once the
// activity ended, with the details of its end; one that does not goes on at
// the cancel, and the end of the activity reaches it no more.
func TestCadenceWorkflowCancelsAnActivity(t *testing.T) {
	in := install(t, withCadence)
	flow, long, tasklist := unique("cad-canceling"), unique("cad-long"), unique("canceling")
	in.publishCadence(flow, cancelingFlow, "workflow", 5_000)
	in.publishCadence(long, longActivity, "", 90_000)
	in.bind(unique("w-canceling"), tasklist, "workflow", map[string]string{"CancelingFlow": flow})
	in.bind(unique("w-long"), tasklist, "activity", map[string]string{"Long": long})

	for _, wait := range []bool{true, false} {
		t.Run(fmt.Sprintf("waitForCancellation %v", wait), func(t *testing.T) {
			c := newCadenceTest(t)
			run := c.start("CancelingFlow", tasklist, map[string]any{"wait": wait})
			t.Cleanup(func() { c.terminate(run) })
			c.awaitActivityStarted(run, "act-0")
			c.signal(run, "give-up", nil)
			if !wait {
				c.awaitEvent(run, "the activity canceled", func(ev *apiv1.HistoryEvent) bool {
					return ev.GetActivityTaskCanceledEventAttributes() != nil
				})
				c.signal(run, "finish", nil)
			}
			events := c.awaitEnd(run)
			outcome, _ := completedWith(t, events).(map[string]any)
			requested := slices.IndexFunc(events, func(ev *apiv1.HistoryEvent) bool { return ev.GetActivityTaskCancelRequestedEventAttributes() != nil })
			canceled := slices.IndexFunc(events, func(ev *apiv1.HistoryEvent) bool { return ev.GetActivityTaskCanceledEventAttributes() != nil })
			// The side effect the workflow records when it goes on, which
			// is not the marker of its version in its first decision.
			wentOn := slices.IndexFunc(events, func(ev *apiv1.HistoryEvent) bool {
				return ev.GetMarkerRecordedEventAttributes().GetMarkerName() == "SideEffect"
			})
			if outcome["kind"] != "canceled" || requested < 0 || canceled < requested || wentOn < requested {
				t.Fatalf("the run completed with %v; the cancel request is event %d, the cancellation %d, the side effect after it %d", outcome, requested, canceled, wentOn)
			}
			details := string(events[canceled].GetActivityTaskCanceledEventAttributes().GetDetails().GetData())
			if !strings.Contains(details, "ActivityCanceled") || !strings.Contains(details, "CS_CADENCE_CANCELED") {
				t.Fatalf("the activity was canceled with %q", details)
			}
			seen, _ := outcome["details"].(map[string]any)
			message, _ := seen["message"].(string)
			switch {
			case wait && (wentOn < canceled || seen["type"] != "ActivityCanceled" || !strings.Contains(message, "CS_CADENCE_CANCELED")):
				t.Fatalf("the workflow went on at event %d and the activity was canceled at %d; the run completed with %v", wentOn, canceled, outcome)
			case !wait && (wentOn > canceled || outcome["details"] != nil):
				t.Fatalf("the workflow went on at event %d and the activity was canceled at %d; the run completed with %v", wentOn, canceled, outcome)
			}
		})
	}
}

// runCancelFlow ends its run as canceled: at once when its input says so, and
// otherwise once someone asks to cancel the run, after it canceled the timer
// it waits on.
const runCancelFlow = `export default async function(input) {
  if (input.giveUp) cs.workflow.canceled({ requested: cs.workflow.isCancelRequested() });
  const timer = cs.workflow.sleep(3600 * 1000);
  const request = await cs.workflow.cancelRequested();
  timer.cancel();
  cs.workflow.canceled({ cause: request.cause, identity: request.identity, requested: cs.workflow.isCancelRequested() });
}`

// requestCancel asks Cadence to cancel a run, as a client of the run does.
func (c *cadenceTest) requestCancel(run *apiv1.WorkflowExecution, cause string) {
	c.t.Helper()
	if _, err := call(10*time.Second, func(ctx context.Context) (*apiv1.RequestCancelWorkflowExecutionResponse, error) {
		return c.workflow.RequestCancelWorkflowExecution(ctx, &apiv1.RequestCancelWorkflowExecutionRequest{
			Domain: testDomain, WorkflowExecution: run, Identity: "sous-test", RequestId: uuid.NewString(), Cause: cause,
		})
	}); err != nil {
		c.t.Fatalf("request the cancellation of %s: %v", run.GetWorkflowId(), err)
	}
}

// canceledWith is the details a run was canceled with, or fails the test.
func canceledWith(t *testing.T, events []*apiv1.HistoryEvent) any {
	t.Helper()
	last := events[len(events)-1]
	canceled := last.GetWorkflowExecutionCanceledEventAttributes()
	if canceled == nil {
		t.Fatalf("the run ended with %s: %v", eventName(last), last)
	}
	var v any
	if err := json.Unmarshal(canceled.GetDetails().GetData(), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// A Sous workflow honors the request to cancel its run: the request reaches
// it with its cause and who asked, and the workflow cancels its timer and
// closes the run as canceled. Cadence closes a run as canceled also when no
// one asked, and so does a workflow that calls canceled.
func TestCadenceCancelsAWorkflowRun(t *testing.T) {
	in := install(t, withCadence)
	flow, tasklist := unique("cad-run-cancel"), unique("run-cancel")
	in.publishCadence(flow, runCancelFlow, "workflow", 5_000)
	in.bind(unique("w-run-cancel"), tasklist, "workflow", map[string]string{"RunCancelFlow": flow})

	t.Run("asked", func(t *testing.T) {
		c := newCadenceTest(t)
		run := c.start("RunCancelFlow", tasklist, map[string]any{"giveUp": false})
		t.Cleanup(func() { c.terminate(run) })
		c.awaitEvent(run, "the timer started", func(ev *apiv1.HistoryEvent) bool { return ev.GetTimerStartedEventAttributes() != nil })
		c.requestCancel(run, "the order was withdrawn")
		events := c.awaitEnd(run)
		want := map[string]any{"cause": "the order was withdrawn", "identity": "sous-test", "requested": true}
		if got := canceledWith(t, events); !reflect.DeepEqual(got, want) {
			t.Fatalf("the run was canceled with %v, want %v", got, want)
		}
		if got := timerEvents(events); !reflect.DeepEqual(got, map[string][]string{"timer-0": {"TimerStarted", "TimerCanceled"}}) {
			t.Fatalf("the timers of the history are %v", got)
		}
	})
	t.Run("not asked", func(t *testing.T) {
		c := newCadenceTest(t)
		run := c.start("RunCancelFlow", tasklist, map[string]any{"giveUp": true})
		t.Cleanup(func() { c.terminate(run) })
		events := c.awaitEnd(run)
		if got, want := canceledWith(t, events), map[string]any{"requested": false}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the run was canceled with %v, want %v", got, want)
		}
		for _, ev := range events {
			if ev.GetWorkflowExecutionCancelRequestedEventAttributes() != nil || ev.GetTimerStartedEventAttributes() != nil {
				t.Fatalf("a run that no one asked to cancel has %s", eventName(ev))
			}
		}
	})
}
