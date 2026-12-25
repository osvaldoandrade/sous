//go:build stack && cadence

package stack

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// timerStarted reports whether an event started a timer.
func timerStarted(ev *apiv1.HistoryEvent) bool {
	return ev.GetTimerStartedEventAttributes() != nil
}

// A run keeps the version it started with, so a fix published under the
// alias does not reach it. Cadence's reset to the first decision of the run
// does: Cadence terminates the run, and the run the reset starts, under the
// same workflow ID and with the same input, has a history without the marker
// of the version, so the poller pins it to the version the binding names now.
func TestCadenceResetMovesARunToTheVersionOfNow(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-reset"), unique("reset")
	in.publishCadence(flow, pinnedFlowV1, "workflow", 5_000)
	in.bind(unique("w-reset"), tasklist, "workflow", map[string]string{"PinnedFlow": flow})

	run := c.start("PinnedFlow", tasklist, nil)
	t.Cleanup(func() { c.terminate(run) })
	events := c.awaitHistory(run, "the timer of the run", timerStarted)
	if pin := pinOf(t, events); pin["version"] != float64(1) {
		t.Fatalf("the run is pinned to %v, want version 1", pin)
	}
	var firstDecision int64
	for _, ev := range events {
		if decisionCompleted(ev) {
			firstDecision = ev.GetEventId()
			break
		}
	}
	if v := in.publishCadenceVersion(flow, pinnedFlowV2, 5_000); v != 2 {
		t.Fatalf("the new version is %d, want 2", v)
	}

	reset, err := call(10*time.Second, func(ctx context.Context) (*apiv1.ResetWorkflowExecutionResponse, error) {
		return c.workflow.ResetWorkflowExecution(ctx, &apiv1.ResetWorkflowExecutionRequest{
			Domain: testDomain, WorkflowExecution: run, Reason: "move the run to version 2",
			DecisionFinishEventId: firstDecision, RequestId: uuid.NewString(),
		})
	})
	if err != nil {
		t.Fatalf("reset the run to its first decision: %v", err)
	}
	again := &apiv1.WorkflowExecution{WorkflowId: run.GetWorkflowId(), RunId: reset.GetRunId()}
	t.Cleanup(func() { c.terminate(again) })
	old := c.awaitClosed(run)
	if end := old[len(old)-1]; end.GetWorkflowExecutionTerminatedEventAttributes() == nil {
		t.Fatalf("the run that was reset ended with %s %v, want it terminated", eventName(end), end)
	}
	c.awaitHistory(again, "the timer of the run the reset started", timerStarted)
	c.signal(again, "wake", nil)
	events = c.awaitClosed(again)
	last := events[len(events)-1]
	if done := last.GetWorkflowExecutionCompletedEventAttributes(); done == nil || string(done.GetResult().GetData()) != `{"version":"v2"}` {
		t.Fatalf("the run the reset started ended with %s %v, want completed with version 2", eventName(last), last)
	}
	if pin := pinOf(t, events); pin["function"] != flow || pin["version"] != float64(2) {
		t.Fatalf("the run the reset started is pinned to %v, want version 2 of %s", pin, flow)
	}
}
