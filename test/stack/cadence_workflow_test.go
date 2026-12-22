//go:build stack && cadence

package stack

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The workflow of the test: an activity, a timer, two activities at once, a
// signal, and the completion of the run with what it gathered.
const orderFlow = `export default async function(input, ctx) {
  const first = await cs.workflow.scheduleActivity("Charge", { amount: input.amount }, { startToCloseTimeoutSeconds: 30 });
  await cs.workflow.sleep(1000);
  const [second, third] = await Promise.all([
    cs.workflow.scheduleActivity("Charge", { amount: input.amount + 1 }),
    cs.workflow.scheduleActivity("Charge", { amount: input.amount + 2 }),
  ]);
  const approval = await cs.workflow.waitForSignal("approve");
  return {
    charged: [first.body, second.body, third.body],
    approvedBy: approval.by,
    clock: cs.workflow.now() >= input.startedAfter,
    workflowType: ctx.workflow_type,
  };
}`

const chargeActivity = `export default function(event, ctx) {
  return { statusCode: 200, body: "charged " + ctx.trigger.source.activityId };
}`

// A Sous workflow runs on Cadence: a workflow binding takes the decision
// tasks of its task list and runs the workflow function, which schedules
// activities that an activity binding of the same task list runs, waits on a
// timer and a signal, and completes the run.
func TestCadenceRunsAWorkflow(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, charge, tasklist := unique("cad-flow"), unique("cad-charge"), unique("orders")
	in.publishCadence(flow, orderFlow, "workflow", 5_000)
	in.publishCadence(charge, chargeActivity, "", 10_000)
	in.bind(unique("w-flows"), tasklist, "workflow", map[string]string{"OrderFlow": flow})
	in.bind(unique("w-charges"), tasklist, "activity", map[string]string{"Charge": charge})

	run := c.start("OrderFlow", tasklist, map[string]any{"amount": 10, "startedAfter": 0})
	c.signal(run, "approve", map[string]string{"by": "ana"})
	events := c.awaitClosed(run)

	last := events[len(events)-1]
	done := last.GetWorkflowExecutionCompletedEventAttributes()
	if done == nil {
		t.Fatalf("the run ended with %s: %v", eventName(last), last)
	}
	var got map[string]any
	if err := json.Unmarshal(done.GetResult().GetData(), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"charged":      []any{"charged act-0", "charged act-1", "charged act-2"},
		"approvedBy":   "ana",
		"clock":        true,
		"workflowType": "OrderFlow",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the run completed with %v, want %v", got, want)
	}
	var timers, activities int
	for _, ev := range events {
		switch {
		case ev.GetTimerFiredEventAttributes() != nil:
			timers++
		case ev.GetActivityTaskCompletedEventAttributes() != nil:
			activities++
		case ev.GetDecisionTaskFailedEventAttributes() != nil:
			t.Fatalf("a decision failed: %v", ev)
		}
	}
	if timers != 1 || activities != 3 {
		t.Fatalf("the history has %d timers fired and %d activities completed, want 1 and 3", timers, activities)
	}
}

// A workflow function that throws fails its decision task, with what it
// threw, and the run stays open for Cadence to try the decision again.
func TestCadenceFailsTheDecisionOfAWorkflowThatThrows(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-broken"), unique("broken")
	in.publishCadence(flow, `export default async function() { throw new Error("a bug in the workflow") }`, "workflow", 5_000)
	in.bind(unique("w-broken"), tasklist, "workflow", map[string]string{"BrokenFlow": flow})

	run := c.start("BrokenFlow", tasklist, nil)
	defer c.terminate(run)
	events := c.awaitHistory(run, "a failed decision", func(ev *apiv1.HistoryEvent) bool {
		return ev.GetDecisionTaskFailedEventAttributes() != nil
	})
	for _, ev := range events {
		if failed := ev.GetDecisionTaskFailedEventAttributes(); failed != nil {
			if failed.GetCause() != apiv1.DecisionTaskFailedCause_DECISION_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE ||
				!strings.Contains(failed.GetFailure().GetReason()+string(failed.GetFailure().GetDetails()), "a bug in the workflow") {
				t.Fatalf("the decision failed with %v", failed)
			}
			return
		}
	}
}
