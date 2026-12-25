//go:build stack && cadence

package stack

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The tests of this file run Sous workflows on a real Cadence that reach
// other runs: child workflows, a workflow that continues as new, and signals
// and cancel requests to another run.

// The parent of the test: a child that it signals and whose result it gets,
// a child that fails, and a child, decided by the test itself, that it asks
// Cadence to cancel.
const parentFlow = `export default async function(input, ctx) {
  const child = cs.workflow.executeChild("DoubleFlow", { n: input.n }, { taskList: input.children });
  const started = await child.started;
  await child.signal("go", { by: "parent" });
  const doubled = await child;
  let failure = null;
  try {
    await cs.workflow.executeChild("FailingFlow", { why: "out of stock" }, { taskList: input.children });
  } catch (e) {
    failure = { message: e.message, kind: e.kind, reason: e.reason, details: e.details, workflowType: e.workflowType };
  }
  const manual = cs.workflow.executeChild("ManualFlow", null, { taskList: input.manual });
  await manual.started;
  await manual.cancel();
  let canceled = null;
  try { await manual } catch (e) { canceled = { kind: e.kind, details: e.details } }
  return { started, doubled, failure, canceled };
}`

const doubleFlow = `export default async function(input, ctx) {
  const go = await cs.workflow.waitForSignal("go");
  return { doubled: input.n * 2, by: go.by, workflowId: ctx.workflow_id };
}`

const failingFlow = `export default async function(input) {
  cs.workflow.fail(input.why, { sku: "x" });
}`

// A Sous workflow runs Sous workflows as its children, through workflow
// bindings: it learns when a child started, signals it and gets its result;
// it catches the failure of another; and it asks Cadence to cancel a third,
// which ends canceled.
func TestCadenceRunsChildWorkflows(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	parent, double, failing := unique("cad-parent"), unique("cad-double"), unique("cad-failing")
	parents, children, manual := unique("parents"), unique("children"), unique("manual")
	for name, source := range map[string]string{parent: parentFlow, double: doubleFlow, failing: failingFlow} {
		in.publishCadence(name, source, "workflow", 5_000)
		in.deleteLater(in.functionPath(name))
	}
	in.bind(unique("w-parents"), parents, "workflow", map[string]string{"ParentFlow": parent})
	in.bind(unique("w-children"), children, "workflow", map[string]string{"DoubleFlow": double, "FailingFlow": failing})

	run := c.startCleanly("ParentFlow", parents, map[string]any{"n": 21, "children": children, "manual": manual})
	// ManualFlow is decided here: it waits, and ends canceled once its
	// parent asks Cadence to cancel it.
	cancelRequested := func(ev *apiv1.HistoryEvent) bool {
		return ev.GetWorkflowExecutionCancelRequestedEventAttributes() != nil
	}
	for canceled := false; !canceled; {
		c.decide(manual, func(events []*apiv1.HistoryEvent) []*apiv1.Decision {
			if countEvents(events, cancelRequested) == 0 {
				return nil
			}
			canceled = true
			return []*apiv1.Decision{{Attributes: &apiv1.Decision_CancelWorkflowExecutionDecisionAttributes{
				CancelWorkflowExecutionDecisionAttributes: &apiv1.CancelWorkflowExecutionDecisionAttributes{Details: &apiv1.Payload{Data: []byte(`{"why":"asked"}`)}},
			}}}
		})
	}
	events := c.awaitClosed(run)

	childID := run.GetRunId() + "-child-0"
	got := resultOfRun(t, events)
	started, _ := got["started"].(map[string]any)
	if started["workflowId"] != childID || started["runId"] == "" {
		t.Fatalf("the child started as %v, want the workflow ID %s and a run", got["started"], childID)
	}
	want := map[string]any{
		"started": started,
		"doubled": map[string]any{"doubled": float64(42), "by": "parent", "workflowId": childID},
		"failure": map[string]any{
			"message": "child workflow " + run.GetRunId() + "-child-1 failed: out of stock", "kind": "failed", "reason": "out of stock",
			"details": map[string]any{"sku": "x"}, "workflowType": "FailingFlow",
		},
		"canceled": map[string]any{"kind": "canceled", "details": map[string]any{"why": "asked"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the parent completed with %v\nwant %v", got, want)
	}
	for name, n := range map[string]int{
		"StartChildWorkflowExecutionInitiated": 3, "ChildWorkflowExecutionStarted": 3, "ChildWorkflowExecutionCompleted": 1,
		"ChildWorkflowExecutionFailed": 1, "ChildWorkflowExecutionCanceled": 1, "ExternalWorkflowExecutionSignaled": 1,
		"ExternalWorkflowExecutionCancelRequested": 1, "DecisionTaskFailed": 0,
	} {
		if got := countEvents(events, func(ev *apiv1.HistoryEvent) bool { return eventName(ev) == name }); got != n {
			t.Errorf("the parent's history has %d %s, want %d", got, name, n)
		}
	}
	for _, ev := range events {
		if initiated := ev.GetStartChildWorkflowExecutionInitiatedEventAttributes(); initiated != nil &&
			initiated.GetParentClosePolicy() != apiv1.ParentClosePolicy_PARENT_CLOSE_POLICY_TERMINATE {
			t.Errorf("the child %s has the parent close policy %v, want terminate", initiated.GetWorkflowId(), initiated.GetParentClosePolicy())
		}
	}

	// The child runs on the task list the parent named, with the parent's
	// timeouts, as a child of the parent.
	child := c.history(&apiv1.WorkflowExecution{WorkflowId: childID, RunId: started["runId"].(string)})
	start := child[0].GetWorkflowExecutionStartedEventAttributes()
	if start.GetParentExecutionInfo().GetWorkflowExecution().GetRunId() != run.GetRunId() || start.GetTaskList().GetName() != children ||
		start.GetExecutionStartToCloseTimeout().AsDuration() != 5*time.Minute || start.GetTaskStartToCloseTimeout().AsDuration() != 10*time.Second {
		t.Fatalf("the child started with %v", start)
	}
}

// The workflow of the test continues as new until it ran the times its input
// asks for, and returns the IDs of its runs.
const loopingFlow = `export default async function(input, ctx) {
  const runs = (input.runs || []).concat([ctx.run_id]);
  if (runs.length < input.times) {
    cs.workflow.continueAsNew({ times: input.times, runs });
  }
  return { runs };
}`

// A Sous workflow that continues as new runs again under its workflow ID,
// with its workflow type, task list and timeouts, until it completes: each
// run closes with the run that follows it, which the next started.
func TestCadenceContinuesAWorkflowAsNew(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, tasklist := unique("cad-loop"), unique("loops")
	in.publishCadence(flow, loopingFlow, "workflow", 5_000)
	in.deleteLater(in.functionPath(flow))
	in.bind(unique("w-loops"), tasklist, "workflow", map[string]string{"LoopFlow": flow})

	const times = 3
	run := c.startCleanly("LoopFlow", tasklist, map[string]any{"times": times})
	runs := []string{run.GetRunId()}
	var last []*apiv1.HistoryEvent
	for len(runs) <= times {
		events := c.awaitRunEnd(run)
		continued := events[len(events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes()
		if continued == nil {
			last = events
			break
		}
		if continued.GetWorkflowType().GetName() != "LoopFlow" || continued.GetTaskList().GetName() != tasklist ||
			continued.GetExecutionStartToCloseTimeout().AsDuration() != 5*time.Minute || continued.GetTaskStartToCloseTimeout().AsDuration() != 10*time.Second {
			t.Fatalf("run %d continued as %v", len(runs), continued)
		}
		run = &apiv1.WorkflowExecution{WorkflowId: run.GetWorkflowId(), RunId: continued.GetNewExecutionRunId()}
		next := c.history(run)[0].GetWorkflowExecutionStartedEventAttributes()
		if next.GetContinuedExecutionRunId() != runs[len(runs)-1] || next.GetTaskList().GetName() != tasklist {
			t.Fatalf("run %d started with %v, want it continued from %s", len(runs)+1, next, runs[len(runs)-1])
		}
		runs = append(runs, run.GetRunId())
	}
	if len(runs) != times || last == nil {
		t.Fatalf("the workflow ran %d times, want %d: %v", len(runs), times, runs)
	}
	want := map[string]any{"runs": []any{runs[0], runs[1], runs[2]}}
	if got := resultOfRun(t, last); !reflect.DeepEqual(got, want) {
		t.Fatalf("the last run completed with %v, want %v", got, want)
	}
}

// The workflow of the test signals a run and asks Cadence to cancel it, and
// tries both on a workflow ID no run has.
const reachingFlow = `export default async function(input, ctx) {
  await cs.workflow.signalExternal(input.target, "", "ping", { from: ctx.workflow_id });
  await cs.workflow.cancelExternal(input.target, input.targetRun);
  const failures = {};
  try { await cs.workflow.signalExternal(input.missing, "", "ping") } catch (e) { failures.signal = { kind: e.kind, reason: e.reason } }
  try { await cs.workflow.cancelExternal(input.missing, "") } catch (e) { failures.cancel = { kind: e.kind, reason: e.reason } }
  return failures;
}`

// The workflow of the test names the domain of another tenant.
const elsewhereFlow = `export default async function(input) {
  await cs.workflow.signalExternal(input.target, "", "elsewhere", null, { domain: input.domain });
}`

// A Sous workflow signals another run and asks Cadence to cancel it; both
// fail, with Cadence's cause, for a run that does not exist. A workflow that
// names the domain of another tenant fails its decision task.
func TestCadenceSignalsAndCancelsAnotherRun(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	reaching, elsewhere, tasklist := unique("cad-reach"), unique("cad-elsewhere"), unique("reach")
	in.publishCadence(reaching, reachingFlow, "workflow", 5_000)
	in.publishCadence(elsewhere, elsewhereFlow, "workflow", 5_000)
	in.deleteLater(in.functionPath(reaching))
	in.deleteLater(in.functionPath(elsewhere))
	in.bind(unique("w-reach"), tasklist, "workflow", map[string]string{"ReachFlow": reaching, "ElsewhereFlow": elsewhere})

	// The target waits on a task list nobody polls: what reaches it is
	// what Cadence records in its history.
	target := c.startCleanly("TargetFlow", unique("idle"), nil)
	sender := c.startCleanly("ReachFlow", tasklist, map[string]any{
		"target": target.GetWorkflowId(), "targetRun": target.GetRunId(), "missing": unique("missing"),
	})
	events := c.awaitClosed(sender)
	want := map[string]any{
		"signal": map[string]any{"kind": "failed", "reason": "UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION"},
		"cancel": map[string]any{"kind": "failed", "reason": "UNKNOWN_EXTERNAL_WORKFLOW_EXECUTION"},
	}
	if got := resultOfRun(t, events); !reflect.DeepEqual(got, want) {
		t.Fatalf("the sender completed with %v, want %v", got, want)
	}

	var signaled, cancelRequested bool
	for _, ev := range c.history(target) {
		if s := ev.GetWorkflowExecutionSignaledEventAttributes(); s != nil && s.GetSignalName() == "ping" {
			signaled = string(s.GetInput().GetData()) == `{"from":"`+sender.GetWorkflowId()+`"}`
		}
		if r := ev.GetWorkflowExecutionCancelRequestedEventAttributes(); r != nil {
			cancelRequested = r.GetExternalExecutionInfo().GetWorkflowExecution().GetRunId() == sender.GetRunId()
		}
	}
	if !signaled || !cancelRequested {
		t.Fatalf("the target was signaled: %v; asked to cancel by the sender: %v", signaled, cancelRequested)
	}

	refused := c.startCleanly("ElsewhereFlow", tasklist, map[string]any{"target": target.GetWorkflowId(), "domain": "sous-admin-test"})
	failed := c.awaitHistory(refused, "a failed decision", func(ev *apiv1.HistoryEvent) bool { return ev.GetDecisionTaskFailedEventAttributes() != nil })
	for _, ev := range failed {
		if f := ev.GetDecisionTaskFailedEventAttributes(); f != nil {
			if why := f.GetFailure().GetReason() + string(f.GetFailure().GetDetails()); f.GetCause() != apiv1.DecisionTaskFailedCause_DECISION_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE ||
				!strings.Contains(why, `the domain "sous-admin-test" is not one this workflow may use`) {
				t.Fatalf("the decision failed with %v: %s", f.GetCause(), why)
			}
			break
		}
	}
}

// startCleanly starts a workflow as start does, and terminates the current
// run of its workflow ID when the test ends, however it ends.
func (c *cadenceTest) startCleanly(workflowType, tasklist string, input any) *apiv1.WorkflowExecution {
	c.t.Helper()
	run := c.start(workflowType, tasklist, input)
	c.t.Cleanup(func() { c.terminate(&apiv1.WorkflowExecution{WorkflowId: run.GetWorkflowId()}) })
	return run
}

// awaitRunEnd waits until a run closed, also by continuing as new or as
// canceled, and returns its history.
func (c *cadenceTest) awaitRunEnd(run *apiv1.WorkflowExecution) []*apiv1.HistoryEvent {
	c.t.Helper()
	return c.awaitHistory(run, "closed", func(ev *apiv1.HistoryEvent) bool {
		switch ev.GetAttributes().(type) {
		case *apiv1.HistoryEvent_WorkflowExecutionCompletedEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionFailedEventAttributes,
			*apiv1.HistoryEvent_WorkflowExecutionTimedOutEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionTerminatedEventAttributes,
			*apiv1.HistoryEvent_WorkflowExecutionCanceledEventAttributes, *apiv1.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes:
			return true
		}
		return false
	})
}

// resultOfRun decodes the result a run completed with, or fails the test
// when the run ended otherwise.
func resultOfRun(t *testing.T, events []*apiv1.HistoryEvent) map[string]any {
	t.Helper()
	last := events[len(events)-1]
	done := last.GetWorkflowExecutionCompletedEventAttributes()
	if done == nil {
		t.Fatalf("the run ended with %s: %v", eventName(last), last)
	}
	var got map[string]any
	if err := json.Unmarshal(done.GetResult().GetData(), &got); err != nil {
		t.Fatalf("the result %s: %v", done.GetResult().GetData(), err)
	}
	return got
}

func countEvents(events []*apiv1.HistoryEvent, match func(*apiv1.HistoryEvent) bool) int {
	n := 0
	for _, ev := range events {
		if match(ev) {
			n++
		}
	}
	return n
}
