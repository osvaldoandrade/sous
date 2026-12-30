package workflow

import (
	"cmp"
	"fmt"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// childOptions are the options of cs.workflow.executeChild, as the workflow
// writes them. Durations are in seconds.
type childOptions struct {
	// WorkflowID is the workflow ID of the child. Empty means the run ID
	// of the parent and the name of the child in it: <runId>-child-N.
	WorkflowID string `json:"workflowId"`
	// Domain, TaskList and the timeouts of the child's run and of each of
	// its decision tasks: what is left out is the parent's.
	Domain                              string  `json:"domain"`
	TaskList                            string  `json:"taskList"`
	ExecutionStartToCloseTimeoutSeconds float64 `json:"executionStartToCloseTimeoutSeconds"`
	TaskStartToCloseTimeoutSeconds      float64 `json:"taskStartToCloseTimeoutSeconds"`
	// ParentClosePolicy is what becomes of the child when the parent
	// closes first: terminate (the default), requestCancel or abandon.
	ParentClosePolicy string `json:"parentClosePolicy"`
	// WorkflowIDReusePolicy is allowDuplicateFailedOnly, allowDuplicate,
	// rejectDuplicate or terminateIfRunning; empty leaves it to Cadence.
	WorkflowIDReusePolicy string       `json:"workflowIdReusePolicy"`
	RetryPolicy           *retryPolicy `json:"retryPolicy"`
	CronSchedule          string       `json:"cronSchedule"`
	// SearchAttributes are the search attributes the child starts with;
	// without them it has none.
	SearchAttributes searchAttributes `json:"searchAttributes"`
}

// parentClosePolicies and workflowIDReusePolicies are the policies by the
// names a workflow gives them.
var (
	parentClosePolicies = map[string]cadence.ParentClosePolicy{
		"":              cadence.ParentCloseTerminate,
		"terminate":     cadence.ParentCloseTerminate,
		"requestCancel": cadence.ParentCloseRequestCancel,
		"abandon":       cadence.ParentCloseAbandon,
	}
	workflowIDReusePolicies = map[string]cadence.WorkflowIDReusePolicy{
		"":                         "",
		"allowDuplicateFailedOnly": cadence.WorkflowIDReuseAllowDuplicateFailedOnly,
		"allowDuplicate":           cadence.WorkflowIDReuseAllowDuplicate,
		"rejectDuplicate":          cadence.WorkflowIDReuseRejectDuplicate,
		"terminateIfRunning":       cadence.WorkflowIDReuseTerminateIfRunning,
	}
)

// policies are the policies the options name. A name the tables do not have
// is an error.
func (o childOptions) policies() (cadence.ParentClosePolicy, cadence.WorkflowIDReusePolicy, error) {
	closePolicy, ok := parentClosePolicies[o.ParentClosePolicy]
	if !ok {
		return "", "", fmt.Errorf("the parentClosePolicy %q is not terminate, requestCancel or abandon", o.ParentClosePolicy)
	}
	reusePolicy, ok := workflowIDReusePolicies[o.WorkflowIDReusePolicy]
	if !ok {
		return "", "", fmt.Errorf("the workflowIdReusePolicy %q is not allowDuplicateFailedOnly, allowDuplicate, rejectDuplicate or terminateIfRunning", o.WorkflowIDReusePolicy)
	}
	return closePolicy, reusePolicy, nil
}

// executeChild is cs.workflow.executeChild(workflowType, input, options): a
// promise of the result of a child workflow, which rejects with an Error when
// the child does not complete. The promise has started, a promise of the
// child's { workflowId, runId }, and signal(name, input) and cancel(), which
// signal the child, or ask Cadence to cancel it, once it started. The child
// is started unless the history has it; the children of a run are named
// child-0, child-1, ... in the order the workflow starts them.
func (a *activation) executeChild(call goja.FunctionCall) goja.Value {
	a.step()
	workflowType := a.requiredString("executeChild", "the workflow type", call.Argument(0))
	input := a.jsonArgument("executeChild", call.Argument(1))
	opts := optionsArgument[childOptions](a, "executeChild", call.Argument(2))
	closePolicy, reusePolicy, err := opts.policies()
	if err != nil {
		panic(a.rt.NewTypeError("executeChild: " + err.Error()))
	}
	domain := a.domainOf("executeChild", opts.Domain)
	id := fmt.Sprintf("child-%d", a.children)
	a.children++
	child := cadence.StartChildWorkflowDecision{
		Domain:                       domain,
		WorkflowID:                   cmp.Or(opts.WorkflowID, a.task.RunID+"-"+id),
		WorkflowType:                 workflowType,
		Tasklist:                     cmp.Or(opts.TaskList, a.log.started.Tasklist),
		Input:                        input,
		ExecutionStartToCloseTimeout: cmp.Or(seconds(opts.ExecutionStartToCloseTimeoutSeconds), a.log.started.ExecutionStartToCloseTimeout),
		TaskStartToCloseTimeout:      cmp.Or(seconds(opts.TaskStartToCloseTimeoutSeconds), a.log.started.TaskStartToCloseTimeout),
		ParentClosePolicy:            closePolicy,
		WorkflowIDReusePolicy:        reusePolicy,
		RetryPolicy:                  opts.RetryPolicy.policy(),
		CronSchedule:                 opts.CronSchedule,
		Control:                      id,
		SearchAttributes:             opts.SearchAttributes.fields(),
	}
	if ev, ok := a.log.initiated[id]; ok {
		if ev.Type != cadence.EventStartChildWorkflowExecutionInitiated || ev.WorkflowType != workflowType {
			a.fail(fmt.Errorf("workflow: nondeterministic child workflow at %s: history had %q, code requested %q", id, ev.WorkflowType, workflowType))
		}
		// The child is the one Cadence started.
		child.Domain, child.WorkflowID = ev.Domain, ev.WorkflowID
	} else {
		decision := child
		a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionStartChildWorkflowExecution, StartChildWorkflowExecution: &decision})
	}
	return a.childPromise(id, child)
}

// startedKey names the promise of the start of child id, which the
// ChildWorkflowExecutionStarted event settles.
func startedKey(id string) string { return id + "/started" }

// childPromise is the promise of the result of child id, with started,
// signal and cancel. Signal and cancel decide, so a query handler may not
// call them (guarded).
func (a *activation) childPromise(id string, child cadence.StartChildWorkflowDecision) goja.Value {
	result := a.await(id).ToObject(a.rt)
	started := a.await(startedKey(id))
	_ = result.Set("started", started)
	_ = result.Set("signal", a.guarded("signal", func(call goja.FunctionCall) goja.Value { return a.signalChild(child, started, call) }))
	_ = result.Set("cancel", a.guarded("cancel", func(goja.FunctionCall) goja.Value { return a.cancelChild(child, started) }))
	return result
}

// signalChild is signal(name, input) of a child: a promise that resolves
// once Cadence delivered the signal to the child. The signal goes once the
// child started, and Cadence delivers it to a child of the workflow only.
func (a *activation) signalChild(child cadence.StartChildWorkflowDecision, started goja.Value, call goja.FunctionCall) goja.Value {
	a.step()
	name := a.requiredString("signal", "the signal name", call.Argument(0))
	input := a.jsonArgument("signal", call.Argument(1))
	id := fmt.Sprintf("signal-%d", a.signalsSent)
	a.signalsSent++
	return a.afterStart(started, func() goja.Value {
		return a.sendSignal(cadence.SignalExternalWorkflowDecision{
			Domain: child.Domain, WorkflowID: child.WorkflowID, SignalName: name, Input: input, ChildWorkflowOnly: true, Control: id,
		})
	})
}

// cancelChild is cancel() of a child: a promise that resolves once Cadence
// recorded the cancel request in the child, which then decides how to end.
// The request goes once the child started, and Cadence delivers it to a
// child of the workflow only.
func (a *activation) cancelChild(child cadence.StartChildWorkflowDecision, started goja.Value) goja.Value {
	a.step()
	id := fmt.Sprintf("cancel-%d", a.cancelsSent)
	a.cancelsSent++
	return a.afterStart(started, func() goja.Value {
		return a.sendCancelRequest(cadence.RequestCancelExternalWorkflowDecision{
			Domain: child.Domain, WorkflowID: child.WorkflowID, ChildWorkflowOnly: true, Control: id,
		})
	})
}

// afterStart is the promise of what next returns, which it calls once the
// child started; it rejects as the start does when the child could not
// start.
func (a *activation) afterStart(started goja.Value, next func() goja.Value) goja.Value {
	promise := started.ToObject(a.rt)
	then, ok := goja.AssertFunction(promise.Get("then"))
	if !ok {
		panic(a.rt.NewTypeError("the start of a child workflow is not a promise"))
	}
	chained, err := then(promise, a.rt.ToValue(func(goja.FunctionCall) goja.Value { return next() }))
	if err != nil {
		panic(err)
	}
	return chained
}

// childError is the Error a child that did not complete rejects with. It
// names the child and carries how it ended: kind (startFailed, failed,
// canceled, timedOut or terminated), reason and details.
func (a *activation) childError(id string, ev cadence.HistoryEvent) goja.Value {
	initiated := a.log.initiated[id]
	kind, reason := childEnd(ev)
	return a.jsError(fmt.Sprintf("child workflow %s %s: %s", initiated.WorkflowID, kind, reason), map[string]any{
		"workflowId":   initiated.WorkflowID,
		"runId":        ev.RunID,
		"workflowType": initiated.WorkflowType,
		"kind":         kind,
		"reason":       reason,
		"details":      a.decode(ev.Payload),
	})
}

// childEnd is how a child that did not complete ended, by the event that
// says so: the kind of its end and the reason. A child that failed has the
// reason it failed with, one that timed out the timeout, and one Cadence
// could not start the cause.
func childEnd(ev cadence.HistoryEvent) (kind, reason string) {
	switch ev.Type {
	case cadence.EventStartChildWorkflowExecutionFailed:
		return "startFailed", cmp.Or(ev.Reason, "start failed")
	case cadence.EventChildWorkflowExecutionCanceled:
		return "canceled", "canceled"
	case cadence.EventChildWorkflowExecutionTimedOut:
		return "timedOut", cmp.Or(ev.Reason, "timed out")
	case cadence.EventChildWorkflowExecutionTerminated:
		return "terminated", "terminated"
	default:
		return "failed", cmp.Or(ev.Reason, "workflow failed")
	}
}
