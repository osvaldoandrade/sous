package workflow

import (
	"cmp"
	"maps"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// continueOptions are the options of cs.workflow.continueAsNew, as the
// workflow writes them. Durations are in seconds; what the options leave out
// is the run's.
type continueOptions struct {
	WorkflowType                        string  `json:"workflowType"`
	TaskList                            string  `json:"taskList"`
	ExecutionStartToCloseTimeoutSeconds float64 `json:"executionStartToCloseTimeoutSeconds"`
	TaskStartToCloseTimeoutSeconds      float64 `json:"taskStartToCloseTimeoutSeconds"`
	// SearchAttributes are the search attributes of the new run, in the
	// place of those of this one; an empty object gives it none.
	SearchAttributes searchAttributes `json:"searchAttributes"`
}

// continuation is a call of cs.workflow.continueAsNew: the decision that
// closes the run when the function ends with what the call threw.
type continuation struct {
	decision cadence.ContinueAsNewWorkflowDecision
	// keepsAttributes says that the workflow named no search attributes
	// for the new run, which then keeps those of this one.
	keepsAttributes bool
}

// continueAsNew is cs.workflow.continueAsNew(input, options): it throws an
// Error that, when the workflow function ends with it, closes the run and
// starts a new run under the same workflow ID, with input. The new run has
// the workflow type, the task list, the timeouts and the search attributes
// of this one unless options name others. The first three are read from the
// WorkflowExecutionStarted event of the run, and the search attributes are
// those the run has as it closes (continuationOf).
func (a *activation) continueAsNew(call goja.FunctionCall) goja.Value {
	a.step()
	input := a.jsonArgument("continueAsNew", call.Argument(0))
	opts := optionsArgument[continueOptions](a, "continueAsNew", call.Argument(1))
	thrown := a.jsError("the run continues as new", nil).ToObject(a.rt)
	a.continuations[thrown] = continuation{
		decision: cadence.ContinueAsNewWorkflowDecision{
			WorkflowType:                 cmp.Or(opts.WorkflowType, a.task.WorkflowType),
			Tasklist:                     cmp.Or(opts.TaskList, a.log.started.Tasklist),
			Input:                        input,
			ExecutionStartToCloseTimeout: cmp.Or(seconds(opts.ExecutionStartToCloseTimeoutSeconds), a.log.started.ExecutionStartToCloseTimeout),
			TaskStartToCloseTimeout:      cmp.Or(seconds(opts.TaskStartToCloseTimeoutSeconds), a.log.started.TaskStartToCloseTimeout),
			SearchAttributes:             opts.SearchAttributes.fields(),
		},
		keepsAttributes: opts.SearchAttributes == nil,
	}
	panic(thrown)
}

// continuationOf is the decision that closes the run when the function ended
// with reason, an Error that cs.workflow.continueAsNew threw. ok is false for
// anything else. Cadence gives the new run only the search attributes the
// decision names, so a continuation that keeps those of the run names them:
// those of its start, with those its upserts set.
func (a *activation) continuationOf(reason goja.Value) (cadence.ContinueAsNewWorkflowDecision, bool) {
	thrown, ok := reason.(*goja.Object)
	if !ok {
		return cadence.ContinueAsNewWorkflowDecision{}, false
	}
	c, ok := a.continuations[thrown]
	if ok && c.keepsAttributes && len(a.attributes) > 0 {
		c.decision.SearchAttributes = maps.Clone(a.attributes)
	}
	return c.decision, ok
}
