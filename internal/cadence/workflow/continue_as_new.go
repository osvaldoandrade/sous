package workflow

import (
	"cmp"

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
}

// continueAsNew is cs.workflow.continueAsNew(input, options): it throws an
// Error that, when the workflow function ends with it, closes the run and
// starts a new run under the same workflow ID, with input. The new run has
// the workflow type, the task list and the timeouts of this one, read from
// its WorkflowExecutionStarted event, unless options name others.
func (a *activation) continueAsNew(call goja.FunctionCall) goja.Value {
	a.step()
	input := a.jsonArgument("continueAsNew", call.Argument(0))
	opts := optionsArgument[continueOptions](a, "continueAsNew", call.Argument(1))
	thrown := a.jsError("the run continues as new", nil).ToObject(a.rt)
	a.continuations[thrown] = cadence.ContinueAsNewWorkflowDecision{
		WorkflowType:                 cmp.Or(opts.WorkflowType, a.task.WorkflowType),
		Tasklist:                     cmp.Or(opts.TaskList, a.log.started.Tasklist),
		Input:                        input,
		ExecutionStartToCloseTimeout: cmp.Or(seconds(opts.ExecutionStartToCloseTimeoutSeconds), a.log.started.ExecutionStartToCloseTimeout),
		TaskStartToCloseTimeout:      cmp.Or(seconds(opts.TaskStartToCloseTimeoutSeconds), a.log.started.TaskStartToCloseTimeout),
	}
	panic(thrown)
}

// continuationOf is the decision that closes the run when the function ended
// with reason, an Error that cs.workflow.continueAsNew threw. ok is false for
// anything else.
func (a *activation) continuationOf(reason goja.Value) (cadence.ContinueAsNewWorkflowDecision, bool) {
	thrown, ok := reason.(*goja.Object)
	if !ok {
		return cadence.ContinueAsNewWorkflowDecision{}, false
	}
	continuation, ok := a.continuations[thrown]
	return continuation, ok
}
