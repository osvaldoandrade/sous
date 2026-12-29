// Package workflow runs the workflow functions of Sous, written in cs-js, for
// the decision tasks of Cadence. A decision task carries the history of a
// run; the executor replays the function against it and returns the decisions
// the function makes past the end of the history.
//
// The workflow API, cs.workflow:
//
//   - scheduleActivity(activityType, input, options): a promise of the
//     activity's result (also cs.cadence.scheduleActivity);
//   - executeLocalActivity(activityType, input, options): a promise of the
//     result of an activity that runs in the decision task itself;
//   - sleep(ms): a promise that resolves when a Cadence timer fires;
//   - now(): the workflow's time, in milliseconds since the epoch;
//   - random(): a number in [0, 1), the same in every replay;
//   - sideEffect(fn): fn's value, recorded once in the history;
//   - waitForSignal(name): a promise of the input of the next signal of that
//     name;
//   - setQueryHandler(queryType, fn): answers the queries of that type with
//     what fn returns;
//   - fail(reason, details): ends the run as failed.
//
// The promises of scheduleActivity and sleep have the method cancel(). A
// timer or an activity whose start is a decision of the same task is not
// started; one the history started is canceled (CancelTimer,
// RequestCancelActivityTask) unless it ended at that point of the replay.
// The promise rejects at once with an Error of kind "canceled", except that
// of an activity scheduled with the option waitForCancellation, which
// settles by how the activity ends.
//
// A local activity is run by the Executor's LocalActivity, in the decision
// task in which the workflow asks for it, and Cadence sees no activity task:
// the decision task records the outcome in a marker (LocalActivity), from
// which every replay settles the promise. The local activities a workflow
// asked for run at once, once the history is replayed, and each marker is
// recorded when its local activity ends, before what the workflow decides
// with the result. Those a workflow function leaves behind when it ends are
// not run. Their promises have no cancel().
//
// The cancellation of the run, which someone asks of Cadence
// (WorkflowExecutionCancelRequested), is the workflow's to honor:
//
//   - cancelRequested(): a promise that resolves, with { cause, identity },
//     once the run is asked to cancel;
//   - isCancelRequested(): whether it was, at this point of the replay;
//   - canceled(details): ends the run as canceled (CancelWorkflowExecution),
//     asked or not.
//
// The calls that reach other runs:
//
//   - executeChild(workflowType, input, options): a promise of the result of
//     a child workflow, with started (a promise of its { workflowId, runId }),
//     signal(name, input) and cancel();
//   - signalExternal(workflowId, runId, signalName, input, options): a promise
//     that resolves once Cadence delivered the signal to the run;
//   - cancelExternal(workflowId, runId, options): a promise that resolves once
//     Cadence recorded the cancel request in the run;
//   - continueAsNew(input, options): closes the run and starts a new run under
//     the same workflow ID.
//
// Cadence knows no tenants, so a call may name a domain other than its run's
// only when the Executor allows it (OtherDomain).
//
// The search attributes of the run, by which Cadence indexes it:
//
//   - searchAttributes(): those the run has at this point of the replay,
//     the ones it started with and the ones it set since;
//   - upsertSearchAttributes(attributes): sets the attributes named, each to
//     its value as JSON (UpsertWorkflowSearchAttributes).
//
// executeChild and continueAsNew take the option searchAttributes. A child
// started without it has none, and a run that continues as new without it
// keeps its own.
//
// Workflow code must give the same decisions for the same history; the
// determinism linter (internal/cadence/determinism) refuses the usual
// sources of nondeterminism at publish time.
//
// Queries are answered once the history is replayed: the query of a query
// task, and the queries Cadence attached to a decision task. A handler runs
// at once and may not decide or wait: in a handler, every call of cs.workflow
// but now, random, setQueryHandler and searchAttributes throws. A query
// without a handler, or whose handler throws, is answered as failed. Every
// workflow answers __stack_trace with what it waits for.
package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// Executor runs workflow functions. It holds no state of a run, so one
// Executor may run any number of decision tasks at once.
type Executor struct {
	// MaxRunSteps bounds the calls of the workflow API in one run, against
	// a workflow that loops for ever. Zero means defaultMaxRunSteps.
	MaxRunSteps int
	// Timeout bounds the time the JavaScript of a run takes, which must
	// stay below the decision task's timeout. The time a run waits for its
	// local activities does not count. Zero means defaultTimeout.
	Timeout time.Duration
	// OtherDomain says whether a workflow may name a domain other than its
	// run's, where executeChild, signalExternal and cancelExternal take
	// one. Nil allows none. It must be safe for concurrent use.
	OtherDomain func(domain string) bool
	// LocalActivity runs the local activities of the workflows, one call
	// each, any number at once. Nil means the executor has none: a
	// workflow's executeLocalActivity throws.
	LocalActivity LocalActivityFunc
}

const (
	defaultMaxRunSteps = 10_000
	defaultTimeout     = 5 * time.Second
)

// errTooLong stops a workflow function that ran past the executor's Timeout.
var errTooLong = errors.New("workflow: the function ran past its time limit")

// Result is what a run of a workflow function decided, and what it answered.
type Result struct {
	// Decisions are the decisions to answer the decision task with, in the
	// order the workflow made them: the closing of the run comes last.
	Decisions []cadence.Decision
	// QueryResult is the answer to the query of a query task (task.Query);
	// the zero value for a decision task.
	QueryResult cadence.QueryResult
	// QueryResults are the answers to the queries Cadence attached to a
	// decision task (task.Queries), by query ID.
	QueryResults map[string]cadence.QueryResult
	// Logs are what the function wrote with console.log.
	Logs []string
}

// Execute replays the workflow function of functionSrc (the source of its
// function.js) against the history of task and returns its decisions, and the
// answers to the queries of the task. An error means the workflow could not
// decide: its source does not load, the function threw, or the history
// contradicts what it does. The poller answers such a task with
// RespondDecisionTaskFailed, and Cadence tries the decision again; a query
// task it answers as failed.
func (e *Executor) Execute(ctx context.Context, functionSrc []byte, task *cadence.DecisionTask) (Result, error) {
	if task == nil {
		return Result{}, errors.New("workflow executor: nil decision task")
	}
	rt := goja.New()
	a := newActivation(rt, newReplayLog(task.History), task, e.maxSteps())
	a.otherDomain, a.localActivity = e.OtherDomain, e.LocalActivity
	watch := newStopwatch(ctx, rt, e.timeout())
	defer watch.pause()
	if err := bindWorkflowAPI(rt, a); err != nil {
		return Result{}, err
	}
	bindConsole(rt, a)
	handler, err := loadHandler(rt, functionSrc)
	if err != nil {
		return a.logsOnly(), err
	}
	val, runErr := handler(goja.Undefined(), rt.ToValue(workflowInput(task)), rt.ToValue(workflowContext(task)))
	if runErr == nil {
		runErr = a.replay()
	}
	// A query decides nothing, so it runs nothing: the local activities its
	// replay asked for stay pending.
	if runErr == nil && task.Query == nil {
		runErr = a.runLocalActivities(ctx, val, watch)
	}
	res, err := a.finish(val, runErr)
	if err == nil {
		a.answerQueries(task, runErr != nil || settled(val), &res)
	}
	return res, err
}

// settled reports whether what the workflow function returned has settled:
// a value, or a promise that resolved or rejected.
func settled(val goja.Value) bool {
	p, ok := val.Export().(*goja.Promise)
	return !ok || p.State() != goja.PromiseStatePending
}

func (e *Executor) maxSteps() int {
	if e.MaxRunSteps > 0 {
		return e.MaxRunSteps
	}
	return defaultMaxRunSteps
}

// timeout is the executor's Timeout. A run whose context ends sooner is
// stopped then (stopwatch).
func (e *Executor) timeout() time.Duration {
	if e.Timeout > 0 {
		return e.Timeout
	}
	return defaultTimeout
}

// loadHandler evaluates the workflow source and returns its default export.
func loadHandler(rt *goja.Runtime, functionSrc []byte) (goja.Callable, error) {
	if _, err := rt.RunString(wrapWorkflowSource(string(functionSrc))); err != nil {
		return nil, fmt.Errorf("workflow: source eval failed: %w", err)
	}
	handler, ok := goja.AssertFunction(rt.Get("__cs_workflow_default"))
	if !ok {
		return nil, errors.New("workflow: default export not found")
	}
	return handler, nil
}

// workflowContext is the ctx the workflow function gets.
func workflowContext(task *cadence.DecisionTask) map[string]any {
	return map[string]any{
		"workflow_id":   task.WorkflowID,
		"run_id":        task.RunID,
		"workflow_type": task.WorkflowType,
		"domain":        task.Domain,
		"attempt":       task.Attempt,
	}
}

// finish turns how the function ended into the result of the task: the
// closing of the run when it returned, failed or canceled the workflow, or
// continued it as new, the decisions alone while it waits, and an error when
// it threw.
func (a *activation) finish(val goja.Value, runErr error) (Result, error) {
	if a.fatal != nil {
		return a.logsOnly(), a.fatal
	}
	if runErr != nil {
		return a.threw(runErr)
	}
	prom, ok := val.Export().(*goja.Promise)
	if !ok {
		return a.complete(val)
	}
	switch prom.State() {
	case goja.PromiseStateFulfilled:
		return a.complete(prom.Result())
	case goja.PromiseStateRejected:
		return a.rejected(prom.Result())
	default:
		// The workflow waits for what the history has not ended yet.
		return a.result(), nil
	}
}

// threw is the result of a function that threw: the failure or the
// cancellation of the workflow when it threw what cs.workflow.fail or
// cs.workflow.canceled throws, its continuation as new when it threw what
// cs.workflow.continueAsNew throws, an error otherwise.
func (a *activation) threw(err error) (Result, error) {
	var thrown *goja.Exception
	if errors.As(err, &thrown) {
		return a.rejected(thrown.Value())
	}
	return a.logsOnly(), fmt.Errorf("workflow: %w", err)
}

// rejected is the result of a function whose promise rejected with reason.
func (a *activation) rejected(reason goja.Value) (Result, error) {
	if obj, ok := marked(reason, failMarker); ok {
		details, _ := encodeJSON(obj.Get("details"))
		a.decisions = append(a.decisions, cadence.Decision{
			Type:                  cadence.DecisionFailWorkflowExecution,
			FailWorkflowExecution: &cadence.FailWorkflowDecision{Reason: obj.Get("message").String(), Details: details},
		})
		return a.result(), nil
	}
	if obj, ok := marked(reason, cancelMarker); ok {
		details, _ := encodeJSON(obj.Get("details"))
		a.decisions = append(a.decisions, cadence.Decision{
			Type:                    cadence.DecisionCancelWorkflowExecution,
			CancelWorkflowExecution: &cadence.CancelWorkflowDecision{Details: details},
		})
		return a.result(), nil
	}
	if continuation, ok := a.continuationOf(reason); ok {
		a.decisions = append(a.decisions, cadence.Decision{
			Type:                           cadence.DecisionContinueAsNewWorkflowExecution,
			ContinueAsNewWorkflowExecution: &continuation,
		})
		return a.result(), nil
	}
	message := "workflow failed"
	if reason != nil {
		message = reason.String()
	}
	return a.logsOnly(), fmt.Errorf("workflow: handler error: %s", message)
}

// marked is reason as an object when it carries marker, the property of the
// Errors that cs.workflow.fail and cs.workflow.canceled throw.
func marked(reason goja.Value, marker string) (*goja.Object, bool) {
	obj, ok := reason.(*goja.Object)
	if !ok || obj.Get(marker) == nil || !obj.Get(marker).ToBoolean() {
		return nil, false
	}
	return obj, true
}

// complete closes the run with the value the function returned, as JSON.
func (a *activation) complete(val goja.Value) (Result, error) {
	var exported any
	if val != nil {
		exported = val.Export()
	}
	encoded, err := json.Marshal(exported)
	if err != nil {
		return a.logsOnly(), fmt.Errorf("workflow: result encode failed: %w", err)
	}
	a.decisions = append(a.decisions, cadence.Decision{
		Type:                      cadence.DecisionCompleteWorkflowExecution,
		CompleteWorkflowExecution: &cadence.CompleteWorkflowDecision{Result: encoded},
	})
	return a.result(), nil
}

// result is the Result of an activation that made its decisions.
func (a *activation) result() Result {
	return Result{Decisions: a.decisions, Logs: a.logs}
}

// logsOnly is the Result of an activation that failed: no decisions.
func (a *activation) logsOnly() Result {
	return Result{Logs: a.logs}
}
