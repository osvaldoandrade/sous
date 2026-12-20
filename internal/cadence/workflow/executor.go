package workflow

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// Executor runs a workflow function against a DecisionTask, applies
// history-derived activity resolutions, and collects the new
// Decisions the function produced. The Executor is stateless: it
// holds no per-run state of its own, so the same instance can drive
// many concurrent DecisionTasks. All per-run state lives on the
// activation struct constructed in Execute.
//
// The MVP exposes only one user-visible API: cs.cadence.scheduleActivity.
// See package doc for the list of features deferred to the E8.01
// follow-up.
type Executor struct {
	// MaxRunSteps caps the number of activity-schedule resolutions
	// one activation may pop from history. It exists to keep a
	// runaway loop in a malformed workflow from spinning forever on
	// a single DecisionTask. Zero means use defaultMaxRunSteps.
	MaxRunSteps int
}

// defaultMaxRunSteps is the safety cap when an Executor is
// constructed without an explicit MaxRunSteps. A workflow with more
// than 10,000 activities resolved in a single activation is almost
// certainly a bug; production workflows hit the
// DecisionTaskTimeout long before this limit.
const defaultMaxRunSteps = 10_000

// Result is what Execute returns to the poller. Decisions is the
// ordered list of decisions to ship back to Cadence via
// RespondDecisionTaskCompleted. Logs is the captured console.log
// output from the workflow function; reserved for future surfacing
// in cs-control's activation log endpoint (today the poller just
// drops it on the floor).
type Result struct {
	Decisions []cadence.Decision
	Logs      []string
}

// Execute runs the workflow function from the supplied bundle source
// against the DecisionTask's history. The function source is the raw
// JS body of function.js — the executor wraps it the same way the
// activity runner does so `export default` lands on globalThis.
//
// Result.Decisions contains either:
//
//   - One or more ScheduleActivityTask decisions (the workflow
//     suspended waiting for activity results).
//   - Exactly one CompleteWorkflowExecution decision (the workflow
//     returned a value).
//
// An error from Execute means the workflow function itself threw a
// non-pending exception (i.e., user-visible bug or activity-failure
// propagated through scheduleActivity). The poller surfaces this as
// a RespondDecisionTaskFailed reply in production; the v0.1 MVP only
// covers the happy paths and tests these errors via the executor
// API directly.
//
// The workflow runs in memory, without I/O, so it takes no context.
func (e *Executor) Execute(_ context.Context, functionSrc []byte, task *cadence.DecisionTask) (Result, error) {
	if task == nil {
		return Result{}, errors.New("workflow executor: nil decision task")
	}
	outcomes := WalkActivityOutcomes(task.History)
	state := &activation{
		outcomes:    outcomes,
		maxSteps:    e.maxSteps(),
		scheduleSeq: int64(len(outcomes)),
	}

	rt := goja.New()
	if err := bindWorkflowAPI(rt, state); err != nil {
		return Result{}, err
	}
	bindConsole(rt, state)
	handler, err := loadHandler(rt, functionSrc)
	if err != nil {
		return Result{}, err
	}
	// The workflow function gets an `input` payload built from the first
	// WorkflowExecutionStarted event (when present) and a `ctx` shape that
	// mirrors the activity runner's surface, so that the cs-js author
	// surface stays symmetrical between the two kinds.
	val, runErr := handler(goja.Undefined(), rt.ToValue(workflowInput(task)), rt.ToValue(workflowContext(task)))
	return state.finish(val, runErr)
}

func (e *Executor) maxSteps() int {
	if e.MaxRunSteps > 0 {
		return e.MaxRunSteps
	}
	return defaultMaxRunSteps
}

// loadHandler evaluates the workflow source and returns its default export.
func loadHandler(rt *goja.Runtime, functionSrc []byte) (goja.Callable, error) {
	// The runner's transformESModule path is the canonical wrapper
	// for `export default` modules. The workflow executor uses a
	// trimmed-down version: we only need to land the default export
	// on globalThis so we can locate the handler.
	if _, err := rt.RunString(wrapWorkflowSource(string(functionSrc))); err != nil {
		return nil, fmt.Errorf("workflow: source eval failed: %w", err)
	}
	handler, ok := goja.AssertFunction(rt.Get("__cs_workflow_default"))
	if !ok {
		return nil, errors.New("workflow: default export not found")
	}
	return handler, nil
}

// workflowContext is the `ctx` the workflow function gets.
func workflowContext(task *cadence.DecisionTask) map[string]any {
	return map[string]any{
		"workflow_id":   task.WorkflowID,
		"run_id":        task.RunID,
		"workflow_type": task.WorkflowType,
	}
}

// finish turns what the workflow function did into the Result of the task:
// the decisions it made when it suspended on an activity, or the completion
// of the workflow when it returned a value.
func (a *activation) finish(val goja.Value, runErr error) (Result, error) {
	if runErr != nil {
		// goja wraps thrown values in *goja.Exception; the pendingMarker
		// in it means "suspend".
		if isPendingException(runErr) {
			return a.result(), nil
		}
		return a.logsOnly(), fmt.Errorf("workflow: handler error: %w", runErr)
	}
	// `async function` handlers return a Promise even when their
	// body threw synchronously. Inspect the promise state so the
	// pendingMarker still maps to "suspend" and a rejected promise
	// surfaces as an executor error.
	if prom, ok := val.Export().(*goja.Promise); ok {
		switch prom.State() {
		case goja.PromiseStatePending:
			// A truly pending promise means the workflow used a timer or
			// some other async API the MVP doesn't yet support, which the
			// activity runner refuses the same way.
			return a.logsOnly(), errors.New("workflow: pending promise is not supported (use cs.cadence.scheduleActivity)")
		case goja.PromiseStateRejected:
			msg := "promise rejected"
			if reason := prom.Result(); reason != nil {
				msg = reason.String()
			}
			if strings.Contains(msg, pendingMarker) {
				return a.result(), nil
			}
			return a.logsOnly(), fmt.Errorf("workflow: handler error: %s", msg)
		case goja.PromiseStateFulfilled:
			val = prom.Result()
		}
	}
	return a.complete(val)
}

// complete closes the workflow with the value its function returned. The MVP
// serialises it as JSON; a future codec hook on the WorkerBinding can swap
// the encoding without changing the executor surface.
func (a *activation) complete(val goja.Value) (Result, error) {
	encoded, err := json.Marshal(val.Export())
	if err != nil {
		return a.logsOnly(), fmt.Errorf("workflow: result encode failed: %w", err)
	}
	a.decisions = append(a.decisions, cadence.Decision{
		Type: cadence.DecisionCompleteWorkflowExecution,
		CompleteWorkflowExecution: &cadence.CompleteWorkflowDecision{
			ResultBase64: base64.StdEncoding.EncodeToString(encoded),
		},
	})
	return a.result(), nil
}
