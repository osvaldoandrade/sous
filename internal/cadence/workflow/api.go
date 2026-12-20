package workflow

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// pendingMarker is the string we throw inside JS when an unresolved
// schedule is requested. The executor recognises it as "the workflow
// suspended on a pending activity" and uses it to differentiate the
// suspension flow from a real error. The marker is intentionally
// opaque to user code: workflow authors should not catch it.
const pendingMarker = "__cs_workflow_pending__"

// activation is the per-execution state the workflow API binding
// reads and writes. The Executor builds one per Execute call.
type activation struct {
	// outcomes is the slot table derived from history, in the order
	// the activities were originally scheduled. scheduleActivity
	// pops from the head of this table on each call.
	outcomes []ActivityOutcome
	// outcomeIdx is the index of the next outcome the workflow will
	// consume. Once it exceeds len(outcomes) the workflow is past
	// the "replay tail" and any new scheduleActivity call emits a
	// fresh ScheduleActivityTask decision.
	outcomeIdx int
	// scheduleSeq is the activity_id counter the workflow uses for
	// freshly-scheduled activities. It starts at len(outcomes) so
	// each replay assigns identical IDs across re-runs of the same
	// history; "act-0", "act-1", ... is the canonical sequence.
	scheduleSeq int64
	// decisions is the ordered list of decisions emitted during
	// this activation. The poller ships these back to Cadence.
	decisions []cadence.Decision
	// logs holds console.log output for the test harness.
	logs []string
	// maxSteps is the runaway-loop cap from Executor.MaxRunSteps.
	maxSteps int
	// stepsConsumed counts scheduleActivity calls in this activation.
	stepsConsumed int
}

// result is the Result of an activation that made its decisions.
func (a *activation) result() Result {
	return Result{Decisions: a.decisions, Logs: a.logs}
}

// logsOnly is the Result of an activation that failed: no decisions.
func (a *activation) logsOnly() Result {
	return Result{Logs: a.logs}
}

// bindWorkflowAPI installs the cs.cadence.scheduleActivity host call
// into the goja runtime. The shape mirrors the activity-side
// cs.cadence binding so user code can pivot from activity to workflow
// without rewriting capability access patterns.
func bindWorkflowAPI(rt *goja.Runtime, state *activation) error {
	csObj := rt.NewObject()
	cad := rt.NewObject()
	if err := cad.Set("scheduleActivity", func(call goja.FunctionCall) goja.Value {
		return state.scheduleActivity(rt, call)
	}); err != nil {
		return err
	}
	if err := csObj.Set("cadence", cad); err != nil {
		return err
	}
	return rt.Set("cs", csObj)
}

// bindConsole drops a console object into the runtime so workflow code can
// log without crashing. The lines are held on the activation for the test
// harness and a future log-shipping hook.
func bindConsole(rt *goja.Runtime, state *activation) {
	console := rt.NewObject()
	logFn := func(call goja.FunctionCall) goja.Value {
		args := make([]any, 0, len(call.Arguments))
		for _, a := range call.Arguments {
			args = append(args, a.Export())
		}
		state.logs = append(state.logs, fmt.Sprint(args...))
		return goja.Undefined()
	}
	_ = console.Set("log", logFn)
	_ = console.Set("error", logFn)
	_ = rt.Set("console", console)
}

// scheduleActivity is cs.cadence.scheduleActivity(activityType, input). On
// replay it returns the result history recorded for the activity, or throws
// its failure; past the end of history it schedules the activity and
// suspends the workflow.
func (a *activation) scheduleActivity(rt *goja.Runtime, call goja.FunctionCall) goja.Value {
	a.stepsConsumed++
	if a.stepsConsumed > a.maxSteps {
		panic(rt.NewGoError(fmt.Errorf("workflow: exceeded max run steps (%d)", a.maxSteps)))
	}
	activityType := call.Argument(0).String()
	if activityType == "" {
		panic(rt.NewGoError(errors.New("scheduleActivity: activity_type is required")))
	}
	input, err := encodeActivityInput(call.Argument(1))
	if err != nil {
		panic(rt.NewGoError(err))
	}
	if a.outcomeIdx < len(a.outcomes) {
		return a.replay(rt, activityType)
	}
	// No history slot left: this is a fresh schedule. The workflow
	// function suspends right after it (a "single-await" workflow does
	// that naturally), so the pending marker short-circuits its body.
	a.schedule(activityType, input)
	panic(rt.NewGoError(errors.New(pendingMarker)))
}

// encodeActivityInput is the JSON of the input a workflow passed to
// scheduleActivity, or nothing when it passed none.
func encodeActivityInput(v goja.Value) ([]byte, error) {
	if goja.IsUndefined(v) || goja.IsNull(v) {
		return nil, nil
	}
	b, err := json.Marshal(v.Export())
	if err != nil {
		return nil, fmt.Errorf("scheduleActivity: input encode failed: %w", err)
	}
	return b, nil
}

// replay consumes the next history outcome: the result of the activity, its
// failure thrown, or a suspension when it has not finished.
func (a *activation) replay(rt *goja.Runtime, activityType string) goja.Value {
	slot := a.outcomes[a.outcomeIdx]
	a.outcomeIdx++
	// A mismatched activity_type between history and current code is a
	// nondeterminism bug. Throw with a clear message so the determinism
	// story at publish time has a runtime backstop.
	if slot.ActivityType != "" && slot.ActivityType != activityType {
		panic(rt.NewGoError(fmt.Errorf(
			"workflow: nondeterministic activity at %s: history had %q, code requested %q",
			slot.ActivityID, slot.ActivityType, activityType,
		)))
	}
	if !slot.Resolved {
		// Scheduled but not completed: suspend until the next decision
		// task delivers the resolution.
		panic(rt.NewGoError(errors.New(pendingMarker)))
	}
	if slot.Failed {
		msg := slot.FailureReason
		if msg == "" {
			msg = "activity failed"
		}
		panic(rt.NewGoError(fmt.Errorf("activity %s failed: %s", slot.ActivityID, msg)))
	}
	if len(slot.ResultBytes) == 0 {
		return goja.Undefined()
	}
	var v any
	if err := json.Unmarshal(slot.ResultBytes, &v); err != nil {
		// Activity payloads that aren't JSON come through as a raw
		// string so the workflow at least has something to inspect.
		return rt.ToValue(string(slot.ResultBytes))
	}
	return rt.ToValue(v)
}

// schedule assigns the next activity ID and records the decision that
// schedules the activity.
func (a *activation) schedule(activityType string, input []byte) {
	actID := fmt.Sprintf("act-%d", a.scheduleSeq)
	a.scheduleSeq++
	a.decisions = append(a.decisions, cadence.Decision{
		Type: cadence.DecisionScheduleActivityTask,
		ScheduleActivityTask: &cadence.ScheduleActivityTaskDecision{
			ActivityID:   actID,
			ActivityType: activityType,
			InputBase64:  base64.StdEncoding.EncodeToString(input),
		},
	})
}
