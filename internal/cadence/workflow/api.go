package workflow

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// failMarker is the property of the Error that cs.workflow.fail throws: the
// workflow ends as failed instead of failing its decision task.
const failMarker = "__csWorkflowFail"

// bindWorkflowAPI installs cs.workflow, the workflow API, and cs.cadence,
// which keeps scheduleActivity under the name activities see. A query handler
// may make only the calls that neither decide nor wait (guarded).
func bindWorkflowAPI(rt *goja.Runtime, a *activation) error {
	wf := rt.NewObject()
	for name, fn := range map[string]func(goja.FunctionCall) goja.Value{
		"scheduleActivity":  a.scheduleActivity,
		"sleep":             a.sleep,
		"now":               a.now,
		"random":            a.randomNumber,
		"setQueryHandler":   a.setQueryHandler,
		"sideEffect":        a.sideEffect,
		"waitForSignal":     a.waitForSignal,
		"fail":              a.failWorkflow,
		"cancelRequested":   a.cancelRequested,
		"isCancelRequested": a.isCancelRequested,
		"canceled":          a.canceledWorkflow,
		"signalExternal":    a.signalExternal,
		"cancelExternal":    a.cancelExternal,
		"executeChild":      a.executeChild,
		"continueAsNew":     a.continueAsNew,

		"upsertSearchAttributes": a.upsertSearchAttributes,
		"searchAttributes":       a.readSearchAttributes,

		"executeLocalActivity": a.executeLocalActivity,
	} {
		if err := wf.Set(name, a.guarded(name, fn)); err != nil {
			return err
		}
	}
	cad := rt.NewObject()
	if err := cad.Set("scheduleActivity", a.guarded("scheduleActivity", a.scheduleActivity)); err != nil {
		return err
	}
	cs := rt.NewObject()
	if err := cs.Set("workflow", wf); err != nil {
		return err
	}
	if err := cs.Set("cadence", cad); err != nil {
		return err
	}
	return rt.Set("cs", cs)
}

// bindConsole lets workflow code log: the lines stay with the activation.
func bindConsole(rt *goja.Runtime, a *activation) {
	console := rt.NewObject()
	logFn := func(call goja.FunctionCall) goja.Value {
		args := make([]any, 0, len(call.Arguments))
		for _, arg := range call.Arguments {
			args = append(args, arg.Export())
		}
		a.logs = append(a.logs, fmt.Sprint(args...))
		return goja.Undefined()
	}
	_ = console.Set("log", logFn)
	_ = console.Set("error", logFn)
	_ = rt.Set("console", console)
}

// scheduleActivity is cs.workflow.scheduleActivity(activityType, input,
// options): a promise of the activity's result, which rejects with an Error
// when the activity fails, times out or is canceled. The activity is
// scheduled unless the history has it already; the activities of a run are
// named act-0, act-1, ... in the order the workflow schedules them. The
// promise's cancel() cancels the activity (cancelActivity).
func (a *activation) scheduleActivity(call goja.FunctionCall) goja.Value {
	a.step()
	activityType := call.Argument(0).String()
	if goja.IsUndefined(call.Argument(0)) || activityType == "" {
		panic(a.rt.NewTypeError("scheduleActivity: the activity type is required"))
	}
	input, err := encodeJSON(call.Argument(1))
	if err != nil {
		panic(a.rt.NewTypeError("scheduleActivity: the input is not JSON: " + err.Error()))
	}
	opts, err := activityOptionsOf(call.Argument(2).Export())
	if err != nil {
		panic(a.rt.NewTypeError("scheduleActivity: " + err.Error()))
	}
	id := fmt.Sprintf("act-%d", a.activities)
	a.activities++
	cancel := func() { a.cancelActivity(id, activityType, opts.WaitForCancellation) }
	if scheduled, ok := a.log.scheduled[id]; ok {
		if scheduled.ActivityType != activityType {
			a.fail(fmt.Errorf("workflow: nondeterministic activity at %s: history had %q, code requested %q", id, scheduled.ActivityType, activityType))
		}
		return a.cancelable(a.await(id), cancel)
	}
	decision := opts.decision(id, activityType, input)
	a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionScheduleActivityTask, ScheduleActivityTask: &decision})
	return a.cancelable(a.await(id), cancel)
}

// sleep is cs.workflow.sleep(ms): a promise that resolves once a Cadence
// timer of ms milliseconds, rounded up to whole seconds, fired. Its cancel()
// cancels the timer (cancelTimer).
func (a *activation) sleep(call goja.FunctionCall) goja.Value {
	a.step()
	ms := call.Argument(0).ToFloat()
	if math.IsNaN(ms) || ms < 0 {
		panic(a.rt.NewTypeError("sleep: the duration must be a number of milliseconds"))
	}
	id := fmt.Sprintf("timer-%d", a.timers)
	a.timers++
	if !a.log.timers[id] {
		seconds := max(1, int64(math.Ceil(ms/1000)))
		a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionStartTimer, StartTimer: &cadence.StartTimerDecision{
			TimerID: id, StartToFire: time.Duration(seconds) * time.Second,
		}})
	}
	return a.cancelable(a.await(id), func() { a.cancelTimer(id) })
}

// now is cs.workflow.now(): the workflow's time, in milliseconds since the
// epoch, the same in every replay: the time of the decision task in which
// the workflow first reached this point.
func (a *activation) now(goja.FunctionCall) goja.Value {
	return a.rt.ToValue(a.clock.UnixMilli())
}

// randomNumber is cs.workflow.random(): a number in [0, 1), drawn from a
// generator seeded by the run, so that a replay draws the same.
func (a *activation) randomNumber(goja.FunctionCall) goja.Value {
	return a.rt.ToValue(a.random.Float64())
}

// sideEffect is cs.workflow.sideEffect(fn): the value fn returns, computed
// once and recorded in the history; a replay reads the recorded value and
// does not call fn.
func (a *activation) sideEffect(call goja.FunctionCall) goja.Value {
	a.step()
	fn, ok := goja.AssertFunction(call.Argument(0))
	if !ok {
		panic(a.rt.NewTypeError("sideEffect: the argument must be a function"))
	}
	id := a.sideEffects
	a.sideEffects++
	if recorded, ok := a.log.markers[id]; ok {
		return a.decode(recorded)
	}
	value, err := fn(goja.Undefined())
	if err != nil {
		panic(err)
	}
	encoded, err := encodeJSON(value)
	if err != nil || encoded == nil {
		encoded = []byte("null")
	}
	details, _ := json.Marshal(sideEffect{ID: id, Value: encoded})
	a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionRecordMarker, RecordMarker: &cadence.RecordMarkerDecision{
		MarkerName: sideEffectMarker, Details: details,
	}})
	return a.decode(encoded)
}

// waitForSignal is cs.workflow.waitForSignal(name): a promise of the input of
// the next signal of that name the run receives.
func (a *activation) waitForSignal(call goja.FunctionCall) goja.Value {
	a.step()
	name := call.Argument(0).String()
	p, s := a.promise()
	if queued := a.signals[name]; len(queued) > 0 {
		a.signals[name] = queued[1:]
		if err := s.resolve(a.decode(queued[0])); err != nil {
			a.fail(err)
		}
		return a.rt.ToValue(p)
	}
	a.signalWaiters[name] = append(a.signalWaiters[name], s)
	return a.rt.ToValue(p)
}

// failWorkflow is cs.workflow.fail(reason, details): it throws an Error that,
// when the workflow function ends with it, closes the run as failed.
func (a *activation) failWorkflow(call goja.FunctionCall) goja.Value {
	reason := call.Argument(0).String()
	if goja.IsUndefined(call.Argument(0)) || reason == "" {
		reason = "workflow failed"
	}
	panic(a.jsError(reason, map[string]any{failMarker: true, "details": call.Argument(1)}))
}

// encodeJSON is the JSON of a value the workflow passes, or nothing for
// undefined and null.
func encodeJSON(v goja.Value) ([]byte, error) {
	if v == nil || goja.IsUndefined(v) || goja.IsNull(v) {
		return nil, nil
	}
	return json.Marshal(v.Export())
}
