package workflow

import (
	"slices"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// cancelable gives a promise the method cancel(), which calls cancel.
func (a *activation) cancelable(promise goja.Value, cancel func()) goja.Value {
	obj := promise.ToObject(a.rt)
	err := obj.Set("cancel", func(goja.FunctionCall) goja.Value {
		a.step()
		cancel()
		return goja.Undefined()
	})
	if err != nil {
		a.fail(err)
	}
	return obj
}

// cancelTimer is the cancel() of the promise of a sleep. A timer that fired,
// at this point of the replay, or was canceled already stays as it is.
// Otherwise its promise rejects at once, and a TimerFired the history has
// for it later reaches nobody. A timer whose StartTimer decision is one of
// this task's is not started at all; one the history started is canceled
// with a CancelTimer decision, unless the history has the TimerCanceled or
// CancelTimerFailed of that decision already.
func (a *activation) cancelTimer(id string) {
	waiter, ok := a.waiting[id]
	if !ok {
		return
	}
	delete(a.waiting, id)
	a.canceled[id] = true
	if !a.dropStart(id) && !a.log.timerCancels[id] {
		a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionCancelTimer, CancelTimer: &cadence.CancelTimerDecision{TimerID: id}})
	}
	if err := waiter.reject(a.jsError("timer "+id+" canceled", map[string]any{"timerId": id, "kind": "canceled"})); err != nil {
		a.fail(err)
	}
}

// dropStart removes the decision of this task that starts the timer id, and
// reports whether there was one.
func (a *activation) dropStart(id string) bool {
	i := slices.IndexFunc(a.decisions, func(d cadence.Decision) bool {
		return d.StartTimer != nil && d.StartTimer.TimerID == id
	})
	if i < 0 {
		return false
	}
	a.decisions = slices.Delete(a.decisions, i, i+1)
	return true
}
