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
	if !a.dropStart(id) && !a.log.timerCancels[id] {
		a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionCancelTimer, CancelTimer: &cadence.CancelTimerDecision{TimerID: id}})
	}
	a.abandon(id, waiter, a.jsError("timer "+id+" canceled", map[string]any{"timerId": id, "kind": "canceled"}))
}

// cancelActivity is the cancel() of the promise of a scheduleActivity. An
// activity that ended, at this point of the replay, or whose cancellation
// was asked already stays as it is. One whose ScheduleActivityTask decision
// is one of this task's is not scheduled at all, and its promise rejects at
// once. One the history scheduled is asked to cancel with a
// RequestCancelActivityTask decision, unless the history has the
// ActivityTaskCancelRequested or RequestCancelActivityTaskFailed of that
// request already. Its promise rejects at once too, and what the history has
// of its end after this point reaches nobody, unless the workflow waits for
// the cancellation (waitForCancellation): then the promise settles by how
// the activity ends.
func (a *activation) cancelActivity(id, activityType string, waitForCancellation bool) {
	waiter, ok := a.waiting[id]
	if !ok || a.canceling[id] {
		return
	}
	reason := a.jsError("activity "+id+" canceled: canceled", map[string]any{
		"activityId": id, "activityType": activityType, "kind": "canceled", "reason": "canceled", "details": goja.Undefined(),
	})
	if a.dropStart(id) {
		a.abandon(id, waiter, reason)
		return
	}
	if !a.log.activityCancels[id] {
		a.decisions = append(a.decisions, cadence.Decision{
			Type:                      cadence.DecisionRequestCancelActivityTask,
			RequestCancelActivityTask: &cadence.RequestCancelActivityTaskDecision{ActivityID: id},
		})
	}
	if waitForCancellation {
		a.canceling[id] = true
		return
	}
	a.abandon(id, waiter, reason)
}

// abandon rejects the promise of what id names, a timer or an activity, with
// reason, and leaves to nobody what the history has of its end after this
// point of the replay.
func (a *activation) abandon(id string, waiter settle, reason goja.Value) {
	delete(a.waiting, id)
	a.canceled[id] = true
	if err := waiter.reject(reason); err != nil {
		a.fail(err)
	}
}

// dropStart removes the decision of this task that starts the timer or
// schedules the activity id, and reports whether there was one.
func (a *activation) dropStart(id string) bool {
	i := slices.IndexFunc(a.decisions, func(d cadence.Decision) bool {
		return d.StartTimer != nil && d.StartTimer.TimerID == id ||
			d.ScheduleActivityTask != nil && d.ScheduleActivityTask.ActivityID == id
	})
	if i < 0 {
		return false
	}
	a.decisions = slices.Delete(a.decisions, i, i+1)
	return true
}
