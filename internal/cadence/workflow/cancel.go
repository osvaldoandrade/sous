package workflow

import (
	"slices"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// cancelable gives a promise the method cancel(), which calls cancel. A
// cancel decides, so a query handler may not call it (guarded).
func (a *activation) cancelable(promise goja.Value, cancel func()) goja.Value {
	obj := promise.ToObject(a.rt)
	err := obj.Set("cancel", a.guarded("cancel", func(goja.FunctionCall) goja.Value {
		a.step()
		cancel()
		return goja.Undefined()
	}))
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

// cancelMarker is the property of the Error that cs.workflow.canceled throws:
// the workflow ends the run as canceled instead of failing its decision task.
const cancelMarker = "__csWorkflowCancel"

// cancelRequest is a request to cancel the run: why, and who asked.
type cancelRequest struct {
	cause, identity string
}

// value is the request as the workflow gets it, a new object each time.
func (r *cancelRequest) value() map[string]any {
	return map[string]any{"cause": r.cause, "identity": r.identity}
}

// requestCancel brings the request to cancel the run to the workflow: it
// resolves the waits for it, and the workflow sees it from this point of the
// replay on. Cadence records one request a run; a second changes nothing.
func (a *activation) requestCancel(ev cadence.HistoryEvent) error {
	if a.cancelRequest != nil {
		return nil
	}
	a.cancelRequest = &cancelRequest{cause: ev.Cause, identity: ev.Identity}
	waiters := a.cancelWaiters
	a.cancelWaiters = nil
	for _, waiter := range waiters {
		if err := waiter.resolve(a.cancelRequest.value()); err != nil {
			return err
		}
	}
	return nil
}

// cancelRequested is cs.workflow.cancelRequested(): a promise of the request
// to cancel the run, { cause, identity }, resolved at once when the replay
// reached it already.
func (a *activation) cancelRequested(goja.FunctionCall) goja.Value {
	a.step()
	p, s := a.promise()
	if a.cancelRequest == nil {
		a.cancelWaiters = append(a.cancelWaiters, s)
		return a.rt.ToValue(p)
	}
	if err := s.resolve(a.cancelRequest.value()); err != nil {
		a.fail(err)
	}
	return a.rt.ToValue(p)
}

// isCancelRequested is cs.workflow.isCancelRequested(): whether someone asked
// to cancel the run, at this point of the replay. The end of the history
// would not do: a request that came after the workflow reached this point
// would change what it decided there.
func (a *activation) isCancelRequested(goja.FunctionCall) goja.Value {
	return a.rt.ToValue(a.cancelRequest != nil)
}

// canceledWorkflow is cs.workflow.canceled(details): it throws an Error that,
// when the workflow function ends with it, closes the run as canceled with
// details. Cadence closes a run as canceled whether or not someone asked to
// cancel it, and so does canceled.
func (a *activation) canceledWorkflow(call goja.FunctionCall) goja.Value {
	panic(a.jsError("workflow canceled", map[string]any{cancelMarker: true, "details": call.Argument(0)}))
}
