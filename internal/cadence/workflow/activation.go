package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"time"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// settle resolves or rejects a promise the workflow awaits.
type settle struct {
	resolve func(any) error
	reject  func(any) error
}

// activation is one run of a workflow function over the history of a
// decision task. The function runs from the start; then the events of the
// history reach it in their order, each settling the promise of what it ended
// (an activity, a timer, a wait for a signal, a local activity, a child
// workflow, a signal or a cancel request sent to another run), and the
// function goes on as it did when the event first happened. What it does that
// the history does not have yet are the decisions of the task.
type activation struct {
	rt  *goja.Runtime
	log *replayLog
	// task is the decision task: the run's IDs, domain and workflow type.
	task *cadence.DecisionTask
	// otherDomain says whether the workflow may name a domain other than
	// its run's (Executor.OtherDomain); nil allows none.
	otherDomain func(domain string) bool
	// clock is the workflow's time (cs.workflow.now).
	clock time.Time
	// random draws the numbers of cs.workflow.random, the same for every
	// replay of a run.
	random *rand.Rand

	decisions []cadence.Decision
	logs      []string

	// The counters that name what the workflow does, in the order it does
	// it, so that a replay gives each the name it had.
	activities, timers, sideEffects int
	// children, signalsSent and cancelsSent name the child workflows the
	// workflow starts and the signals and cancel requests it sends.
	children, signalsSent, cancelsSent int
	// localActivity runs the local activities (Executor.LocalActivity); nil
	// when the executor has none. locals names those the workflow asks for.
	// asked are those of them whose outcome the history does not have, in
	// the order the workflow asked, and launched how many of asked run or
	// ended already.
	localActivity LocalActivityFunc
	locals        int
	asked         []LocalActivityRequest
	launched      int
	// continuations are the Errors that cs.workflow.continueAsNew threw,
	// each with the decision that closes the run when the function ends
	// with it.
	continuations map[*goja.Object]continuation
	// upserts counts the upserts of search attributes the workflow made,
	// which finds each in the history, and attributes are the search
	// attributes of the run where the workflow stands: those of its start,
	// with those its upserts set.
	upserts    int
	attributes map[string]json.RawMessage

	// waiting holds the promises that wait for an activity ("act-N") or a
	// timer ("timer-N") the history has not ended yet; ended holds those
	// the history ended before the workflow asked for them. A local
	// activity ("local-N") waits there too, and so do the calls to other
	// runs: a child ("child-N", and "child-N/started" for its start), a
	// signal ("signal-N") and a cancel request ("cancel-N").
	waiting map[string]settle
	ended   map[string]cadence.HistoryEvent
	// canceled holds what the workflow canceled without waiting for its
	// end: an end the history has for it after the cancel reaches nobody.
	// canceling holds the activities it canceled and waits for: their
	// promises settle by how they end.
	canceled  map[string]bool
	canceling map[string]bool

	// signals are the signals received that nothing waited for, by name,
	// and signalWaiters the waits for a signal that has not come.
	signals       map[string][][]byte
	signalWaiters map[string][]settle

	// cancelRequest is the request to cancel the run, once the replay
	// reached it, and cancelWaiters the waits for it until then.
	cancelRequest *cancelRequest
	cancelWaiters []settle

	// query holds the query handlers the workflow set.
	query queryState

	steps, maxSteps int
	// fatal is a failure of the run that the workflow cannot catch, such
	// as a decision the history contradicts.
	fatal error
}

func newActivation(rt *goja.Runtime, log *replayLog, task *cadence.DecisionTask, maxSteps int) *activation {
	seed := fnv.New64a()
	_, _ = seed.Write([]byte(task.RunID))
	attributes := make(map[string]json.RawMessage, len(log.started.SearchAttributes))
	maps.Copy(attributes, log.started.SearchAttributes)
	return &activation{
		rt:   rt,
		log:  log,
		task: task,
		// Determinism, not secrecy: a replay must draw the same numbers.
		random:        rand.New(rand.NewPCG(seed.Sum64(), 0x5ec0de)), //nolint:gosec // a seeded generator is what makes replays draw the same numbers
		clock:         log.start,
		continuations: map[*goja.Object]continuation{},
		attributes:    attributes,
		waiting:       map[string]settle{},
		ended:         map[string]cadence.HistoryEvent{},
		canceled:      map[string]bool{},
		canceling:     map[string]bool{},
		signals:       map[string][][]byte{},
		signalWaiters: map[string][]settle{},
		maxSteps:      maxSteps,
	}
}

// replay brings the events of the history to the workflow, in order.
func (a *activation) replay() error {
	for i, ev := range a.log.events {
		if a.fatal != nil {
			return a.fatal
		}
		if err := a.deliver(i, ev); err != nil {
			return err
		}
	}
	return a.fatal
}

// deliver brings one event to the workflow: the end of an activity or a
// timer, a signal, the request to cancel the run, the outcome of a local
// activity, or what became of a child workflow, a signal or a cancel request
// sent to another run. Others say nothing the workflow waits for.
func (a *activation) deliver(i int, ev cadence.HistoryEvent) error {
	switch {
	case isActivityOutcome(ev.Type):
		id, ok := a.log.activityOf[ev.ScheduledEventID]
		if !ok {
			return nil
		}
		a.clock = a.log.clocks[i]
		return a.end(id, ev)
	case ev.Type == cadence.EventTimerFired:
		a.clock = a.log.clocks[i]
		return a.end(ev.TimerID, ev)
	case ev.Type == cadence.EventWorkflowExecutionSignaled:
		a.clock = a.log.clocks[i]
		return a.signal(ev.SignalName, ev.Payload)
	case ev.Type == cadence.EventWorkflowExecutionCancelRequested:
		a.clock = a.log.clocks[i]
		return a.requestCancel(ev)
	case isOtherRunOutcome(ev.Type):
		return a.endOtherRun(i, ev)
	case ev.Type == cadence.EventMarkerRecorded:
		// The workflow got the outcome of a local activity in the decision
		// task that recorded it, whose time the clock has already: the
		// events between the start of that task and the marker are its own
		// decisions.
		if rec, ok := a.log.locals[localIDOf(ev)]; ok && rec.event == ev.ID {
			return a.end(rec.ID, ev)
		}
		return nil
	default:
		return nil
	}
}

// end settles the promise of what the event ended, or keeps the event for the
// workflow to find when it asks. The end of what the workflow canceled
// without waiting reaches nobody.
func (a *activation) end(id string, ev cadence.HistoryEvent) error {
	if a.canceled[id] {
		return nil
	}
	waiter, ok := a.waiting[id]
	if !ok {
		a.ended[id] = ev
		return nil
	}
	delete(a.waiting, id)
	return a.settleWith(waiter, ev)
}

// settleWith settles a promise as the event says: an activity's result or
// failure, the firing of a timer, the outcome of a local activity, or what
// became of a call to another run.
func (a *activation) settleWith(waiter settle, ev cadence.HistoryEvent) error {
	if rec, ok := localRecordOf(ev); ok {
		if rec.Kind != "" {
			return waiter.reject(a.localActivityError(rec))
		}
		return waiter.resolve(a.decode(payloadOf(rec.Result, rec.ResultBase64)))
	}
	if value, rejected, ok := a.otherRunOutcome(ev); ok {
		if rejected {
			return waiter.reject(value)
		}
		return waiter.resolve(value)
	}
	if ev.Type == cadence.EventTimerFired {
		return waiter.resolve(goja.Undefined())
	}
	outcome := activityOutcome{event: ev}
	if outcome.failed() {
		return waiter.reject(a.activityError(outcome))
	}
	return waiter.resolve(a.decode(ev.Payload))
}

// signal hands a signal to the first wait for it, or keeps it for the next.
func (a *activation) signal(name string, input []byte) error {
	if waiters := a.signalWaiters[name]; len(waiters) > 0 {
		a.signalWaiters[name] = waiters[1:]
		return waiters[0].resolve(a.decode(input))
	}
	a.signals[name] = append(a.signals[name], input)
	return nil
}

// promise returns a new pending promise and how to settle it.
func (a *activation) promise() (*goja.Promise, settle) {
	p, resolve, reject := a.rt.NewPromise()
	return p, settle{resolve: resolve, reject: reject}
}

// await returns the promise of what id names: settled already when the
// history ended it, pending until it does otherwise.
func (a *activation) await(id string) goja.Value {
	p, s := a.promise()
	if ev, ok := a.ended[id]; ok {
		delete(a.ended, id)
		if err := a.settleWith(s, ev); err != nil {
			a.fail(err)
		}
		return a.rt.ToValue(p)
	}
	a.waiting[id] = s
	return a.rt.ToValue(p)
}

// step counts a call of the workflow API, and stops a workflow that makes
// more than its limit allows.
func (a *activation) step() {
	a.steps++
	if a.steps > a.maxSteps {
		a.fail(fmt.Errorf("workflow: exceeded max run steps (%d)", a.maxSteps))
	}
}

// fail records a failure the workflow cannot catch and throws it.
func (a *activation) fail(err error) {
	if a.fatal == nil {
		a.fatal = err
	}
	panic(a.rt.NewGoError(err))
}

// decode is a payload as the workflow gets it: its JSON value, or the text
// itself when it is not JSON, or undefined when it is empty.
func (a *activation) decode(payload []byte) goja.Value {
	if len(payload) == 0 {
		return goja.Undefined()
	}
	var v any
	if err := json.Unmarshal(payload, &v); err != nil {
		return a.rt.ToValue(string(payload))
	}
	return a.rt.ToValue(v)
}

// activityError is the Error an activity that did not complete rejects with.
// It names the activity and carries why: kind (failed, timedOut or
// canceled), reason and details.
func (a *activation) activityError(o activityOutcome) goja.Value {
	id := a.log.activityOf[o.event.ScheduledEventID]
	kind, reason := "failed", o.event.Reason
	switch o.event.Type {
	case cadence.EventActivityTaskTimedOut:
		kind = "timedOut"
	case cadence.EventActivityTaskCanceled:
		kind, reason = "canceled", "canceled"
	default:
	}
	if reason == "" {
		reason = "activity failed"
	}
	return a.jsError(fmt.Sprintf("activity %s %s: %s", id, kind, reason), map[string]any{
		"activityId":   id,
		"activityType": a.log.scheduled[id].ActivityType,
		"kind":         kind,
		"reason":       reason,
		"details":      a.decode(o.event.Payload),
	})
}

// jsError is a JavaScript Error with message and the given properties.
func (a *activation) jsError(message string, props map[string]any) goja.Value {
	ctor, _ := goja.AssertConstructor(a.rt.Get("Error"))
	obj, err := ctor(nil, a.rt.ToValue(message))
	if err != nil {
		return a.rt.ToValue(errors.New(message))
	}
	for k, v := range props {
		_ = obj.Set(k, v)
	}
	return obj
}
