package workflow

import (
	"encoding/json"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// sideEffectMarker is the name of the markers that record the values of
// cs.workflow.sideEffect.
const sideEffectMarker = "SideEffect"

// sideEffect is the details of a side-effect marker: which call of the run it
// was, and the value it returned, as JSON.
type sideEffect struct {
	ID    int             `json:"id"`
	Value json.RawMessage `json:"value"`
}

// replayLog is the history of a run, indexed for a replay: what the workflow
// did before (the activities it scheduled, the timers it started, what it
// canceled, the values it recorded, the local activities it ran) and the time
// each event gives the workflow's clock.
type replayLog struct {
	events []cadence.HistoryEvent
	// scheduled holds the ActivityTaskScheduled event of each activity ID,
	// and activityOf the activity ID of each such event's ID.
	scheduled  map[string]cadence.HistoryEvent
	activityOf map[int64]string
	// activityCancels are the activity IDs a decision before asked to
	// cancel: the history has the ActivityTaskCancelRequested or
	// RequestCancelActivityTaskFailed of that request.
	activityCancels map[string]bool
	// timers are the timer IDs that were started.
	timers map[string]bool
	// timerCancels are the timer IDs a decision before canceled: the
	// history has the TimerCanceled or CancelTimerFailed of its cancel.
	timerCancels map[string]bool
	// markers are the recorded values of side effects, by their ID.
	markers map[int]json.RawMessage
	// upserts are the UpsertWorkflowSearchAttributes events, in their order:
	// the search attributes each upsert of the workflow set.
	upserts []cadence.HistoryEvent
	// locals are the recorded outcomes of local activities, by their ID
	// (local-N): the first marker of each.
	locals map[string]localActivityRecord
	// started is the run's WorkflowExecutionStarted event: the task list,
	// the timeouts and the search attributes the run started with.
	started cadence.HistoryEvent
	// initiated holds the Initiated event of each child workflow, signal
	// and cancel request the workflow sent to another run, by the ID its
	// decision carried as control (child-N, signal-N, cancel-N), and
	// initiatedBy the ID of each such event's ID.
	initiated   map[string]cadence.HistoryEvent
	initiatedBy map[int64]string
	// start is the workflow's clock when its function first runs, and
	// clocks[i] its clock when it reacts to events[i]: the time of the
	// first decision task started after the event, at which the original
	// run reacted to it.
	start  time.Time
	clocks []time.Time
}

// newReplayLog indexes the history of a run.
func newReplayLog(history []cadence.HistoryEvent) *replayLog {
	log := &replayLog{
		events:          history,
		scheduled:       map[string]cadence.HistoryEvent{},
		activityOf:      map[int64]string{},
		activityCancels: map[string]bool{},
		timers:          map[string]bool{},
		timerCancels:    map[string]bool{},
		markers:         map[int]json.RawMessage{},
		locals:          map[string]localActivityRecord{},
		initiated:       map[string]cadence.HistoryEvent{},
		initiatedBy:     map[int64]string{},
	}
	for _, ev := range history {
		log.index(ev)
	}
	log.clocks = decisionClocks(history)
	log.start = firstDecisionTime(history)
	return log
}

// index records what one event says the workflow did.
func (l *replayLog) index(ev cadence.HistoryEvent) {
	switch ev.Type {
	case cadence.EventActivityTaskScheduled:
		if _, seen := l.scheduled[ev.ActivityID]; !seen {
			l.scheduled[ev.ActivityID] = ev
			l.activityOf[ev.ID] = ev.ActivityID
		}
	case cadence.EventActivityTaskCancelRequested, cadence.EventRequestCancelActivityTaskFailed:
		l.activityCancels[ev.ActivityID] = true
	case cadence.EventTimerStarted:
		l.timers[ev.TimerID] = true
	case cadence.EventTimerCanceled, cadence.EventCancelTimerFailed:
		l.timerCancels[ev.TimerID] = true
	case cadence.EventMarkerRecorded:
		var effect sideEffect
		if ev.MarkerName == sideEffectMarker && json.Unmarshal(ev.Payload, &effect) == nil {
			l.markers[effect.ID] = effect.Value
		}
		if rec, ok := localRecordOf(ev); ok {
			if _, seen := l.locals[rec.ID]; !seen {
				l.locals[rec.ID] = rec
			}
		}
	case cadence.EventWorkflowExecutionStarted:
		if l.started.Type == "" {
			l.started = ev
		}
	case cadence.EventUpsertWorkflowSearchAttributes:
		l.upserts = append(l.upserts, ev)
	case cadence.EventStartChildWorkflowExecutionInitiated, cadence.EventSignalExternalWorkflowExecutionInitiated,
		cadence.EventRequestCancelExternalWorkflowExecutionInitiated:
		if _, seen := l.initiated[ev.Control]; !seen && ev.Control != "" {
			l.initiated[ev.Control] = ev
			l.initiatedBy[ev.ID] = ev.Control
		}
	default:
	}
}

// decisionClocks gives each event the time of the first DecisionTaskStarted
// event after it, or the time of the last event when none follows.
func decisionClocks(history []cadence.HistoryEvent) []time.Time {
	clocks := make([]time.Time, len(history))
	var next time.Time
	if len(history) > 0 {
		next = history[len(history)-1].Time
	}
	for i := len(history) - 1; i >= 0; i-- {
		clocks[i] = next
		if history[i].Type == cadence.EventDecisionTaskStarted {
			next = history[i].Time
		}
	}
	return clocks
}

// firstDecisionTime is the time of the first decision task of a run, when
// its function first ran, or the time of its first event when it has none.
func firstDecisionTime(history []cadence.HistoryEvent) time.Time {
	for _, ev := range history {
		if ev.Type == cadence.EventDecisionTaskStarted {
			return ev.Time
		}
	}
	if len(history) > 0 {
		return history[0].Time
	}
	return time.Time{}
}

// activityOutcome is how an activity ended, as its closing event says.
type activityOutcome struct {
	event cadence.HistoryEvent
}

// failed reports whether the activity did not complete.
func (o activityOutcome) failed() bool {
	return o.event.Type != cadence.EventActivityTaskCompleted
}

// isActivityOutcome reports whether an event closes an activity.
func isActivityOutcome(t cadence.EventType) bool {
	switch t {
	case cadence.EventActivityTaskCompleted, cadence.EventActivityTaskFailed,
		cadence.EventActivityTaskTimedOut, cadence.EventActivityTaskCanceled:
		return true
	default:
		return false
	}
}
