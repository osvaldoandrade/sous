package workflow

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dop251/goja"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// A local activity is an activity the worker of the workflow runs itself,
// in the decision task in which the workflow asks for it: Cadence schedules
// nothing and hands out no activity task. All the history keeps of it is
// its outcome, in a marker that the decision task records. A replay that
// finds the marker settles the promise of the local activity from it, at the
// point of the history where the marker is, and runs nothing.

// localActivityMarker is the name of the markers that record the outcomes of
// local activities.
const localActivityMarker = "LocalActivity"

// LocalActivityRequest is a local activity a workflow asked for, whose
// outcome the history of its run does not have.
type LocalActivityRequest struct {
	// ID names the local activity in its run: local-0, local-1, ... in the
	// order the workflow asks.
	ID string
	// ActivityType is the activity type the workflow named.
	ActivityType string
	// Tasklist is the task list whose activities the type is one of: the one
	// the workflow named (options.taskList), or else the run's.
	Tasklist string
	// Input is the input of the activity, as JSON; nil for none.
	Input []byte
	// StartToCloseTimeout is how long the workflow lets the activity run
	// (options.startToCloseTimeoutSeconds); zero when it set no limit.
	StartToCloseTimeout time.Duration
}

// How a local activity that did not complete ended: the kind of the Error
// its promise rejects with.
const (
	LocalActivityFailed   = "failed"
	LocalActivityTimedOut = "timedOut"
)

// LocalActivityOutcome is how a local activity ended.
type LocalActivityOutcome struct {
	// Result is the result payload of a local activity that completed, which
	// the workflow gets as it gets the result of an activity.
	Result []byte
	// Kind is empty for a local activity that completed, and otherwise how
	// it ended: LocalActivityFailed or LocalActivityTimedOut.
	Kind string
	// Reason and Details say why it did not complete, as the reason and the
	// details of an activity that failed or timed out do.
	Reason  string
	Details []byte
}

// LocalActivityFunc runs one local activity to its outcome. It returns by
// the time the local activity may take, with the outcome LocalActivityTimedOut
// when that passed. ctx ends when nobody waits for the outcome any more: the
// workflow function ended, or the decision task was given up.
type LocalActivityFunc func(ctx context.Context, req LocalActivityRequest) LocalActivityOutcome

// localActivityOptions are the options of cs.workflow.executeLocalActivity,
// as the workflow writes them.
type localActivityOptions struct {
	// TaskList is the task list whose activity binding maps the activity
	// type; empty means the workflow's.
	TaskList string `json:"taskList"`
	// StartToCloseTimeoutSeconds is how long the local activity may run.
	StartToCloseTimeoutSeconds float64 `json:"startToCloseTimeoutSeconds"`
}

// localActivityRecord is the details of a LocalActivity marker: which local
// activity of the run it is, its activity type, and its outcome. A payload
// that is JSON is recorded as it is, and any other in base64.
type localActivityRecord struct {
	ID           string `json:"id"`
	ActivityType string `json:"activityType"`
	// Kind and Reason are those of an outcome that is no completion.
	Kind          string          `json:"kind,omitempty"`
	Reason        string          `json:"reason,omitempty"`
	Result        json.RawMessage `json:"result,omitempty"`
	ResultBase64  []byte          `json:"resultBase64,omitempty"`
	Details       json.RawMessage `json:"details,omitempty"`
	DetailsBase64 []byte          `json:"detailsBase64,omitempty"`

	// event is the ID of the event the record was read from.
	event int64
}

// recordOf is the record of the outcome of the local activity req. An outcome
// of a kind the executor does not know is a failure.
func recordOf(req LocalActivityRequest, outcome LocalActivityOutcome) localActivityRecord {
	rec := localActivityRecord{ID: req.ID, ActivityType: req.ActivityType}
	switch outcome.Kind {
	case "":
		rec.Result, rec.ResultBase64 = recordedPayload(outcome.Result)
		return rec
	case LocalActivityTimedOut:
		rec.Kind = LocalActivityTimedOut
	default:
		rec.Kind = LocalActivityFailed
	}
	rec.Reason = outcome.Reason
	rec.Details, rec.DetailsBase64 = recordedPayload(outcome.Details)
	return rec
}

// recordedPayload is a payload as a record keeps it: as JSON when it is
// JSON, as bytes otherwise.
func recordedPayload(payload []byte) (asJSON json.RawMessage, asBytes []byte) {
	switch {
	case len(payload) == 0:
		return nil, nil
	case json.Valid(payload):
		return payload, nil
	default:
		return nil, payload
	}
}

// payloadOf is the payload a record keeps in asJSON or asBytes.
func payloadOf(asJSON json.RawMessage, asBytes []byte) []byte {
	if len(asJSON) > 0 {
		return asJSON
	}
	return asBytes
}

// localIDOf is the ID of the local activity whose outcome a marker records,
// or "" for any other event.
func localIDOf(ev cadence.HistoryEvent) string {
	rec, _ := localRecordOf(ev)
	return rec.ID
}

// localRecordOf reads the record of a LocalActivity marker. ok is false for
// any other event, and for a marker that names no local activity.
func localRecordOf(ev cadence.HistoryEvent) (rec localActivityRecord, ok bool) {
	if ev.Type != cadence.EventMarkerRecorded || ev.MarkerName != localActivityMarker {
		return localActivityRecord{}, false
	}
	if err := json.Unmarshal(ev.Payload, &rec); err != nil || rec.ID == "" {
		return localActivityRecord{}, false
	}
	rec.event = ev.ID
	return rec, true
}

// executeLocalActivity is cs.workflow.executeLocalActivity(activityType,
// input, options): a promise of the result of a local activity, which
// rejects with an Error when it fails or times out, as the promise of
// scheduleActivity does. The local activities of a run are named local-0,
// local-1, ... in the order the workflow asks for them. One whose marker the
// history has settles when the replay reaches the marker; any other runs once
// the history is replayed (runLocalActivities). The history contradicts the
// code when the marker under the name has another activity type.
func (a *activation) executeLocalActivity(call goja.FunctionCall) goja.Value {
	a.step()
	if a.localActivity == nil {
		panic(a.rt.NewTypeError("executeLocalActivity: local activities are not available here"))
	}
	activityType := a.requiredString("executeLocalActivity", "the activity type", call.Argument(0))
	input := a.jsonArgument("executeLocalActivity", call.Argument(1))
	opts := optionsArgument[localActivityOptions](a, "executeLocalActivity", call.Argument(2))
	a.refuseActivityOptions(call.Argument(2))
	id := fmt.Sprintf("local-%d", a.locals)
	a.locals++
	if rec, ok := a.log.locals[id]; ok {
		if rec.ActivityType != activityType {
			a.fail(fmt.Errorf("workflow: nondeterministic local activity at %s: history had %q, code requested %q", id, rec.ActivityType, activityType))
		}
		return a.await(id)
	}
	a.asked = append(a.asked, LocalActivityRequest{
		ID: id, ActivityType: activityType, Tasklist: cmp.Or(opts.TaskList, a.log.started.Tasklist),
		Input: input, StartToCloseTimeout: seconds(opts.StartToCloseTimeoutSeconds),
	})
	return a.await(id)
}

// activityOnlyOptions are the options of scheduleActivity that a local
// activity does not take.
var activityOnlyOptions = []string{
	"retryPolicy", "heartbeatTimeoutSeconds", "scheduleToCloseTimeoutSeconds", "scheduleToStartTimeoutSeconds", "waitForCancellation",
}

// refuseActivityOptions throws when options, those of a call of
// executeLocalActivity, name an option that only an activity has. The other
// calls ignore an option they do not know; here that would leave a workflow
// counting on retries, or on a heartbeat, that a local activity does not
// have.
func (a *activation) refuseActivityOptions(options goja.Value) {
	obj, ok := options.(*goja.Object)
	if !ok {
		return
	}
	for _, name := range activityOnlyOptions {
		if set := obj.Get(name); set != nil && !goja.IsUndefined(set) && !goja.IsNull(set) {
			panic(a.rt.NewTypeError("executeLocalActivity: a local activity takes no " + name))
		}
	}
}

// localEnd is a local activity that ended, and how.
type localEnd struct {
	req     LocalActivityRequest
	outcome LocalActivityOutcome
}

// runLocalActivities runs the local activities the workflow asked for whose
// outcome the history does not have, all at once, once the history is
// replayed. As each ends, in the order they end, its marker joins the
// decisions and its promise settles, so that what the workflow decides with
// a result comes after the marker of that result, as a replay will find
// them. A local activity the workflow asks for meanwhile joins those that
// run. It returns when none is left, or when val, what the workflow function
// returned, has settled: the local activities not yet started are then not
// run, and those that run are left, for a run that closed has no use for
// their outcomes.
//
// Only this goroutine touches the JavaScript runtime: the local activities
// run in goroutines of their own and hand their outcomes over a channel.
// watch does not count the waits for them as time of the function.
func (a *activation) runLocalActivities(ctx context.Context, val goja.Value, watch *stopwatch) error {
	ctx, leave := context.WithCancel(ctx)
	defer leave()
	ended := make(chan localEnd)
	running := 0
	for {
		if a.fatal != nil {
			return a.fatal
		}
		if settled(val) {
			return nil
		}
		for ; a.launched < len(a.asked); a.launched++ {
			req, run := a.asked[a.launched], a.localActivity
			running++
			go func() {
				end := localEnd{req: req, outcome: run(ctx, req)}
				select {
				case ended <- end:
				case <-ctx.Done():
				}
			}()
		}
		if running == 0 {
			return nil
		}
		watch.pause()
		select {
		case end := <-ended:
			watch.resume()
			running--
			if err := a.recordLocalActivity(end); err != nil {
				return err
			}
		case <-ctx.Done():
			watch.resume()
			return fmt.Errorf("the decision was given up while its local activities ran: %w", context.Cause(ctx))
		}
	}
}

// recordLocalActivity adds the marker of a local activity that ended to the
// decisions, and settles its promise as a replay will from that marker.
func (a *activation) recordLocalActivity(end localEnd) error {
	details, err := json.Marshal(recordOf(end.req, end.outcome))
	if err != nil {
		return fmt.Errorf("the outcome of the local activity %s cannot be recorded: %w", end.req.ID, err)
	}
	a.decisions = append(a.decisions, cadence.Decision{Type: cadence.DecisionRecordMarker, RecordMarker: &cadence.RecordMarkerDecision{
		MarkerName: localActivityMarker, Details: details,
	}})
	return a.end(end.req.ID, cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: localActivityMarker, Payload: details})
}

// localActivityError is the Error a local activity that did not complete
// rejects with: that of an activity (activityError), which names the local
// activity and carries why, in kind (failed or timedOut), reason and details.
func (a *activation) localActivityError(rec localActivityRecord) goja.Value {
	reason := cmp.Or(rec.Reason, "activity failed")
	return a.jsError(fmt.Sprintf("local activity %s %s: %s", rec.ID, rec.Kind, reason), map[string]any{
		"activityId":   rec.ID,
		"activityType": rec.ActivityType,
		"kind":         rec.Kind,
		"reason":       reason,
		"details":      a.decode(payloadOf(rec.Details, rec.DetailsBase64)),
	})
}

// stopwatch stops a workflow function whose JavaScript ran for longer than
// the executor allows (Executor.Timeout), or past the end of the context of
// its run. It counts the time between resume and pause only, so that the
// waits for local activities are not time of the function.
type stopwatch struct {
	rt *goja.Runtime
	// left is the time the function may still run, and deadline when the
	// context of the run ends; zero for a context without a deadline.
	left     time.Duration
	deadline time.Time
	since    time.Time
	timer    *time.Timer
}

// newStopwatch returns a running stopwatch of a function that may run for
// limit, in ctx.
func newStopwatch(ctx context.Context, rt *goja.Runtime, limit time.Duration) *stopwatch {
	w := &stopwatch{rt: rt, left: limit}
	w.deadline, _ = ctx.Deadline()
	w.resume()
	return w
}

// resume counts time again: the function is interrupted once what it has
// left passed.
func (w *stopwatch) resume() {
	limit := w.left
	if !w.deadline.IsZero() {
		limit = min(limit, time.Until(w.deadline))
	}
	w.since = time.Now()
	w.timer = time.AfterFunc(limit, func() { w.rt.Interrupt(errTooLong) })
}

// pause stops counting time. A function that used up its time just before
// is interrupted when it runs next.
func (w *stopwatch) pause() {
	w.timer.Stop()
	w.left -= time.Since(w.since)
}
