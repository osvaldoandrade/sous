package workflow

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// localHook is what runs the local activities of a test: it keeps the
// requests it got, and answers each with what run returns for it.
type localHook struct {
	mu    sync.Mutex
	asked []LocalActivityRequest
	run   func(ctx context.Context, req LocalActivityRequest) LocalActivityOutcome
}

func (h *localHook) call(ctx context.Context, req LocalActivityRequest) LocalActivityOutcome {
	h.mu.Lock()
	h.asked = append(h.asked, req)
	h.mu.Unlock()
	return h.run(ctx, req)
}

// requests are the requests the hook got so far.
func (h *localHook) requests() []LocalActivityRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]LocalActivityRequest(nil), h.asked...)
}

// answering is a hook that answers every local activity with outcome.
func answering(outcome LocalActivityOutcome) *localHook {
	return &localHook{run: func(context.Context, LocalActivityRequest) LocalActivityOutcome { return outcome }}
}

// neverRun is a hook that fails the test when a local activity reaches it.
func neverRun(t *testing.T) *localHook {
	return &localHook{run: func(_ context.Context, req LocalActivityRequest) LocalActivityOutcome {
		t.Errorf("the local activity %s (%s) ran", req.ID, req.ActivityType)
		return LocalActivityOutcome{}
	}}
}

// locally runs src over the history, in the domain orders, with hook to run
// its local activities.
func locally(t *testing.T, hook *localHook, src string, events ...cadence.HistoryEvent) (Result, error) {
	t.Helper()
	return inDomain(t, &Executor{LocalActivity: hook.call}, src, events...)
}

// mustLocally is what locally decides, or fails the test.
func mustLocally(t *testing.T, hook *localHook, src string, events ...cadence.HistoryEvent) []cadence.Decision {
	t.Helper()
	got, err := locally(t, hook, src, events...)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	return got.Decisions
}

// decisionCompleted is the event of a decision task that was answered, which
// the events of its decisions follow.
func decisionCompleted() cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: "DecisionTaskCompleted"}
}

// recorded is what Cadence adds to a history for the decisions of a task
// that completed: a marker for each RecordMarker and the scheduling of each
// activity, in the order of the decisions.
func recorded(decisions []cadence.Decision) []cadence.HistoryEvent {
	events := []cadence.HistoryEvent{decisionCompleted()}
	for _, d := range decisions {
		switch d.Type {
		case cadence.DecisionRecordMarker:
			events = append(events, cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: d.RecordMarker.MarkerName, Payload: d.RecordMarker.Details})
		case cadence.DecisionScheduleActivityTask:
			events = append(events, scheduled(d.ScheduleActivityTask.ActivityID, d.ScheduleActivityTask.ActivityType))
		default:
		}
	}
	return events
}

// localMarker is the marker of a local activity, with details as its details.
func localMarker(details string) cadence.HistoryEvent {
	return cadence.HistoryEvent{Type: cadence.EventMarkerRecorded, MarkerName: "LocalActivity", Payload: []byte(details)}
}

// markers are the details of the LocalActivity markers among decisions, in
// order.
func markers(decisions []cadence.Decision) []string {
	var out []string
	for _, d := range decisions {
		if d.Type == cadence.DecisionRecordMarker && d.RecordMarker.MarkerName == "LocalActivity" {
			out = append(out, string(d.RecordMarker.Details))
		}
	}
	return out
}

const lookupFlow = `export default async function(input) {
	const local = await cs.workflow.executeLocalActivity("Lookup", { key: input.key }, { taskList: "lookups", startToCloseTimeoutSeconds: 3 });
	const charged = await cs.workflow.scheduleActivity("Charge", { rate: local.body });
	return { local, charged };
}`

// The decision task in which a workflow asks for a local activity runs it:
// the hook gets the request, the workflow goes on with the result, and the
// marker of the outcome comes before the decisions the workflow makes after
// it.
func TestALocalActivityRunsInItsDecisionTask(t *testing.T) {
	hook := answering(LocalActivityOutcome{Result: []byte(`{"statusCode":200,"body":"7"}`)})
	decisions := mustLocally(t, hook, lookupFlow, runStarted(`{"key":"k"}`), decisionStarted())

	want := []LocalActivityRequest{{
		ID: "local-0", ActivityType: "Lookup", Tasklist: "lookups", Input: []byte(`{"key":"k"}`), StartToCloseTimeout: 3 * time.Second,
	}}
	if got := hook.requests(); !reflect.DeepEqual(got, want) {
		t.Fatalf("the hook got %+v, want %+v", got, want)
	}
	if got, want := decisionTypes(decisions), []cadence.DecisionType{cadence.DecisionRecordMarker, cadence.DecisionScheduleActivityTask}; !reflect.DeepEqual(got, want) {
		t.Fatalf("decisions = %v, want %v", got, want)
	}
	if got, want := markers(decisions), []string{`{"id":"local-0","activityType":"Lookup","result":{"statusCode":200,"body":"7"}}`}; !reflect.DeepEqual(got, want) {
		t.Fatalf("markers = %v, want %v", got, want)
	}
	if d := decisions[1].ScheduleActivityTask; d.ActivityID != "act-0" || string(d.Input) != `{"rate":"7"}` {
		t.Fatalf("the activity after the local one = %+v", d)
	}

	// Without options the task list is the run's, and there is no timeout
	// of the workflow's.
	plain := answering(LocalActivityOutcome{})
	mustLocally(t, plain, `export default async function() { await cs.workflow.executeLocalActivity("Lookup") }`, runStarted(`{}`), decisionStarted())
	if got, want := plain.requests(), []LocalActivityRequest{{ID: "local-0", ActivityType: "Lookup", Tasklist: "flows"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the hook got %+v, want %+v", got, want)
	}
}

// A replay over a history that has the marker of a local activity settles
// its promise from the marker and does not run it again.
func TestAReplayReadsALocalActivityFromItsMarker(t *testing.T) {
	first := mustLocally(t, answering(LocalActivityOutcome{Result: []byte(`{"statusCode":200,"body":"7"}`)}), lookupFlow, runStarted(`{"key":"k"}`), decisionStarted())
	events := append([]cadence.HistoryEvent{runStarted(`{"key":"k"}`), decisionStarted()}, recorded(first)...)

	hook := neverRun(t)
	if waiting := mustLocally(t, hook, lookupFlow, events...); len(waiting) != 0 {
		t.Fatalf("the replay decided %+v", waiting)
	}
	// The marker is event 4 and the scheduling of the activity event 5.
	events = append(events, completed(5, `"charged"`), decisionStarted())
	want := map[string]any{"local": map[string]any{"statusCode": float64(200), "body": "7"}, "charged": "charged"}
	if got := completion(t, mustLocally(t, hook, lookupFlow, events...)); !reflect.DeepEqual(got, want) {
		t.Fatalf("completed with %v, want %v", got, want)
	}
}

const orderFlow = `export default async function() {
	const order = [];
	const note = (name) => (result) => { order.push(name + "=" + result); return result };
	const slow = cs.workflow.executeLocalActivity("Slow").then(note("slow"));
	await cs.workflow.executeLocalActivity("Fast").then(note("fast"));
	const gate = cs.workflow.executeLocalActivity("Gate").then(note("gate"));
	await Promise.all([slow, gate]);
	return order;
}`

// Local activities run at once, and each records its marker when it ends:
// one asked for first that ends last has its marker last. One the workflow
// asks for after a result joins those that run. A replay settles them in the
// order of their markers, whatever the order the workflow asked in.
func TestLocalActivitiesRecordTheirMarkersInTheOrderTheyEnd(t *testing.T) {
	release := make(chan struct{})
	hook := &localHook{run: func(ctx context.Context, req LocalActivityRequest) LocalActivityOutcome {
		switch req.ActivityType {
		case "Slow":
			// Slow ends once the workflow, having the result of Fast, asked
			// for Gate.
			select {
			case <-release:
			case <-ctx.Done():
			}
		case "Gate":
			close(release)
		default:
		}
		return LocalActivityOutcome{Result: []byte(`"` + req.ID + `"`)}
	}}
	decisions := mustLocally(t, hook, orderFlow, runStarted(`{}`), decisionStarted())

	recordedMarkers := markers(decisions)
	if len(recordedMarkers) != 3 || len(decisions) != 4 {
		t.Fatalf("decisions = %+v", decisions)
	}
	// Slow is local-0 and Fast local-1: Fast ended first.
	if want := `{"id":"local-1","activityType":"Fast","result":"local-1"}`; recordedMarkers[0] != want {
		t.Fatalf("the first marker is %s, want %s", recordedMarkers[0], want)
	}
	ended := completion(t, decisions).([]any)
	if ended[0] != "fast=local-1" {
		t.Fatalf("the workflow got its results in the order %v", ended)
	}
	for i, name := range ended[1:] {
		id := strings.SplitN(name.(string), "=", 2)[1]
		if !strings.Contains(recordedMarkers[i+1], `"id":"`+id+`"`) {
			t.Fatalf("the workflow got its results in the order %v, the markers are %v", ended, recordedMarkers)
		}
	}

	// The replay gives the workflow the results in the order of the markers.
	events := append([]cadence.HistoryEvent{runStarted(`{}`), decisionStarted()}, recorded(decisions)...)
	if got := completion(t, mustLocally(t, neverRun(t), orderFlow, events...)); !reflect.DeepEqual(got, completion(t, decisions)) {
		t.Fatalf("the replay completed with %v, the first run with %v", got, completion(t, decisions))
	}
	// Whichever of Slow and Gate has its marker first in a history settles
	// first.
	fast, gate, slow := localMarker(`{"id":"local-1","activityType":"Fast","result":"f"}`),
		localMarker(`{"id":"local-2","activityType":"Gate","result":"g"}`), localMarker(`{"id":"local-0","activityType":"Slow","result":"s"}`)
	gateFirst := mustLocally(t, neverRun(t), orderFlow, runStarted(`{}`), decisionStarted(), decisionCompleted(), fast, gate, slow)
	if got, want := completion(t, gateFirst), []any{"fast=f", "gate=g", "slow=s"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the replay completed with %v, want %v", got, want)
	}
	slowFirst := mustLocally(t, neverRun(t), orderFlow, runStarted(`{}`), decisionStarted(), decisionCompleted(), fast, slow, gate)
	if got, want := completion(t, slowFirst), []any{"fast=f", "slow=s", "gate=g"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the replay completed with %v, want %v", got, want)
	}
}

const catchingFlow = `export default async function() {
	try {
		await cs.workflow.executeLocalActivity("Lookup", null);
	} catch (e) {
		return { message: e.message, activityId: e.activityId, activityType: e.activityType, kind: e.kind, reason: e.reason,
			details: e.details === undefined ? null : e.details };
	}
}`

// A local activity that fails or times out rejects its promise with the
// Error of an activity, which names it and says why; the marker records the
// failure, and a replay rejects the same way. Uncaught, the rejection fails
// the decision task.
func TestALocalActivityThatDoesNotCompleteRejects(t *testing.T) {
	for name, tc := range map[string]struct {
		outcome LocalActivityOutcome
		marker  string
		want    map[string]any
	}{
		"failed": {
			outcome: LocalActivityOutcome{Kind: LocalActivityFailed, Reason: "error", Details: []byte(`{"type":"Exception","message":"boom"}`)},
			marker:  `{"id":"local-0","activityType":"Lookup","kind":"failed","reason":"error","details":{"type":"Exception","message":"boom"}}`,
			want: map[string]any{
				"message": "local activity local-0 failed: error", "activityId": "local-0", "activityType": "Lookup",
				"kind": "failed", "reason": "error", "details": map[string]any{"type": "Exception", "message": "boom"},
			},
		},
		"failed with details that are not JSON": {
			outcome: LocalActivityOutcome{Kind: LocalActivityFailed, Reason: "mapping_not_found", Details: []byte("activity not mapped")},
			marker:  `{"id":"local-0","activityType":"Lookup","kind":"failed","reason":"mapping_not_found","detailsBase64":"YWN0aXZpdHkgbm90IG1hcHBlZA=="}`,
			want: map[string]any{
				"message": "local activity local-0 failed: mapping_not_found", "activityId": "local-0", "activityType": "Lookup",
				"kind": "failed", "reason": "mapping_not_found", "details": "activity not mapped",
			},
		},
		"timed out": {
			outcome: LocalActivityOutcome{Kind: LocalActivityTimedOut, Reason: "START_TO_CLOSE"},
			marker:  `{"id":"local-0","activityType":"Lookup","kind":"timedOut","reason":"START_TO_CLOSE"}`,
			want: map[string]any{
				"message": "local activity local-0 timedOut: START_TO_CLOSE", "activityId": "local-0", "activityType": "Lookup",
				"kind": "timedOut", "reason": "START_TO_CLOSE", "details": nil,
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			decisions := mustLocally(t, answering(tc.outcome), catchingFlow, runStarted(`{}`), decisionStarted())
			if got := markers(decisions); len(decisions) != 2 || !reflect.DeepEqual(got, []string{tc.marker}) {
				t.Fatalf("decisions = %+v\nmarkers = %v, want %s", decisions, got, tc.marker)
			}
			if got := completion(t, decisions); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("the workflow caught %v, want %v", got, tc.want)
			}
			replayed := mustLocally(t, neverRun(t), catchingFlow, runStarted(`{}`), decisionStarted(), decisionCompleted(), localMarker(tc.marker))
			if got := completion(t, replayed); len(replayed) != 1 || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("the replay caught %v, want %v", got, tc.want)
			}
			_, err := locally(t, answering(tc.outcome), `export default async function() { await cs.workflow.executeLocalActivity("Lookup") }`, runStarted(`{}`), decisionStarted())
			if err == nil || !strings.Contains(err.Error(), tc.want["message"].(string)) {
				t.Fatalf("an uncaught failure = %v", err)
			}
		})
	}
}

// The result of a local activity reaches the workflow as an activity's does:
// its JSON value, the text itself when it is not JSON, undefined when there
// is none; the marker keeps what is not JSON in base64, and a replay gives
// the same.
func TestTheResultOfALocalActivityIsDecodedAsAnActivitys(t *testing.T) {
	const src = `export default async function() {
		const r = await cs.workflow.executeLocalActivity("Lookup");
		return { type: typeof r, value: r === undefined ? null : r };
	}`
	for name, tc := range map[string]struct {
		result []byte
		marker string
		want   map[string]any
	}{
		"JSON":     {[]byte(` {"n": 1} `), `{"id":"local-0","activityType":"Lookup","result":{"n":1}}`, map[string]any{"type": "object", "value": map[string]any{"n": float64(1)}}},
		"not JSON": {[]byte("plain \xff text"), `{"id":"local-0","activityType":"Lookup","resultBase64":"cGxhaW4g/yB0ZXh0"}`, map[string]any{"type": "string", "value": "plain \ufffd text"}},
		"nothing":  {nil, `{"id":"local-0","activityType":"Lookup"}`, map[string]any{"type": "undefined", "value": nil}},
	} {
		t.Run(name, func(t *testing.T) {
			decisions := mustLocally(t, answering(LocalActivityOutcome{Result: tc.result}), src, runStarted(`{}`), decisionStarted())
			if got := markers(decisions); !reflect.DeepEqual(got, []string{tc.marker}) {
				t.Fatalf("markers = %v, want %s", got, tc.marker)
			}
			if got := completion(t, decisions); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("completed with %v, want %v", got, tc.want)
			}
			replayed := mustLocally(t, neverRun(t), src, runStarted(`{}`), decisionStarted(), decisionCompleted(), localMarker(tc.marker))
			if got := completion(t, replayed); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("the replay completed with %v, want %v", got, tc.want)
			}
		})
	}
}

// The executor's time limit bounds the time the function's JavaScript runs:
// the wait for a local activity does not count, and a function that loops
// after the result is still stopped.
func TestTheWaitForALocalActivityIsNotTheFunctionsTime(t *testing.T) {
	const limit = time.Second
	slow := &localHook{run: func(context.Context, LocalActivityRequest) LocalActivityOutcome {
		time.Sleep(limit + limit/2)
		return LocalActivityOutcome{Result: []byte(`"late"`)}
	}}
	res, err := inDomain(t, &Executor{Timeout: limit, LocalActivity: slow.call},
		`export default async function() { return await cs.workflow.executeLocalActivity("Slow") }`, runStarted(`{}`), decisionStarted())
	if err != nil {
		t.Fatalf("a wait longer than the time limit failed the decision: %v", err)
	}
	if got := completion(t, res.Decisions); got != "late" {
		t.Fatalf("completed with %v", got)
	}
	looping := &Executor{Timeout: 100 * time.Millisecond, LocalActivity: answering(LocalActivityOutcome{}).call}
	_, err = inDomain(t, looping, `export default async function() { await cs.workflow.executeLocalActivity("Fast"); for (;;) {} }`, runStarted(`{}`), decisionStarted())
	if err == nil || !strings.Contains(err.Error(), "ran past its time limit") {
		t.Fatalf("a function that loops after its local activity = %v", err)
	}
}

// A marker that has another activity type under the name of a local activity
// contradicts the code, and fails the decision task.
func TestALocalActivityOfAnotherTypeIsNondeterministic(t *testing.T) {
	_, err := locally(t, neverRun(t), `export default async function() { await cs.workflow.executeLocalActivity("Other") }`,
		runStarted(`{}`), decisionStarted(), decisionCompleted(),
		localMarker(`{"id":"local-0","activityType":"Lookup","result":1}`), decisionStarted())
	want := `workflow: nondeterministic local activity at local-0: history had "Lookup", code requested "Other"`
	if err == nil || err.Error() != want {
		t.Fatalf("a contradicting history = %v, want %s", err, want)
	}
}

// An executor with nothing to run local activities with has none: the call
// throws a TypeError, which fails the decision task unless the workflow
// catches it.
func TestWithoutAHookThereAreNoLocalActivities(t *testing.T) {
	caught := mustRun(t, `export default async function() {
		try { await cs.workflow.executeLocalActivity("Lookup") } catch (e) { return { name: e.name, message: e.message } }
	}`, started(`{}`), decisionStarted())
	want := map[string]any{"name": "TypeError", "message": "executeLocalActivity: local activities are not available here"}
	if got := completion(t, caught); !reflect.DeepEqual(got, want) || len(caught) != 1 {
		t.Fatalf("the workflow caught %v, want %v (decisions %+v)", got, want, caught)
	}
	if _, err := run(t, `export default async function() { await cs.workflow.executeLocalActivity("Lookup") }`, started(`{}`), decisionStarted()); err == nil || !strings.Contains(err.Error(), "local activities are not available") {
		t.Fatalf("an uncaught call = %v", err)
	}
	for _, src := range []string{
		`export default async function() { await cs.workflow.executeLocalActivity() }`,
		`export default async function() { await cs.workflow.executeLocalActivity("") }`,
		`export default async function() { await cs.workflow.executeLocalActivity("Lookup", () => 1) }`,
		`export default async function() { await cs.workflow.executeLocalActivity("Lookup", null, "soon") }`,
	} {
		if _, err := locally(t, neverRun(t), src, runStarted(`{}`), decisionStarted()); err == nil || !strings.Contains(err.Error(), "executeLocalActivity: ") {
			t.Errorf("%s = %v, want a TypeError of executeLocalActivity", src, err)
		}
	}
}

// A local activity takes none of the options that only an activity has. One
// that named such an option and had it ignored would count on retries, say,
// that it does not have: the call throws instead, and nothing runs.
func TestALocalActivityRefusesTheOptionsOfAnActivity(t *testing.T) {
	for option, value := range map[string]string{
		"retryPolicy":                   `{ maximumAttempts: 3 }`,
		"heartbeatTimeoutSeconds":       `5`,
		"scheduleToCloseTimeoutSeconds": `30`,
		"scheduleToStartTimeoutSeconds": `30`,
		"waitForCancellation":           `true`,
	} {
		src := `export default async function() {
			try { await cs.workflow.executeLocalActivity("Lookup", {}, { ` + option + `: ` + value + ` }) } catch (e) { return { name: e.name, message: e.message } }
		}`
		caught := mustLocally(t, neverRun(t), src, runStarted(`{}`), decisionStarted())
		want := map[string]any{"name": "TypeError", "message": "executeLocalActivity: a local activity takes no " + option}
		if got := completion(t, caught); !reflect.DeepEqual(got, want) || len(caught) != 1 {
			t.Errorf("with %s the workflow caught %v, want %v (decisions %+v)", option, got, want, caught)
		}
	}
	// The options it does take, and one of them left undefined, are no error.
	hook := answering(LocalActivityOutcome{Result: []byte(`1`)})
	decisions := mustLocally(t, hook, `export default async function() {
		return await cs.workflow.executeLocalActivity("Lookup", {}, { taskList: "other", startToCloseTimeoutSeconds: 2, retryPolicy: undefined })
	}`, runStarted(`{}`), decisionStarted())
	if got := completion(t, decisions); !reflect.DeepEqual(got, int64(1)) && !reflect.DeepEqual(got, float64(1)) {
		t.Fatalf("with its own options the workflow completed with %v (%T), want 1", got, got)
	}
}

// A query runs no local activity: one the history has no marker of stays
// pending, which __stack_trace says, and a handler that asks for one fails
// its query.
func TestAQueryRunsNoLocalActivity(t *testing.T) {
	src := `export default async function() {
		cs.workflow.setQueryHandler("runs", () => cs.workflow.executeLocalActivity("Lookup"));
		let stage = "asked";
		cs.workflow.setQueryHandler("stage", () => stage);
		await cs.workflow.executeLocalActivity("Lookup");
		stage = "answered";
		await cs.workflow.waitForSignal("never");
	}`
	hook := neverRun(t)
	ask := func(queryType string, events ...cadence.HistoryEvent) Result {
		t.Helper()
		task := &cadence.DecisionTask{Domain: "orders", RunID: "run-1", History: history(events...), Query: &cadence.Query{Type: queryType}}
		res, err := (&Executor{LocalActivity: hook.call}).Execute(context.Background(), []byte(src), task)
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
		return res
	}
	pending := ask("__stack_trace", runStarted(`{}`), decisionStarted())
	if got := answerOf(t, pending.QueryResult); got != "local activity local-0 (Lookup)" || len(pending.Decisions) != 0 {
		t.Fatalf("the stack trace is %q, the decisions %+v", got, pending.Decisions)
	}
	if got := answerOf(t, ask("stage", runStarted(`{}`), decisionStarted()).QueryResult); got != "asked" {
		t.Fatalf("the workflow of a query got past its local activity: stage %v", got)
	}
	answered := ask("stage", runStarted(`{}`), decisionStarted(), decisionCompleted(),
		localMarker(`{"id":"local-0","activityType":"Lookup","result":1}`))
	if got := answerOf(t, answered.QueryResult); got != "answered" {
		t.Fatalf("stage = %v after the marker", got)
	}
	inHandler := ask("runs", runStarted(`{}`), decisionStarted())
	if want := "executeLocalActivity: a query handler may not decide or wait"; !inHandler.QueryResult.Failed() || !strings.Contains(inHandler.QueryResult.Error, want) {
		t.Fatalf("a handler that asks for a local activity answered %+v", inHandler.QueryResult)
	}

	// The queries of a decision task are answered once its local activities
	// ran.
	task := &cadence.DecisionTask{Domain: "orders", RunID: "run-1", History: history(runStarted(`{}`), decisionStarted()), Queries: map[string]cadence.Query{"q": {Type: "stage"}}}
	res, err := (&Executor{LocalActivity: answering(LocalActivityOutcome{}).call}).Execute(context.Background(), []byte(src), task)
	if err != nil || len(res.Decisions) != 1 || answerOf(t, res.QueryResults["q"]) != "answered" {
		t.Fatalf("a decision task with a query: %+v (%v)", res, err)
	}
}

// The local activities a workflow asked for and did not wait for are not
// run once its function returned, failed the run or continued it as new; one
// that runs when the function ends is left, and records nothing.
func TestTheLocalActivitiesOfAFunctionThatEndedAreDropped(t *testing.T) {
	for name, src := range map[string]string{
		"returned":         `export default async function() { cs.workflow.executeLocalActivity("Never"); return "done" }`,
		"returned a value": `export default function() { cs.workflow.executeLocalActivity("Never"); return "done" }`,
		"failed":           `export default async function() { cs.workflow.executeLocalActivity("Never"); cs.workflow.fail("no") }`,
		"continued as new": `export default async function() { cs.workflow.executeLocalActivity("Never"); cs.workflow.continueAsNew({}) }`,
	} {
		decisions := mustLocally(t, neverRun(t), src, runStarted(`{}`), decisionStarted())
		if len(decisions) != 1 || decisions[0].Type == cadence.DecisionRecordMarker {
			t.Errorf("%s: decisions = %+v", name, decisions)
		}
	}

	left := make(chan struct{})
	hook := &localHook{run: func(ctx context.Context, req LocalActivityRequest) LocalActivityOutcome {
		if req.ActivityType == "Stuck" {
			<-ctx.Done()
			close(left)
		}
		return LocalActivityOutcome{Result: []byte(`"` + req.ActivityType + `"`)}
	}}
	decisions := mustLocally(t, hook, `export default async function() {
		return await Promise.race([cs.workflow.executeLocalActivity("Stuck"), cs.workflow.executeLocalActivity("Fast")]);
	}`, runStarted(`{}`), decisionStarted())
	if got := markers(decisions); len(decisions) != 2 || !reflect.DeepEqual(got, []string{`{"id":"local-1","activityType":"Fast","result":"Fast"}`}) || completion(t, decisions) != "Fast" {
		t.Fatalf("decisions = %+v", decisions)
	}
	select {
	case <-left:
	case <-time.After(5 * time.Second):
		t.Fatal("the local activity that ran when the function ended was not told")
	}
}

// A decision task that is given up while its local activities run fails:
// nothing is decided.
func TestADecisionGivenUpWhileItsLocalActivitiesRunFails(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	hook := &localHook{run: func(hookCtx context.Context, _ LocalActivityRequest) LocalActivityOutcome {
		cancel()
		<-hookCtx.Done()
		return LocalActivityOutcome{}
	}}
	task := &cadence.DecisionTask{Domain: "orders", RunID: "run-1", History: history(runStarted(`{}`), decisionStarted())}
	res, err := (&Executor{LocalActivity: hook.call}).Execute(ctx, []byte(`export default async function() { await cs.workflow.executeLocalActivity("Stuck") }`), task)
	if err == nil || !strings.Contains(err.Error(), "context canceled") || len(res.Decisions) != 0 {
		t.Fatalf("a decision task given up = %+v, %v", res, err)
	}
}
