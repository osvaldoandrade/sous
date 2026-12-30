//go:build stack && cadence

package stack

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// The tests of this file run Sous workflows on a real Cadence whose
// activities are local: the poller runs them in the decision task that asks
// for them, and Cadence gets their outcomes as markers of the history.

// startWithin starts a workflow as start does, with timeout for each of its
// decision tasks: the time the local activities of a decision task share.
func (c *cadenceTest) startWithin(workflowType, tasklist string, input any, timeout time.Duration) *apiv1.WorkflowExecution {
	c.t.Helper()
	raw, err := json.Marshal(input)
	if err != nil {
		c.t.Fatal(err)
	}
	run := &apiv1.WorkflowExecution{WorkflowId: unique(workflowType)}
	requestID := uuid.NewString()
	c.eventually("the workflow "+workflowType+" started", time.Minute, func() error {
		resp, err := call(10*time.Second, func(ctx context.Context) (*apiv1.StartWorkflowExecutionResponse, error) {
			return c.workflow.StartWorkflowExecution(ctx, &apiv1.StartWorkflowExecutionRequest{
				Domain: testDomain, WorkflowId: run.WorkflowId, WorkflowType: &apiv1.WorkflowType{Name: workflowType},
				TaskList: &apiv1.TaskList{Name: tasklist}, Input: &apiv1.Payload{Data: raw},
				ExecutionStartToCloseTimeout: durationpb.New(5 * time.Minute), TaskStartToCloseTimeout: durationpb.New(timeout),
				Identity: "sous-test", RequestId: requestID,
			})
		})
		if err == nil {
			run.RunId = resp.GetRunId()
		}
		return err
	})
	return run
}

// localMarker is the details of a LocalActivity marker of a history.
type localMarker struct {
	ID           string          `json:"id"`
	ActivityType string          `json:"activityType"`
	Kind         string          `json:"kind"`
	Reason       string          `json:"reason"`
	Result       json.RawMessage `json:"result"`
	// decided is the DecisionTaskCompleted event that recorded the marker.
	decided int64
}

// localMarkers reads the LocalActivity markers of a history, in order, and
// fails the test when a decision task of the history failed or timed out,
// unless tolerated says the event is expected.
func localMarkers(t *testing.T, events []*apiv1.HistoryEvent, tolerated func(*apiv1.HistoryEvent) bool) []localMarker {
	t.Helper()
	var out []localMarker
	for _, ev := range events {
		if (ev.GetDecisionTaskFailedEventAttributes() != nil || ev.GetDecisionTaskTimedOutEventAttributes() != nil) && (tolerated == nil || !tolerated(ev)) {
			t.Fatalf("a decision task did not complete: %v", ev)
		}
		marker := ev.GetMarkerRecordedEventAttributes()
		if marker == nil || marker.GetMarkerName() != "LocalActivity" {
			continue
		}
		m := localMarker{decided: marker.GetDecisionTaskCompletedEventId()}
		if err := json.Unmarshal(marker.GetDetails().GetData(), &m); err != nil {
			t.Fatalf("the details of the marker, %s, are not JSON: %v", marker.GetDetails().GetData(), err)
		}
		out = append(out, m)
	}
	return out
}

// completedInto decodes what a run completed with into out, or fails the
// test when the run ended otherwise.
func completedInto(t *testing.T, events []*apiv1.HistoryEvent, out any) {
	t.Helper()
	last := events[len(events)-1]
	done := last.GetWorkflowExecutionCompletedEventAttributes()
	if done == nil {
		t.Fatalf("the run ended with %s: %v", eventName(last), last)
	}
	if err := json.Unmarshal(done.GetResult().GetData(), out); err != nil {
		t.Fatalf("the result %s: %v", done.GetResult().GetData(), err)
	}
}

// The workflow of the test: a local activity, then an activity of the same
// type that Cadence schedules, and the completion of the run with both
// results.
const localThenScheduledFlow = `export default async function(input, ctx) {
  const local = await cs.workflow.executeLocalActivity("Charge", { amount: input.amount });
  const scheduled = await cs.workflow.scheduleActivity("Charge", { amount: input.amount + 1 }, { startToCloseTimeoutSeconds: 30 });
  return { local: JSON.parse(local.body), scheduled: JSON.parse(scheduled.body), status: [local.statusCode, scheduled.statusCode] };
}`

// The activity of the tests says how it ran. It sends a heartbeat, which a
// task of Cadence records and a local activity has no use for.
const describingActivity = `export default function(event, ctx) {
  const input = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)));
  cs.cadence.heartbeat({ amount: input.amount });
  const source = ctx.trigger.source;
  return { statusCode: 200, body: JSON.stringify({
    id: source.activityId, local: source.local === true, amount: input.amount, type: event.type,
    trigger: ctx.trigger.type, workflowType: source.workflowType, runId: source.runId,
  }) };
}`

// A workflow runs a local activity and then an activity that Cadence
// schedules, both by the same function of the activity binding of its task
// list, and completes with the two results. The history has the outcome of
// the local one as a LocalActivity marker, recorded by the decision task that
// scheduled the other activity and before it, and no activity task for it.
func TestCadenceRunsALocalActivity(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, charge, tasklist := unique("cad-local-flow"), unique("cad-local-charge"), unique("local")
	in.publishCadence(flow, localThenScheduledFlow, "workflow", 5_000)
	in.publishCadence(charge, describingActivity, "", 10_000)
	// The activity binding comes first: a local activity fails at once when
	// the poller polls no activity binding of its task list.
	in.bind(unique("w-local-charges"), tasklist, "activity", map[string]string{"Charge": charge})
	in.bind(unique("w-local-flows"), tasklist, "workflow", map[string]string{"LocalFlow": flow})

	run := c.startWithin("LocalFlow", tasklist, map[string]any{"amount": 10}, 30*time.Second)
	events := c.awaitClosed(run)

	type ran struct {
		ID, Type, Trigger, WorkflowType, RunID string
		Local                                  bool
		Amount                                 int
	}
	var got struct {
		Local, Scheduled ran
		Status           []int
	}
	completedInto(t, events, &got)
	wantLocal := ran{ID: "local-0", Local: true, Amount: 10, Type: "cadence.activity", Trigger: "cadence", WorkflowType: "LocalFlow", RunID: run.GetRunId()}
	wantScheduled := ran{ID: "act-0", Local: false, Amount: 11, Type: "cadence.activity", Trigger: "cadence", WorkflowType: "LocalFlow", RunID: run.GetRunId()}
	if got.Local != wantLocal || got.Scheduled != wantScheduled || !reflect.DeepEqual(got.Status, []int{http.StatusOK, http.StatusOK}) {
		t.Fatalf("the run completed with %+v, want the local activity %+v and the scheduled one %+v", got, wantLocal, wantScheduled)
	}

	markers := localMarkers(t, events, nil)
	if len(markers) != 1 || markers[0].ID != "local-0" || markers[0].ActivityType != "Charge" || markers[0].Kind != "" {
		t.Fatalf("the LocalActivity markers of the history are %+v, want that of local-0", markers)
	}
	var recorded struct {
		StatusCode int    `json:"statusCode"`
		Body       string `json:"body"`
	}
	if err := json.Unmarshal(markers[0].Result, &recorded); err != nil || recorded.StatusCode != http.StatusOK || !strings.Contains(recorded.Body, `"id":"local-0"`) {
		t.Fatalf("the marker records the result %s (%v), want the function's response", markers[0].Result, err)
	}
	var scheduled []*apiv1.ActivityTaskScheduledEventAttributes
	var markerAt, scheduledAt int64
	for _, ev := range events {
		if s := ev.GetActivityTaskScheduledEventAttributes(); s != nil {
			scheduled, scheduledAt = append(scheduled, s), ev.GetEventId()
		}
		if m := ev.GetMarkerRecordedEventAttributes(); m != nil && m.GetMarkerName() == "LocalActivity" {
			markerAt = ev.GetEventId()
		}
	}
	if len(scheduled) != 1 || scheduled[0].GetActivityId() != "act-0" {
		t.Fatalf("Cadence scheduled the activities %v, want act-0 alone: no activity task for the local one", scheduled)
	}
	if markerAt >= scheduledAt || markers[0].decided != scheduled[0].GetDecisionTaskCompletedEventId() {
		t.Fatalf("the marker is event %d of the decision %d, the scheduling event %d of the decision %d; want the marker first, of the same decision",
			markerAt, markers[0].decided, scheduledAt, scheduled[0].GetDecisionTaskCompletedEventId())
	}
}

// The workflow of the test catches what its local activities reject with: a
// function that throws, an activity type no binding maps, and a function
// that runs for longer than the workflow lets it.
const catchingLocalFlow = `export default async function(input) {
  const caught = [];
  for (const [type, options] of [["Failing", {}], ["Unmapped", {}], ["Slow", { startToCloseTimeoutSeconds: 1 }]]) {
    try {
      await cs.workflow.executeLocalActivity(type, { why: input.why }, options);
      caught.push({ id: "completed " + type });
    } catch (e) {
      const details = e.details === undefined ? null : e.details;
      caught.push({ id: e.activityId, type: e.activityType, kind: e.kind, reason: e.reason, details: details && details.message ? details.message : details });
    }
  }
  return caught;
}`

// The workflow of the test waits for a local activity that takes longer than
// its decision task allows, with no timeout of its own.
const waitingLocalFlow = `export default async function() {
  try {
    await cs.workflow.executeLocalActivity("Slow", {});
    return "completed";
  } catch (e) {
    return e.kind + " " + e.reason;
  }
}`

const slowActivity = `export default function() {
  const end = Date.now() + 20000;
  let spins = 0;
  while (Date.now() < end) { spins++ }
  return { statusCode: 200, body: String(spins) };
}`

// A local activity that does not complete rejects its promise with the Error
// of an activity, which the workflow catches: a function that throws fails it
// with the function's error, a type that no activity binding maps with
// mapping_not_found, and a function that runs past the timeout the workflow
// gave, or past what its decision task allows, times it out. Each outcome is
// a marker of the history, and no decision task fails or times out.
func TestCadenceRejectsALocalActivityThatDoesNotComplete(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	catching, waiting, failing, slow, tasklist := unique("cad-local-catch"), unique("cad-local-wait"), unique("cad-local-fail"), unique("cad-local-slow"), unique("local")
	in.publishCadence(catching, catchingLocalFlow, "workflow", 5_000)
	in.publishCadence(waiting, waitingLocalFlow, "workflow", 5_000)
	in.publishCadence(failing, failingActivity, "", 10_000)
	in.publishCadence(slow, slowActivity, "", 30_000)
	in.bind(unique("w-local-acts"), tasklist, "activity", map[string]string{"Failing": failing, "Slow": slow})
	in.bind(unique("w-local-flows"), tasklist, "workflow", map[string]string{"CatchingFlow": catching, "WaitingFlow": waiting})

	run := c.startWithin("CatchingFlow", tasklist, map[string]any{"why": "test"}, 30*time.Second)
	events := c.awaitClosed(run)
	type rejection struct {
		ID, Type, Kind, Reason string
		Details                any
	}
	var got []rejection
	completedInto(t, events, &got)
	if len(got) != 3 {
		t.Fatalf("the workflow caught %+v, want three rejections", got)
	}
	thrown, _ := got[0].Details.(string)
	if got[0].Details = nil; got[0] != (rejection{ID: "local-0", Type: "Failing", Kind: "failed", Reason: "error"}) || !strings.Contains(thrown, "this activity always fails") {
		t.Errorf("the function that throws rejected with %+v and the message %q", got[0], thrown)
	}
	if want := (rejection{ID: "local-1", Type: "Unmapped", Kind: "failed", Reason: "mapping_not_found", Details: "activity not mapped"}); !reflect.DeepEqual(got[1], want) {
		t.Errorf("the type no binding maps rejected with %+v, want %+v", got[1], want)
	}
	if want := (rejection{ID: "local-2", Type: "Slow", Kind: "timedOut", Reason: "START_TO_CLOSE"}); !reflect.DeepEqual(got[2], want) {
		t.Errorf("the function that runs past its timeout rejected with %+v, want %+v", got[2], want)
	}
	var kinds []string
	for _, m := range localMarkers(t, events, nil) {
		kinds = append(kinds, m.ID+" "+m.Kind+" "+m.Reason)
	}
	if want := []string{"local-0 failed error", "local-1 failed mapping_not_found", "local-2 timedOut START_TO_CLOSE"}; !reflect.DeepEqual(kinds, want) {
		t.Errorf("the markers of the history are %v, want %v", kinds, want)
	}
	for _, ev := range events {
		if ev.GetActivityTaskScheduledEventAttributes() != nil {
			t.Errorf("Cadence scheduled an activity: %v", ev)
		}
	}

	// A decision task of ten seconds leaves its local activities eight.
	began := time.Now()
	bounded := c.startWithin("WaitingFlow", tasklist, nil, 10*time.Second)
	events = c.awaitClosed(bounded)
	var outcome string
	completedInto(t, events, &outcome)
	if outcome != "timedOut START_TO_CLOSE" {
		t.Fatalf("the local activity that outlasts its decision task ended as %q after %v", outcome, time.Since(began))
	}
	if markers := localMarkers(t, events, nil); len(markers) != 1 || markers[0].Kind != "timedOut" {
		t.Fatalf("the markers of the history are %+v", markers)
	}
}

// The workflow of the test fails the first attempt of its first decision
// task, after its local activity ran, and then asks how often the function
// of that local activity ran.
const retriedDecisionFlow = `export default async function(input, ctx) {
  const counted = await cs.workflow.executeLocalActivity("Count", { key: input.key });
  if (ctx.attempt === 0) throw new Error("the first attempt of this decision fails");
  const ran = await cs.workflow.executeLocalActivity("Count", { key: input.key, read: true });
  return { counted: counted.body, ran: ran.body, attempt: ctx.attempt };
}`

// The activity of the test counts its runs under a key, and reads the count,
// which it then forgets.
const countingActivity = `export default function(event) {
  const input = JSON.parse(new TextDecoder().decode(Uint8Array.fromBase64(event.input.raw_base64)));
  const key = "e2e:local:" + input.key;
  let runs = Number(cs.kv.get(key) || 0);
  if (input.read) {
    cs.kv.del(key);
  } else {
    runs += 1;
    cs.kv.set(key, runs);
  }
  return { statusCode: 200, body: String(runs) };
}`

// A decision task that fails after its local activity ran records nothing,
// and Cadence tries it again: the workflow asks for the local activity again,
// and the invoker answers from the record of its activation. The function
// ran once.
func TestCadenceRunsALocalActivityOnceWhenItsDecisionIsTriedAgain(t *testing.T) {
	in := install(t, withCadence)
	c := newCadenceTest(t)
	flow, count, tasklist := unique("cad-local-retried"), unique("cad-local-count"), unique("local")
	in.publishCadence(flow, retriedDecisionFlow, "workflow", 5_000)
	in.publishCadence(count, countingActivity, "", 10_000)
	in.bind(unique("w-local-counts"), tasklist, "activity", map[string]string{"Count": count})
	in.bind(unique("w-local-flows"), tasklist, "workflow", map[string]string{"RetriedFlow": flow})

	run := c.startWithin("RetriedFlow", tasklist, map[string]string{"key": unique("runs")}, 30*time.Second)
	defer c.terminate(run)
	events := c.awaitClosed(run)

	var got struct {
		Counted, Ran string
		Attempt      int
	}
	completedInto(t, events, &got)
	if got.Counted != "1" || got.Ran != "1" || got.Attempt < 1 {
		t.Fatalf("the run completed with %+v, want one run of the function, seen by a later attempt of the decision", got)
	}
	failed := 0
	markers := localMarkers(t, events, func(ev *apiv1.HistoryEvent) bool {
		if f := ev.GetDecisionTaskFailedEventAttributes(); f != nil && strings.Contains(f.GetFailure().GetReason()+string(f.GetFailure().GetDetails()), "the first attempt of this decision fails") {
			failed++
			return true
		}
		return false
	})
	if failed != 1 || len(markers) != 2 || markers[0].ID != "local-0" || markers[1].ID != "local-1" {
		t.Fatalf("the history has %d failed decisions and the markers %+v, want one and the markers of local-0 and local-1", failed, markers)
	}
}
