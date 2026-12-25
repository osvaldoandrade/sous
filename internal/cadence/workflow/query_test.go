package workflow

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cadence"
)

// ask runs a query task of the history events: the query q, answered after
// the replay.
func ask(t *testing.T, src string, q cadence.Query, events ...cadence.HistoryEvent) Result {
	t.Helper()
	task := &cadence.DecisionTask{WorkflowType: "Flow", WorkflowID: "wf-1", RunID: "run-1", History: history(events...), Query: &q}
	res, err := (&Executor{}).Execute(context.Background(), []byte(src), task)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	return res
}

// answerOf decodes an answer, or fails the test when the query failed.
func answerOf(t *testing.T, r cadence.QueryResult) any {
	t.Helper()
	if r.Failed() {
		t.Fatalf("the query failed: %s", r.Error)
	}
	var v any
	if err := json.Unmarshal(r.Answer, &v); err != nil {
		t.Fatalf("the answer %q is not JSON: %v", r.Answer, err)
	}
	return v
}

// statusFlow keeps its stage in a variable that its handlers read.
const statusFlow = `export default async function(input) {
	let stage = "started";
	cs.workflow.setQueryHandler("stage", () => stage);
	cs.workflow.setQueryHandler("echo", (args) => ({ args, stage }));
	const r = await cs.workflow.scheduleActivity("A", null);
	stage = "got " + r;
	await cs.workflow.waitForSignal("never");
}`

// A query is answered with what its handler returns for its arguments, as
// JSON, once the whole history is replayed.
func TestAQueryIsAnsweredByItsHandler(t *testing.T) {
	scheduledOnly := []cadence.HistoryEvent{started(`{}`), decisionStarted(), scheduled("act-0", "A")}
	ended := []cadence.HistoryEvent{started(`{}`), decisionStarted(), scheduled("act-0", "A"), completed(3, `"r"`), decisionStarted()}
	for name, tc := range map[string]struct {
		query  cadence.Query
		events []cadence.HistoryEvent
		want   any
	}{
		"before the activity ends": {cadence.Query{Type: "stage"}, scheduledOnly, "started"},
		"after it ended":           {cadence.Query{Type: "stage"}, ended, "got r"},
		"with arguments":           {cadence.Query{Type: "echo", Args: []byte(`{"x":1}`)}, ended, map[string]any{"args": map[string]any{"x": float64(1)}, "stage": "got r"}},
		"with text arguments":      {cadence.Query{Type: "echo", Args: []byte("plain")}, scheduledOnly, map[string]any{"args": "plain", "stage": "started"}},
	} {
		t.Run(name, func(t *testing.T) {
			res := ask(t, statusFlow, tc.query, tc.events...)
			if got := answerOf(t, res.QueryResult); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("answered %v, want %v", got, tc.want)
			}
		})
	}
}

// The queries Cadence attaches to a decision task are answered, by their ID,
// along with the decisions of the task.
func TestTheQueriesOfADecisionTaskAreAnsweredWithItsDecisions(t *testing.T) {
	task := &cadence.DecisionTask{RunID: "run-1", History: history(started(`{}`), decisionStarted()), Queries: map[string]cadence.Query{
		"q-1": {Type: "stage"},
		"q-2": {Type: "missing"},
	}}
	res, err := (&Executor{}).Execute(context.Background(), []byte(statusFlow), task)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Decisions) != 1 || res.Decisions[0].Type != cadence.DecisionScheduleActivityTask {
		t.Fatalf("decisions = %+v", res.Decisions)
	}
	if len(res.QueryResults) != 2 || answerOf(t, res.QueryResults["q-1"]) != "started" || !res.QueryResults["q-2"].Failed() {
		t.Fatalf("query results = %+v", res.QueryResults)
	}
	if res.QueryResult.Failed() || res.QueryResult.Answer != nil {
		t.Fatalf("a decision task answered the query of a query task: %+v", res.QueryResult)
	}
}

// A query fails, with a message that says why, when the run has no handler
// for its type, when its handler throws, decides or waits, or when what it
// returns is not an answer.
func TestAQueryThatCannotBeAnsweredFails(t *testing.T) {
	src := `export default async function() {
		let pending;
		cs.workflow.setQueryHandler("throws", () => { throw new Error("the handler broke") });
		cs.workflow.setQueryHandler("schedules", () => cs.workflow.scheduleActivity("B", null));
		cs.workflow.setQueryHandler("schedules-by-the-cadence-name", () => cs.cadence.scheduleActivity("B", null));
		cs.workflow.setQueryHandler("sleeps", () => cs.workflow.sleep(1000));
		cs.workflow.setQueryHandler("records", () => cs.workflow.sideEffect(() => 1));
		cs.workflow.setQueryHandler("waits", () => cs.workflow.waitForSignal("s"));
		cs.workflow.setQueryHandler("fails-the-run", () => cs.workflow.fail("no"));
		cs.workflow.setQueryHandler("rejects", async () => { throw new Error("rejected") });
		cs.workflow.setQueryHandler("awaits", async () => { await pending });
		cs.workflow.setQueryHandler("a-function", () => () => 1);
		pending = cs.workflow.scheduleActivity("A", null);
		await pending;
	}`
	for queryType, want := range map[string]string{
		"missing":                       `unknown query type "missing"; the workflow answers __stack_trace, a-function, awaits, fails-the-run, records, rejects, schedules, schedules-by-the-cadence-name, sleeps, throws, waits`,
		"throws":                        `query "throws" failed: Error: the handler broke`,
		"schedules":                     `scheduleActivity: a query handler may not decide or wait`,
		"schedules-by-the-cadence-name": `scheduleActivity: a query handler may not decide or wait`,
		"sleeps":                        `sleep: a query handler may not decide or wait`,
		"records":                       `sideEffect: a query handler may not decide or wait`,
		"waits":                         `waitForSignal: a query handler may not decide or wait`,
		"fails-the-run":                 `fail: a query handler may not decide or wait`,
		"rejects":                       `query "rejects" failed: Error: rejected`,
		"awaits":                        `query "awaits" failed: its handler returned a promise that did not settle`,
		"a-function":                    `query "a-function" failed: its answer is not JSON`,
	} {
		t.Run(queryType, func(t *testing.T) {
			res := ask(t, src, cadence.Query{Type: queryType}, started(`{}`), decisionStarted(), scheduled("act-0", "A"))
			if !res.QueryResult.Failed() || !strings.Contains(res.QueryResult.Error, want) || res.QueryResult.Answer != nil {
				t.Fatalf("answered %+v, want a failure that says %q", res.QueryResult, want)
			}
			// What a handler tried to decide is not decided.
			if len(res.Decisions) != 0 {
				t.Fatalf("the query made the decisions %+v", res.Decisions)
			}
		})
	}
}

// A handler may read the workflow's clock and its random numbers, and set
// handlers; an async handler that does not wait answers with its value.
func TestAHandlerMayMakeTheCallsThatNeitherDecideNorWait(t *testing.T) {
	src := `export default async function() {
		cs.workflow.setQueryHandler("clock", () => {
			cs.workflow.setQueryHandler("later", () => "set by a handler");
			return { now: cs.workflow.now(), random: typeof cs.workflow.random() };
		});
		cs.workflow.setQueryHandler("async", async () => "at once");
		await cs.workflow.waitForSignal("never");
	}`
	task := &cadence.DecisionTask{RunID: "run-1", History: history(started(`{}`), cadence.HistoryEvent{Type: cadence.EventDecisionTaskStarted, Time: at(7)}), Queries: map[string]cadence.Query{
		"1": {Type: "clock"}, "2": {Type: "later"}, "3": {Type: "async"},
	}}
	res, err := (&Executor{}).Execute(context.Background(), []byte(src), task)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"now": float64(at(7).UnixMilli()), "random": "number"}
	if got := answerOf(t, res.QueryResults["1"]); !reflect.DeepEqual(got, want) {
		t.Fatalf("clock answered %v, want %v", got, want)
	}
	if got := answerOf(t, res.QueryResults["2"]); got != "set by a handler" {
		t.Fatalf("the handler a handler set answered %v", got)
	}
	if got := answerOf(t, res.QueryResults["3"]); got != "at once" {
		t.Fatalf("the async handler answered %v", got)
	}
}

// __stack_trace is answered by every workflow with what the run waits for:
// the activities and timers the history has not ended, whether they are in
// the history or decided by this task, and the signals it waits for. A run
// whose function ended waits for nothing.
func TestTheStackTraceSaysWhatTheRunWaitsFor(t *testing.T) {
	src := `export default async function() {
		const charged = cs.workflow.scheduleActivity("Charge", null);
		const shipped = cs.workflow.scheduleActivity("Ship", null);
		await charged;
		await Promise.all([shipped, cs.workflow.sleep(60000), cs.workflow.waitForSignal("approve")]);
		return "done";
	}`
	stackTrace := cadence.Query{Type: "__stack_trace"}
	waiting := ask(t, src, stackTrace, started(`{}`), decisionStarted(), scheduled("act-0", "Charge"), scheduled("act-1", "Ship"),
		completed(3, `"ok"`), decisionStarted())
	want := "activity act-1 (Ship)\nsignal approve\ntimer timer-0"
	if got := answerOf(t, waiting.QueryResult); got != want {
		t.Fatalf("the stack trace is %q, want %q", got, want)
	}
	done := ask(t, `export default function() { return "done" }`, stackTrace, started(`{}`), decisionStarted())
	if got := answerOf(t, done.QueryResult); got != "" {
		t.Fatalf("a run whose function ended waits for %q", got)
	}
	reserved := mustRun(t, `export default function() {
		try { cs.workflow.setQueryHandler("__stack_trace", () => "mine") } catch (e) { return e.message }
	}`, started(`{}`), decisionStarted())
	if got, _ := completion(t, reserved).(string); !strings.Contains(got, "are Cadence's") {
		t.Fatalf("setting a handler for __stack_trace = %q", got)
	}
}

// A handler that runs past the executor's time limit is stopped and fails its
// query, and the handlers of the queries after it do not run.
func TestAHandlerThatRunsForEverIsStopped(t *testing.T) {
	src := `export default async function() {
		cs.workflow.setQueryHandler("loops", () => { for (;;) {} });
		cs.workflow.setQueryHandler("stage", () => "never asked");
		await cs.workflow.waitForSignal("never");
	}`
	task := &cadence.DecisionTask{RunID: "run-1", History: history(started(`{}`), decisionStarted()), Queries: map[string]cadence.Query{
		"1": {Type: "loops"}, "2": {Type: "stage"},
	}}
	res, err := (&Executor{Timeout: 3 * time.Second}).Execute(context.Background(), []byte(src), task)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"1": `query "loops" failed: workflow: the function ran past its time limit`, "2": `query "stage" not run`} {
		if r := res.QueryResults[id]; !r.Failed() || !strings.Contains(r.Error, want) {
			t.Errorf("query %s answered %+v, want a failure that says %q", id, r, want)
		}
	}
}
