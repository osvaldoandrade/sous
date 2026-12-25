package poller

import (
	"context"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/workflow"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// taskAnswers is every answer the poller gave a task of the workflow type
// Flow.
type taskAnswers struct {
	// completed says RespondDecisionTaskCompleted was called, with
	// decisions and queryResults.
	completed    bool
	decisions    []cadence.Decision
	queryResults map[string]cadence.QueryResult
	// failure is the details of RespondDecisionTaskFailed.
	failure string
	// queries are the answers RespondQueryTaskCompleted sent.
	queries []cadence.QueryResult
}

// answerTask runs a task of the workflow type Flow, which the binding maps to
// the function flow, through the poller, and returns how Cadence was
// answered.
func answerTask(t *testing.T, store *testutil.FakePersistence, binding domain.WorkerBinding, task *cadence.DecisionTask) taskAnswers {
	t.Helper()
	var got taskAnswers
	client := &fakeCadenceClient{
		respondDecisionFn: func(_ context.Context, _ []byte, d []cadence.Decision) error {
			got.completed, got.decisions = true, d
			return nil
		},
		queryResultsFn: func(_ []byte, results map[string]cadence.QueryResult) { got.queryResults = results },
		failDecisionFn: func(_ context.Context, _, details []byte) error {
			got.failure = string(details)
			return nil
		},
		respondQueryFn: func(_ context.Context, token []byte, result cadence.QueryResult) error {
			if string(token) != "dtok" {
				t.Errorf("the query was answered with the token %q", token)
			}
			got.queries = append(got.queries, result)
			return nil
		},
	}
	task.TaskToken, task.WorkflowType = []byte("dtok"), "Flow"
	newTestPoller(store, &testutil.FakeMessaging{}, client).answerDecision(t.Context(), binding, &workflow.Executor{}, task)
	return got
}

// flowBinding is the workflow binding of the tests, which maps the workflow
// type Flow to the function flow, by its alias prod.
func flowBinding() domain.WorkerBinding {
	return domain.WorkerBinding{
		Tenant: "t1", Namespace: "n1", Name: "flows", Kind: domain.CadenceBindingKindWorkflow,
		ActivityMap: map[string]domain.Ref{"Flow": {Function: "flow", Alias: "prod"}},
	}
}

// waitingFlow answers the query stage with how far it got: it waits for the
// signal go, then on a timer. Its handler of the query broken throws.
const waitingFlow = `export default async function() {
	let stage = "waiting";
	cs.workflow.setQueryHandler("stage", () => stage);
	cs.workflow.setQueryHandler("broken", () => { throw new Error("the handler broke") });
	const by = await cs.workflow.waitForSignal("go");
	stage = "signaled by " + by;
	await cs.workflow.sleep(60000);
}`

// runHistory is the history of a run made of events, numbered from 1.
func runHistory(events ...cadence.HistoryEvent) []cadence.HistoryEvent {
	for i := range events {
		events[i].ID = int64(i + 1)
	}
	return events
}

var (
	startedEvent  = cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionStarted}
	decisionEvent = cadence.HistoryEvent{Type: cadence.EventDecisionTaskStarted}
	signaledEvent = cadence.HistoryEvent{Type: cadence.EventWorkflowExecutionSignaled, SignalName: "go", Payload: []byte(`"ana"`)}
)

// A query task gets the answer of the workflow's handler, through
// RespondQueryTaskCompleted, and nothing else: the decisions of its replay
// are dropped, and the task is never answered as a decision task.
func TestAQueryTaskGetsTheAnswerOfItsHandler(t *testing.T) {
	raw := buildWorkflowBundle(t, waitingFlow)
	got := answerTask(t, workflowStore(raw, nil), flowBinding(), &cadence.DecisionTask{
		PreviousStartedEventID: 2,
		History:                runHistory(startedEvent, decisionEvent, signaledEvent),
		Query:                  &cadence.Query{Type: "stage"},
	})
	if got.completed || got.failure != "" || len(got.queries) != 1 {
		t.Fatalf("the query task was answered %+v, want one answer to its query and nothing else", got)
	}
	if answer := got.queries[0]; answer.Failed() || string(answer.Answer) != `"signaled by ana"` {
		t.Fatalf("the query was answered %+v, want the stage after the signal", answer)
	}
}

// A query task whose query has no answer gets a failed answer that says why,
// whether the handler failed or the workflow could not be resolved or
// replayed; the task is never failed as a decision task.
func TestAQueryTaskWithoutAnAnswerFailsAsAQuery(t *testing.T) {
	waiting := buildWorkflowBundle(t, waitingFlow)
	throwing := buildWorkflowBundle(t, `export default async function() { throw new Error("a bug in the workflow") }`)
	unmapped := flowBinding()
	unmapped.ActivityMap = map[string]domain.Ref{}
	for name, tc := range map[string]struct {
		raw     []byte
		binding domain.WorkerBinding
		query   string
		want    string
	}{
		"a handler that throws":            {waiting, flowBinding(), "broken", `query "broken" failed: Error: the handler broke`},
		"a query type without a handler":   {waiting, flowBinding(), "missing", `unknown query type "missing"; the workflow answers __stack_trace, broken, stage`},
		"a workflow that cannot replay":    {throwing, flowBinding(), "stage", "a bug in the workflow"},
		"a workflow type the binding lost": {waiting, unmapped, "stage", "mapping_not_found"},
	} {
		t.Run(name, func(t *testing.T) {
			got := answerTask(t, workflowStore(tc.raw, nil), tc.binding, &cadence.DecisionTask{
				PreviousStartedEventID: 2,
				History:                runHistory(startedEvent, decisionEvent),
				Query:                  &cadence.Query{Type: tc.query},
			})
			if got.completed || got.failure != "" || len(got.queries) != 1 {
				t.Fatalf("the query task was answered %+v, want one answer to its query and nothing else", got)
			}
			if answer := got.queries[0]; !answer.Failed() || !strings.Contains(answer.Error, tc.want) {
				t.Fatalf("the query was answered %+v, want a failure that says %q", answer, tc.want)
			}
		})
	}
}

// The queries Cadence attached to a decision task are answered, by their ID,
// with the decisions of the task.
func TestTheQueriesOfADecisionTaskGoWithItsDecisions(t *testing.T) {
	raw := buildWorkflowBundle(t, waitingFlow)
	got := answerTask(t, workflowStore(raw, nil), flowBinding(), &cadence.DecisionTask{
		PreviousStartedEventID: 2,
		History:                runHistory(startedEvent, decisionEvent, signaledEvent, decisionEvent),
		Queries:                map[string]cadence.Query{"q-1": {Type: "stage"}, "q-2": {Type: "broken"}},
	})
	if !got.completed || got.failure != "" || len(got.queries) != 0 {
		t.Fatalf("the decision task was answered %+v, want completed", got)
	}
	if len(got.decisions) != 1 || got.decisions[0].Type != cadence.DecisionStartTimer {
		t.Fatalf("decisions = %+v, want the timer the workflow starts after the signal", got.decisions)
	}
	stage, broken := got.queryResults["q-1"], got.queryResults["q-2"]
	if len(got.queryResults) != 2 || stage.Failed() || string(stage.Answer) != `"signaled by ana"` || !broken.Failed() {
		t.Fatalf("query results = %+v", got.queryResults)
	}
}
