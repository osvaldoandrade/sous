package frontend

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

func (f *fakeFrontend) RespondQueryTaskCompleted(ctx context.Context, req *apiv1.RespondQueryTaskCompletedRequest) (*apiv1.RespondQueryTaskCompletedResponse, error) {
	return &apiv1.RespondQueryTaskCompletedResponse{}, f.seen(ctx, req)
}

// A query task comes with its query, and a decision task with the queries
// Cadence attached to it, by ID.
func TestATaskComesWithItsQueries(t *testing.T) {
	for name, tc := range map[string]struct {
		query       *apiv1.WorkflowQuery
		queries     map[string]*apiv1.WorkflowQuery
		wantQuery   *cadence.Query
		wantQueries map[string]cadence.Query
	}{
		"a decision task": {},
		"a query task": {
			query:     &apiv1.WorkflowQuery{QueryType: "status", QueryArgs: &apiv1.Payload{Data: []byte(`{"verbose":true}`)}},
			wantQuery: &cadence.Query{Type: "status", Args: []byte(`{"verbose":true}`)},
		},
		"a decision task with queries": {
			queries: map[string]*apiv1.WorkflowQuery{
				"q-1": {QueryType: "status"},
				"q-2": {QueryType: "progress", QueryArgs: &apiv1.Payload{Data: []byte("7")}},
			},
			wantQueries: map[string]cadence.Query{"q-1": {Type: "status"}, "q-2": {Type: "progress", Args: []byte("7")}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeFrontend{decision: &apiv1.PollForDecisionTaskResponse{
				TaskToken:         []byte("tok"),
				WorkflowExecution: &apiv1.WorkflowExecution{WorkflowId: "wf", RunId: "run"},
				WorkflowType:      &apiv1.WorkflowType{Name: "Flow"},
				History:           &apiv1.History{Events: []*apiv1.HistoryEvent{event(1, &apiv1.WorkflowExecutionStartedEventAttributes{})}},
				Query:             tc.query,
				Queries:           tc.queries,
			}}
			task, err := serve(t, f).PollDecisionTask(context.Background(), cadence.PollRequest{Domain: "d", Tasklist: "tl"})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(task.Query, tc.wantQuery) || !reflect.DeepEqual(task.Queries, tc.wantQueries) {
				t.Fatalf("query = %+v and queries = %+v, want %+v and %+v", task.Query, task.Queries, tc.wantQuery, tc.wantQueries)
			}
		})
	}
}

// The answers to the queries of a decision task go with its decisions, and
// the answer to a query task with RespondQueryTaskCompleted: answered with
// its payload, or failed with its error.
func TestTheAnswersToQueriesGoOnTheWire(t *testing.T) {
	f := &fakeFrontend{}
	client := serve(t, f)
	ctx := context.Background()
	answered := apiv1.QueryResultType_QUERY_RESULT_TYPE_ANSWERED
	failed := apiv1.QueryResultType_QUERY_RESULT_TYPE_FAILED

	results := map[string]cadence.QueryResult{"q-1": {Answer: []byte(`{"stage":"paid"}`)}, "q-2": {Error: `unknown query type "x"`}}
	if err := client.RespondDecisionTaskCompleted(ctx, []byte("dtok"), nil, results); err != nil {
		t.Fatal(err)
	}
	wire := f.last().(*apiv1.RespondDecisionTaskCompletedRequest).GetQueryResults()
	if len(wire) != 2 || wire["q-1"].GetResultType() != answered || string(wire["q-1"].GetAnswer().GetData()) != `{"stage":"paid"}` ||
		wire["q-2"].GetResultType() != failed || wire["q-2"].GetErrorMessage() != `unknown query type "x"` || wire["q-2"].GetAnswer() != nil {
		t.Fatalf("query results = %v", wire)
	}
	if err := client.RespondDecisionTaskCompleted(ctx, []byte("dtok"), nil, nil); err != nil {
		t.Fatal(err)
	}
	if wire := f.last().(*apiv1.RespondDecisionTaskCompletedRequest).GetQueryResults(); wire != nil {
		t.Fatalf("a decision task without queries was answered with the query results %v", wire)
	}

	for _, tc := range []struct {
		result cadence.QueryResult
		want   *apiv1.WorkflowQueryResult
	}{
		{cadence.QueryResult{Answer: []byte(`"open"`)}, &apiv1.WorkflowQueryResult{ResultType: answered, Answer: &apiv1.Payload{Data: []byte(`"open"`)}}},
		{cadence.QueryResult{Error: "the handler threw"}, &apiv1.WorkflowQueryResult{ResultType: failed, ErrorMessage: "the handler threw"}},
	} {
		if err := client.RespondQueryTaskCompleted(ctx, []byte("qtok"), tc.result); err != nil {
			t.Fatal(err)
		}
		req := f.last().(*apiv1.RespondQueryTaskCompletedRequest)
		got := req.GetResult()
		if string(req.GetTaskToken()) != "qtok" || got.GetResultType() != tc.want.GetResultType() ||
			string(got.GetAnswer().GetData()) != string(tc.want.GetAnswer().GetData()) || got.GetErrorMessage() != tc.want.GetErrorMessage() {
			t.Fatalf("the answer to the query task = %v, want %v", req, tc.want)
		}
	}
}

// The answer to a query task Cadence no longer has is cadence.ErrTaskNotFound,
// as for any other task.
func TestTheAnswerToAQueryThatIsGoneIsNotFound(t *testing.T) {
	client := serve(t, &fakeFrontend{notFound: true})
	if err := client.RespondQueryTaskCompleted(context.Background(), []byte("qtok"), cadence.QueryResult{Answer: []byte("1")}); !errors.Is(err, cadence.ErrTaskNotFound) {
		t.Fatalf("answer = %v, want ErrTaskNotFound", err)
	}
}
