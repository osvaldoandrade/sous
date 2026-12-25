package frontend

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// RespondQueryTaskCompleted answers a query task with the answer to its
// query, or with why it failed, which Cadence hands the client as the error
// of its query.
func (c *Client) RespondQueryTaskCompleted(ctx context.Context, taskToken []byte, result cadence.QueryResult) error {
	return c.call(ctx, "respond query task completed", func(ctx context.Context) error {
		_, err := c.worker.RespondQueryTaskCompleted(ctx, &apiv1.RespondQueryTaskCompletedRequest{
			TaskToken: taskToken,
			Result:    wireQueryResult(result),
		})
		return err
	})
}

// workflowQuery converts the query of a query task; nil when the task is a
// decision task.
func workflowQuery(q *apiv1.WorkflowQuery) *cadence.Query {
	if q == nil {
		return nil
	}
	query := queryOf(q)
	return &query
}

// workflowQueries converts the queries attached to a decision task, by ID;
// nil when there are none.
func workflowQueries(queries map[string]*apiv1.WorkflowQuery) map[string]cadence.Query {
	if len(queries) == 0 {
		return nil
	}
	out := make(map[string]cadence.Query, len(queries))
	for id, q := range queries {
		out[id] = queryOf(q)
	}
	return out
}

func queryOf(q *apiv1.WorkflowQuery) cadence.Query {
	return cadence.Query{Type: q.GetQueryType(), Args: q.GetQueryArgs().GetData()}
}

// wireQueryResults converts the answers to the queries of a decision task;
// nil when there are none.
func wireQueryResults(results map[string]cadence.QueryResult) map[string]*apiv1.WorkflowQueryResult {
	if len(results) == 0 {
		return nil
	}
	out := make(map[string]*apiv1.WorkflowQueryResult, len(results))
	for id, r := range results {
		out[id] = wireQueryResult(r)
	}
	return out
}

// wireQueryResult converts the answer to a query: answered with its payload,
// or failed with its error.
func wireQueryResult(r cadence.QueryResult) *apiv1.WorkflowQueryResult {
	if r.Failed() {
		return &apiv1.WorkflowQueryResult{ResultType: apiv1.QueryResultType_QUERY_RESULT_TYPE_FAILED, ErrorMessage: r.Error}
	}
	return &apiv1.WorkflowQueryResult{ResultType: apiv1.QueryResultType_QUERY_RESULT_TYPE_ANSWERED, Answer: payload(r.Answer)}
}
