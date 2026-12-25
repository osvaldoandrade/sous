package frontend

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// maxHistoryPages bounds how many pages of history one decision task reads,
// so that a frontend that keeps answering with a next page cannot hold the
// poller for ever.
const maxHistoryPages = 10_000

// PollDecisionTask long-polls a task list for a decision or a query, and reads
// the rest of the run's history when the frontend sent only its first page. A
// nil task with a nil error means the frontend answered the long poll without
// one.
func (c *Client) PollDecisionTask(ctx context.Context, req cadence.PollRequest) (*cadence.DecisionTask, error) {
	pollCtx, cancel := context.WithTimeout(ctx, c.pollTimeout)
	defer cancel()
	resp, err := c.worker.PollForDecisionTask(pollCtx, &apiv1.PollForDecisionTaskRequest{
		Domain:   req.Domain,
		TaskList: c.taskList(req.Tasklist),
		Identity: c.pollIdentity(req.Identity),
	})
	if err != nil {
		return nil, callError("poll for a decision task", err)
	}
	if len(resp.GetTaskToken()) == 0 {
		return nil, nil
	}
	events := resp.GetHistory().GetEvents()
	if token := resp.GetNextPageToken(); len(token) > 0 {
		rest, err := c.historyAfter(ctx, req.Domain, resp.GetWorkflowExecution(), token)
		if err != nil {
			return nil, err
		}
		events = append(events, rest...)
	}
	return &cadence.DecisionTask{
		TaskToken:              resp.GetTaskToken(),
		Domain:                 req.Domain,
		WorkflowType:           resp.GetWorkflowType().GetName(),
		WorkflowID:             resp.GetWorkflowExecution().GetWorkflowId(),
		RunID:                  resp.GetWorkflowExecution().GetRunId(),
		Attempt:                resp.GetAttempt(),
		History:                historyEvents(events),
		PreviousStartedEventID: resp.GetPreviousStartedEventId().GetValue(),
		StartedEventID:         resp.GetStartedEventId(),
		Query:                  workflowQuery(resp.GetQuery()),
		Queries:                workflowQueries(resp.GetQueries()),
	}, nil
}

// historyAfter reads the pages of a run's history from token on.
func (c *Client) historyAfter(ctx context.Context, domain string, run *apiv1.WorkflowExecution, token []byte) ([]*apiv1.HistoryEvent, error) {
	var events []*apiv1.HistoryEvent
	for page := 0; len(token) > 0 && page < maxHistoryPages; page++ {
		var resp *apiv1.GetWorkflowExecutionHistoryResponse
		err := c.call(ctx, "get workflow execution history", func(ctx context.Context) error {
			var err error
			resp, err = c.workflow.GetWorkflowExecutionHistory(ctx, &apiv1.GetWorkflowExecutionHistoryRequest{
				Domain:            domain,
				WorkflowExecution: run,
				NextPageToken:     token,
			})
			return err
		})
		if err != nil {
			return nil, err
		}
		events = append(events, resp.GetHistory().GetEvents()...)
		token = resp.GetNextPageToken()
	}
	return events, nil
}

// RespondDecisionTaskCompleted answers a decision task with the decisions of
// the workflow and the answers to the queries attached to the task.
func (c *Client) RespondDecisionTaskCompleted(ctx context.Context, taskToken []byte, decisions []cadence.Decision, queryResults map[string]cadence.QueryResult) error {
	wire, err := wireDecisions(decisions)
	if err != nil {
		return err
	}
	return c.call(ctx, "respond decision task completed", func(ctx context.Context) error {
		_, err := c.worker.RespondDecisionTaskCompleted(ctx, &apiv1.RespondDecisionTaskCompletedRequest{
			TaskToken:    taskToken,
			Decisions:    wire,
			Identity:     c.identity,
			QueryResults: wireQueryResults(queryResults),
		})
		return err
	})
}

// RespondDecisionTaskFailed answers a decision task whose workflow failed to
// decide. Cadence records the failure and schedules the decision again.
func (c *Client) RespondDecisionTaskFailed(ctx context.Context, taskToken, details []byte) error {
	return c.call(ctx, "respond decision task failed", func(ctx context.Context) error {
		_, err := c.worker.RespondDecisionTaskFailed(ctx, &apiv1.RespondDecisionTaskFailedRequest{
			TaskToken: taskToken,
			Cause:     apiv1.DecisionTaskFailedCause_DECISION_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
			Details:   payload(details),
			Identity:  c.identity,
		})
		return err
	})
}
