package frontend

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
)

// PollActivityTask long-polls a task list for an activity. A nil task with a
// nil error means the frontend answered the long poll without one.
func (c *Client) PollActivityTask(ctx context.Context, req cadence.PollRequest) (*cadence.ActivityTask, error) {
	ctx, cancel := context.WithTimeout(ctx, c.pollTimeout)
	defer cancel()
	resp, err := c.worker.PollForActivityTask(ctx, &apiv1.PollForActivityTaskRequest{
		Domain:   req.Domain,
		TaskList: c.taskList(req.Tasklist),
		Identity: c.pollIdentity(req.Identity),
	})
	if err != nil {
		return nil, callError("poll for an activity task", err)
	}
	if len(resp.GetTaskToken()) == 0 {
		return nil, nil
	}
	return activityTask(req, resp), nil
}

// activityTask is the task of a poll's response.
func activityTask(req cadence.PollRequest, resp *apiv1.PollForActivityTaskResponse) *cadence.ActivityTask {
	domain := resp.GetWorkflowDomain()
	if domain == "" {
		domain = req.Domain
	}
	return &cadence.ActivityTask{
		TaskToken:        resp.GetTaskToken(),
		Domain:           domain,
		Tasklist:         req.Tasklist,
		WorkflowID:       resp.GetWorkflowExecution().GetWorkflowId(),
		RunID:            resp.GetWorkflowExecution().GetRunId(),
		WorkflowType:     resp.GetWorkflowType().GetName(),
		ActivityID:       resp.GetActivityId(),
		ActivityType:     resp.GetActivityType().GetName(),
		Attempt:          int(resp.GetAttempt()),
		Input:            resp.GetInput().GetData(),
		HeartbeatTimeout: resp.GetHeartbeatTimeout().AsDuration(),
	}
}

// RespondActivityCompleted answers an activity with its result.
func (c *Client) RespondActivityCompleted(ctx context.Context, taskToken, result []byte) error {
	return c.call(ctx, "respond activity completed", func(ctx context.Context) error {
		_, err := c.worker.RespondActivityTaskCompleted(ctx, &apiv1.RespondActivityTaskCompletedRequest{
			TaskToken: taskToken,
			Result:    payload(result),
			Identity:  c.identity,
		})
		return err
	})
}

// RespondActivityFailed answers an activity as failed.
func (c *Client) RespondActivityFailed(ctx context.Context, taskToken []byte, reason string, details []byte) error {
	return c.call(ctx, "respond activity failed", func(ctx context.Context) error {
		_, err := c.worker.RespondActivityTaskFailed(ctx, &apiv1.RespondActivityTaskFailedRequest{
			TaskToken: taskToken,
			Failure:   &apiv1.Failure{Reason: reason, Details: details},
			Identity:  c.identity,
		})
		return err
	})
}

// RespondActivityCanceled answers an activity as canceled.
func (c *Client) RespondActivityCanceled(ctx context.Context, taskToken, details []byte) error {
	return c.call(ctx, "respond activity canceled", func(ctx context.Context) error {
		_, err := c.worker.RespondActivityTaskCanceled(ctx, &apiv1.RespondActivityTaskCanceledRequest{
			TaskToken: taskToken,
			Details:   payload(details),
			Identity:  c.identity,
		})
		return err
	})
}

// RecordActivityTaskHeartbeat records the progress of an activity and reports
// whether the workflow requested its cancellation.
func (c *Client) RecordActivityTaskHeartbeat(ctx context.Context, taskToken, details []byte) (bool, error) {
	var cancelRequested bool
	err := c.call(ctx, "record activity task heartbeat", func(ctx context.Context) error {
		resp, err := c.worker.RecordActivityTaskHeartbeat(ctx, &apiv1.RecordActivityTaskHeartbeatRequest{
			TaskToken: taskToken,
			Details:   payload(details),
			Identity:  c.identity,
		})
		cancelRequested = resp.GetCancelRequested()
		return err
	})
	return cancelRequested, err
}
