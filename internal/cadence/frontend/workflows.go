package frontend

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/apiv1"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

var _ cadence.Workflows = (*Client)(nil)

// The waits of WorkflowResult. The frontend refuses a long poll whose
// deadline is closer than two seconds, and ends one a moment before its
// deadline, empty, with a token to go on from.
const (
	// minLongPoll is the least time left that WorkflowResult waits for the
	// close of a run in a long poll.
	minLongPoll = 3 * time.Second
	// resultPause is how long WorkflowResult pauses between two reads of a
	// run that is still open, when less than minLongPoll is left.
	resultPause = 250 * time.Millisecond
)

// maxDetailsInMessage bounds the details of a run that closed without a
// result in the message of the error that says so.
const maxDetailsInMessage = 1024

// workflowCall runs fn, a call of the workflow API, with the deadline of a
// call that is not a long poll, and gives its failure the code of the
// platform its reason has (workflowError).
func (c *Client) workflowCall(ctx context.Context, name string, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, c.callTimeout)
	defer cancel()
	if err := fn(ctx); err != nil {
		return workflowError(name, err)
	}
	return nil
}

// workflowError is err, the failure of the call name of the workflow API, as
// cadence.Workflows fails: a *cserrors.CSError with the message of Cadence
// for a reason a caller can act on, which the frontend says by the details
// of the status, and by its code for a request it refused as invalid; and
// err itself, wrapped and without a code, for any other.
func workflowError(name string, err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("cadence %s: %w", name, err)
	}
	for _, detail := range st.Details() {
		switch detail.(type) {
		case *apiv1.WorkflowExecutionAlreadyStartedError:
			return cserrors.New(cserrors.CSAlreadyExists, st.Message())
		case *apiv1.EntityNotExistsError, *apiv1.WorkflowExecutionAlreadyCompletedError:
			return cserrors.New(cserrors.CSNotFound, st.Message())
		case *apiv1.QueryFailedError:
			return cserrors.New(cserrors.CSCadenceQueryFailed, st.Message())
		}
	}
	if st.Code() == codes.InvalidArgument {
		return cserrors.New(cserrors.CSValidationFailed, st.Message())
	}
	return fmt.Errorf("cadence %s: %w", name, err)
}

// StartWorkflow starts a run of a workflow.
func (c *Client) StartWorkflow(ctx context.Context, start domain.WorkflowStart) (domain.WorkflowRun, error) {
	run := domain.WorkflowRun{WorkflowID: start.WorkflowID}
	err := c.workflowCall(ctx, "start workflow execution", func(ctx context.Context) error {
		resp, err := c.workflow.StartWorkflowExecution(ctx, c.startRequest(start))
		run.RunID = resp.GetRunId()
		return err
	})
	return run, err
}

// startRequest is start on the wire, with a request ID of its own: Cadence
// answers a request it was sent before with the run it started then.
func (c *Client) startRequest(start domain.WorkflowStart) *apiv1.StartWorkflowExecutionRequest {
	taskTimeout := start.TaskStartToCloseTimeoutSeconds
	if taskTimeout == 0 {
		taskTimeout = domain.DefaultWorkflowTaskTimeoutSeconds
	}
	return &apiv1.StartWorkflowExecutionRequest{
		Domain:                       start.Domain,
		WorkflowId:                   start.WorkflowID,
		WorkflowType:                 &apiv1.WorkflowType{Name: start.WorkflowType},
		TaskList:                     c.taskList(start.TaskList),
		Input:                        payload(start.Input),
		ExecutionStartToCloseTimeout: duration(secondsOf(start.ExecutionStartToCloseTimeoutSeconds)),
		TaskStartToCloseTimeout:      duration(secondsOf(taskTimeout)),
		Identity:                     c.identity,
		RequestId:                    uuid.NewString(),
		WorkflowIdReusePolicy:        reusePolicy(start.WorkflowIDReusePolicy),
		RetryPolicy:                  workflowRetryPolicy(start.RetryPolicy),
		CronSchedule:                 start.CronSchedule,
		Memo:                         memo(start.Memo),
		SearchAttributes:             searchAttributes(start.SearchAttributes),
	}
}

// SignalWorkflow sends a signal to a run.
func (c *Client) SignalWorkflow(ctx context.Context, signal domain.WorkflowSignal) error {
	return c.workflowCall(ctx, "signal workflow execution", func(ctx context.Context) error {
		_, err := c.workflow.SignalWorkflowExecution(ctx, &apiv1.SignalWorkflowExecutionRequest{
			Domain:            signal.Domain,
			WorkflowExecution: execution(signal.WorkflowRef),
			Identity:          c.identity,
			RequestId:         uuid.NewString(),
			SignalName:        signal.SignalName,
			SignalInput:       payload(signal.Input),
		})
		return err
	})
}

// SignalWithStartWorkflow sends a signal to the open run of a workflow ID,
// which Cadence starts first when the ID has none.
func (c *Client) SignalWithStartWorkflow(ctx context.Context, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	run := domain.WorkflowRun{WorkflowID: start.WorkflowID}
	err := c.workflowCall(ctx, "signal with start workflow execution", func(ctx context.Context) error {
		resp, err := c.workflow.SignalWithStartWorkflowExecution(ctx, &apiv1.SignalWithStartWorkflowExecutionRequest{
			StartRequest: c.startRequest(start.WorkflowStart),
			SignalName:   start.SignalName,
			SignalInput:  payload(start.SignalInput),
		})
		run.RunID = resp.GetRunId()
		return err
	})
	return run, err
}

// QueryWorkflow asks a run a query and returns what the workflow answered.
// The query waits for a worker of the workflow to answer it, for the time of
// a call at the most.
func (c *Client) QueryWorkflow(ctx context.Context, query domain.WorkflowQuery) ([]byte, error) {
	var answer []byte
	err := c.workflowCall(ctx, "query workflow", func(ctx context.Context) error {
		resp, err := c.workflow.QueryWorkflow(ctx, &apiv1.QueryWorkflowRequest{
			Domain:            query.Domain,
			WorkflowExecution: execution(query.WorkflowRef),
			Query:             &apiv1.WorkflowQuery{QueryType: query.QueryType, QueryArgs: payload(query.Args)},
		})
		if err != nil {
			return err
		}
		if rejected := resp.GetQueryRejected(); rejected != nil {
			return cserrors.New(cserrors.CSCadenceQueryFailed, "the query was rejected: the run is "+closeStatusName(rejected.GetCloseStatus()))
		}
		answer = resp.GetQueryResult().GetData()
		return nil
	})
	return answer, err
}

// CancelWorkflow asks a run to cancel itself. Cadence answers a second ask
// that the cancellation was asked already, which is no failure: the run has
// what the call asks for.
func (c *Client) CancelWorkflow(ctx context.Context, cancel domain.WorkflowCancel) error {
	ctx, done := context.WithTimeout(ctx, c.callTimeout)
	defer done()
	_, err := c.workflow.RequestCancelWorkflowExecution(ctx, &apiv1.RequestCancelWorkflowExecutionRequest{
		Domain:            cancel.Domain,
		WorkflowExecution: execution(cancel.WorkflowRef),
		Identity:          c.identity,
		RequestId:         uuid.NewString(),
		Cause:             cancel.Cause,
	})
	if err == nil || cancellationRequested(err) {
		return nil
	}
	return workflowError("request cancel workflow execution", err)
}

// cancellationRequested reports whether err says that the cancellation of
// the run was asked already.
func cancellationRequested(err error) bool {
	for _, detail := range status.Convert(err).Details() {
		if _, ok := detail.(*apiv1.CancellationAlreadyRequestedError); ok {
			return true
		}
	}
	return false
}

// TerminateWorkflow ends a run at once.
func (c *Client) TerminateWorkflow(ctx context.Context, terminate domain.WorkflowTerminate) error {
	return c.workflowCall(ctx, "terminate workflow execution", func(ctx context.Context) error {
		_, err := c.workflow.TerminateWorkflowExecution(ctx, &apiv1.TerminateWorkflowExecutionRequest{
			Domain:            terminate.Domain,
			WorkflowExecution: execution(terminate.WorkflowRef),
			Reason:            terminate.Reason,
			Details:           payload(terminate.Details),
			Identity:          c.identity,
		})
		return err
	})
}

// DescribeWorkflow says what Cadence knows of a run.
func (c *Client) DescribeWorkflow(ctx context.Context, run domain.WorkflowRef) (domain.WorkflowDescription, error) {
	var resp *apiv1.DescribeWorkflowExecutionResponse
	err := c.workflowCall(ctx, "describe workflow execution", func(ctx context.Context) error {
		var err error
		resp, err = c.workflow.DescribeWorkflowExecution(ctx, &apiv1.DescribeWorkflowExecutionRequest{
			Domain:            run.Domain,
			WorkflowExecution: execution(run),
		})
		return err
	})
	if err != nil {
		return domain.WorkflowDescription{}, err
	}
	return description(resp), nil
}

// description is what a description of the frontend says of a run. Its memo
// and its search attributes are JSON values, as jsonOf makes them.
func description(resp *apiv1.DescribeWorkflowExecutionResponse) domain.WorkflowDescription {
	info := resp.GetWorkflowExecutionInfo()
	d := domain.WorkflowDescription{
		WorkflowID:   info.GetWorkflowExecution().GetWorkflowId(),
		RunID:        info.GetWorkflowExecution().GetRunId(),
		WorkflowType: info.GetType().GetName(),
		TaskList:     info.GetTaskList(),
		Status:       domain.WorkflowOpen,
		StartTimeMS:  info.GetStartTime().AsTime().UnixMilli(),
		Memo:         map[string]json.RawMessage{},

		SearchAttributes: map[string]json.RawMessage{},
	}
	if d.TaskList == "" {
		d.TaskList = resp.GetExecutionConfiguration().GetTaskList().GetName()
	}
	if closed := info.GetCloseStatus(); closed != apiv1.WorkflowExecutionCloseStatus_WORKFLOW_EXECUTION_CLOSE_STATUS_INVALID {
		name := closeStatusName(closed)
		closedAt := info.GetCloseTime().AsTime().UnixMilli()
		d.Status, d.CloseStatus, d.CloseTimeMS = domain.WorkflowClosed, &name, &closedAt
	}
	for field, value := range info.GetMemo().GetFields() {
		d.Memo[field] = jsonOf(value.GetData())
	}
	for name, value := range info.GetSearchAttributes().GetIndexedFields() {
		d.SearchAttributes[name] = jsonOf(value.GetData())
	}
	return d
}

// WorkflowResult waits until the run closes, for as long as ctx lets it, and
// returns the result it completed with. It long-polls the close event of the
// run while ctx leaves minLongPoll or more, and reads it every resultPause
// after that. A run that continued as new is followed to the run it
// started.
func (c *Client) WorkflowResult(ctx context.Context, run domain.WorkflowRef) ([]byte, error) {
	current := execution(run)
	var token []byte
	for {
		deadline, bounded := ctx.Deadline()
		wait := !bounded || time.Until(deadline) >= minLongPoll
		req := &apiv1.GetWorkflowExecutionHistoryRequest{
			Domain:                 run.Domain,
			WorkflowExecution:      current,
			WaitForNewEvent:        wait,
			HistoryEventFilterType: apiv1.EventFilterType_EVENT_FILTER_TYPE_CLOSE_EVENT,
		}
		if wait {
			req.NextPageToken = token
		}
		resp, err := c.readHistory(ctx, req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, stillOpen(run, current)
			}
			return nil, workflowError("get workflow execution history", err)
		}
		if events := resp.GetHistory().GetEvents(); len(events) > 0 {
			result, next, err := closeOf(run, current, events[len(events)-1])
			if next == "" {
				return result, err
			}
			current, token = &apiv1.WorkflowExecution{WorkflowId: run.WorkflowID, RunId: next}, nil
			continue
		}
		token = resp.GetNextPageToken()
		if !wait && !pause(ctx, deadline) {
			return nil, stillOpen(run, current)
		}
	}
}

// readHistory reads the close event of a run: a long poll when req waits for
// it, a call otherwise.
func (c *Client) readHistory(ctx context.Context, req *apiv1.GetWorkflowExecutionHistoryRequest) (*apiv1.GetWorkflowExecutionHistoryResponse, error) {
	timeout := c.callTimeout
	if req.GetWaitForNewEvent() {
		timeout = c.pollTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return c.workflow.GetWorkflowExecutionHistory(ctx, req)
}

// pause waits resultPause, or until ctx ends, and reports whether time is
// left before deadline for another read.
func pause(ctx context.Context, deadline time.Time) bool {
	left := time.Until(deadline)
	if left < resultPause {
		return false
	}
	timer := time.NewTimer(resultPause)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// stillOpen is the failure of a wait for the result of a run that ended
// before the run closed.
func stillOpen(run domain.WorkflowRef, current *apiv1.WorkflowExecution) error {
	return cserrors.New(cserrors.CSRuntimeTimeout, runName(run.WorkflowID, current.GetRunId())+" is still open: the wait for its result ended")
}

// closeOf is what the event that closed a run says of its result: the
// result of a run that completed; a failure with the code
// CS_CADENCE_WORKFLOW_FAILED for one that failed, timed out, was canceled or
// was terminated; and the run it started for one that continued as new.
func closeOf(run domain.WorkflowRef, current *apiv1.WorkflowExecution, ev *apiv1.HistoryEvent) (result []byte, next string, err error) {
	name := runName(run.WorkflowID, current.GetRunId())
	ended := func(how string) error {
		return cserrors.New(cserrors.CSCadenceWorkflowFailed, name+" "+how)
	}
	switch a := ev.GetAttributes().(type) {
	case *apiv1.HistoryEvent_WorkflowExecutionCompletedEventAttributes:
		return a.WorkflowExecutionCompletedEventAttributes.GetResult().GetData(), "", nil
	case *apiv1.HistoryEvent_WorkflowExecutionFailedEventAttributes:
		failure := a.WorkflowExecutionFailedEventAttributes.GetFailure()
		return nil, "", ended("failed" + said(failure.GetReason(), failure.GetDetails()))
	case *apiv1.HistoryEvent_WorkflowExecutionTimedOutEventAttributes:
		timeout := strings.TrimPrefix(a.WorkflowExecutionTimedOutEventAttributes.GetTimeoutType().String(), "TIMEOUT_TYPE_")
		return nil, "", ended("timed out: " + timeout)
	case *apiv1.HistoryEvent_WorkflowExecutionCanceledEventAttributes:
		return nil, "", ended("was canceled" + said("", a.WorkflowExecutionCanceledEventAttributes.GetDetails().GetData()))
	case *apiv1.HistoryEvent_WorkflowExecutionTerminatedEventAttributes:
		attrs := a.WorkflowExecutionTerminatedEventAttributes
		return nil, "", ended("was terminated" + said(attrs.GetReason(), attrs.GetDetails().GetData()))
	case *apiv1.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes:
		return nil, a.WorkflowExecutionContinuedAsNewEventAttributes.GetNewExecutionRunId(), nil
	}
	return nil, "", fmt.Errorf("cadence: %s closed with an event Sous does not know, %s", name, eventType(ev))
}

// said is what a run that closed without a result left: the reason and the
// details it closed with, after a colon, or nothing.
func said(reason string, details []byte) string {
	var parts []string
	if reason != "" {
		parts = append(parts, reason)
	}
	if len(details) > 0 {
		if len(details) > maxDetailsInMessage {
			details = append(details[:maxDetailsInMessage:maxDetailsInMessage], "..."...)
		}
		parts = append(parts, string(details))
	}
	if len(parts) == 0 {
		return ""
	}
	return ": " + strings.Join(parts, ": ")
}

// runName names a run in a message.
func runName(workflowID, runID string) string {
	if runID == "" {
		return fmt.Sprintf("the run of workflow %s", workflowID)
	}
	return fmt.Sprintf("the run %s of workflow %s", runID, workflowID)
}

// execution is the run ref names, on the wire.
func execution(ref domain.WorkflowRef) *apiv1.WorkflowExecution {
	return &apiv1.WorkflowExecution{WorkflowId: ref.WorkflowID, RunId: ref.RunID}
}

// closeStatusName is the name of how a run closed, as domain.WorkflowDescription
// has it: WORKFLOW_EXECUTION_CLOSE_STATUS_COMPLETED is COMPLETED.
func closeStatusName(s apiv1.WorkflowExecutionCloseStatus) string {
	return strings.TrimPrefix(s.String(), "WORKFLOW_EXECUTION_CLOSE_STATUS_")
}

// reusePolicy is a policy of reuse of domain.WorkflowIDReusePolicies on the
// wire; empty is the default of Cadence.
func reusePolicy(policy string) apiv1.WorkflowIdReusePolicy {
	switch policy {
	case domain.WorkflowIDReuseAllowDuplicateFailedOnly:
		return apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY
	case domain.WorkflowIDReuseAllowDuplicate:
		return apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
	case domain.WorkflowIDReuseRejectDuplicate:
		return apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
	case domain.WorkflowIDReuseTerminateIfRunning:
		return apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING
	}
	return apiv1.WorkflowIdReusePolicy_WORKFLOW_ID_REUSE_POLICY_INVALID
}

// workflowRetryPolicy is the retry policy of a run on the wire.
func workflowRetryPolicy(p *domain.WorkflowRetryPolicy) *apiv1.RetryPolicy {
	if p == nil {
		return nil
	}
	return retryPolicy(&cadence.RetryPolicy{
		InitialInterval:          secondsOf(p.InitialIntervalSeconds),
		BackoffCoefficient:       p.BackoffCoefficient,
		MaximumInterval:          secondsOf(p.MaximumIntervalSeconds),
		MaximumAttempts:          p.MaximumAttempts,
		NonRetriableErrorReasons: p.NonRetriableErrorReasons,
		ExpirationInterval:       secondsOf(p.ExpirationIntervalSeconds),
	})
}

// memo is the memo of a run on the wire: each field as the JSON it is.
func memo(fields map[string]json.RawMessage) *apiv1.Memo {
	if len(fields) == 0 {
		return nil
	}
	m := &apiv1.Memo{Fields: make(map[string]*apiv1.Payload, len(fields))}
	for name, value := range fields {
		m.Fields[name] = &apiv1.Payload{Data: value}
	}
	return m
}

// jsonOf is data, a payload Cadence keeps, as a JSON value: itself when it
// is JSON, and a string of it otherwise, as a client that does not write JSON
// may have written it; null for none.
func jsonOf(data []byte) json.RawMessage {
	if len(data) == 0 {
		return json.RawMessage("null")
	}
	if json.Valid(data) {
		return json.RawMessage(data)
	}
	text, _ := json.Marshal(string(data))
	return text
}

// secondsOf is a number of seconds as a duration.
func secondsOf(seconds float64) time.Duration {
	return time.Duration(seconds * float64(time.Second))
}
