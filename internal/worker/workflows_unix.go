//go:build unix

package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// workflowOps are the calls of the workflow API of Cadence, by their op, with
// the names the host gives them in its errors.
func workflowOps() map[string]string {
	return map[string]string{
		opStartWorkflow:           "cs.cadence.startWorkflow",
		opSignalWorkflow:          "cs.cadence.signalWorkflow",
		opSignalWithStartWorkflow: "cs.cadence.signalWithStartWorkflow",
		opQueryWorkflow:           "cs.cadence.queryWorkflow",
		opCancelWorkflow:          "cs.cadence.cancelWorkflow",
		opTerminateWorkflow:       "cs.cadence.terminateWorkflow",
		opDescribeWorkflow:        "cs.cadence.describeWorkflow",
		opResultOfWorkflow:        "cs.cadence.workflowResult",
	}
}

// workflowDomain is the Cadence domain the request of a call of the workflow
// API names, which every request has as its member domain; "" when it names
// none, or is not JSON.
func workflowDomain(request json.RawMessage) string {
	var named struct {
		Domain string `json:"domain"`
	}
	_ = json.Unmarshal(request, &named)
	return named.Domain
}

// payloadAnswer is the value of the reply to a call that answers what a
// workflow answered: the bytes, in base64, or null for none.
type payloadAnswer struct {
	Answer []byte `json:"answer"`
}

// workflow makes call, a call of the workflow API, for the function of req,
// on the tenant of req, and answers what Cadence answered as JSON.
func (p *Pool) workflow(ctx context.Context, req domain.InvocationRequest, call callMessage) (string, error) {
	name := workflowOps()[call.Op]
	if p.cfg.Workflows == nil {
		return "", cserrors.New(cserrors.CSCadenceUnavailable, name+": this invoker does not reach Cadence (cs_cadence_poller.cadence.addr)")
	}
	w, tenant := p.cfg.Workflows, req.Tenant
	var answer any
	var err error
	switch call.Op {
	case opStartWorkflow:
		answer, err = decodedCall(call.Workflow, func(start domain.WorkflowStart) (any, error) { return w.StartWorkflow(ctx, tenant, start) })
	case opSignalWorkflow:
		answer, err = decodedCall(call.Workflow, func(signal domain.WorkflowSignal) (any, error) { return nil, w.SignalWorkflow(ctx, tenant, signal) })
	case opSignalWithStartWorkflow:
		answer, err = decodedCall(call.Workflow, func(start domain.WorkflowSignalWithStart) (any, error) {
			return w.SignalWithStartWorkflow(ctx, tenant, start)
		})
	case opQueryWorkflow:
		answer, err = decodedCall(call.Workflow, func(query domain.WorkflowQuery) (any, error) {
			raw, err := w.QueryWorkflow(ctx, tenant, query)
			return payloadAnswer{Answer: raw}, err
		})
	case opCancelWorkflow:
		answer, err = decodedCall(call.Workflow, func(cancel domain.WorkflowCancel) (any, error) { return nil, w.CancelWorkflow(ctx, tenant, cancel) })
	case opTerminateWorkflow:
		answer, err = decodedCall(call.Workflow, func(terminate domain.WorkflowTerminate) (any, error) {
			return nil, w.TerminateWorkflow(ctx, tenant, terminate)
		})
	case opDescribeWorkflow:
		answer, err = decodedCall(call.Workflow, func(run domain.WorkflowRef) (any, error) { return w.DescribeWorkflow(ctx, tenant, run) })
	case opResultOfWorkflow:
		wait := time.Duration(call.WaitMS) * time.Millisecond
		answer, err = decodedCall(call.Workflow, func(run domain.WorkflowRef) (any, error) {
			raw, err := w.WorkflowResult(ctx, tenant, run, wait)
			return payloadAnswer{Answer: raw}, err
		})
	default:
		return "", fmt.Errorf("unknown call %q", call.Op)
	}
	if err != nil || answer == nil {
		return "", err
	}
	raw, err := json.Marshal(answer)
	return string(raw), err
}

// decodedCall decodes request, what the process sent of a call, into the request
// of the call, and makes the call with it. A request that cannot be read is
// an argument the call cannot take.
func decodedCall[R any](request json.RawMessage, call func(R) (any, error)) (any, error) {
	var r R
	if err := json.Unmarshal(request, &r); err != nil {
		return nil, cserrors.Wrap(cserrors.CSValidationFailed, "the request of the call cannot be read", err)
	}
	return call(r)
}

// remoteWorkflows makes the calls of the workflow API through the invoker,
// which knows the tenant of the invocation it gave this process: the tenant
// argument is not sent.
type remoteWorkflows struct{ c *child }

// call sends a call of op with request, and the wait of a call that waits,
// and decodes what the invoker answered into answer, when the call answers.
func (w remoteWorkflows) call(ctx context.Context, op string, request any, wait time.Duration, answer any) error {
	raw, err := json.Marshal(request)
	if err != nil {
		return cserrors.Wrap(cserrors.CSValidationFailed, "the request of the call is not JSON", err)
	}
	reply, err := w.c.call(ctx, callMessage{Op: op, Workflow: raw, WaitMS: wait.Milliseconds()})
	if err != nil || answer == nil {
		return err
	}
	if err := json.Unmarshal([]byte(reply.Value), answer); err != nil {
		return fmt.Errorf("%s: the invoker answered %q: %w", op, reply.Value, err)
	}
	return nil
}

func (w remoteWorkflows) StartWorkflow(ctx context.Context, _ string, start domain.WorkflowStart) (domain.WorkflowRun, error) {
	var run domain.WorkflowRun
	return run, w.call(ctx, opStartWorkflow, start, 0, &run)
}

func (w remoteWorkflows) SignalWorkflow(ctx context.Context, _ string, signal domain.WorkflowSignal) error {
	return w.call(ctx, opSignalWorkflow, signal, 0, nil)
}

func (w remoteWorkflows) SignalWithStartWorkflow(ctx context.Context, _ string, start domain.WorkflowSignalWithStart) (domain.WorkflowRun, error) {
	var run domain.WorkflowRun
	return run, w.call(ctx, opSignalWithStartWorkflow, start, 0, &run)
}

func (w remoteWorkflows) QueryWorkflow(ctx context.Context, _ string, query domain.WorkflowQuery) ([]byte, error) {
	var answer payloadAnswer
	return answer.Answer, w.call(ctx, opQueryWorkflow, query, 0, &answer)
}

func (w remoteWorkflows) CancelWorkflow(ctx context.Context, _ string, cancel domain.WorkflowCancel) error {
	return w.call(ctx, opCancelWorkflow, cancel, 0, nil)
}

func (w remoteWorkflows) TerminateWorkflow(ctx context.Context, _ string, terminate domain.WorkflowTerminate) error {
	return w.call(ctx, opTerminateWorkflow, terminate, 0, nil)
}

func (w remoteWorkflows) DescribeWorkflow(ctx context.Context, _ string, run domain.WorkflowRef) (domain.WorkflowDescription, error) {
	var d domain.WorkflowDescription
	return d, w.call(ctx, opDescribeWorkflow, run, 0, &d)
}

// WorkflowResult sends the wait with the call: the invoker ends it, and the
// process waits for the answer until the invocation ends.
func (w remoteWorkflows) WorkflowResult(ctx context.Context, _ string, run domain.WorkflowRef, wait time.Duration) ([]byte, error) {
	var answer payloadAnswer
	return answer.Answer, w.call(ctx, opResultOfWorkflow, run, wait, &answer)
}
