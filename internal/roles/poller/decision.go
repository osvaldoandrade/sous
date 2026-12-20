package poller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/cadence/workflow"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// pollDecisionLoop is the workflow-side counterpart to pollLoop. It
// long-polls Cadence for DecisionTasks on a workflow-kind binding,
// resolves the workflow function from binding.ActivityMap (keyed by
// WorkflowType for symmetry with the activity surface), runs the
// workflow executor inline against the delivered history, and ships
// the resulting decisions back via RespondDecisionTaskCompleted.
//
// E8.01 MVP scope: one decision at a time, no pagination of the
// embedded history, no parent-workflow/signal routing. The executor
// itself (internal/cadence/workflow) is the seam where deferred
// features (Timer, Signal, ContinueAsNew, ...) plug in later. See
// wiki/Event-Sources-Cadence-Workflows.md.
func (p *poller) pollDecisionLoop(ctx context.Context, binding domain.WorkerBinding, sem chan struct{}) {
	exec := &workflow.Executor{}
	for takeSlot(ctx, sem) {
		task, err := p.client.PollDecisionTask(ctx, binding.Domain, binding.Tasklist, binding.WorkerID)
		if err != nil {
			releaseSlot(sem)
			p.logger.Warn(ctx, "cadence decision poll failed: "+err.Error())
			time.Sleep(pollRetryWait)
			continue
		}
		if task == nil || len(task.TaskToken) == 0 {
			releaseSlot(sem)
			continue
		}
		decisions := p.runWorkflowDecision(ctx, binding, exec, task)
		if respErr := p.client.RespondDecisionTaskCompleted(ctx, task.TaskToken, decisions); respErr != nil {
			p.logger.Warn(ctx, "respond decision completed failed: "+respErr.Error())
		}
		releaseSlot(sem)
	}
}

// runWorkflowDecision resolves the workflow function, executes it
// against the task's history, and returns the decisions to ship back
// to Cadence. Any precondition failure (missing mapping, deleted
// function, missing version, role mismatch, malformed bundle) is logged
// and returns nil decisions — the caller still acks the task so Cadence
// stops re-delivering it. A future revision will distinguish "ack with
// fail" vs "ack with complete" via RespondDecisionTaskFailed.
func (p *poller) runWorkflowDecision(ctx context.Context, binding domain.WorkerBinding, exec *workflow.Executor, task *cadence.DecisionTask) []cadence.Decision {
	resolved, failure := p.resolveActivity(ctx, binding, task.WorkflowType, true)
	if failure != nil {
		p.logger.Warn(ctx, "workflow "+task.WorkflowType+" not run, "+failure.Error())
		return nil
	}
	source, err := p.workflowSource(ctx, binding, resolved)
	if err != nil {
		p.logger.Warn(ctx, err.Error())
		return nil
	}
	res, err := exec.Execute(ctx, source, task)
	if err != nil {
		p.logger.Warn(ctx, "workflow executor error: "+err.Error())
		return nil
	}
	return res.Decisions
}

// workflowSource reads function.js out of the bundle of a resolved workflow
// function. The bundle is read as stored, and not through the resolver's
// Code, which also checks it against its digest and its signature: a
// workflow function never had its bundle checked, and checking it here would
// refuse workflows that run today.
func (p *poller) workflowSource(ctx context.Context, binding domain.WorkerBinding, resolved invocation.Target) ([]byte, error) {
	raw, err := p.store.GetBundle(ctx, binding.Tenant, binding.Namespace, resolved.Function, resolved.Version.SHA256)
	if err != nil {
		return nil, fmt.Errorf("workflow bundle unreadable: %w", err)
	}
	files, err := bundle.ExtractTar(raw)
	if err != nil {
		return nil, fmt.Errorf("workflow bundle extract failed: %w", err)
	}
	source, ok := files["function.js"]
	if !ok {
		return nil, errors.New("workflow bundle missing function.js")
	}
	return source, nil
}
