package poller

import (
	"context"
	"encoding/json"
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
// long-polls a workflow-kind binding's task list for decision tasks, resolves
// the workflow function the binding maps the workflow type to (in its
// ActivityMap), replays it against the history of the run in process
// (internal/cadence/workflow) and answers Cadence with its decisions, or with
// RespondDecisionTaskFailed when it could not decide. A workflow may name a
// domain other than its run's only when the binding's tenant owns it.
func (p *poller) pollDecisionLoop(ctx context.Context, binding domain.WorkerBinding, sem chan struct{}) {
	exec := &workflow.Executor{OtherDomain: p.ownedBy(binding.Tenant)}
	for takeSlot(ctx, sem) {
		task, err := p.client.PollDecisionTask(ctx, pollRequest(binding))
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
		p.answerDecision(ctx, binding, exec, task)
		releaseSlot(sem)
	}
}

// ownedBy says whether a Cadence domain is one of the tenant's, by the
// configuration (cs_cadence_poller.tenant_domains). Cadence knows no tenants:
// this is what keeps a workflow from starting, signaling or canceling the
// runs of a domain of another tenant.
func (p *poller) ownedBy(tenant string) func(string) bool {
	domains := p.cfg.CSCadencePoller.TenantDomains
	return func(name string) bool { return domains.Owns(tenant, name) }
}

// answerDecision runs the workflow of a decision task and answers Cadence:
// completed with the workflow's decisions, or failed with why it could not
// decide, which Cadence retries.
func (p *poller) answerDecision(ctx context.Context, binding domain.WorkerBinding, exec *workflow.Executor, task *cadence.DecisionTask) {
	decisions, err := p.runWorkflowDecision(ctx, binding, exec, task)
	if err != nil {
		p.logger.Warn(ctx, "workflow "+task.WorkflowType+" of run "+task.RunID+" could not decide: "+err.Error())
		if respErr := p.client.RespondDecisionTaskFailed(ctx, task.TaskToken, []byte(err.Error())); respErr != nil {
			p.logger.Warn(ctx, "respond decision failed failed: "+respErr.Error())
		}
		return
	}
	if respErr := p.client.RespondDecisionTaskCompleted(ctx, task.TaskToken, decisions); respErr != nil {
		p.logger.Warn(ctx, "respond decision completed failed: "+respErr.Error())
	}
}

// runWorkflowDecision resolves the workflow function, executes it against
// the task's history, and returns the decisions to answer the task with. It
// fails when the function cannot be resolved (no mapping, a deleted function,
// no version, the poller's role missing), when its bundle does not verify,
// and when the workflow fails to decide.
func (p *poller) runWorkflowDecision(ctx context.Context, binding domain.WorkerBinding, exec *workflow.Executor, task *cadence.DecisionTask) ([]cadence.Decision, error) {
	resolved, failure := p.resolveActivity(ctx, binding, task.WorkflowType, true)
	if failure != nil {
		return nil, failure
	}
	source, err := p.workflowSource(ctx, resolved)
	if err != nil {
		return nil, err
	}
	res, err := exec.Execute(ctx, source, task)
	if err != nil {
		return nil, err
	}
	return res.Decisions, nil
}

// workflowSource reads the entry file of a resolved workflow function's
// bundle. The bundle comes through the resolver's Code, as the invoker's
// does: it runs only when it matches its digest and, for a signed version,
// while its signature verifies. A function that is not a workflow (its
// manifest's cadence.kind) is refused, since the determinism linter did not
// check it.
func (p *poller) workflowSource(ctx context.Context, resolved invocation.Target) ([]byte, error) {
	code, err := invocation.NewResolver(p.store, nil).Code(ctx, resolved)
	if err != nil {
		return nil, fmt.Errorf("workflow bundle refused: %w", err)
	}
	files, err := bundle.ExtractTar(code.Bundle)
	if err != nil {
		return nil, fmt.Errorf("workflow bundle extract failed: %w", err)
	}
	// The control plane validated the manifest when it published the
	// version; the bundle verified against that version's digest.
	var manifest domain.Manifest
	if err := json.Unmarshal(files["manifest.json"], &manifest); err != nil {
		return nil, fmt.Errorf("workflow manifest unreadable: %w", err)
	}
	if manifest.Cadence == nil || manifest.Cadence.Kind != domain.CadenceKindWorkflow {
		return nil, fmt.Errorf("function %s is not a workflow: its manifest does not say cadence.kind %q", resolved.Function, domain.CadenceKindWorkflow)
	}
	source, ok := files[manifest.Entry]
	if !ok {
		return nil, errors.New("workflow bundle missing its entry file " + manifest.Entry)
	}
	return source, nil
}
