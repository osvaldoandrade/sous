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
// RespondDecisionTaskFailed when it could not decide. A query task, which
// the same long poll takes, gets the answer to its query. A workflow may name
// a domain other than its run's only when the binding's tenant owns it.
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
	return func(name string) bool { return p.domains.Owns(tenant, name) }
}

// answerDecision runs the workflow of a task and answers Cadence. A decision
// task is answered completed, with the workflow's decisions and the answers
// to the queries Cadence attached to it, or failed with why the workflow
// could not decide, which Cadence retries. A query task gets the answer to
// its query (answerQuery).
func (p *poller) answerDecision(ctx context.Context, binding domain.WorkerBinding, exec *workflow.Executor, task *cadence.DecisionTask) {
	if task.Query != nil {
		p.answerQuery(ctx, binding, exec, task)
		return
	}
	res, err := p.runWorkflow(ctx, binding, exec, task)
	if err != nil {
		p.logger.Warn(ctx, "workflow "+task.WorkflowType+" of run "+task.RunID+" could not decide: "+err.Error())
		if respErr := p.client.RespondDecisionTaskFailed(ctx, task.TaskToken, []byte(err.Error())); respErr != nil {
			p.logger.Warn(ctx, "respond decision failed failed: "+respErr.Error())
		}
		return
	}
	if respErr := p.client.RespondDecisionTaskCompleted(ctx, task.TaskToken, res.Decisions, res.QueryResults); respErr != nil {
		p.logger.Warn(ctx, "respond decision completed failed: "+respErr.Error())
	}
}

// answerQuery answers a query task with what the workflow's handler answered,
// or as failed with why the query has no answer, the workflow's own failure
// to resolve or to replay included. Its decisions are dropped. A query task
// is never failed as a decision: Cadence would not try it again, and the
// client gets the message of the failed answer.
func (p *poller) answerQuery(ctx context.Context, binding domain.WorkerBinding, exec *workflow.Executor, task *cadence.DecisionTask) {
	res, err := p.runWorkflow(ctx, binding, exec, task)
	result := res.QueryResult
	if err != nil {
		p.logger.Warn(ctx, "query "+task.Query.Type+" of workflow "+task.WorkflowType+" of run "+task.RunID+" could not be answered: "+err.Error())
		result = cadence.QueryResult{Error: err.Error()}
	}
	if respErr := p.client.RespondQueryTaskCompleted(ctx, task.TaskToken, result); respErr != nil {
		p.logger.Warn(ctx, "respond query task completed failed: "+respErr.Error())
	}
}

// runWorkflow resolves the workflow function of a decision or query task (the
// version its run is pinned to, or the binding's for a run not pinned),
// replays it against the task's history, and returns what it decided and
// answered. The first decision of a run pins the run to the version that
// ran: its marker comes before the other decisions. It fails when the
// function cannot be resolved (no mapping, a deleted function, no version,
// the poller's role missing), when its bundle does not verify, and when the
// workflow fails to decide.
func (p *poller) runWorkflow(ctx context.Context, binding domain.WorkerBinding, exec *workflow.Executor, task *cadence.DecisionTask) (workflow.Result, error) {
	resolved, pinned, err := p.resolveWorkflow(ctx, binding, task)
	if err != nil {
		return workflow.Result{}, err
	}
	source, err := p.workflowSource(ctx, resolved)
	if err != nil {
		return workflow.Result{}, err
	}
	res, err := exec.Execute(ctx, source, task)
	if err == nil && !pinned && firstDecision(task) {
		pin := cadence.PinnedVersion{Function: resolved.Function, Version: resolved.Version.Version}
		res.Decisions = append([]cadence.Decision{pin.Marker()}, res.Decisions...)
	}
	return res, err
}

// firstDecision reports whether task is the first decision task of its run:
// the run has completed no decision yet. A query task is no decision task.
func firstDecision(task *cadence.DecisionTask) bool {
	return task.Query == nil && task.PreviousStartedEventID == 0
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
