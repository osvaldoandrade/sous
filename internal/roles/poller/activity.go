package poller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// pollLoop long-polls a binding's tasklist for activities while a slot of
// the binding's semaphore is free, and starts each activity it is handed.
func (p *poller) pollLoop(ctx context.Context, binding domain.WorkerBinding, sem chan struct{}) {
	for takeSlot(ctx, sem) {
		task, err := p.client.PollActivityTask(ctx, pollRequest(binding))
		if err != nil {
			releaseSlot(sem)
			p.logger.Warn(ctx, "cadence poll failed: "+err.Error())
			time.Sleep(pollRetryWait)
			continue
		}
		if task == nil || len(task.TaskToken) == 0 {
			releaseSlot(sem)
			continue
		}
		p.startActivity(ctx, binding, sem, task)
	}
}

// startActivity resolves the function of an activity and runs it in a
// goroutine of its own, which holds the slot the poll took until Cadence is
// answered. An activity whose function cannot be resolved is failed at once.
func (p *poller) startActivity(ctx context.Context, binding domain.WorkerBinding, sem chan struct{}, task *cadence.ActivityTask) {
	resolved, failure := p.resolveActivity(ctx, binding, task.ActivityType)
	if failure != nil {
		_ = p.client.RespondActivityFailed(ctx, task.TaskToken, failure.reason, []byte(failure.detail))
		releaseSlot(sem)
		return
	}
	// A task delivered again continues the activation of its token: the
	// invoker answers it from the activation's record once it finished.
	activationID := activationIDOf(binding.Tenant, hashToken(task.TaskToken))
	p.activities.add(activationID, taskInfo{
		TaskToken:   task.TaskToken,
		Semaphore:   sem,
		OutputCodec: binding.OutputCodec,
	})
	inv := p.activityInvocation(binding, task, resolved, activationID)
	// An invoker in this process takes the version along instead of
	// reading it again, as it does for the gateway and the control plane.
	invokeCtx := invocation.WithTarget(ctx, resolved)
	p.work.Go(func() { p.awaitResult(invokeCtx, inv) })
}

// activityInvocation is the invocation that runs the function of an
// activity. Its deadline is the function's own timeout from now.
func (p *poller) activityInvocation(binding domain.WorkerBinding, task *cadence.ActivityTask, resolved invocation.Target, activationID string) domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: activationID,
		RequestID:    "req_" + uuid.NewString(),
		Tenant:       binding.Tenant,
		Namespace:    binding.Namespace,
		Ref:          resolved.Ref(),
		Trigger:      domain.Trigger{Type: "cadence", Source: activitySource(task)},
		Principal:    pollerPrincipal(),
		DeadlineMS:   resolved.Deadline(p.now()).UnixMilli(),
		// The invoker records the function's heartbeats by it.
		CadenceTaskToken: task.TaskToken,
		Event: map[string]any{
			"type":    "cadence.activity",
			"cadence": activitySource(task),
			"input":   buildEventInput(task.Input, binding.InputCodec),
		},
	}
}

// activitySource describes the activity a task is, for the trigger and the
// event of its invocation. It says of a local activity that it is local.
func activitySource(task *cadence.ActivityTask) map[string]any {
	source := map[string]any{
		"domain":       task.Domain,
		"tasklist":     task.Tasklist,
		"workflowId":   task.WorkflowID,
		"runId":        task.RunID,
		"activityId":   task.ActivityID,
		"activityType": task.ActivityType,
		"workflowType": task.WorkflowType,
		"attempt":      task.Attempt,
	}
	if task.Local {
		source["local"] = true
	}
	return source
}

// activationIDOf derives a sticky activation ID from the hash of a task
// token, so that a task Cadence delivers again continues the same logical
// activation, which the invoker answers from its record once it finished.
// The UUIDv5 keeps the format of other activation IDs.
func activationIDOf(tenant, taskHash string) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("cadence:"+tenant+":"+taskHash)).String()
}

func hashToken(token []byte) string {
	s := sha256.Sum256(token)
	return hex.EncodeToString(s[:])
}

// pollRequest is the long poll of a binding's task list. The poller names
// itself by the binding's worker ID.
func pollRequest(binding domain.WorkerBinding) cadence.PollRequest {
	return cadence.PollRequest{Domain: binding.Domain, Tasklist: binding.Tasklist, Identity: binding.WorkerID}
}

// pollerPrincipal is who the poller runs functions as. A version allows it
// by naming one of its roles in authz.invoke_cadence_roles.
func pollerPrincipal() domain.Principal {
	return domain.Principal{Sub: "sp:cs-cadence-poller", Roles: []string{"role:cadence", "sp:cs-cadence-poller"}}
}
