package poller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// pollLoop long-polls a binding's tasklist for activities while a slot of
// the binding's semaphore is free, and starts each activity it is handed.
func (p *poller) pollLoop(ctx context.Context, binding domain.WorkerBinding, sem chan struct{}) {
	for takeSlot(ctx, sem) {
		task, err := p.client.PollActivityTask(ctx, binding.Domain, binding.Tasklist, binding.WorkerID)
		if err != nil {
			releaseSlot(sem)
			p.logger.Warn(ctx, "cadence poll failed: "+err.Error())
			time.Sleep(pollRetryWait)
			continue
		}
		if task == nil || task.TaskToken == "" {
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
	resolved, failure := p.resolveActivity(ctx, binding, task.ActivityType, false)
	if failure != nil {
		_ = p.client.RespondActivityFailed(ctx, task.TaskToken, failure.reason, []byte(failure.detail))
		releaseSlot(sem)
		return
	}
	taskHash := hashToken(task.TaskToken)
	activationID := activationIDOf(binding.Tenant, taskHash)
	// Consult the dedup store before publishing — if a prior delivery
	// of the same token already produced a terminal result, replay it
	// to Cadence rather than re-running the function.
	reserved, idemErr := p.idemStore.Reserve(ctx, taskHash, activationID, taskHash, cadenceIdemTTL)
	if idemErr == nil && !reserved.Created && reserved.Record.Terminal {
		p.replayCadenceResult(ctx, task.TaskToken, reserved.Record)
		releaseSlot(sem)
		return
	}
	p.activities.add(activationID, taskInfo{
		Tenant:      binding.Tenant,
		Namespace:   binding.Namespace,
		TaskToken:   task.TaskToken,
		TaskHash:    taskHash,
		BindingKey:  bindingKey(binding),
		Semaphore:   sem,
		OutputCodec: binding.OutputCodec,
	})
	go p.awaitResult(ctx, p.activityInvocation(binding, task, resolved, activationID))
}

// activityInvocation is the invocation that runs the function of an
// activity. Its deadline is the function's own timeout from now.
func (p *poller) activityInvocation(binding domain.WorkerBinding, task *cadence.ActivityTask, resolved resolution, activationID string) domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: activationID,
		RequestID:    "req_" + uuid.NewString(),
		Tenant:       binding.Tenant,
		Namespace:    binding.Namespace,
		Ref:          resolved.Ref,
		Trigger:      domain.Trigger{Type: "cadence", Source: activitySource(task)},
		Principal:    pollerPrincipal(),
		DeadlineMS:   p.now().Add(time.Duration(resolved.Version.Config.TimeoutMS) * time.Millisecond).UnixMilli(),
		Event: map[string]any{
			"type":    "cadence.activity",
			"cadence": activitySource(task),
			"input":   buildEventInput(task.InputBase64, binding.InputCodec),
		},
	}
}

// activitySource describes the activity a task is, for the trigger and the
// event of its invocation.
func activitySource(task *cadence.ActivityTask) map[string]any {
	return map[string]any{
		"domain":       task.Domain,
		"tasklist":     task.Tasklist,
		"workflowId":   task.WorkflowID,
		"runId":        task.RunID,
		"activityId":   task.ActivityID,
		"activityType": task.ActivityType,
		"attempt":      task.Attempt,
	}
}

// activationIDOf derives a sticky activation ID from the hash of a task
// token, so that a task Cadence delivers again continues the same logical
// activation, which the invoker answers from its record once it finished.
// The UUIDv5 keeps the format of other activation IDs.
func activationIDOf(tenant, taskHash string) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("cadence:"+tenant+":"+taskHash)).String()
}

func hashToken(token string) string {
	s := sha256.Sum256([]byte(token))
	return hex.EncodeToString(s[:])
}

// pollerPrincipal is who the poller runs functions as. A version allows it
// by naming one of its roles in authz.invoke_cadence_roles.
func pollerPrincipal() domain.Principal {
	return domain.Principal{Sub: "sp:cs-cadence-poller", Roles: []string{"role:cadence", "sp:cs-cadence-poller"}}
}
