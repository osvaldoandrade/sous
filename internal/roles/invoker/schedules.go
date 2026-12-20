package invoker

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/scheduler"
)

// overlapGrace is how long past the function's timeout the mark of a running
// tick stays, when the tick did not remove it itself.
const overlapGrace = 5 * time.Second

// schedulerPrincipal is who a schedule runs a function as.
var schedulerPrincipal = domain.Principal{Sub: "sp:cs-scheduler", Roles: []string{"role:worker", "sp:cs-scheduler"}}

// handleScheduleTick runs the function of a schedule for one tick. codeQ
// produces the ticks, one per slot of the schedule's rule; this is the
// worker that takes them.
//
// A tick that will not run is answered, not failed, with the reason it was
// skipped: nothing is wrong with the queue's message.
func (e *Executor) handleScheduleTick(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
	outcome, err := e.runScheduleTick(ctx, d)
	switch _, wasSkipped := outcome.Result.(map[string]any); {
	case err != nil:
	case outcome.RetryAfter > 0:
		e.metrics.ScheduleTick("retry")
	case outcome.Failed:
		e.metrics.ScheduleTick("failed")
	case wasSkipped:
		e.metrics.ScheduleTick("skipped")
	default:
		e.metrics.ScheduleTick("ran")
	}
	return outcome, err
}

func (e *Executor) runScheduleTick(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
	var tick scheduler.Tick
	if err := json.Unmarshal(d.Body, &tick); err != nil || tick.Tenant == "" || tick.Namespace == "" || tick.Name == "" {
		return messaging.Outcome{Failed: true, Reason: "the tick names no schedule"}, nil
	}
	sch, err := e.store.GetSchedule(ctx, tick.Tenant, tick.Namespace, tick.Name)
	if errors.Is(err, persistence.ErrNotFound) {
		// The schedule was deleted and the queue still produces its ticks.
		if err := e.broker.DeleteSchedule(ctx, scheduler.QueueName(tick.Tenant, tick.Namespace, tick.Name)); err != nil && e.logger != nil {
			e.logger.Warn(ctx, "cannot remove the ticks of a deleted schedule: "+err.Error())
		}
		return skipped("deleted"), nil
	}
	if err != nil {
		return messaging.Outcome{}, err
	}
	if !sch.Enabled {
		return skipped("disabled"), nil
	}
	// A wait of a second or more is the queue's to hold; a shorter one is
	// not worth a delivery.
	if jitter := scheduler.Jitter(sch); jitter >= time.Second && d.Number == 1 {
		return messaging.Outcome{RetryAfter: jitter}, nil
	} else if jitter > 0 && d.Number == 1 {
		select {
		case <-time.After(jitter):
		case <-ctx.Done():
			return messaging.Outcome{}, ctx.Err()
		}
	}

	version, err := e.store.ResolveVersion(ctx, sch.Tenant, sch.Namespace, sch.Ref.Function, sch.Ref.Alias, sch.Ref.Version)
	if errors.Is(err, persistence.ErrNotFound) {
		return messaging.Outcome{Failed: true, Reason: "the function or alias of the schedule does not exist"}, nil
	}
	if err != nil {
		return messaging.Outcome{}, err
	}
	meta, err := e.store.GetVersion(ctx, sch.Tenant, sch.Namespace, sch.Ref.Function, version)
	if errors.Is(err, persistence.ErrNotFound) {
		return messaging.Outcome{Failed: true, Reason: "the version of the schedule does not exist"}, nil
	}
	if err != nil {
		return messaging.Outcome{}, err
	}
	if !domain.IntersectsRoles(meta.Config.Authz.InvokeScheduleRoles, schedulerPrincipal) {
		return skipped("the version does not let schedules invoke it"), nil
	}

	// The activation follows from the tick, so a tick delivered again
	// continues its own invocation.
	activationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte("schedule:"+sch.Tenant+":"+sch.Namespace+":"+sch.Name+":"+d.ID)).String()
	if sch.OverlapPolicy == "skip" {
		began, err := e.store.BeginScheduleRun(ctx, sch.Tenant, sch.Namespace, sch.Name, activationID,
			time.Duration(meta.Config.TimeoutMS)*time.Millisecond+overlapGrace)
		if err != nil {
			return messaging.Outcome{}, err
		}
		if !began {
			return skipped("the previous tick is still running"), nil
		}
		// Between the attempts of a tick the schedule is not running.
		defer func() {
			clear, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
			defer cancel()
			if err := e.store.EndScheduleRun(clear, sch.Tenant, sch.Namespace, sch.Name, activationID); err != nil && e.logger != nil {
				e.logger.Warn(ctx, "cannot clear the mark of a finished tick: "+err.Error())
			}
		}()
	}
	return e.runOrRequeue(ctx, d.Number, domain.InvocationRequest{
		ActivationID: activationID,
		RequestID:    "req_" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(activationID)).String(),
		Tenant:       sch.Tenant,
		Namespace:    sch.Namespace,
		Ref:          domain.Ref{Function: sch.Ref.Function, Alias: sch.Ref.Alias, Version: version},
		Trigger: domain.Trigger{Type: "schedule", Source: map[string]any{
			"schedule_name": sch.Name,
			"tick_id":       d.ID,
		}},
		Principal: schedulerPrincipal,
		Event:     sch.Payload,
	})
}

func skipped(why string) messaging.Outcome {
	return messaging.Outcome{Result: map[string]any{"skipped": why}}
}
