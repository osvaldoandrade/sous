package invoker

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// abandonQueued ends the record of a queued activation that will never run,
// because what it names is gone (cause), so that whoever waits for it learns
// that it failed instead of seeing it queued until it expires. Work that has
// no queued record, such as the tick of a schedule, is left without one. The
// record is best effort: the message fails for good either way.
func (e *Executor) abandonQueued(ctx context.Context, req domain.InvocationRequest, cause error) {
	_, rec, err := e.store.IsActivationTerminal(ctx, req.Tenant, req.ActivationID)
	if err != nil || rec.Status != domain.ActivationQueued {
		return
	}
	final := invocation.Abandoned(rec, cause, e.clock().UnixMilli())
	if err := e.store.RecordActivation(ctx, final, nil, e.activationTTL()); err != nil {
		if e.logger != nil {
			e.logger.Warn(ctx, "failed to end the queued activation "+req.ActivationID+" of a function that is gone: "+err.Error())
		}
		return
	}
	e.finishedActivation(req.Tenant, req.ActivationID)
}
