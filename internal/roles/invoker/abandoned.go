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
//
// Another delivery of the same work may have started it since its record was
// read. Only the write of the final state sees that, and then nothing is
// written: the outcome, the log and the list entries belong to that delivery.
// Once the final state is on record no delivery starts the work, so the log
// and the entries follow in a write of their own, as for work that ran.
func (e *Executor) abandonQueued(ctx context.Context, req domain.InvocationRequest, cause error) {
	_, rec, err := e.store.IsActivationTerminal(ctx, req.Tenant, req.ActivationID)
	if err != nil || rec.Status != domain.ActivationQueued {
		return
	}
	// The two writes go together: a delivery that is given up between them
	// does not leave the activation without its log.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	final := invocation.Abandoned(rec, cause, e.clock().UnixMilli())
	abandoned, err := e.store.AbandonActivation(ctx, final, e.activationTTL())
	if abandoned {
		defer e.finishedActivation(req.Tenant, req.ActivationID)
		err = e.store.SaveActivationLogs(ctx, final, nil, e.activationTTL())
	}
	if err != nil && e.logger != nil {
		e.logger.Warn(ctx, "failed to end the queued activation "+req.ActivationID+" of a function that is gone: "+err.Error())
	}
}
