package invoker

import (
	"cmp"
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// handleQueued runs an invocation that came from the queue: one that nobody
// waits for.
func (e *Executor) handleQueued(ctx context.Context, d messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
	// The lag is how long the work waited for its first delivery, not for
	// the room it then went back to wait for.
	if d.Number == 1 && d.Deferrals == 0 && d.TSMS > 0 {
		e.metrics.QueueLag(e.cfg.Plugins.Messaging.CodeQ.Topics.Invoke, e.clock().Sub(time.UnixMilli(d.TSMS)))
	}
	if req.CallerWaits() {
		// Work with a caller waiting is not queued. A message like this was
		// queued by an earlier version, and its caller gave up long ago.
		return messaging.Outcome{Failed: true, Reason: "queued for a caller that waited; such invocations are no longer queued"}, nil
	}
	return e.runOrRequeue(ctx, d, req)
}

// runOrRequeue is runWithRetries for work from the installation's queues,
// whose consumers serve every tenant: one that waited for room would keep
// the work of the others waiting. Work that finds no room goes back to its
// queue instead, for a wait that grows with every time it went back. Going
// back is neither a failed attempt nor a delivery the queue counts: nothing
// ran, and the retry policy and the queue count only what did.
func (e *Executor) runOrRequeue(ctx context.Context, d messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
	outcome, err := e.runWithRetries(ctx, req)
	if !errors.Is(err, invocation.ErrNoRoom) {
		return outcome, err
	}
	return messaging.Outcome{Defer: invocation.RoomWait(d.Deferrals+1, defaultRand{})}, nil
}

// runWhenRoom is runWithRetries for work whose consumer serves it alone, as
// the consumers of a subscription do: work that finds no room waits for it in
// its consumer, holding nothing that other work needs, and runs once there
// is room. The consumer has no other work to take meanwhile, and the message
// runs within a second of the room it waits for, before the later messages
// of its topic that this consumer would take. Going back to the queue would
// give that up for the waits of work that goes back.
func (e *Executor) runWhenRoom(ctx context.Context, req domain.InvocationRequest) (messaging.Outcome, error) {
	wait := invocation.RoomPollMin
	for {
		outcome, err := e.runWithRetries(ctx, req)
		if !errors.Is(err, invocation.ErrNoRoom) {
			return outcome, err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return messaging.Outcome{}, ctx.Err()
		case <-timer.C:
		}
		wait = min(2*wait, invocation.RoomPollMax)
	}
}

// runWithRetries runs work from a queue as often as its retry policy allows,
// one attempt per delivery of the message.
//
// Each attempt is an activation of its own. The attempts of earlier
// deliveries are found by their activation IDs and are not run again: a
// finished attempt answers with what it stored. So a message that is
// delivered again, because the wait before a retry is over or because the
// process that held it died, continues where the attempts stopped. An attempt
// that fails and may be repeated returns the message to the queue for the
// wait the policy sets; the queue, not this process, holds it meanwhile. An
// attempt that finds no room does not run, and fails with
// invocation.ErrNoRoom: the caller decides how the work waits for room.
//
// The last failure is the answer of the message, and a copy goes to the
// dead-letter topic.
func (e *Executor) runWithRetries(ctx context.Context, req domain.InvocationRequest) (messaging.Outcome, error) {
	policy := e.retryRules().PolicyOf(req)
	if policy.MaxAttempts > 1 {
		// The attempts are counted by their records, so each one is kept,
		// whatever the sampling of the trigger or of the version says: a
		// trigger without a policy would take its version's.
		req.Trigger.Sampling = &domain.SamplingPolicy{Mode: domain.SamplingModeAlways}
	}
	var history []domain.DLQAttemptRecord
	for attempt := 1; ; attempt++ {
		current := invocation.Attempt(req, attempt, namedID)
		result, ran, err := e.execute(ctx, current)
		if errors.Is(err, domain.ErrNotFound) {
			// The function, its alias or its version is gone, for this
			// delivery and every later one.
			e.abandonQueued(ctx, current, err)
			return messaging.Outcome{Failed: true, Reason: err.Error()}, nil
		}
		if err != nil {
			return messaging.Outcome{}, err
		}
		if ran && attempt > 1 {
			e.linkAttempt(ctx, req, current)
		}
		if invocation.Succeeded(result) {
			if ran && attempt > 1 && e.retryMetrics != nil {
				e.retryMetrics.incRetrySuccess()
			}
			return messaging.Outcome{Result: result}, nil
		}
		code, message := invocation.Failure(result)
		history = append(history, domain.DLQAttemptRecord{Attempt: attempt, ActivationID: current.ActivationID, DurationMS: result.DurationMS, ErrorCode: code, ErrorMessage: message})
		if !invocation.Repeats(policy, current.Trigger.Type, result, attempt) {
			e.deadLetter(ctx, req, policy, history)
			return messaging.Outcome{Failed: true, Reason: cmp.Or(message, code, "the function failed"), Result: result}, nil
		}
		if ran {
			e.retryLater(ctx, req, current, policy, attempt, code)
			return messaging.Outcome{RetryAfter: invocation.Backoff(policy, attempt, defaultRand{})}, nil
		}
		// The attempt belongs to an earlier delivery. The next one is due.
	}
}

// retryLater counts and logs an attempt that failed and will be repeated.
func (e *Executor) retryLater(ctx context.Context, req, current domain.InvocationRequest, policy domain.RetryPolicy, attempt int, code string) {
	if e.retryMetrics != nil {
		e.retryMetrics.incRetry()
	}
	if e.logger != nil {
		e.logger.Warn(ctx, "retry scheduled tenant="+req.Tenant+
			" activation_id="+current.ActivationID+
			" attempt="+strconv.Itoa(attempt)+"/"+strconv.Itoa(policy.MaxAttempts)+
			" code="+code)
	}
}

// linkAttempt lists a later attempt under the first one, where
// GET /activations/{id}/tree shows it.
func (e *Executor) linkAttempt(ctx context.Context, first, attempt domain.InvocationRequest) {
	ttl := e.activationTTL()
	if err := e.store.AppendActivationChild(ctx, first.Tenant, first.ActivationID, attempt.ActivationID, ttl); err != nil && e.logger != nil {
		e.logger.Warn(ctx, "failed to link a retry to its first attempt: "+err.Error())
	}
}

// deadLetter publishes what is known about work that failed for good. The
// message is named after the request, so publishing it again, when the
// failed message itself is delivered again, adds nothing.
func (e *Executor) deadLetter(ctx context.Context, req domain.InvocationRequest, policy domain.RetryPolicy, history []domain.DLQAttemptRecord) {
	if e.retryMetrics != nil {
		e.retryMetrics.incDLQ()
	}
	// The records of the attempts know when each began. The dead letter is
	// written once per invocation, so the reads are worth their cost.
	for i := range history {
		history[i].StartedAtMS = e.startedAt(ctx, req.Tenant, history[i].ActivationID)
	}
	last := history[len(history)-1]
	envelope := domain.DLQEnvelope{
		Schema:           domain.DLQSchemaV1,
		OriginalPayload:  req,
		LastErrorCode:    last.ErrorCode,
		LastErrorMessage: last.ErrorMessage,
		AttemptCount:     len(history),
		FirstSeenAtMS:    history[0].StartedAtMS,
		LastSeenAtMS:     e.clock().UnixMilli(),
		Attempts:         history,
	}
	if err := e.broker.PublishDLQInvoke(ctx, req.Tenant, policy.DLQTopic, "dlq_"+req.RequestID, envelope); err != nil && e.logger != nil {
		e.logger.Error(ctx, "dead-letter publish failed tenant="+req.Tenant+" err="+err.Error())
	}
}

// startedAt reads, from the record of an activation, when its run began.
func (e *Executor) startedAt(ctx context.Context, tenant, activationID string) int64 {
	rec, err := e.store.GetActivation(ctx, tenant, activationID)
	if err != nil {
		return 0
	}
	return rec.StartMS
}
