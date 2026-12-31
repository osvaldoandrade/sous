package invoker

import (
	"cmp"
	"context"
	"errors"
	"slices"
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

// runOrRequeue is runWithRetries for work from a queue. Work that finds no
// room, in the invoker, in its tenant's share of it or under the
// max_concurrency of its function, goes back to its queue, for a wait that
// grows with every time it went back: a consumer that waited for room would
// keep the work behind it waiting, and would hold the lease of a message
// that it cannot run and that another invoker may have room for. Going back
// is neither a failed attempt nor a delivery the queue counts: nothing ran,
// and the retry policy and the queue count only what did.
func (e *Executor) runOrRequeue(ctx context.Context, d messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
	outcome, err := e.runWithRetries(ctx, d, req)
	if !errors.Is(err, invocation.ErrNoRoom) {
		return outcome, err
	}
	return messaging.Outcome{Defer: invocation.RoomWait(d.Deferrals+1, defaultRand{})}, nil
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
// invocation.ErrNoRoom: the caller gives the work back to its queue.
//
// The last failure is the answer of the message, and a copy goes to the
// dead-letter topic.
//
// A message that failed for good is a dead letter of its queue, which an
// operator can requeue. Its delivery finds the final failure on record, as
// does the delivery of a message whose answer the queue never got. The queue
// tells the two apart (messaging.Delivery.Requeued), and for a requeued
// message the work runs again: its attempts start over, numbered after the
// ones on record, with the whole policy ahead of them.
func (e *Executor) runWithRetries(ctx context.Context, d messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
	policy := e.retryRules().PolicyOf(req)
	if policy.MaxAttempts > 1 {
		// The attempts are counted by their records, so each one is kept,
		// whatever the sampling of the trigger or of the version says: a
		// trigger without a policy would take its version's.
		req.Trigger.Sampling = &domain.SamplingPolicy{Mode: domain.SamplingModeAlways}
	}
	var history []domain.DLQAttemptRecord
	// before is the number of the last attempt of the runs that a requeue
	// ended, and run counts the runs, the first being 1.
	before, run := 0, 1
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
		if !invocation.Repeats(policy, current.Trigger.Type, result, attempt-before) {
			if !ran && e.runsAgain(ctx, d, req, attempt) {
				before, run = attempt, run+1
				continue
			}
			e.deadLetter(ctx, req, policy, history, run)
			return messaging.Outcome{Failed: true, Reason: cmp.Or(message, code, "the function failed"), Result: result}, nil
		}
		if ran {
			e.retryLater(ctx, req, current, policy, attempt-before, code)
			return messaging.Outcome{RetryAfter: invocation.Backoff(policy, attempt-before, defaultRand{})}, nil
		}
		// The attempt belongs to an earlier delivery. The next one is due.
	}
}

// runsAgain reports whether the work of req goes on after its attempt last,
// whose final failure a delivery found on record.
//
// It does when a later attempt is known: a run began after a requeue, and
// this delivery continues it. Otherwise it does when the queue says that the
// message was requeued. The attempt that is due is then listed under the
// first one before it runs, so that the run is known from here on: the queue
// says "requeued" only until a delivery after the requeue ends, and one that
// finds no room goes back without leaving a record.
//
// Whatever cannot be read counts as "no": the stored failure is then the
// answer, which keeps a function from running twice for a message that was
// not requeued.
func (e *Executor) runsAgain(ctx context.Context, d messaging.Delivery, req domain.InvocationRequest, last int) bool {
	next := invocation.Attempt(req, last+1, namedID).ActivationID
	children, err := e.store.GetActivationChildren(ctx, req.Tenant, req.ActivationID)
	if err != nil {
		e.warn(ctx, "cannot read the attempts of activation "+req.ActivationID+" to see whether its work was requeued: "+err.Error())
		return false
	}
	if slices.Contains(children, next) {
		return true
	}
	// An attempt whose link could not be written is still on record.
	if _, err := e.store.GetActivation(ctx, req.Tenant, next); err == nil {
		return true
	}
	if d.Requeued == nil {
		return false
	}
	requeued, err := d.Requeued(ctx)
	if err != nil {
		e.warn(ctx, "cannot ask the queue whether the work of activation "+req.ActivationID+" was requeued, and answer with its stored failure: "+err.Error())
		return false
	}
	if !requeued {
		return false
	}
	if err := e.store.AppendActivationChild(ctx, req.Tenant, req.ActivationID, next, e.activationTTL()); err != nil {
		e.warn(ctx, "failed to list the attempt of requeued work under its first attempt: "+err.Error())
	}
	if e.logger != nil {
		e.logger.Info(ctx, "requeued work runs again tenant="+req.Tenant+
			" activation_id="+req.ActivationID+
			" attempt="+strconv.Itoa(last+1))
	}
	return true
}

// warn logs a warning when the executor has a logger.
func (e *Executor) warn(ctx context.Context, message string) {
	if e.logger != nil {
		e.logger.Warn(ctx, message)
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
// failed message itself is delivered again, adds nothing. Work that was
// requeued and failed for good again has a letter for that run too, named
// after the request and the run.
func (e *Executor) deadLetter(ctx context.Context, req domain.InvocationRequest, policy domain.RetryPolicy, history []domain.DLQAttemptRecord, run int) {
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
	name := "dlq_" + req.RequestID
	if run > 1 {
		name += "_" + strconv.Itoa(run)
	}
	if err := e.broker.PublishDLQInvoke(ctx, req.Tenant, policy.DLQTopic, name, envelope); err != nil && e.logger != nil {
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
