package invoker

import (
	"cmp"
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

func itoa(n int) string { return strconv.Itoa(n) }

// handleQueued runs an invocation that came from the queue: one that nobody
// waits for.
func (e *Executor) handleQueued(ctx context.Context, d messaging.Delivery, req api.InvocationRequest) (messaging.Outcome, error) {
	if d.Number == 1 && d.TSMS > 0 {
		e.metrics.QueueLag(e.cfg.Plugins.Messaging.CodeQ.Topics.Invoke, e.clock().Sub(time.UnixMilli(d.TSMS)))
	}
	if req.CallerWaits() {
		// Work with a caller waiting is not queued. A message like this was
		// queued by an earlier version, and its caller gave up long ago.
		return messaging.Outcome{Failed: true, Reason: "queued for a caller that waited; such invocations are no longer queued"}, nil
	}
	return e.runWithRetries(ctx, req)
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
// wait the policy sets; the queue, not this process, holds it meanwhile.
//
// The last failure is the answer of the message, and a copy goes to the
// dead-letter topic.
func (e *Executor) runWithRetries(ctx context.Context, req api.InvocationRequest) (messaging.Outcome, error) {
	policy := triggerRetryPolicy(req, e.defaultRetryPolicy)
	if policy.MaxAttempts > 1 {
		// The attempts are counted by their records, so each one is kept.
		req.Trigger.Sampling = nil
	}
	var history []api.DLQAttemptRecord
	for attempt := 1; ; attempt++ {
		current := attemptOf(req, attempt)
		result, ran, err := e.execute(ctx, current)
		if errors.Is(err, persistence.ErrNotFound) {
			// The function, its alias or its version is gone, for this
			// delivery and every later one.
			return messaging.Outcome{Failed: true, Reason: err.Error()}, nil
		}
		if err != nil {
			return messaging.Outcome{}, err
		}
		if ran && attempt > 1 {
			e.linkAttempt(ctx, req, current)
		}
		if isSuccessResult(result) {
			if ran && attempt > 1 && e.retryMetrics != nil {
				e.retryMetrics.incRetrySuccess()
			}
			return messaging.Outcome{Result: result}, nil
		}
		code, message := extractTerminalError(result)
		history = append(history, api.DLQAttemptRecord{Attempt: attempt, ActivationID: current.ActivationID, DurationMS: result.DurationMS, ErrorCode: code, ErrorMessage: message})
		if !repeats(policy, current.Trigger.Type, result, attempt) {
			e.deadLetter(ctx, req, policy, history)
			return messaging.Outcome{Failed: true, Reason: cmp.Or(message, code, "the function failed"), Result: result}, nil
		}
		if ran {
			if e.retryMetrics != nil {
				e.retryMetrics.incRetry()
			}
			if e.logger != nil {
				e.logger.Warn(ctx, "retry scheduled tenant="+req.Tenant+
					" activation_id="+current.ActivationID+
					" attempt="+itoa(attempt)+"/"+itoa(policy.MaxAttempts)+
					" code="+code)
			}
			return messaging.Outcome{RetryAfter: computeBackoff(policy, attempt, defaultRand{})}, nil
		}
		// The attempt belongs to an earlier delivery. The next one is due.
	}
}

// repeats reports whether the policy runs the work again after this failure.
// A policy may name the failure by the error type the runtime reported, such
// as "Exception", or by the code of its status, such as CS_RUNTIME_TIMEOUT.
func repeats(policy api.RetryPolicy, trigger string, result api.InvocationResult, attempt int) bool {
	names := []string{}
	if result.Error != nil && result.Error.Type != "" {
		names = append(names, result.Error.Type)
	}
	switch result.Status {
	case "timeout":
		names = append(names, "CS_RUNTIME_TIMEOUT")
	case "error":
		names = append(names, "CS_RUNTIME_EXCEPTION")
	}
	for _, name := range names {
		if policy.ShouldRetry(trigger, name, attempt) {
			return true
		}
	}
	return false
}

// linkAttempt lists a later attempt under the first one, where
// GET /activations/{id}/tree shows it.
func (e *Executor) linkAttempt(ctx context.Context, first, attempt api.InvocationRequest) {
	ttl := e.activationTTL()
	if err := e.store.AppendActivationChild(ctx, first.Tenant, first.ActivationID, attempt.ActivationID, ttl); err != nil && e.logger != nil {
		e.logger.Warn(ctx, "failed to link a retry to its first attempt: "+err.Error())
	}
}

// deadLetter publishes what is known about work that failed for good. The
// message is named after the request, so publishing it again, when the
// failed message itself is delivered again, adds nothing.
func (e *Executor) deadLetter(ctx context.Context, req api.InvocationRequest, policy api.RetryPolicy, history []api.DLQAttemptRecord) {
	if e.retryMetrics != nil {
		e.retryMetrics.incDLQ()
	}
	// The records of the attempts know when each began. The dead letter is
	// written once per invocation, so the reads are worth their cost.
	for i := range history {
		history[i].StartedAtMS = e.startedAt(ctx, req.Tenant, history[i].ActivationID)
	}
	last := history[len(history)-1]
	envelope := api.DLQEnvelope{
		Schema:           api.DLQSchemaV1,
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
