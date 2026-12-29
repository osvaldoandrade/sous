package codeq

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// process hands a task to handle while its lease is kept, and then settles it.
func (p *Provider) process(ctx context.Context, o owner, topic string, t task, handle taskHandler) {
	stop := p.keepLease(ctx, o, t.ID)
	// A consumer that is being stopped takes no more tasks, and lets the one
	// in hand finish: ending it half-way would count as its failure.
	outcome, err := handle(context.WithoutCancel(ctx), t)
	stop()

	// The task is settled even when the consumer is being stopped, so it
	// does not stay leased until the lease runs out.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout)
	defer cancel()
	if failed := p.settle(ctx, o, topic, t, outcome, err); failed != nil && !settled(failed) {
		// The lease runs out and codeQ delivers the task again.
		p.logger.Warn(ctx, fmt.Sprintf("cannot settle task %s of topic %s: %v", t.ID, topic, failed))
	}
}

// settle tells codeQ what became of a task: it returns to the queue when its
// handler failed, asked for a retry or had no room for it, and it is answered
// otherwise. Only a return for want of room is not a delivery that codeQ
// counts.
func (p *Provider) settle(ctx context.Context, o owner, topic string, t task, outcome messaging.Outcome, handled error) error {
	delivery := deliveryNumber(t)
	switch {
	case handled != nil:
		p.logger.Warn(ctx, fmt.Sprintf("task %s of topic %s returned to the queue (delivery %d): %v", t.ID, topic, delivery, handled))
		return p.client.nack(ctx, o, t.ID, nackDelay(delivery), "handler failed")
	case outcome.Defer > 0:
		// codeQ counts in seconds: a shorter wait would be none.
		counted, err := p.client.deferTask(ctx, o, t.ID, max(outcome.Defer, time.Second), "no room")
		if counted {
			p.logger.Warn(ctx, fmt.Sprintf("task %s of topic %s went back for want of room more often than codeQ lets it go uncounted: delivery %d counted", t.ID, topic, delivery))
		}
		return err
	case outcome.RetryAfter > 0:
		return p.client.nack(ctx, o, t.ID, max(outcome.RetryAfter, time.Second), "retry")
	default:
		status, reason := statusCompleted, ""
		if outcome.Failed {
			// codeQ takes a failure only with its reason.
			status, reason = statusFailed, strings.TrimSpace(outcome.Reason)
			if reason == "" {
				reason = "failed"
			}
		}
		result := answerObject(outcome)
		return p.retry(ctx, func() error { return p.client.submit(ctx, o, t.ID, status, result, reason) })
	}
}

// answerObject returns the answer of a task in the form codeQ stores: a JSON
// object. An outcome without a result says only whether the work was done,
// and a result of another form is carried under "value".
func answerObject(outcome messaging.Outcome) any {
	if outcome.Result == nil {
		return map[string]any{"ok": !outcome.Failed}
	}
	raw, err := json.Marshal(outcome.Result)
	if err != nil {
		return map[string]any{"ok": !outcome.Failed, "unencodable": err.Error()}
	}
	if len(raw) == 0 || raw[0] != '{' {
		return map[string]any{"value": json.RawMessage(raw)}
	}
	return json.RawMessage(raw)
}

// deliveryNumber is the number of the delivery of a task in hand, 1 being the
// first: the attempts codeQ counts for it.
func deliveryNumber(t task) int { return max(t.Attempts, 1) }

// nackDelay is how long a task waits after its nth failed delivery.
func nackDelay(delivery int) time.Duration {
	delay := time.Second
	for n := 1; n < delivery && delay < maxNackDelay; n++ {
		delay *= 4
	}
	return min(delay, maxNackDelay)
}

// keepLease renews the lease of a task until the returned function is called,
// also while the consumer is being stopped: the handler is still running.
func (p *Provider) keepLease(ctx context.Context, o owner, id string) (stop func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(p.lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := p.client.heartbeat(ctx, o, id, p.lease); err != nil && ctx.Err() == nil && !settled(err) {
					p.logger.Warn(ctx, fmt.Sprintf("cannot extend the lease of task %s: %v", id, err))
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
