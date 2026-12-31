package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	codeq "github.com/osvaldoandrade/codeq/pkg/domain"
	"github.com/osvaldoandrade/codeq/pkg/workerclient"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// unreadableError is the error of a task that no delivery can make sense
// of: what it carries is not a message of Sous. It fails for good.
type unreadableError struct{ err error }

func (e *unreadableError) Error() string { return e.err.Error() }
func (e *unreadableError) Unwrap() error { return e.err }

// result is what codeQ is told about a task whose handler returned.
//
//   - The handler found no room for the work (Outcome.Defer): the task goes
//     back with a defer, which codeQ does not count as a delivery.
//   - The handler could not handle the task now, or the work ran and is to
//     run again (Outcome.RetryAfter): the task goes back with a nack, and
//     the delivery counts. After its last one codeQ dead-letters the task.
//   - Otherwise the task is answered: done, or failed for good, which sends
//     it to the dead letters of codeQ.
func (p *Provider) result(ctx context.Context, topic string, t workerclient.Task, outcome messaging.Outcome, handled error) workerclient.Result {
	var unreadable *unreadableError
	switch {
	case errors.As(handled, &unreadable):
		p.logger.Warn(ctx, fmt.Sprintf("task %s of topic %s failed for good: %v", t.ID, topic, handled))
		return workerclient.Failed("the task is not a message of Sous")
	case handled != nil:
		p.logger.Warn(ctx, fmt.Sprintf("task %s of topic %s returned to the queue (delivery %d): %v", t.ID, topic, t.Attempts, handled))
		return workerclient.Nack(wholeSeconds(nackDelay(t.Attempts)), "handler failed")
	case outcome.Defer > 0:
		return workerclient.Defer(wholeSeconds(outcome.Defer), "no room")
	case outcome.RetryAfter > 0:
		return workerclient.Nack(wholeSeconds(outcome.RetryAfter), "retry")
	case outcome.Failed:
		// codeQ takes a failure only with its reason.
		reason := strings.TrimSpace(outcome.Reason)
		if reason == "" {
			reason = "failed"
		}
		return workerclient.FailedWith(reason, answerObject(outcome))
	default:
		return workerclient.Completed(answerObject(outcome))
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

// nackDelay is how long a task waits after its nth failed delivery.
func nackDelay(delivery int) time.Duration {
	delay := time.Second
	for n := 1; n < delivery && delay < maxNackDelay; n++ {
		delay *= 4
	}
	return min(delay, maxNackDelay)
}

// wholeSeconds is d in the whole seconds codeQ counts in, rounded up: a
// shorter wait than a second would be none.
func wholeSeconds(d time.Duration) int {
	return int((d + time.Second - 1) / time.Second)
}

// requeued reports whether a task of the queues of o was answered as failed
// and put on its queue again since. codeQ answers a task as failed once,
// which makes it a dead letter, unless somebody requeues it; and it keeps how
// the last deliveries of a task ended, across a requeue too. So the task was
// requeued when one of them ended as failed and every later one went back
// unused. The delivery in hand is not among them.
func (p *Provider) requeued(ctx context.Context, o owner, id string) (bool, error) {
	producer, err := p.producer(o)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	t, err := producer.Get(ctx, id)
	if err != nil {
		return false, asCSError(err, cserrors.CSCodeQUnavailable, "read the deliveries of task "+id)
	}
	for i := len(t.AttemptLog) - 1; i >= 0; i-- {
		switch t.AttemptLog[i].Outcome {
		case codeq.AttemptFailed:
			return true, nil
		case codeq.AttemptDeferred:
		default:
			return false, nil
		}
	}
	return false, nil
}
