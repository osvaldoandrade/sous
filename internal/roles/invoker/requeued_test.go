package invoker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// requeued is a delivery of a message whose queue says that it had been
// answered as failed and was put on the queue again; asked counts how often
// the queue was asked.
func requeued(n int, answer bool, asked *int) messaging.Delivery {
	return messaging.Delivery{Number: n, Requeued: func(context.Context) (bool, error) {
		if asked != nil {
			*asked++
		}
		return answer, nil
	}}
}

// handle hands the message to the executor as the delivery d.
func (b *bench) handle(req domain.InvocationRequest, d messaging.Delivery) messaging.Outcome {
	b.t.Helper()
	outcome, err := b.exec.handleQueued(context.Background(), d, req)
	if err != nil {
		b.t.Fatalf("delivery %d: %v", d.Number, err)
	}
	return outcome
}

// failForGood runs the work of req until it has failed for good under a
// policy of two attempts, and returns the answer of the last delivery.
func (b *bench) failForGood(req domain.InvocationRequest) messaging.Outcome {
	b.t.Helper()
	if first := b.deliver(req, 1); first.Failed || first.RetryAfter <= 0 {
		b.t.Fatalf("the first attempt: %+v, want the message back", first)
	}
	final := b.deliver(req, 2)
	if !final.Failed {
		b.t.Fatalf("the second attempt: %+v, want a final failure", final)
	}
	return final
}

func twoAttempts(cfg *config.Config) {
	cfg.CSInvokerPool.Retry.MaxAttempts = 2
	cfg.CSInvokerPool.Retry.JitterPct = 0
}

// Work that failed for good is a dead letter of its queue. When an operator
// requeues it, the queue delivers the message again and says that it had been
// answered as failed: the work runs again, with all the attempts of its
// policy ahead of it, each one an activation of its own after the ones that
// failed.
func TestARequeuedDeadLetterRunsItsWorkAgain(t *testing.T) {
	b := newBench(t, twoAttempts)
	b.publish("flaky", counting("ctr:flaky", 3), 1, 1000)
	req := queued("flaky")
	b.failForGood(req)

	// The first delivery after the requeue runs the third attempt, which
	// fails and goes back for the wait of a first attempt.
	asked := 0
	third := b.handle(req, requeued(1, true, &asked))
	if third.Failed || third.Result != nil || third.RetryAfter != 2*time.Second || asked != 1 || b.runs("ctr:flaky") != 3 {
		t.Fatalf("the delivery after the requeue: %+v, asked %d times, %d runs; want the third run and the message back in 2 s", third, asked, b.runs("ctr:flaky"))
	}
	// The next delivery continues the run that began: the queue no longer
	// says that the message was requeued, because a delivery of it ended
	// since, and need not be asked.
	asked = 0
	fourth := b.handle(req, requeued(2, false, &asked))
	result, ok := fourth.Result.(domain.InvocationResult)
	if !ok || fourth.Failed || result.Status != "success" || result.Result.Body != "run 4" || asked != 0 {
		t.Fatalf("the delivery after that: %+v, asked %d times; want the fourth run to succeed", fourth, asked)
	}

	children, err := b.store.GetActivationChildren(t.Context(), testTenant, req.ActivationID)
	if err != nil || len(children) != 3 || children[2] != result.ActivationID {
		t.Fatalf("attempts listed under the first: %v (%v), the fourth is %s", children, err, result.ActivationID)
	}
	rec, err := b.store.GetActivation(t.Context(), testTenant, children[1])
	if err != nil || rec.Status != "error" || rec.Trigger.Source["attempt"] != float64(3) || rec.Trigger.Source["retry_of"] != req.ActivationID {
		t.Fatalf("the record of the third attempt = %+v, %v", rec, err)
	}
	if len(b.dead) != 1 {
		t.Fatalf("dead letters: %v, want the one of the first failure", b.dead)
	}
	// The message comes once more after the success: nothing runs.
	again := b.handle(req, requeued(3, false, nil))
	if repeated, ok := again.Result.(domain.InvocationResult); !ok || again.Failed || repeated.Result.Body != "run 4" || b.runs("ctr:flaky") != 4 {
		t.Fatalf("a delivery after the success: %+v, %d runs", again, b.runs("ctr:flaky"))
	}
}

// A delivery that finds the final failure on record and was not requeued is
// one whose answer the queue never got, as after the death of the process
// that ran the work. Nothing runs: the stored failure is the answer.
func TestADeliveryAfterAFinalFailureThatWasNotRequeuedRunsNothing(t *testing.T) {
	for name, d := range map[string]messaging.Delivery{
		"the queue says it was not requeued": requeued(3, false, nil),
		"the queue cannot tell":              {Number: 3},
		"the queue cannot be asked": {Number: 3, Requeued: func(context.Context) (bool, error) {
			return false, errors.New("the queue does not answer")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, twoAttempts)
			b.publish("broken", counting("ctr:broken", 99), 1, 1000)
			req := queued("broken")
			final := b.failForGood(req)
			again := b.handle(req, d)
			if !again.Failed || again.Reason != final.Reason || again.RetryAfter != 0 || again.Defer != 0 || b.runs("ctr:broken") != 2 || len(b.dead) != 1 {
				t.Fatalf("final %+v, again %+v, %d runs, %d dead letters", final, again, b.runs("ctr:broken"), len(b.dead))
			}
		})
	}
}

// Requeued work that fails for good again is a dead letter again, and its
// letter, under a name of its own, tells of every attempt.
func TestRequeuedWorkThatFailsAgainIsDeadLetteredAgain(t *testing.T) {
	b := newBench(t, twoAttempts)
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	req := queued("broken")
	b.failForGood(req)

	if third := b.handle(req, requeued(1, true, nil)); third.Failed || third.RetryAfter != 2*time.Second {
		t.Fatalf("the delivery after the requeue: %+v, want the message back in 2 s", third)
	}
	final := b.handle(req, requeued(2, false, nil))
	if !final.Failed || final.Reason == "" || b.runs("ctr:broken") != 4 {
		t.Fatalf("the second attempt after the requeue: %+v, %d runs; want a final failure after 4", final, b.runs("ctr:broken"))
	}
	letter, ok := b.dead["dlq_"+req.RequestID+"_2"]
	if !ok || len(b.dead) != 2 {
		t.Fatalf("dead letters: %v, want one more, named after the request and the run", b.dead)
	}
	if letter.AttemptCount != 4 || len(letter.Attempts) != 4 || letter.Attempts[3].Attempt != 4 || letter.Attempts[0].ActivationID != req.ActivationID {
		t.Fatalf("the second dead letter = %+v", letter)
	}
	// A delivery after that, without another requeue, runs nothing.
	if again := b.handle(req, requeued(3, false, nil)); !again.Failed || b.runs("ctr:broken") != 4 || len(b.dead) != 2 {
		t.Fatalf("a delivery after the second final failure: %+v, %d runs, %d dead letters", again, b.runs("ctr:broken"), len(b.dead))
	}
	// A second requeue starts the attempts over once more.
	if fifth := b.handle(req, requeued(1, true, nil)); fifth.Failed || fifth.RetryAfter != 2*time.Second || b.runs("ctr:broken") != 5 {
		t.Fatalf("the delivery after a second requeue: %+v, %d runs", fifth, b.runs("ctr:broken"))
	}
}

// Requeued work that finds no room goes back to the queue without having run,
// and runs when it comes back. A delivery that goes back so is not counted,
// and the queue goes on saying that the message was requeued. Work that was
// found requeued and had no place among the copies of its function is known
// as requeued from then on, whatever the queue says later: it keeps only the
// last deliveries of a message, and may no longer know of the failure that
// came before the requeue.
func TestRequeuedWorkWithoutRoomRunsWhenItComesBack(t *testing.T) {
	for name, tc := range map[string]struct {
		occupy     func(b *bench) (free func())
		stillKnown bool // what the queue says when the message comes back
	}{
		"its tenant runs its share": {noRoom["the tenant runs its share"], true},
		"its function is busy":      {func(b *bench) func() { return b.holdVersion("flaky", 1) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, twoAttempts)
			b.shareTenants(1)
			b.publish("flaky", counting("ctr:flaky", 2), 1, 1000)
			req := queued("flaky")
			b.failForGood(req)

			free := tc.occupy(b)
			defer free()
			got, ok := within(2*time.Second, func() (messaging.Outcome, error) {
				return b.exec.handleQueued(context.Background(), requeued(1, true, nil), req)
			})
			if !ok || got.err != nil || got.outcome.Failed || got.outcome.Defer <= 0 || b.runs("ctr:flaky") != 2 {
				t.Fatalf("the requeued delivery without room = %+v, %v; %d runs", got.outcome, got.err, b.runs("ctr:flaky"))
			}
			free()
			back := requeued(1, tc.stillKnown, nil)
			back.Deferrals = 1
			outcome := b.handle(req, back)
			if result, ok := outcome.Result.(domain.InvocationResult); !ok || outcome.Failed || result.Result.Body != "run 3" {
				t.Fatalf("the requeued delivery that came back = %+v, want the third run to succeed", outcome)
			}
		})
	}
}
