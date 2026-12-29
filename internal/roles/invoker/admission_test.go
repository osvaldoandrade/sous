package invoker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// noRoom takes the room that work for the function "job" of testTenant needs,
// until the returned function, which may be called more than once, gives it
// back. The bench gives each tenant one place.
var noRoom = map[string]func(b *bench) (free func()){
	"the tenant runs its share": func(b *bench) func() {
		release, err := b.shares.Acquire(testTenant)
		if err != nil {
			b.t.Fatal(err)
		}
		return sync.OnceFunc(release)
	},
	"the function runs max_concurrency times": func(b *bench) func() {
		return b.holdVersion("job", 1)
	},
}

func newAdmissionBench(t *testing.T) *bench {
	b := newBench(t, func(cfg *config.Config) { cfg.CSInvokerPool.Retry.MaxAttempts = 3 })
	b.shareTenants(1)
	b.publish("job", counting("ctr:job", 0), 1, 1000)
	return b
}

type handled struct {
	outcome messaging.Outcome
	err     error
}

// within runs handle in the background and returns what it returned, or false
// when it did not return within wait.
func within(wait time.Duration, handle func() (messaging.Outcome, error)) (handled, bool) {
	done := make(chan handled, 1)
	go func() {
		outcome, err := handle()
		done <- handled{outcome, err}
	}()
	select {
	case got := <-done:
		return got, true
	case <-time.After(wait):
		return handled{}, false
	}
}

// Queued work that finds no room goes back to the queue at once. Its consumer
// does not wait for room, holding a place in the invoker meanwhile: it takes
// the next message, of another tenant, at once. Going back is not a failed
// attempt, and not a delivery for the queue to count: nothing ran or was
// recorded, and the message comes again with the same number and runs the
// work as its first attempt.
func TestQueuedWorkWithoutRoomGoesBackToTheQueue(t *testing.T) {
	for name, take := range noRoom {
		t.Run(name, func(t *testing.T) {
			b := newAdmissionBench(t)
			b.publishFor("globex", "job", counting("ctr:job", 0), domain.VersionConfig{TimeoutMS: 1000})
			free := take(b)
			defer free()

			req := queued("job")
			got, ok := within(2*time.Second, func() (messaging.Outcome, error) {
				return b.exec.handleQueued(context.Background(), messaging.Delivery{Number: 1}, req)
			})
			if !ok {
				t.Fatal("queued work without room waited for it, holding a consumer of the queue and a place in the invoker")
			}
			if got.err != nil || got.outcome.Failed || got.outcome.Result != nil || got.outcome.Defer < time.Second/2 || got.outcome.RetryAfter != 0 {
				t.Fatalf("the outcome without room = %+v, %v; want the message back in about a second, uncounted", got.outcome, got.err)
			}
			if _, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID); !errors.Is(err, persistence.ErrNotFound) {
				t.Fatalf("work that did not run left a record: %v", err)
			}
			if n, held, stats := b.runs("ctr:job"), b.exec.gate.Running(), b.exec.retryMetrics.snapshot(); n != 0 || held != 0 || stats != (RetryStats{}) {
				t.Fatalf("after going back: %d runs, %d places held, counters %+v", n, held, stats)
			}

			other := queued("job")
			other.Tenant = "globex"
			if outcome := b.deliver(other, 1); outcome.Failed || outcome.Result.(domain.InvocationResult).Status != "success" {
				t.Fatalf("the next message, of another tenant = %+v", outcome)
			}

			free()
			outcome, err := b.exec.handleQueued(context.Background(), messaging.Delivery{Number: 1, Deferrals: 1}, req)
			result, ok := outcome.Result.(domain.InvocationResult)
			if err != nil || !ok || outcome.Failed || result.Status != "success" || result.ActivationID != req.ActivationID || b.runs("ctr:job") != 1 {
				t.Fatalf("the same delivery again, with room = %+v, %v; %d runs", outcome, err, b.runs("ctr:job"))
			}
			rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
			if err != nil || rec.Trigger.Source["attempt"] != float64(1) {
				t.Fatalf("the run after going back = %+v, %v; want the first attempt", rec, err)
			}
		})
	}
}

// A tick that finds no room goes back to the queue like other queued work, and
// does not keep its schedule marked as running.
func TestATickWithoutRoomGoesBackToTheQueue(t *testing.T) {
	b := newAdmissionBench(t)
	tick := b.schedule("nightly", "job", nil)
	free := noRoom["the tenant runs its share"](b)
	defer free()
	got, ok := within(2*time.Second, func() (messaging.Outcome, error) {
		return b.exec.handleScheduleTick(context.Background(), tick("tick-1", 1))
	})
	if !ok {
		t.Fatal("a tick without room waited for it, holding a consumer of the queue")
	}
	if got.err != nil || got.outcome.Failed || got.outcome.Result != nil || got.outcome.Defer <= 0 || got.outcome.RetryAfter != 0 {
		t.Fatalf("the tick without room = %+v, %v", got.outcome, got.err)
	}
	free()
	again := tick("tick-1", 1)
	again.Deferrals = 1
	outcome := b.tick(again)
	if result, ok := outcome.Result.(domain.InvocationResult); !ok || result.Status != "success" || b.runs("ctr:job") != 1 {
		t.Fatalf("the tick delivered again = %+v", outcome)
	}
}

// Work that waits for room stays on the queue for longer every time it goes
// back: a second, two, four and so on up to five minutes, give or take a
// fifth. The number of its delivery does not grow meanwhile, and does not
// decide the wait.
func TestTheWaitForRoomGrowsWithEveryReturn(t *testing.T) {
	b := newAdmissionBench(t)
	defer noRoom["the function runs max_concurrency times"](b)()
	for _, tc := range []struct {
		delivery, deferrals int
		wait                time.Duration
	}{
		{1, 0, time.Second},
		{1, 1, 2 * time.Second},
		{1, 2, 4 * time.Second},
		{1, 5, 32 * time.Second},
		{1, 9, 5 * time.Minute},
		{1, 900, 5 * time.Minute},
		// A delivery after failed attempts, which did count, waits no longer
		// for them.
		{7, 0, time.Second},
		{7, 2, 4 * time.Second},
	} {
		outcome, err := b.exec.handleQueued(context.Background(), messaging.Delivery{Number: tc.delivery, Deferrals: tc.deferrals}, queued("job"))
		if err != nil || outcome.RetryAfter != 0 || outcome.Defer < tc.wait*8/10 || outcome.Defer > min(tc.wait*12/10, 5*time.Minute) {
			t.Errorf("delivery %d after %d returns = %+v, %v; want the message back in about %v", tc.delivery, tc.deferrals, outcome, err, tc.wait)
		}
	}
}

// The consumers of a subscription serve it alone. Work from a subscription
// that finds no room waits for it in its consumer, holding no place in the
// invoker meanwhile, and runs once there is room: the consumer has no other
// work to take, and the message runs as soon as its place is free.
func TestSubscriptionWorkWaitsForRoomHoldingNothing(t *testing.T) {
	for name, take := range noRoom {
		t.Run(name, func(t *testing.T) {
			b := newAdmissionBench(t)
			free := take(b)
			defer free()
			handle := b.exec.subscriptionHandler(domain.Subscription{
				Tenant: testTenant, Namespace: "default", Name: "jobs", Topic: "jobs",
				Ref: domain.Ref{Function: "job", Alias: "prod"},
			})
			done := make(chan handled, 1)
			go func() {
				outcome, err := handle(context.Background(), message("m1", `{}`, 1))
				done <- handled{outcome, err}
			}()
			// The work looks for room again and again, 50 ms after the first
			// look and then at twice the wait each time. A look takes a place
			// of the invoker for as long as it takes to find the function
			// full, so one glance may catch it there: the places are watched
			// over several looks, and work that waits holds none for nearly
			// all of that time.
			const glances = 300
			held := 0
			for range glances {
				time.Sleep(time.Millisecond)
				if b.exec.gate.Running() != 0 {
					held++
				}
			}
			select {
			case got := <-done:
				t.Fatalf("work of a subscription returned without room: %+v, %v", got.outcome, got.err)
			default:
			}
			if held > glances/4 {
				t.Fatalf("work of a subscription waiting for room held a place of the invoker at %d of %d glances", held, glances)
			}
			free()
			select {
			case got := <-done:
				if result, ok := got.outcome.Result.(domain.InvocationResult); got.err != nil || !ok || result.Status != "success" || b.runs("ctr:job") != 1 {
					t.Fatalf("work of a subscription once there was room = %+v, %v", got.outcome, got.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("work of a subscription did not run once there was room")
			}
		})
	}
}
