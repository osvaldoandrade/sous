package invoker

import (
	"context"
	"errors"
	"fmt"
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

// fillInvoker has callers of other tenants take every place of the invoker,
// until the returned function, which may be called more than once, gives
// them back.
func (b *bench) fillInvoker() (free func()) {
	b.t.Helper()
	var held []func()
	for i := range b.exec.cfg.CSInvokerPool.Workers.MaxInflight {
		release, err := b.exec.gate.AdmitCaller(fmt.Sprintf("caller-%d", i))
		if err != nil {
			b.t.Fatal(err)
		}
		held = append(held, release)
	}
	return sync.OnceFunc(func() {
		for _, release := range held {
			release()
		}
	})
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

// Work from a subscription that finds no room goes back to its queue like
// the other queued work: its consumer does not wait for room, holding the
// lease of a message that it cannot run. The queue does not count the
// delivery, so waiting uses up none of those a message of the tenant's queue
// is allowed, and the wait grows with the times the message went back.
func TestSubscriptionWorkWithoutRoomGoesBackToTheQueue(t *testing.T) {
	for name, take := range noRoom {
		t.Run(name, func(t *testing.T) {
			b := newAdmissionBench(t)
			free := take(b)
			defer free()
			handle := b.exec.subscriptionHandler(domain.Subscription{
				Tenant: testTenant, Namespace: "default", Name: "jobs", Topic: "jobs",
				Ref: domain.Ref{Function: "job", Alias: "prod"},
			})
			got, ok := within(2*time.Second, func() (messaging.Outcome, error) {
				return handle(context.Background(), message("m1", `{}`, 1))
			})
			if !ok {
				t.Fatal("work of a subscription without room waited for it, holding its message")
			}
			if got.err != nil || got.outcome.Failed || got.outcome.Result != nil || got.outcome.RetryAfter != 0 || got.outcome.Defer < time.Second/2 {
				t.Fatalf("the outcome without room = %+v, %v; want the message back unused in about a second", got.outcome, got.err)
			}
			if n, held := b.runs("ctr:job"), b.exec.gate.Running(); n != 0 || held != 0 {
				t.Fatalf("after going back: %d runs, %d places held", n, held)
			}
			again := message("m1", `{}`, 1)
			again.Deferrals = 6
			later, ok := within(2*time.Second, func() (messaging.Outcome, error) { return handle(context.Background(), again) })
			if !ok || later.outcome.Defer < 30*time.Second {
				t.Fatalf("the outcome without room for the seventh time = %+v; want a longer wait", later.outcome)
			}

			free()
			outcome, err := handle(context.Background(), again)
			if result, ok := outcome.Result.(domain.InvocationResult); err != nil || !ok || result.Status != "success" || b.runs("ctr:job") != 1 {
				t.Fatalf("work of a subscription once there was room = %+v, %v", outcome, err)
			}
		})
	}
}

// At a full invoker, queued work of every kind goes back to its queue at
// once, for a wait that grows with the times it went back, and holds nothing
// meanwhile: not a place, not its tenant's share, and not its message, whose
// lease would keep it from an invoker that has room. The queue does not count
// the delivery, and the work runs as its first attempt when it comes again.
func TestQueuedWorkAtAFullInvokerGoesBackToTheQueue(t *testing.T) {
	b := newAdmissionBench(t)
	tick := b.schedule("nightly", "job", nil)
	subscribed := b.exec.subscriptionHandler(domain.Subscription{
		Tenant: testTenant, Namespace: "default", Name: "jobs", Topic: "jobs",
		Ref: domain.Ref{Function: "job", Alias: "prod"},
	})
	req := queued("job")
	deliveries := map[string]func(deferrals int) (messaging.Outcome, error){
		"an invocation": func(deferrals int) (messaging.Outcome, error) {
			return b.exec.handleQueued(context.Background(), messaging.Delivery{Number: 1, Deferrals: deferrals}, req)
		},
		"a tick": func(deferrals int) (messaging.Outcome, error) {
			d := tick("tick-1", 1)
			d.Deferrals = deferrals
			return b.exec.handleScheduleTick(context.Background(), d)
		},
		"a message of a subscription": func(deferrals int) (messaging.Outcome, error) {
			d := message("m1", `{}`, 1)
			d.Deferrals = deferrals
			return subscribed(context.Background(), d)
		},
	}
	free := b.fillInvoker()
	defer free()
	full := b.exec.gate.Running()
	for name, deliver := range deliveries {
		got, ok := within(2*time.Second, func() (messaging.Outcome, error) { return deliver(0) })
		if !ok {
			t.Fatalf("%s waited for a place in a full invoker, holding its message", name)
		}
		if got.err != nil || got.outcome.Failed || got.outcome.Result != nil || got.outcome.RetryAfter != 0 || got.outcome.Defer < time.Second/2 || got.outcome.Defer > 2*time.Second {
			t.Fatalf("%s at a full invoker = %+v, %v; want it back unused in about a second", name, got.outcome, got.err)
		}
		later, ok := within(2*time.Second, func() (messaging.Outcome, error) { return deliver(6) })
		if !ok || later.outcome.Defer < 30*time.Second {
			t.Fatalf("%s at a full invoker for the seventh time = %+v; want a longer wait", name, later.outcome)
		}
	}
	if n, held := b.runs("ctr:job"), b.exec.gate.Running(); n != 0 || held != full {
		t.Fatalf("after going back: %d runs, %d places held where %d were", n, held, full)
	}
	// The tenant's share is not held either: with room in the invoker, the
	// work runs.
	free()
	for name, deliver := range deliveries {
		outcome, err := deliver(1)
		if result, ok := outcome.Result.(domain.InvocationResult); err != nil || !ok || result.Status != "success" {
			t.Fatalf("%s once the invoker had room = %+v, %v", name, outcome, err)
		}
	}
	if n, held := b.runs("ctr:job"), b.exec.gate.Running(); n != 3 || held != 0 {
		t.Fatalf("with room: %d runs, %d places held", n, held)
	}
}
