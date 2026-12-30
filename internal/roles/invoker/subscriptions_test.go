package invoker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

func message(id, body string, delivery int) messaging.Delivery {
	return messaging.Delivery{Envelope: messaging.Envelope{ID: id, Tenant: testTenant, Type: "codeq.task", Body: json.RawMessage(body)}, Number: delivery}
}

// subscriptionsStore is a storage whose stored subscriptions a test sets.
type subscriptionsStore struct {
	persistence.Provider
	mu   sync.Mutex
	subs []domain.Subscription
}

func (s *subscriptionsStore) set(subs ...domain.Subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = subs
}

func (s *subscriptionsStore) ListAllSubscriptionBindings(context.Context) ([]domain.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.subs), nil
}

// awaitValue returns the next value of ch, or fails the test when none comes in
// time.
func awaitValue[T any](t *testing.T, ch <-chan T, wait time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(wait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// The function bound to a topic is the worker of its messages: the message
// is its event, and what it returns answers the message for whoever queued
// it.
func TestTheFunctionOfASubscriptionAnswersTheMessage(t *testing.T) {
	b := newBench(t, nil)
	b.publish("worker", `export default async function(event, ctx){
  return { statusCode: 200, body: JSON.stringify({ doubled: event.n * 2, trigger: ctx.trigger.type, topic: ctx.trigger.source.topic }) };
}`, 1, 1000)
	binding := domain.Subscription{
		Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders.created",
		Ref: domain.Ref{Function: "worker", Alias: "prod"},
	}
	handle := b.exec.subscriptionHandler(binding)

	outcome, err := handle(context.Background(), message("task-1", `{"n":21}`, 1))
	result, ok := outcome.Result.(domain.InvocationResult)
	if err != nil || !ok || outcome.Failed || result.Status != "success" || result.Result.Body != `{"doubled":42,"trigger":"subscription","topic":"orders.created"}` {
		t.Fatalf("the answer of the message = %+v (%+v), %v", outcome, result.Result, err)
	}
	// A message that is not JSON reaches the function as text.
	b.publish("echo", `export default async function(event, ctx){ return { statusCode: 200, body: typeof event + ":" + event }; }`, 1, 1000)
	echo := binding
	echo.Name, echo.Ref.Function = "echo", "echo"
	text, err := b.exec.subscriptionHandler(echo)(context.Background(), message("task-9", `plain text`, 1))
	if err != nil || text.Result.(domain.InvocationResult).Result.Body != "string:plain text" {
		t.Fatalf("a message that is not JSON = %+v, %v", text.Result, err)
	}
	// Delivered again, the message is the same invocation and runs nothing.
	started := b.store.starts.Load()
	again, err := handle(context.Background(), message("task-1", `{"n":21}`, 2))
	if repeated := again.Result.(domain.InvocationResult); err != nil || repeated.ActivationID != result.ActivationID || b.store.starts.Load() != started {
		t.Fatalf("second delivery = %+v, %v; it started %d activations", again, err, b.store.starts.Load()-started)
	}
	// The same message for another binding is another invocation.
	other := binding
	other.Name = "audit"
	second, err := b.exec.subscriptionHandler(other)(context.Background(), message("task-1", `{"n":1}`, 1))
	if err != nil || second.Result.(domain.InvocationResult).ActivationID == result.ActivationID {
		t.Fatalf("the message under another binding = %+v, %v", second, err)
	}
}

// A function that fails gives the message a failed answer that carries the
// failure, or, when the retry policy repeats it, returns the message.
func TestAFailingSubscriptionFunctionFailsOrReturnsTheMessage(t *testing.T) {
	b := newBench(t, func(cfg *config.Config) { cfg.CSInvokerPool.Retry.MaxAttempts = 2 })
	b.publish("flaky", counting("ctr:flaky", 1), 1, 1000)
	b.publish("broken", counting("ctr:broken", 99), 1, 1000)
	bind := func(function string) messaging.Handler {
		return b.exec.subscriptionHandler(domain.Subscription{
			Tenant: testTenant, Namespace: "default", Name: function, Topic: "jobs",
			Ref: domain.Ref{Function: function, Alias: "prod"},
		})
	}
	if outcome, err := bind("flaky")(context.Background(), message("m1", `{}`, 1)); err != nil || outcome.RetryAfter <= 0 {
		t.Fatalf("first delivery to a function that fails once = %+v, %v", outcome, err)
	}
	if outcome, err := bind("flaky")(context.Background(), message("m1", `{}`, 2)); err != nil || outcome.Failed || outcome.Result.(domain.InvocationResult).Result.Body != "run 2" {
		t.Fatalf("second delivery = %+v, %v", outcome, err)
	}
	_, _ = bind("broken")(context.Background(), message("m2", `{}`, 1))
	outcome, err := bind("broken")(context.Background(), message("m2", `{}`, 2))
	if result, ok := outcome.Result.(domain.InvocationResult); err != nil || !ok || !outcome.Failed || result.Status != "error" || result.Error == nil {
		t.Fatalf("the answer after the last attempt = %+v, %v", outcome, err)
	}
}

// When its context ends, the subscription runner waits for its consumers to
// return, so that a message in hand is answered before the invoker stops; a
// consumer that outlasts the shutdown grace is not waited for longer.
func TestSubscriptionConsumersAreAwaitedOnShutdown(t *testing.T) {
	run := func(t *testing.T, grace time.Duration, consume func(context.Context) error) (returned <-chan struct{}, stop func()) {
		t.Helper()
		cfg := config.Config{}
		cfg.Server.ShutdownGraceMS = int(grace / time.Millisecond)
		sub := domain.Subscription{
			Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders.created", Enabled: true,
			Ref: domain.Ref{Function: "worker", Alias: "prod"},
		}
		e := &Executor{
			cfg:    cfg,
			store:  &testutil.FakePersistence{ListAllSubscriptionBindingsFn: func(context.Context) ([]domain.Subscription, error) { return []domain.Subscription{sub}, nil }},
			broker: &testutil.FakeMessaging{ConsumeTopicFn: func(ctx context.Context, _, _ string, _ messaging.Handler) error { return consume(ctx) }},
			logger: observability.NewLoggerWithWriter("test", io.Discard),
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.runSubscriptions(ctx)
		}()
		return done, cancel
	}

	t.Run("a consumer that finishes within the grace", func(t *testing.T) {
		started := make(chan struct{})
		var finished atomic.Bool
		returned, stop := run(t, 5*time.Second, func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			// The message in hand takes a moment to be answered.
			time.Sleep(200 * time.Millisecond)
			finished.Store(true)
			return nil
		})
		awaitValue(t, started, 2*time.Second, "the consumer")
		stop()
		awaitValue(t, returned, 5*time.Second, "the runner to return")
		if !finished.Load() {
			t.Fatal("the runner returned while its consumer was still answering a message")
		}
	})

	t.Run("a consumer that outlasts the grace", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		returned, stop := run(t, 100*time.Millisecond, func(context.Context) error {
			close(started)
			<-release
			return nil
		})
		awaitValue(t, started, 2*time.Second, "the consumer")
		stop()
		awaitValue(t, returned, 3*time.Second, "the runner to return after the grace")
	})
}

// A subscription pointed at another function, or given another concurrency,
// has its consumer restarted with the new settings: the messages that come
// after the change reach the new function, through as many consumers as the
// new concurrency says.
func TestAChangedSubscriptionRestartsItsConsumer(t *testing.T) {
	b := newBench(t, func(cfg *config.Config) { cfg.CSControl.Subscriptions.RefreshSeconds = 1 })
	b.publish("before", `export default async function(){ return { statusCode: 200, body: "before" }; }`, 1, 1000)
	b.publish("after", `export default async function(){ return { statusCode: 200, body: "after" }; }`, 1, 1000)
	store := &subscriptionsStore{Provider: b.store}
	b.exec.store = store
	sub := domain.Subscription{
		Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders.created",
		Mode: domain.SubscriptionModeUnordered, MaxConcurrency: 1, Enabled: true,
		Ref: domain.Ref{Function: "before", Alias: "prod"},
	}
	store.set(sub)

	answers := make(chan string, 8)
	var consumers, messages atomic.Int32
	b.broker.ConsumeTopicFn = func(ctx context.Context, _, _ string, handle messaging.Handler) error {
		consumers.Add(1)
		defer consumers.Add(-1)
		// Each consumer takes one message, then waits for the next that
		// never comes. A message that goes back unused, for want of room,
		// is delivered again.
		delivery := message(fmt.Sprintf("m%d", messages.Add(1)), `{}`, 1)
		outcome, err := handle(ctx, delivery)
		for ; err == nil && outcome.Defer > 0; delivery.Deferrals++ {
			time.Sleep(10 * time.Millisecond)
			outcome, err = handle(ctx, delivery)
		}
		result, ok := outcome.Result.(domain.InvocationResult)
		switch {
		case err != nil:
			answers <- "error: " + err.Error()
		case !ok || result.Result == nil:
			answers <- fmt.Sprintf("no answer: %+v", outcome)
		default:
			answers <- result.Result.Body
		}
		<-ctx.Done()
		return nil
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.exec.runSubscriptions(ctx)
	}()
	defer func() {
		stop()
		<-done
	}()

	if got := awaitValue(t, answers, 5*time.Second, "the first message"); got != "before" {
		t.Fatalf("the first message was answered %q, want before", got)
	}
	changed := sub
	changed.Ref.Function, changed.MaxConcurrency = "after", 2
	store.set(changed)
	for i := range 2 {
		if got := awaitValue(t, answers, 5*time.Second, "a message after the change"); got != "after" {
			t.Fatalf("message %d after the change was answered %q, want after", i+1, got)
		}
	}
	for deadline := time.Now().Add(2 * time.Second); consumers.Load() != 2; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d consumers run after the change, want the 2 of the new concurrency", consumers.Load())
		}
	}
}

// The consumer of a subscription's new settings starts only once the
// consumer of the old ones answered the message in hand, so that the two
// never take the topic's messages at once; a subscription whose settings did
// not change keeps its consumer.
func TestARestartedSubscriptionConsumerWaitsForTheOldOne(t *testing.T) {
	var active, most atomic.Int32
	started := make(chan string, 4)
	consumers := newSubscriptionConsumers(func(ctx context.Context, b domain.Subscription) error {
		if n := active.Add(1); n > most.Load() {
			// The consumers start one after the other: most has one writer.
			most.Store(n)
		}
		started <- b.Ref.Function
		<-ctx.Done()
		// The message in hand takes a moment to be answered.
		time.Sleep(100 * time.Millisecond)
		active.Add(-1)
		return nil
	}, observability.NewLoggerWithWriter("test", io.Discard))
	sub := domain.Subscription{
		Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders.created", Enabled: true,
		Ref: domain.Ref{Function: "before", Alias: "prod"},
	}
	consumers.reconcile(context.Background(), []domain.Subscription{sub})
	if got := awaitValue(t, started, 2*time.Second, "the first consumer"); got != "before" {
		t.Fatalf("the first consumer runs %q, want before", got)
	}
	changed := sub
	changed.Ref.Function = "after"
	consumers.reconcile(context.Background(), []domain.Subscription{changed})
	if got := awaitValue(t, started, 2*time.Second, "the consumer of the new settings"); got != "after" {
		t.Fatalf("the restarted consumer runs %q, want after", got)
	}
	if n := most.Load(); n != 1 {
		t.Fatalf("%d consumers of the subscription ran at once, want 1", n)
	}
	consumers.reconcile(context.Background(), []domain.Subscription{changed})
	select {
	case got := <-started:
		t.Fatalf("an unchanged subscription had its consumer started again, running %q", got)
	case <-time.After(150 * time.Millisecond):
	}
	if !consumers.stop(2 * time.Second) {
		t.Fatal("the consumers did not return when stopped")
	}
}
