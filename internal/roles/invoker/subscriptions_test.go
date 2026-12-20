package invoker

import (
	"context"
	"encoding/json"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

func message(id, body string, delivery int) messaging.Delivery {
	return messaging.Delivery{Envelope: messaging.Envelope{ID: id, Tenant: testTenant, Type: "codeq.task", Body: json.RawMessage(body)}, Number: delivery}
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
