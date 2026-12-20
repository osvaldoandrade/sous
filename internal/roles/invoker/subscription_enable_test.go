package invoker

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// A disabled subscription has its consumer stopped, and no consumer while it
// stays disabled, whatever else changes in it; enabled again, it gets a
// consumer again. This is what :disable and :enable of the control plane
// come to at the invoker's next refresh.
func TestADisabledSubscriptionStopsAndAnEnabledOneStartsAgain(t *testing.T) {
	started, stopped := make(chan string, 4), make(chan string, 4)
	consumers := newSubscriptionConsumers(func(ctx context.Context, b domain.Subscription) error {
		started <- b.Ref.Function
		<-ctx.Done()
		stopped <- b.Ref.Function
		return nil
	}, observability.NewLoggerWithWriter("test", io.Discard))
	sub := domain.Subscription{
		Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders.created", Enabled: true,
		Ref: domain.Ref{Function: "first", Alias: "prod"},
	}
	quiet := func(ch <-chan string, what string) {
		t.Helper()
		select {
		case got := <-ch:
			t.Fatalf("%s, running %q", what, got)
		case <-time.After(150 * time.Millisecond):
		}
	}

	consumers.reconcile(context.Background(), []domain.Subscription{sub})
	if got := awaitValue(t, started, 2*time.Second, "the consumer of the enabled subscription"); got != "first" {
		t.Fatalf("the consumer runs %q, want first", got)
	}
	disabled := sub
	disabled.Enabled = false
	consumers.reconcile(context.Background(), []domain.Subscription{disabled})
	if got := awaitValue(t, stopped, 2*time.Second, "the consumer of the disabled subscription to stop"); got != "first" {
		t.Fatalf("the stopped consumer ran %q, want first", got)
	}
	// Disabled and pointed at another function, it still has no consumer.
	moved := disabled
	moved.Ref.Function = "second"
	consumers.reconcile(context.Background(), []domain.Subscription{moved})
	consumers.reconcile(context.Background(), []domain.Subscription{moved})
	quiet(started, "a disabled subscription got a consumer")

	enabled := moved
	enabled.Enabled = true
	consumers.reconcile(context.Background(), []domain.Subscription{enabled})
	if got := awaitValue(t, started, 2*time.Second, "the consumer of the subscription enabled again"); got != "second" {
		t.Fatalf("the consumer after :enable runs %q, want second", got)
	}
	consumers.reconcile(context.Background(), []domain.Subscription{enabled})
	quiet(started, "an enabled subscription that did not change got a second consumer")
	if !consumers.stop(2 * time.Second) {
		t.Fatal("the consumers did not return when stopped")
	}
}
