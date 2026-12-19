package invoker

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

func message(id, body string, delivery int) messaging.Delivery {
	return messaging.Delivery{Envelope: messaging.Envelope{ID: id, Tenant: testTenant, Type: "codeq.task", Body: json.RawMessage(body)}, Number: delivery}
}

// The function bound to a topic is the worker of its messages: the message
// is its event, and what it returns answers the message for whoever queued
// it.
func TestTheFunctionOfASubscriptionAnswersTheMessage(t *testing.T) {
	b := newBench(t, nil)
	b.publish("worker", `export default async function(event, ctx){
  return { statusCode: 200, body: JSON.stringify({ doubled: event.n * 2, trigger: ctx.trigger.type, topic: ctx.trigger.source.topic }) };
}`, 1, 1000)
	binding := api.SubscriptionBinding{Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders.created",
		FunctionRef: api.ScheduleRef{Function: "worker", Alias: "prod"}}
	handle := b.exec.subscriptionHandler(binding)

	outcome, err := handle(context.Background(), message("task-1", `{"n":21}`, 1))
	result, ok := outcome.Result.(api.InvocationResult)
	if err != nil || !ok || outcome.Failed || result.Status != "success" || result.Result.Body != `{"doubled":42,"trigger":"subscription","topic":"orders.created"}` {
		t.Fatalf("the answer of the message = %+v (%+v), %v", outcome, result.Result, err)
	}
	// A message that is not JSON reaches the function as text.
	b.publish("echo", `export default async function(event, ctx){ return { statusCode: 200, body: typeof event + ":" + event }; }`, 1, 1000)
	echo := binding
	echo.Name, echo.FunctionRef.Function = "echo", "echo"
	text, err := b.exec.subscriptionHandler(echo)(context.Background(), message("task-9", `plain text`, 1))
	if err != nil || text.Result.(api.InvocationResult).Result.Body != "string:plain text" {
		t.Fatalf("a message that is not JSON = %+v, %v", text.Result, err)
	}
	// Delivered again, the message is the same invocation and runs nothing.
	started := b.store.starts.Load()
	again, err := handle(context.Background(), message("task-1", `{"n":21}`, 2))
	if repeated := again.Result.(api.InvocationResult); err != nil || repeated.ActivationID != result.ActivationID || b.store.starts.Load() != started {
		t.Fatalf("second delivery = %+v, %v; it started %d activations", again, err, b.store.starts.Load()-started)
	}
	// The same message for another binding is another invocation.
	other := binding
	other.Name = "audit"
	second, err := b.exec.subscriptionHandler(other)(context.Background(), message("task-1", `{"n":1}`, 1))
	if err != nil || second.Result.(api.InvocationResult).ActivationID == result.ActivationID {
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
		return b.exec.subscriptionHandler(api.SubscriptionBinding{Tenant: testTenant, Namespace: "default", Name: function, Topic: "jobs",
			FunctionRef: api.ScheduleRef{Function: function, Alias: "prod"}})
	}
	if outcome, err := bind("flaky")(context.Background(), message("m1", `{}`, 1)); err != nil || outcome.RetryAfter <= 0 {
		t.Fatalf("first delivery to a function that fails once = %+v, %v", outcome, err)
	}
	if outcome, err := bind("flaky")(context.Background(), message("m1", `{}`, 2)); err != nil || outcome.Failed || outcome.Result.(api.InvocationResult).Result.Body != "run 2" {
		t.Fatalf("second delivery = %+v, %v", outcome, err)
	}
	_, _ = bind("broken")(context.Background(), message("m2", `{}`, 1))
	outcome, err := bind("broken")(context.Background(), message("m2", `{}`, 2))
	if result, ok := outcome.Result.(api.InvocationResult); err != nil || !ok || !outcome.Failed || result.Status != "error" || result.Error == nil {
		t.Fatalf("the answer after the last attempt = %+v, %v", outcome, err)
	}
}
