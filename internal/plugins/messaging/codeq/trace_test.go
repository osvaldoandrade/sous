package codeq

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

type traceKey struct{}

// carrying carries the traceparent a context holds under traceKey.
type carrying struct{}

func (carrying) Carry(ctx context.Context) map[string]string {
	if parent, _ := ctx.Value(traceKey{}).(string); parent != "" {
		return map[string]string{"traceparent": parent}
	}
	return nil
}

func (carrying) Continue(ctx context.Context, headers map[string]string) context.Context {
	return context.WithValue(ctx, traceKey{}, headers["traceparent"])
}

const parentTrace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// The messages the platform queues for itself carry the trace context of
// what queued them, and their consumers continue it; the messages of a
// tenant's own queues, which others may read, carry none.
func TestThePlatformQueuesCarryTheTrace(t *testing.T) {
	peer, p := newPeer(t)
	WithTracer(carrying{})(p)
	peer.on(createRoute, answer{202, `{}`})
	ctx := context.WithValue(context.Background(), traceKey{}, parentTrace)
	if err := p.PublishInvocation(ctx, domain.InvocationRequest{RequestID: "req_1", Tenant: "acme"}); err != nil {
		t.Fatal(err)
	}
	if err := p.PublishPlatform(ctx, "cs.x", "acme", "T", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, "orders", "acme", "T", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	created := peer.seen(createRoute)
	if len(created) != 3 {
		t.Fatalf("%d tasks created", len(created))
	}
	for i, want := range []string{parentTrace, parentTrace, ""} {
		var task struct {
			Payload messaging.Envelope `json:"payload"`
		}
		if err := json.Unmarshal([]byte(created[i].body), &task); err != nil {
			t.Fatal(err)
		}
		if got := task.Payload.Trace["traceparent"]; got != want {
			t.Errorf("task %d carries the trace %q, want %q", i, got, want)
		}
	}

	traced := func(id string) answer {
		envelope, _ := json.Marshal(messaging.Envelope{Schema: messaging.EnvelopeSchema, Type: "T", Tenant: "acme", Body: json.RawMessage(`{"request_id":"r"}`), Trace: map[string]string{"traceparent": parentTrace}})
		raw, _ := json.Marshal(map[string]any{"id": id, "payload": string(envelope), "attempts": 1})
		return answer{200, string(raw)}
	}
	for name, consume := range consumers(p) {
		t.Run(name, func(t *testing.T) {
			peer.on(settle("t-1", "result"), answer{200, `{}`})
			var got string
			drain(t, peer, consume, func(ctx context.Context, _ messaging.Delivery) (messaging.Outcome, error) {
				got, _ = ctx.Value(traceKey{}).(string)
				return messaging.Outcome{}, nil
			}, traced("t-1"))
			want := parentTrace
			if name == "a tenant's topic" {
				want = ""
			}
			if got != want {
				t.Fatalf("the consumer continued the trace %q, want %q", got, want)
			}
		})
	}
}
