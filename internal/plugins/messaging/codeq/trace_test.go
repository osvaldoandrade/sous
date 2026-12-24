package codeq

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// Where the installation asks for it, the messages of a tenant's topic carry
// the traceparent of what published them, and nothing else of its trace
// context, and the invocations of their consumers link to it in traces of
// their own. The queues of the platform work as they do without it, and a
// message without the envelope of Sous links to nothing.
func TestATenantsTopicLinksWhatItsMessagesRunToWhatPublishedThem(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	tracing := observability.NewTracing(provider)
	stages := observability.NewStages(nil, tracing)
	peer, p := newPeer(t)
	WithTracer(tracing)(p)
	WithTenantTracer(tracing)(p)

	peer.on(createRoute, answer{202, `{}`})
	caller := http.Header{"Traceparent": {parentTrace}, "Tracestate": {"vendor=secret"}}
	publisher, publishing := tracing.Start(tracing.ExtractHTTP(context.Background(), caller), "publisher")
	if err := p.Publish(publisher, "orders", "acme", "T", map[string]any{"n": 1}); err != nil {
		t.Fatal(err)
	}
	if err := p.PublishPlatform(publisher, "cs.x", "acme", "T", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	publishing.End()
	var sent [2]struct {
		Payload messaging.Envelope `json:"payload"`
	}
	for i, created := range peer.seen(createRoute) {
		if err := json.Unmarshal([]byte(created.body), &sent[i]); err != nil {
			t.Fatal(err)
		}
	}
	traceparent := tracing.Carry(publisher)["traceparent"]
	if got := sent[0].Payload.Trace; len(got) != 1 || got["traceparent"] != traceparent {
		t.Fatalf("the message of the tenant carries %v, want the traceparent %s alone", got, traceparent)
	}
	if got := sent[1].Payload.Trace; got["traceparent"] != traceparent || got["tracestate"] != "vendor=secret" {
		t.Fatalf("the message of the platform carries %v", got)
	}

	envelope, _ := json.Marshal(sent[0].Payload)
	for name, tc := range map[string]struct {
		consumer, payload string
		links             int
		continues         bool
	}{
		"a tenant's topic":    {"a tenant's topic", string(envelope), 1, false},
		"a foreign message":   {"a tenant's topic", `{"trace":{"traceparent":"` + parentTrace + `"}}`, 0, false},
		"a platform's topic":  {"a platform topic", string(envelope), 0, true},
		"a forged tracestate": {"a tenant's topic", `{"schema":"` + messaging.EnvelopeSchema + `","body":1,"trace":{"traceparent":"` + traceparent + `","tracestate":"a=b","baggage":"c=d"}}`, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			before := len(recorder.Ended())
			peer.on(settle("t-1", "result"), answer{200, `{}`})
			raw, _ := json.Marshal(map[string]any{"id": "t-1", "payload": tc.payload, "attempts": 1})
			drain(t, peer, consumers(p)[tc.consumer], func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				_, inv := stages.Begin(ctx, domain.InvocationRequest{ActivationID: d.ID})
				inv.End(nil)
				return messaging.Outcome{}, nil
			}, answer{200, string(raw)})
			ended := recorder.Ended()[before:]
			if len(ended) != 1 {
				t.Fatalf("%d spans ended", len(ended))
			}
			span := ended[0]
			if got := span.Parent().SpanID() == publishing.SpanContext().SpanID(); got != tc.continues || span.Parent().IsValid() != tc.continues {
				t.Errorf("the invocation is a child of %v, want one of the publisher: %v", span.Parent(), tc.continues)
			}
			if len(span.Links()) != tc.links {
				t.Fatalf("the invocation has the links %v, want %d", span.Links(), tc.links)
			}
			for _, link := range span.Links() {
				if link.SpanContext.SpanID() != publishing.SpanContext().SpanID() || link.SpanContext.TraceState().Len() != 0 {
					t.Errorf("the invocation links to %v", link.SpanContext)
				}
			}
		})
	}
}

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
