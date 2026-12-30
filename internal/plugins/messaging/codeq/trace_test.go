package codeq

import (
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/codeq/pkg/producerclient"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
)

// traced records what the provider asks of a tracer. Carry and CarryParent
// answer with what a publisher's trace would give them.
type traced struct {
	continued, linked chan map[string]string
}

type tracedKey struct{}

func (traced) Carry(context.Context) map[string]string {
	return map[string]string{"traceparent": "00-trace-span-01", "tracestate": "vendor=secret"}
}

func (traced) CarryParent(context.Context) map[string]string {
	return map[string]string{"traceparent": "00-trace-span-01"}
}

func (t traced) Continue(ctx context.Context, headers map[string]string) context.Context {
	t.continued <- headers
	return context.WithValue(ctx, tracedKey{}, "continued")
}

func (t traced) LinkTo(ctx context.Context, headers map[string]string) context.Context {
	t.linked <- headers
	return context.WithValue(ctx, tracedKey{}, "linked")
}

// The messages of the installation's queues carry the trace context of what
// queued them, and their consumers continue it. Those of a tenant's topic
// carry the traceparent alone, where the installation asks for it, and their
// consumers link to it: any producer of the topic can write it. A message
// without the envelope of Sous links to nothing, and without tracers nothing
// is carried.
func TestTheTraceTravelsInTheEnvelope(t *testing.T) {
	platformTenant, acme := tenantOf(t, "platform"), tenantOf(t, "acme")
	tracer := traced{continued: make(chan map[string]string, 4), linked: make(chan map[string]string, 4)}
	p := newProvider(t, platformTenant, []string{acme})
	WithTracer(tracer)(p)
	WithTenantTracer(tracer)(p)
	producer, _ := operator(t, acme)
	ctx := within(t, 30*time.Second)
	if err := p.PublishPlatform(ctx, "cs.traced", acme, "T", 1); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, "orders", acme, "T", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := producer.Produce(ctx, producerclient.CreateRequest{Command: "orders", Payload: []byte(`{"foreign":true}`)}); err != nil {
		t.Fatal(err)
	}

	type handled struct {
		d   messaging.Delivery
		how any
	}
	got := make(chan handled, 4)
	handler := func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		got <- handled{d, ctx.Value(tracedKey{})}
		return messaging.Outcome{}, nil
	}
	consuming(t, func(ctx context.Context) error { return p.ConsumePlatform(ctx, "cs.traced", 1, handler) })
	if h := await(t, got, "message of the platform"); h.how != "continued" || h.d.Trace["tracestate"] != "vendor=secret" {
		t.Fatalf("the message of the platform = %+v, handled as %v", h.d, h.how)
	}
	if headers := await(t, tracer.continued, "trace to continue"); headers["traceparent"] != "00-trace-span-01" {
		t.Fatalf("continued %v", headers)
	}

	consuming(t, func(ctx context.Context) error { return p.ConsumeTopic(ctx, acme, "orders", 1, handler) })
	how := map[string]any{}
	for range 2 {
		h := await(t, got, "message of the tenant")
		how[h.d.Type] = h.how
		if h.d.Type == "T" && (len(h.d.Trace) != 1 || h.d.Trace["traceparent"] != "00-trace-span-01") {
			t.Fatalf("the message of the tenant carries %v, want the traceparent alone", h.d.Trace)
		}
	}
	if how["T"] != "linked" || how[foreignTaskType] != nil {
		t.Fatalf("the messages of the tenant were handled as %v", how)
	}
	if headers := await(t, tracer.linked, "trace to link to"); len(headers) != 1 {
		t.Fatalf("linked to %v", headers)
	}

	// Without tracers the envelopes carry nothing, and nothing is read.
	plain := newProvider(t, platformTenant, nil)
	if err := plain.PublishPlatform(ctx, "cs.plain", acme, "T", 1); err != nil {
		t.Fatal(err)
	}
	consuming(t, func(ctx context.Context) error { return plain.ConsumePlatform(ctx, "cs.plain", 1, handler) })
	if h := await(t, got, "message without a trace"); h.how != nil || len(h.d.Trace) != 0 {
		t.Fatalf("without tracers = %+v, handled as %v", h.d, h.how)
	}
}
