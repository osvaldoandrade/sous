package observability

import (
	"context"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// An invocation links to the span its message names, in a trace of its own;
// each attempt does, and an invocation that its function makes in turn does
// not.
func TestAnInvocationLinksToWhatPublishedItsMessage(t *testing.T) {
	tracing, recorder := recorded(t)
	stages := NewStages(nil, tracing)
	message := tracing.LinkTo(context.Background(), map[string]string{"traceparent": callerTrace, "tracestate": "vendor=secret"})
	for range 2 {
		ctx, inv := stages.Begin(message, domain.InvocationRequest{ActivationID: "attempt"})
		_, nested := stages.Begin(ctx, domain.InvocationRequest{ActivationID: "nested"})
		nested.End(nil)
		inv.End(nil)
	}

	attempts := map[string]bool{}
	for _, span := range recorder.Ended() {
		nested := false
		for _, kv := range span.Attributes() {
			nested = nested || string(kv.Key) == "cs.activation_id" && kv.Value.AsString() == "nested"
		}
		if nested {
			if len(span.Links()) != 0 || !span.Parent().IsValid() {
				t.Errorf("the nested invocation has the links %v and the parent %v", span.Links(), span.Parent())
			}
			continue
		}
		traceID := span.SpanContext().TraceID().String()
		attempts[traceID] = true
		if span.Parent().IsValid() || traceID == callerTrace[3:35] {
			t.Errorf("the invocation continues the trace of its message: %v, child of %v", span.SpanContext(), span.Parent())
		}
		links := span.Links()
		if len(links) != 1 {
			t.Fatalf("the invocation has the links %v", links)
		}
		to := links[0].SpanContext
		if to.TraceID().String() != callerTrace[3:35] || to.SpanID().String() != callerTrace[36:52] || to.TraceState().Len() != 0 {
			t.Errorf("the invocation links to %v", to)
		}
		if attrs := links[0].Attributes; len(attrs) != 1 || string(attrs[0].Key) != "cs.link.source" || attrs[0].Value.AsString() != "tenant_topic" {
			t.Errorf("the link says %v", attrs)
		}
	}
	if len(attempts) != 2 {
		t.Errorf("two attempts made %d traces", len(attempts))
	}
}

// A message whose traceparent says that its trace is kept does not have the
// invocation kept: the ratio of the process decides.
func TestAMessageDoesNotDecideWhetherItsInvocationIsKept(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0))))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	tracing := NewTracing(provider)
	message := tracing.LinkTo(context.Background(), map[string]string{"traceparent": callerTrace})
	_, inv := NewStages(nil, tracing).Begin(message, domain.InvocationRequest{})
	inv.End(nil)
	if ended := recorder.Ended(); len(ended) != 0 {
		t.Fatalf("%d spans were kept", len(ended))
	}
}

// The stages of an invocation are timed, each once with all its time,
// whether it was timed here or measured elsewhere; the stages it did not
// reach are not.
func TestTheStagesOfAnInvocationAreTimed(t *testing.T) {
	m := NewMetrics()
	stages := NewStages(m, nil)
	ctx, inv := stages.Begin(context.Background(), domain.InvocationRequest{Tenant: "acme-dev"})
	for range 2 {
		_, end := inv.Stage(ctx, StageAdmission)
		end(nil)
	}
	inv.Add(StageHandOver, 300*time.Microsecond)
	inv.Add(StageCompile, 2*time.Millisecond)
	inv.Add(StageCompile, 2*time.Millisecond)
	inv.End(nil)
	exposition := scrape(t, m)
	wantLines(t, exposition,
		`cs_invocation_stage_seconds_count{stage="admission"} 1`,
		`cs_invocation_stage_seconds_bucket{stage="admission",le="0.00025"} 1`,
		`cs_invocation_stage_seconds_bucket{stage="handover",le="0.00025"} 0`,
		`cs_invocation_stage_seconds_bucket{stage="handover",le="0.0005"} 1`,
		`cs_invocation_stage_seconds_bucket{stage="compile",le="0.003"} 0`,
		`cs_invocation_stage_seconds_bucket{stage="compile",le="0.004"} 1`,
	)
	if strings.Contains(exposition, `stage="execute"`) || strings.Contains(exposition, `stage="record"`) {
		t.Fatalf("stages the invocation did not reach were timed:\n%s", grep(exposition, "cs_invocation_stage_seconds_count"))
	}

	// Without metrics, nothing is timed, and nothing fails.
	_, none := NewStages(nil, nil).Begin(ctx, domain.InvocationRequest{})
	_, end := none.Stage(ctx, StageResolve)
	end(nil)
	none.Add(StageExecute, time.Second)
	none.End(nil)
}
