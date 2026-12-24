package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// A trace a caller began: trace 4bf9..., its span 00f0....
const callerTrace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// recorded returns tracing whose spans the returned recorder keeps.
func recorded(t *testing.T) (*Tracing, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	return NewTracing(provider), recorder
}

func spanNamed(t *testing.T, recorder *tracetest.SpanRecorder, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	for _, span := range recorder.Ended() {
		if span.Name() == name {
			return span
		}
	}
	var names []string
	for _, span := range recorder.Ended() {
		names = append(names, span.Name())
	}
	t.Fatalf("no span %q among %v", name, names)
	return nil
}

// A role continues the trace of its caller in a span of its own, named by
// the route the request matched; without tracing it reads nothing.
func TestARequestContinuesTheTraceOfItsCaller(t *testing.T) {
	tracing, recorder := recorded(t)
	var inside trace.SpanContext
	r := chi.NewRouter()
	r.Use(tracing.Middleware("gateway"))
	r.Get("/v1/web/{tenant}/{fn}", func(w http.ResponseWriter, r *http.Request) {
		inside = trace.SpanContextFromContext(r.Context())
		w.WriteHeader(http.StatusTeapot)
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/web/acme/pay", nil)
	req.Header.Set("traceparent", callerTrace)
	r.ServeHTTP(httptest.NewRecorder(), req)

	span := spanNamed(t, recorder, "GET /v1/web/{tenant}/{fn}")
	if span.SpanKind() != trace.SpanKindServer || span.Parent().SpanID().String() != "00f067aa0ba902b7" || span.SpanContext().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("the span of the request is %v, child of %v", span.SpanContext(), span.Parent())
	}
	if inside.SpanID() != span.SpanContext().SpanID() {
		t.Fatal("the handler does not run in the span of the request")
	}

	var off *Tracing
	plain := chi.NewRouter()
	plain.Use(off.Middleware("gateway"))
	plain.Get("/x", func(_ http.ResponseWriter, r *http.Request) { inside = trace.SpanContextFromContext(r.Context()) })
	req = httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("traceparent", callerTrace)
	plain.ServeHTTP(httptest.NewRecorder(), req)
	if inside.IsValid() {
		t.Fatal("a process that does not trace read the trace context of a request")
	}
}

// The trace context travels in the headers of a request and in those of a
// message, and only where the process traces.
func TestTheTraceContextIsCarriedAndContinued(t *testing.T) {
	tracing, _ := recorded(t)
	ctx, span := tracing.Start(context.Background(), "cs.invocation")
	defer span.End()

	headers := tracing.Carry(ctx)
	if len(headers["traceparent"]) != len(callerTrace) {
		t.Fatalf("carried %v", headers)
	}
	continued := tracing.Continue(context.Background(), headers)
	if got := trace.SpanContextFromContext(continued); got.TraceID() != span.SpanContext().TraceID() || got.SpanID() != span.SpanContext().SpanID() || !got.IsRemote() {
		t.Fatalf("continued %v from %v", got, span.SpanContext())
	}
	header := http.Header{}
	tracing.InjectHTTP(ctx, header)
	if got := trace.SpanContextFromContext(tracing.ExtractHTTP(context.Background(), header)); got.SpanID() != span.SpanContext().SpanID() {
		t.Fatalf("a request carried %v", header)
	}

	var off *Tracing
	if carried := off.Carry(ctx); carried != nil {
		t.Fatalf("a process that does not trace carried %v", carried)
	}
	header = http.Header{}
	off.InjectHTTP(ctx, header)
	if len(header) != 0 || trace.SpanContextFromContext(off.Continue(context.Background(), headers)).IsValid() {
		t.Fatal("a process that does not trace sent or read a trace context")
	}
	if tracing.Carry(context.Background()) != nil {
		t.Fatal("a context without a trace carried one")
	}
}

// A message of a tenant's topic carries the traceparent alone, whatever else
// the trace context holds, and only where the process traces.
func TestATenantsTopicCarriesTheTraceparentAlone(t *testing.T) {
	tracing, _ := recorded(t)
	caller := http.Header{"Traceparent": {callerTrace}, "Tracestate": {"vendor=secret"}}
	ctx, span := tracing.Start(tracing.ExtractHTTP(context.Background(), caller), "cs.invocation")
	defer span.End()
	if tracing.Carry(ctx)["tracestate"] != "vendor=secret" {
		t.Fatal("the trace context of the test has no tracestate to leave out")
	}
	carried := tracing.CarryParent(ctx)
	if len(carried) != 1 || carried["traceparent"] != tracing.Carry(ctx)["traceparent"] {
		t.Fatalf("carried %v", carried)
	}
	var off *Tracing
	if off.CarryParent(ctx) != nil || tracing.CarryParent(context.Background()) != nil {
		t.Fatal("a traceparent was carried without tracing, or without a trace")
	}
}

// LinkTo makes nothing the parent of what comes next, and ignores what is
// not a valid traceparent.
func TestLinkToLeavesTheTraceOfTheContextAlone(t *testing.T) {
	tracing, _ := recorded(t)
	var off *Tracing
	for name, tc := range map[string]struct {
		tracing *Tracing
		headers map[string]string
		linked  bool
	}{
		"a traceparent":         {tracing, map[string]string{"traceparent": callerTrace}, true},
		"with a tracestate":     {tracing, map[string]string{"traceparent": callerTrace, "tracestate": "vendor=secret", "baggage": "a=b"}, true},
		"not a traceparent":     {tracing, map[string]string{"traceparent": "00-nonsense"}, false},
		"a traceparent of zero": {tracing, map[string]string{"traceparent": "00-00000000000000000000000000000000-0000000000000000-01"}, false},
		"a tracestate alone":    {tracing, map[string]string{"tracestate": "vendor=secret"}, false},
		"nothing":               {tracing, nil, false},
		"without tracing":       {off, map[string]string{"traceparent": callerTrace}, false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := tc.tracing.LinkTo(context.Background(), tc.headers)
			if trace.SpanContextFromContext(ctx).IsValid() {
				t.Fatal("the span linked to became the current one")
			}
			linked, _ := ctx.Value(linkKey{}).(trace.SpanContext)
			if linked.IsValid() != tc.linked || linked.TraceState().Len() != 0 {
				t.Fatalf("linked to %v, want a link: %v", linked, tc.linked)
			}
		})
	}
}

// A function's request to the installation's gateway carries the trace of
// its invocation, in place of what the function set; a request to anyone
// else gets nothing from the platform, and keeps what the function set.
func TestTheTraceGoesToTheGatewayAlone(t *testing.T) {
	tracing, _ := recorded(t)
	traced, span := tracing.Start(context.Background(), "cs.invocation")
	defer span.End()
	// The process of a function continues the trace it was handed.
	inFunction := WithParentHosts(WithParent(ContinueTrace(context.Background(), tracing.Carry(traced)), "act-1"), []string{"gateway.example.com"})
	cases := []struct {
		name, url, preset string
		ctx               context.Context
		want              string
	}{
		{name: "to the gateway", ctx: inFunction, url: "https://gateway.example.com/v1/web/t/ns/fn/prod", want: "00-" + span.SpanContext().TraceID().String()},
		{name: "to the gateway, set otherwise before", ctx: inFunction, url: "https://gateway.example.com/x", preset: callerTrace, want: "00-" + span.SpanContext().TraceID().String()},
		{name: "to another host", ctx: inFunction, url: "https://api.example.com/x"},
		{name: "to another host, the function's own", ctx: inFunction, url: "https://api.example.com/x", preset: callerTrace, want: callerTrace[:35]},
		{name: "not traced", ctx: WithParentHosts(WithParent(context.Background(), "act-1"), []string{"gateway.example.com"}), url: "https://gateway.example.com/x"},
	}
	// A redirect from the gateway to another host carries the headers of
	// the request to the gateway: what the platform set there goes no
	// further.
	toGateway := httptest.NewRequest(http.MethodPost, "https://gateway.example.com/x", nil)
	InjectParentHeader(inFunction, toGateway)
	redirected := httptest.NewRequest(http.MethodPost, "https://elsewhere.example.com/y", nil)
	redirected.Header = toGateway.Header.Clone()
	InjectParentHeader(inFunction, redirected)
	if got := redirected.Header.Get("traceparent"); got != "" {
		t.Fatalf("a redirect from the gateway to another host carried traceparent %q", got)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.url, nil)
			if tc.preset != "" {
				req.Header.Set("traceparent", tc.preset)
			}
			InjectParentHeader(tc.ctx, req)
			if tc.want == "" && req.Header.Get("tracestate") != "" {
				t.Fatalf("tracestate = %q", req.Header.Get("tracestate"))
			}
			got := req.Header.Get("traceparent")
			if len(got) > 35 {
				got = got[:35]
			}
			if got != tc.want {
				t.Fatalf("traceparent = %q, want %q", req.Header.Get("traceparent"), tc.want)
			}
		})
	}
}

// An invocation is a span, and each of its stages a span within it: those
// timed here as they happen, and those measured elsewhere where they were.
func TestTheStagesOfAnInvocationAreSpans(t *testing.T) {
	tracing, recorder := recorded(t)
	stages := NewStages(nil, tracing)
	ctx, inv := stages.Begin(context.Background(), domain.InvocationRequest{
		Tenant: "acme", Namespace: "shop", Ref: domain.Ref{Function: "pay", Alias: "prod"}, ActivationID: "act-1", Trigger: domain.Trigger{Type: "http"},
	})
	_, end := inv.Stage(ctx, StageResolve)
	end(nil)
	handCtx, handedOver := inv.Span(ctx, StageHandOver)
	start := time.Now().Add(-time.Second)
	inv.Spent(handCtx, StageCompile, start, time.Millisecond)
	handedOver(nil)
	inv.Outcome("cs-js", "success")
	inv.End(nil)

	root := spanNamed(t, recorder, "cs.invocation")
	for name, parent := range map[string]trace.SpanContext{"cs.resolve": root.SpanContext(), "cs.handover": root.SpanContext()} {
		if got := spanNamed(t, recorder, name).Parent(); got.SpanID() != parent.SpanID() {
			t.Errorf("%s is a child of %v, not of %v", name, got, parent)
		}
	}
	compile := spanNamed(t, recorder, "cs.compile")
	if compile.Parent().SpanID() != spanNamed(t, recorder, "cs.handover").SpanContext().SpanID() ||
		!compile.StartTime().Equal(start) || compile.EndTime().Sub(compile.StartTime()) != time.Millisecond {
		t.Fatalf("the compile span runs from %v to %v under %v", compile.StartTime(), compile.EndTime(), compile.Parent())
	}
	attrs := map[string]string{}
	for _, kv := range root.Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	if attrs["cs.tenant"] != "acme" || attrs["cs.function"] != "pay" || attrs["cs.ref"] != "prod" || attrs["cs.activation_id"] != "act-1" || attrs["cs.runtime"] != "cs-js" || attrs["cs.status"] != "success" {
		t.Fatalf("the span of the invocation says %v", attrs)
	}
}
