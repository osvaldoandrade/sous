package observability

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// tracerName names the tracer of Sous in what its provider exports.
const tracerName = "github.com/osvaldoandrade/sous"

// w3c reads and writes the W3C trace context: the traceparent and
// tracestate headers. It holds no state.
var w3c = propagation.TraceContext{}

// Tracing traces the invocations of a process with OpenTelemetry, and
// carries their W3C trace context (traceparent, tracestate) between the
// processes of the installation: on the requests one sends another, into
// the process of a function, and on the messages the platform queues for
// itself. It never carries it anywhere else, except that an installation set
// up so (server.tracing.tenant_topics) puts the traceparent alone on the
// messages of the tenants' topics (CarryParent), to which the invocations of
// their consumers link (LinkTo).
//
// A nil *Tracing traces nothing and carries nothing: a process that does
// not trace neither reads the trace context of what it receives nor sends
// one. The composition root builds the provider of the spans and shuts it
// down; nothing here sets a global one.
type Tracing struct {
	tracer trace.Tracer
}

// NewTracing traces with a tracer of provider. A nil provider traces
// nothing.
func NewTracing(provider trace.TracerProvider) *Tracing {
	if provider == nil {
		return nil
	}
	return &Tracing{tracer: provider.Tracer(tracerName)}
}

// Start begins a span named name, a child of the span ctx carries. Without
// tracing it returns a span that records nothing.
func (t *Tracing) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if t == nil {
		return ctx, noop.Span{}
	}
	return t.tracer.Start(ctx, name, opts...)
}

// Span begins a span named name, a child of the span ctx carries, for a
// step of work. The returned function ends it with the error the step
// failed with, if any. It is how the use cases mark the reads of the
// storage (invocation.Tracer).
func (t *Tracing) Span(ctx context.Context, name string) (context.Context, func(error)) {
	if t == nil {
		return ctx, func(error) {}
	}
	ctx, span := t.tracer.Start(ctx, name)
	return ctx, func(err error) { endSpan(span, err) }
}

// endSpan ends span, which failed with err when err is not nil.
func endSpan(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// InjectHTTP writes the trace context of ctx into the headers of a request
// to another process of the installation.
func (t *Tracing) InjectHTTP(ctx context.Context, header http.Header) {
	if t != nil {
		w3c.Inject(ctx, propagation.HeaderCarrier(header))
	}
}

// ExtractHTTP returns ctx continuing the trace whose context the headers of
// a request carry, if they carry one.
func (t *Tracing) ExtractHTTP(ctx context.Context, header http.Header) context.Context {
	if t == nil {
		return ctx
	}
	return w3c.Extract(ctx, propagation.HeaderCarrier(header))
}

// Carry returns the trace context of ctx as the headers that carry it, for
// a message the platform queues for itself or the process of a function;
// nil when ctx carries none.
func (t *Tracing) Carry(ctx context.Context) map[string]string {
	if t == nil {
		return nil
	}
	carrier := propagation.MapCarrier{}
	w3c.Inject(ctx, carrier)
	if len(carrier) == 0 {
		return nil
	}
	return carrier
}

// Continue returns ctx continuing the trace whose context headers carry, as
// Carry wrote them.
func (t *Tracing) Continue(ctx context.Context, headers map[string]string) context.Context {
	if t == nil {
		return ctx
	}
	return ContinueTrace(ctx, headers)
}

// ContinueTrace is Continue for a process that does not trace itself: the
// process of a function, which carries the trace context of its invocation
// on to the requests the function makes to the installation's gateway (see
// InjectParentHeader). The invoker sends it only when it traces.
func ContinueTrace(ctx context.Context, headers map[string]string) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	return w3c.Extract(ctx, propagation.MapCarrier(headers))
}

// CarryParent returns the traceparent of ctx alone, without its tracestate,
// for a message of a tenant's topic, which others may read; nil when ctx
// carries no trace context.
func (t *Tracing) CarryParent(ctx context.Context) map[string]string {
	parent := t.Carry(ctx)["traceparent"]
	if parent == "" {
		return nil
	}
	return map[string]string{"traceparent": parent}
}

type linkKey struct{}

// LinkTo returns ctx with the span that the traceparent of headers names as
// one the next invocation links to (Stages.Begin). Any producer of a
// tenant's topic can write what it likes there, so the span does not become
// the parent of the invocation: the trace of the invocation and whether it
// is kept do not depend on it. Everything else in headers, tracestate
// included, is ignored, and so is a traceparent that is not valid.
func (t *Tracing) LinkTo(ctx context.Context, headers map[string]string) context.Context {
	if t == nil {
		return ctx
	}
	parent := propagation.MapCarrier{"traceparent": headers["traceparent"]}
	linked := trace.SpanContextFromContext(w3c.Extract(context.Background(), parent))
	if !linked.IsValid() {
		return ctx
	}
	return context.WithValue(ctx, linkKey{}, linked)
}

// takeLink returns the options that link a span to the one LinkTo left in
// ctx, and ctx without it, so that what the span's work begins in turn does
// not link to it too.
func takeLink(ctx context.Context) (context.Context, []trace.SpanStartOption) {
	linked, _ := ctx.Value(linkKey{}).(trace.SpanContext)
	if !linked.IsValid() {
		return ctx, nil
	}
	link := trace.Link{SpanContext: linked, Attributes: []attribute.KeyValue{attribute.String("cs.link.source", "tenant_topic")}}
	return context.WithValue(ctx, linkKey{}, trace.SpanContext{}), []trace.SpanStartOption{trace.WithLinks(link)}
}

// injectTrace writes the trace context of ctx into header, when ctx carries
// one, in place of what was there.
func injectTrace(ctx context.Context, header http.Header) {
	if trace.SpanContextFromContext(ctx).IsValid() {
		w3c.Inject(ctx, propagation.HeaderCarrier(header))
	}
}

// dropTrace removes from header the trace context of ctx, which the platform
// set for the gateway and a redirect carried on; a trace context the
// function set itself stays.
func dropTrace(ctx context.Context, header http.Header) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return
	}
	ours := propagation.HeaderCarrier{}
	w3c.Inject(ctx, ours)
	if header.Get("traceparent") == ours.Get("traceparent") {
		header.Del("traceparent")
		header.Del("tracestate")
	}
}

// Middleware traces the requests a role serves: it continues the trace of
// the caller, when the request carries one, in a span of the server named
// by the method and the route the request matched, not by its path. Without
// tracing it changes nothing.
func (t *Tracing) Middleware(service string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if t == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := t.ExtractHTTP(r.Context(), r.Header)
			ctx, span := t.tracer.Start(ctx, r.Method, trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(attribute.String("cs.service", service), attribute.String("http.request.method", r.Method)))
			recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			// The router fills in the route as it matches the request.
			routing := chi.RouteContext(r.Context())
			defer func() {
				route := routeOf(r, routing)
				span.SetName(r.Method + " " + route)
				span.SetAttributes(attribute.String("http.route", route), attribute.Int("http.response.status_code", recorder.status))
				if recorder.status >= http.StatusInternalServerError {
					span.SetStatus(codes.Error, http.StatusText(recorder.status))
				}
				span.End()
			}()
			next.ServeHTTP(recorder, r.WithContext(ctx))
		})
	}
}

// routeOf names the route a request matched: the pattern of a chi router,
// or of a ServeMux, or "unmatched".
func routeOf(r *http.Request, routing *chi.Context) string {
	switch {
	case routing != nil && routing.RoutePattern() != "":
		return routing.RoutePattern()
	case routing == nil && r.Pattern != "":
		return r.Pattern
	}
	return "unmatched"
}
