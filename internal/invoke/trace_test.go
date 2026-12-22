package invoke

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
)

// An invoker in another process continues the trace of the process that
// sent it the invocation.
func TestARemoteInvocationContinuesTheTrace(t *testing.T) {
	provider := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	tracing := observability.NewTracing(provider)
	var inside trace.SpanContext
	mux := http.NewServeMux()
	mux.Handle(Path, tracing.Middleware("invoker")(Handler(Func(func(ctx context.Context, _ domain.InvocationRequest) (domain.InvocationResult, error) {
		inside = trace.SpanContextFromContext(ctx)
		return domain.InvocationResult{Status: "success"}, nil
	}), onlyTheInstallation)))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	remote := &Remote{URL: server.URL, Client: server.Client(), Token: func(context.Context) (string, error) { return installationToken, nil }, Tracing: tracing}

	ctx, span := tracing.Start(t.Context(), "GET /v1/web/{tenant}/{namespace}/{function}/{ref}")
	defer span.End()
	if _, err := remote.Invoke(ctx, request()); err != nil {
		t.Fatal(err)
	}
	if !inside.IsValid() || inside.TraceID() != span.SpanContext().TraceID() || inside.SpanID() == span.SpanContext().SpanID() {
		t.Fatalf("the invoker ran in %v, the caller in %v", inside, span.SpanContext())
	}
}
