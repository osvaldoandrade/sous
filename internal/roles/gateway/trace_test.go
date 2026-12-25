package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

// A web call that carries the trace of its caller is a span of that trace,
// named by its route, and the invocation runs within it.
func TestAWebCallContinuesTheTraceOfItsCaller(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	cfg := cefastest.Start(t).Config()
	store := openStorage(t, cfg)
	code := []byte("code")
	if err := store.CreateFunction(t.Context(), domain.Function{Tenant: "acme", Namespace: "shop", Name: "pay"}); err != nil {
		t.Fatal(err)
	}
	if err := store.PublishVersion(t.Context(), persistence.Publication{
		Tenant: "acme", Namespace: "shop", Function: "pay", DraftID: "d", Alias: "prod", Bundle: code,
		Version: domain.Version{Version: 1, SHA256: sha(code), Config: domain.VersionConfig{TimeoutMS: 2000, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}},
	}); err != nil {
		t.Fatal(err)
	}
	var inside trace.SpanContext
	invoker := func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		inside = trace.SpanContextFromContext(ctx)
		return domain.InvocationResult{ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success", Result: &domain.FunctionResponse{StatusCode: 200}}, nil
	}
	s := &server{cfg: cfg, store: store, broker: &testutil.FakeMessaging{}, invoker: invokerFunc(invoker), idemStore: store.Idempotency(), tracing: observability.NewTracing(provider)}
	server := httptest.NewServer(s.router(caller{}))
	t.Cleanup(server.Close)

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/v1/web/acme/shop/pay/prod", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer acme/ana/cs:function:invoke:http+payer")
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var span sdktrace.ReadOnlySpan
	for _, ended := range recorder.Ended() {
		if ended.SpanKind() == trace.SpanKindServer {
			span = ended
		}
	}
	if span == nil || span.Name() != "POST /v1/web/{tenant}/{namespace}/{function}/{ref}" || span.Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Fatalf("the spans are %v", recorder.Ended())
	}
	if inside.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || !inside.IsValid() {
		t.Fatalf("the invocation ran in %v", inside)
	}
}

// invokerFunc adapts a function to the invoker of the gateway.
type invokerFunc func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error)

func (f invokerFunc) Invoke(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
	return f(ctx, req)
}
