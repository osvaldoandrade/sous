package invoker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// A traced invocation is a span with a span for each of its stages and for
// each read of the storage it made, and the requests its function makes to
// the gateway carry its trace, from the invoker or from a process of its
// own.
func TestATracedInvocationShowsItsStagesAndCarriesItsTrace(t *testing.T) {
	for _, apart := range []bool{false, true} {
		recorder := tracetest.NewSpanRecorder()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
		tracing := observability.NewTracing(provider)

		seen := make(chan string, 1)
		gateway := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			seen <- r.Header.Get("traceparent")
		}))
		t.Cleanup(gateway.Close)
		manifest := defaultInvokerManifest()
		manifest.Capabilities.HTTP.AllowHosts = []string{"127.0.0.1"}
		manifest.Capabilities.HTTP.TimeoutMS = 1000
		bundleBytes, sha := buildInvokerBundleWithManifest(t, manifest, `export default function(event) {
  cs.http.fetch(event.url)
  return { statusCode: 200 }
}`)
		store := &testutil.FakePersistence{
			ResolveVersionFn: func(context.Context, string, string, string, string, int64) (int64, error) { return 1, nil },
			GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
				return domain.Version{SHA256: sha, Config: domain.VersionConfig{TimeoutMS: 5000, MaxConcurrency: 1}}, nil
			},
			GetBundleFn: func(context.Context, string, string, string, string) ([]byte, error) { return bundleBytes, nil },
		}
		e := newTestInvoker(store, &testutil.FakeMessaging{})
		e.tracing, e.stages = tracing, observability.NewStages(nil, tracing)
		e.reading.Trace = tracing
		e.cfg.CSInvokerPool.ParentActivationHosts = []string{"127.0.0.1"}
		e.runner.SetAllowPrivateIPCheck(false) // the gateway listens on loopback
		if apart {
			pool, err := worker.New(worker.Config{
				Spare: 1, Keep: 1, AllowPrivateHosts: true, ParentActivationHosts: []string{"127.0.0.1"},
				MaxResultBytes: 256 << 10, MaxErrorBytes: 64 << 10, MaxLogBytes: 1 << 20,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			e.workers = pool
		}
		result, err := e.Invoke(t.Context(), domain.InvocationRequest{
			ActivationID: "act-1", RequestID: "req-1", Tenant: "acme", Namespace: "shop",
			Ref:           domain.Ref{Function: "pay", Version: 1},
			Trigger:       domain.Trigger{Type: "http", Source: map[string]any{}},
			DeadlineMS:    time.Now().Add(5 * time.Second).UnixMilli(),
			Event:         map[string]any{"url": gateway.URL},
			NewActivation: true,
		})
		if err != nil || result.Status != "success" {
			t.Fatalf("in a process of its own %v: %+v, %v", apart, result, err)
		}

		spans := map[string]sdktrace.ReadOnlySpan{}
		for _, span := range recorder.Ended() {
			spans[span.Name()] = span
		}
		root, ok := spans["cs.invocation"]
		if !ok {
			t.Fatalf("in a process of its own %v: no span of the invocation among %v", apart, recorder.Ended())
		}
		want := []string{"cs.admission", "cs.resolve", "cs.code", "cs.prepare", "cs.compile", "cs.execute", "cs.record", "cs.read.function", "cs.read.alias", "cs.read.version", "cs.read.bundle"}
		if apart {
			want = append(want, "cs.handover")
		}
		for _, name := range want {
			span, ok := spans[name]
			if !ok || span.SpanContext().TraceID() != root.SpanContext().TraceID() {
				t.Errorf("in a process of its own %v: no span %s in the trace of the invocation", apart, name)
			}
		}
		if got := <-seen; !strings.HasPrefix(got, "00-"+root.SpanContext().TraceID().String()+"-") {
			t.Fatalf("in a process of its own %v: the request to the gateway carried %q, the invocation is in %s", apart, got, root.SpanContext().TraceID())
		}
	}
}
