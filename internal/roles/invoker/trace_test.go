package invoker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/worker"
)

// What a function publishes to a topic of its tenant leaves with the trace
// of its invocation at hand, and each attempt of the subscription that
// handles the message links to it from a trace of its own, without telling
// the function. The queue is played here as its driver plays it with
// server.tracing.tenant_topics (codeq.WithTenantTracer).
func TestASubscriptionLinksToTheInvocationThatPublished(t *testing.T) {
	twice := func(cfg *config.Config) { cfg.CSInvokerPool.Retry.MaxAttempts = 2 }
	callsInBothModes(t, twice, func(t *testing.T, b *bench) {
		recorder := tracetest.NewSpanRecorder()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
		tracing := observability.NewTracing(provider)
		b.exec.tracing, b.exec.stages = tracing, observability.NewStages(nil, tracing)

		type published struct {
			trace map[string]string
			body  []byte
		}
		sent := make(chan published, 1)
		b.broker.PublishFn = func(ctx context.Context, _, _, _ string, body any) error {
			raw, err := json.Marshal(body)
			sent <- published{trace: tracing.CarryParent(ctx), body: raw}
			return err
		}
		b.publish("producer", `export default async function(){
  cs.codeq.publish("jobs.new", { n: 21 });
  return { statusCode: 200, body: "sent" };
}`, 1, 5000)
		b.publish("consumer", `export default async function(event, ctx){
  const runs = (cs.kv.get("ctr:consumer") || 0) + 1;
  cs.kv.set("ctr:consumer", runs);
  if (runs === 1) throw new Error("the first run fails");
  return { statusCode: 200, body: JSON.stringify({ event: event, trigger: ctx.trigger }) };
}`, 1, 5000)

		if result, err := b.exec.Invoke(t.Context(), waiting("producer", 5*time.Second)); err != nil || result.Status != "success" {
			t.Fatalf("the producer: %+v, %v", result, err)
		}
		msg := awaitValue(t, sent, 5*time.Second, "the message of the producer")
		handle := b.exec.subscriptionHandler(domain.Subscription{
			Tenant: testTenant, Namespace: "default", Name: "jobs", Topic: "jobs.new",
			Ref: domain.Ref{Function: "consumer", Alias: "prod"},
		})
		if outcome, err := handle(tracing.LinkTo(t.Context(), msg.trace), message("m1", string(msg.body), 1)); err != nil || outcome.RetryAfter <= 0 {
			t.Fatalf("the first delivery = %+v, %v", outcome, err)
		}
		outcome, err := handle(tracing.LinkTo(t.Context(), msg.trace), message("m1", string(msg.body), 2))
		result, ok := outcome.Result.(domain.InvocationResult)
		if err != nil || !ok || outcome.Failed || result.Result == nil {
			t.Fatalf("the second delivery = %+v, %v", outcome, err)
		}
		if body := result.Result.Body; !strings.Contains(body, `"event":{"n":21}`) || strings.Contains(body, "trace") {
			t.Errorf("the function of the subscription got %s", body)
		}

		// The invocations, by function, and the trace of every span.
		invocations := map[string][]sdktrace.ReadOnlySpan{}
		traceOf := map[string]string{}
		for _, span := range recorder.Ended() {
			traceOf[span.SpanContext().SpanID().String()] = span.SpanContext().TraceID().String()
			if span.Name() != "cs.invocation" {
				continue
			}
			for _, kv := range span.Attributes() {
				if string(kv.Key) == "cs.function" {
					invocations[kv.Value.AsString()] = append(invocations[kv.Value.AsString()], span)
				}
			}
		}
		if len(invocations["producer"]) != 1 {
			t.Fatalf("the producer has %d invocations", len(invocations["producer"]))
		}
		producer := invocations["producer"][0].SpanContext().TraceID().String()
		traces := map[string]bool{producer: true}
		linked := 0
		for _, span := range invocations["consumer"] {
			traces[span.SpanContext().TraceID().String()] = true
			if span.Parent().IsValid() {
				t.Errorf("an attempt is a child of %v", span.Parent())
			}
			if len(span.Links()) != 1 {
				t.Errorf("an attempt has the links %v", span.Links())
				continue
			}
			to := span.Links()[0].SpanContext
			if to.TraceID().String() != producer || traceOf[to.SpanID().String()] != producer {
				t.Errorf("an attempt links to %v, the producer is in %s", to, producer)
			}
			linked++
		}
		// The second delivery finds the record of the first attempt before
		// it runs the second one, which may be an invocation as well.
		if linked < 2 || len(traces) != 1+len(invocations["consumer"]) {
			t.Errorf("%d linked attempts in the traces %v", linked, traces)
		}
	})
}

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
