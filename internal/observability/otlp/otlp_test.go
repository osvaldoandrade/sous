package otlp

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
)

// receiver is an OTLP/gRPC receiver that keeps the spans it is sent.
type receiver struct {
	collector.UnimplementedTraceServiceServer
	mu    sync.Mutex
	spans []*tracepb.ResourceSpans
}

func (r *receiver) Export(_ context.Context, req *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spans = append(r.spans, req.GetResourceSpans()...)
	return &collector.ExportTraceServiceResponse{}, nil
}

func (r *receiver) received() []*tracepb.ResourceSpans {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*tracepb.ResourceSpans(nil), r.spans...)
}

// The provider exports the spans of the process over OTLP/gRPC, named for
// the process, and samples what its ratio says of the traces that begin in
// it.
func TestTheProviderExportsTheSpansOfTheProcess(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	rcv := &receiver{}
	collector.RegisterTraceServiceServer(server, rcv)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	for _, tc := range []struct {
		ratio float64
		want  int
	}{{1, 1}, {0, 0}} {
		before := len(rcv.received())
		provider, err := NewProvider(t.Context(), Options{
			Endpoint: listener.Addr().String(), Insecure: true, SampleRatio: tc.ratio,
			Resource: []attribute.KeyValue{attribute.String("service.name", "cs-server")},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, span := provider.Tracer("test").Start(t.Context(), "cs.invocation")
		span.End()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		if err := provider.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		got := rcv.received()[before:]
		if len(got) != tc.want {
			t.Fatalf("with a ratio of %v the receiver got %d batches, want %d", tc.ratio, len(got), tc.want)
		}
		if tc.want == 0 {
			continue
		}
		name := ""
		for _, attr := range got[0].GetResource().GetAttributes() {
			if attr.GetKey() == "service.name" {
				name = attr.GetValue().GetStringValue()
			}
		}
		spans := got[0].GetScopeSpans()
		if name != "cs-server" || len(spans) != 1 || len(spans[0].GetSpans()) != 1 || spans[0].GetSpans()[0].GetName() != "cs.invocation" {
			t.Fatalf("the receiver got %v", got)
		}
	}
}
