// Package otlp builds the provider of the spans of a process, which exports
// them over OTLP/gRPC to a receiver such as the OpenTelemetry Collector. The
// composition root builds one when server.tracing names an endpoint, hands
// it to observability.NewTracing, and shuts it down as the process ends; no
// provider is ever set as the global one.
package otlp

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Options say where the spans go and which are kept.
type Options struct {
	// Endpoint is the host:port of the OTLP/gRPC receiver.
	Endpoint string
	// Insecure sends the spans without TLS.
	Insecure bool
	// SampleRatio is the share of the traces that begin in the process that
	// are kept, from 0 to 1. A trace that began with a caller is kept when
	// the caller kept it.
	SampleRatio float64
	// Resource names the process in what it exports: service.name and the
	// like.
	Resource []attribute.KeyValue
}

// NewProvider returns a provider that exports the spans it keeps in batches,
// in the background. It connects to the receiver when it first exports, so
// that a receiver that is down does not keep the process from starting; the
// spans that cannot be sent are dropped. The caller shuts it down, which
// sends what it holds.
func NewProvider(ctx context.Context, opts Options) (*sdktrace.TracerProvider, error) {
	client := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(opts.Endpoint)}
	if opts.Insecure {
		client = append(client, otlptracegrpc.WithInsecure())
	}
	exporter, err := otlptracegrpc.New(ctx, client...)
	if err != nil {
		return nil, fmt.Errorf("the OTLP exporter of %s: %w", opts.Endpoint, err)
	}
	return sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(opts.SampleRatio))),
		sdktrace.WithResource(resource.NewSchemaless(opts.Resource...)),
	), nil
}
