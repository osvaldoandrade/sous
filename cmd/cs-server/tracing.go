package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/observability/otlp"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging/codeq"
	"github.com/osvaldoandrade/sous/internal/version"
)

// carryTrace has the messages of the installation's queues carry the trace
// context of what queued them, when the process traces.
func carryTrace(tracing *observability.Tracing) []codeq.Option {
	if tracing == nil {
		return nil
	}
	return []codeq.Option{codeq.WithTracer(tracing)}
}

// linkTenantTopics has the messages of the tenants' topics carry the
// traceparent of what published them, and the invocations of their consumers
// link to it, when the process traces and server.tracing.tenant_topics asks
// for it.
func linkTenantTopics(tracing *observability.Tracing, settings config.TracingSettings) []codeq.Option {
	if tracing == nil || !settings.TenantTopics {
		return nil
	}
	return []codeq.Option{codeq.WithTenantTracer(tracing)}
}

// tracingShutdownTimeout bounds the export of the spans the process still
// holds as it ends.
const tracingShutdownTimeout = 5 * time.Second

// newTracing builds the tracing of the process as server.tracing says: none
// without an endpoint. shutdown sends the spans the process holds, as it
// ends. No provider is set as the global one: the roles get this one.
func newTracing(ctx context.Context, cfg config.Config, roles []string) (tracing *observability.Tracing, shutdown func(), err error) {
	settings := cfg.Tracing()
	if !settings.Enabled() {
		return nil, func() {}, nil
	}
	provider, err := otlp.NewProvider(ctx, otlp.Options{
		Endpoint: settings.Endpoint, Insecure: settings.Insecure, SampleRatio: settings.SampleRatio,
		Resource: []attribute.KeyValue{
			attribute.String("service.name", "cs-server"),
			attribute.String("service.version", version.Get().Version),
			attribute.String("deployment.environment.name", cfg.Environment),
			attribute.String("cs.cluster", cfg.ClusterName),
			attribute.StringSlice("cs.roles", roles),
		},
	})
	if err != nil {
		return nil, nil, fmt.Errorf("server.tracing: %w", err)
	}
	return observability.NewTracing(provider), func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tracingShutdownTimeout)
		defer cancel()
		if err := provider.Shutdown(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "cs-server: sending the last spans: %v\n", err)
		}
	}, nil
}
