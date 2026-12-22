package main

import (
	"testing"

	"go.opentelemetry.io/otel"

	"github.com/osvaldoandrade/sous/internal/config"
)

// A process traces only when server.tracing names an endpoint, and never
// through the global provider of OpenTelemetry: the roles get the one the
// process built.
func TestTheProcessTracesOnlyWhenAskedTo(t *testing.T) {
	tracing, shutdown, err := newTracing(t.Context(), config.Config{}, []string{"invoker"})
	if err != nil || tracing != nil || carryTrace(tracing) != nil {
		t.Fatalf("without an endpoint: %v, %v", tracing, err)
	}
	shutdown()

	cfg := config.Config{}
	cfg.Server.Tracing.Endpoint, cfg.Server.Tracing.Insecure = "127.0.0.1:4317", true
	tracing, shutdown, err = newTracing(t.Context(), cfg, []string{"invoker"})
	if err != nil || tracing == nil || len(carryTrace(tracing)) != 1 {
		t.Fatalf("with an endpoint: %v, %v", tracing, err)
	}
	ctx, span := tracing.Start(t.Context(), "cs.invocation")
	if !span.IsRecording() {
		t.Fatal("the tracing of the process records nothing")
	}
	span.End()
	if _, global := otel.Tracer("anyone").Start(ctx, "elsewhere"); global.IsRecording() {
		t.Fatal("the provider of the process was set as the global one")
	}
	// Nothing listens there: the span is dropped once the time to send it
	// is up, and the process ends.
	shutdown()
}
