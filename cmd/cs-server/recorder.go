package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation/deferred"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/roles"
)

// What the recorder of the invoker role reports through.
var (
	_ deferred.Metrics = (*observability.Metrics)(nil)
	_ deferred.Logger  = (*observability.Logger)(nil)
)

// drainTimeout bounds the writes of the activations the recorder holds when
// the process ends, after its roles stopped. Its queue holds about a tenth of
// a second of writes, so the bound is for a storage that does not answer: the
// Helm chart's terminationGracePeriodSeconds, 40, stays above the 30 s of
// its server.shutdown_grace_ms and this.
const drainTimeout = 5 * time.Second

// newRecorder builds the recorder of the activations of the invoker role. It
// writes the activations of functions with durability async after their
// callers were answered, many in one write, and every other activation
// before the answer.
func newRecorder(deps roles.Deps) *deferred.Recorder {
	return deferred.New(deps.Store, deferred.Options{Metrics: deps.Metrics, Logger: observability.NewLogger("cs-invoker")})
}

// drainOnExit writes what the recorder holds as the process ends, for up to
// grace (drainTimeout), before the storage is closed. What it could not write
// in time is logged and counted by the recorder, and reported here.
func drainOnExit(ctx context.Context, recorder *deferred.Recorder, grace time.Duration) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), grace)
	defer cancel()
	if err := recorder.Close(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "cs-server: writing the activations held: %v\n", err)
	}
}
