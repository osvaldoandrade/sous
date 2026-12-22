package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The invoker role records through a recorder that writes the activations of
// functions with durability async after their callers were answered; as the
// process ends, what it holds is written before the storage is closed.
func TestTheActivationsHeldAreWrittenAsTheProcessEnds(t *testing.T) {
	var mu sync.Mutex
	written := map[string]bool{}
	store := &testutil.FakePersistence{RecordActivationsFn: func(_ context.Context, recs []domain.FinishedActivation) error {
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		for _, r := range recs {
			written[r.Activation.ActivationID] = true
		}
		return nil
	}}
	recorder := newRecorder(roles.Deps{Config: config.Config{}, Store: store, Metrics: observability.NewMetrics()})
	for _, id := range []string{"a1", "a2", "a3"} {
		rec := invocation.Record{Activation: domain.Activation{ActivationID: id}, TTL: time.Hour, Deferred: true}
		if err := recorder.Finish(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
	}
	drainOnExit(context.Background(), recorder, time.Second)
	mu.Lock()
	defer mu.Unlock()
	if len(written) != 3 {
		t.Fatalf("written when the process ended: %v", written)
	}
}
