package invoker

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// keptRecords writes what the executor records as the durable recorder does,
// and keeps the records it was given.
type keptRecords struct {
	invocation.DurableRecorder
	mu      sync.Mutex
	records []invocation.Record
}

func (k *keptRecords) Finish(ctx context.Context, rec invocation.Record) error {
	k.mu.Lock()
	k.records = append(k.records, rec)
	k.mu.Unlock()
	return k.DurableRecorder.Finish(ctx, rec)
}

func (k *keptRecords) take() []invocation.Record {
	k.mu.Lock()
	defer k.mu.Unlock()
	taken := k.records
	k.records = nil
	return taken
}

// The executor tells its recorder which records may be written after the
// caller is answered: those of the calls whose caller waits, and that nothing
// asks for again, of a function whose durability is async. Calls with an
// Idempotency-Key, Cadence activities and queued work are recorded before
// the answer whatever the function says.
func TestTheExecutorSaysWhichRecordsMayBeWrittenLater(t *testing.T) {
	b := newBench(t, nil)
	kept := &keptRecords{DurableRecorder: invocation.NewDurableRecorder(b.store)}
	b.exec.recorder = kept
	b.publishFor(testTenant, "later", counting("ctr:later", 0), domain.VersionConfig{TimeoutMS: 1000, Durability: domain.DurabilityAsync})
	b.publishFor(testTenant, "now", counting("ctr:now", 0), domain.VersionConfig{TimeoutMS: 1000})
	keyed := waiting("later", time.Second)
	keyed.Keyed = true
	activity := waiting("later", time.Second)
	activity.Trigger = domain.Trigger{Type: "cadence", Source: map[string]any{}}
	synchronous := waiting("later", time.Second)
	synchronous.Trigger = domain.Trigger{Type: "api", Source: map[string]any{"mode": domain.InvokeModeSync}}

	for _, tt := range []struct {
		name              string
		req               domain.InvocationRequest
		deferred, started bool
	}{
		{"a web call of a function that says async", waiting("later", time.Second), true, false},
		{"a synchronous API call of it", synchronous, true, false},
		{"a web call of a function that says nothing", waiting("now", time.Second), false, false},
		{"a web call with an Idempotency-Key", keyed, false, false},
		{"a Cadence activity", activity, false, false},
		{"queued work", queued("later"), false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.req.CallerWaits() {
				if _, err := b.exec.Invoke(t.Context(), tt.req); err != nil {
					t.Fatal(err)
				}
			} else {
				b.deliver(tt.req, 1)
			}
			records := kept.take()
			if len(records) != 1 || records[0].Deferred != tt.deferred || records[0].Started != tt.started {
				t.Fatalf("records = %+v, want one with Deferred %v and Started %v", records, tt.deferred, tt.started)
			}
		})
	}
}
