package invoker

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/app/invocation/deferred"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/invoke"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/testutil"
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

// The executor records its activations through the recorder of the process,
// which the composition root builds and drains when the process ends.
func TestTheExecutorRecordsThroughTheRecorderOfTheProcess(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.Credential = "key"
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	cfg.CSInvokerPool.Isolation.Mode = config.IsolationNone
	installation, err := invoke.NewInstallation(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	store := &testutil.FakePersistence{}
	recorder := &keptRecords{DurableRecorder: invocation.NewDurableRecorder(store)}
	e, err := New(roles.Deps{
		Config: cfg, Store: store, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil),
		Installation: installation, Runtimes: testRuntimes, Recorder: recorder,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if e.recordTo() != invocation.Recorder(recorder) {
		t.Fatalf("the executor records through %T", e.recordTo())
	}
}

// With the recorder of the process, the calls of a function whose durability
// is async are answered before their activations are written, and the
// activations are written afterwards, many in one write, with their logs;
// a call with an Idempotency-Key is on record when it is answered.
func TestAnAsyncFunctionIsAnsweredBeforeItsActivationIsWritten(t *testing.T) {
	b := newBench(t, nil)
	recorder := deferred.New(b.store, deferred.Options{})
	b.exec.recorder = recorder
	b.publishFor(testTenant, "later", counting("ctr:later", 0), domain.VersionConfig{TimeoutMS: 1000, MaxConcurrency: 8, Durability: domain.DurabilityAsync})

	// As many callers as the bench gives its tenant room for, eight calls
	// each.
	var wg sync.WaitGroup
	ids := make(chan string, 32)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				req := waiting("later", 5*time.Second)
				result, err := b.exec.Invoke(context.Background(), req)
				if err != nil || result.Status != "success" {
					t.Errorf("Invoke = %+v, %v", result, err)
					return
				}
				ids <- req.ActivationID
			}
		}()
	}
	wg.Wait()
	close(ids)
	if b.store.records.Load() != 0 {
		t.Fatalf("%d activations were written one by one before their answers", b.store.records.Load())
	}
	if err := recorder.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	for id := range ids {
		rec, err := b.store.GetActivation(context.Background(), testTenant, id)
		if err != nil || rec.Status != "success" {
			t.Fatalf("activation %s = %+v, %v", id, rec, err)
		}
		if page, err := b.store.ListLogs(context.Background(), testTenant, id, 0, 10); err != nil || !page.End || len(page.Lines) != 1 {
			t.Fatalf("the log of %s = %+v, %v", id, page, err)
		}
	}

	keyed := waiting("later", time.Second)
	keyed.Keyed = true
	if _, err := b.exec.Invoke(context.Background(), keyed); err != nil {
		t.Fatal(err)
	}
	if _, err := b.store.GetActivation(context.Background(), testTenant, keyed.ActivationID); err != nil {
		t.Fatalf("the activation of a call with an Idempotency-Key, at its answer: %v", err)
	}
}
