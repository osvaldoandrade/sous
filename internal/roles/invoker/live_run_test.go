package invoker

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/app/invocation/deferred"
	"github.com/osvaldoandrade/sous/internal/app/invocation/livelog"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
)

// quietGated waits for the gate before it logs its only line.
const quietGated = `export default function(event, ctx) {
  cs.kv.get("` + gateKey + `");
  cs.log.info("after the gate");
  return { statusCode: 200, body: "ok" };
}`

// liveBench is a bench whose function "gated" logs live and waits for the
// gate, with the durability given.
func liveBench(t *testing.T, source, durability string) *bench {
	b := newBench(t, nil)
	b.exec.secretsProvider = secretsmemory.New(map[string]string{testTenant + "/app/token": "s3cr3t"})
	b.exec.liveLogs = livelog.Options{Interval: time.Millisecond, Gap: time.Millisecond}
	b.store.gate = make(chan struct{})
	files := gatedFunctions[domain.RuntimeCSJS]
	if source != "" {
		files = map[string][]byte{"function.js": []byte(source)}
	}
	b.publishRuntime("gated", domain.RuntimeCSJS, files, domain.VersionConfig{Logs: domain.LogsLive, Durability: durability})
	return b
}

// pages is a store as the use case of reading activations takes it.
type pages struct{ persistence.Provider }

func (s pages) ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (activations.LogPage, error) {
	page, err := s.Provider.ListLogs(ctx, tenant, activationID, offset, limit)
	return activations.LogPage(page), err
}

// An activation whose caller waits, and whose function logs nothing yet,
// reads as running, so that whoever follows its log waits for a line. A
// reader who waits for it to end is given its end.
func TestALiveCallIsFoundBeforeItsFirstLine(t *testing.T) {
	b := liveBench(t, quietGated, "")
	req := waitingFor(testTenant, "gated", 20*time.Second)
	ended := b.startGated(req)
	eventually(t, "the activation", func() bool {
		rec, err := b.store.GetActivation(t.Context(), testTenant, req.ActivationID)
		return err == nil && rec.Status == domain.ActivationRunning && rec.Function == "gated"
	})
	page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
	if err != nil || page.End || len(page.Lines) != 0 {
		t.Fatalf("its log before a line = %+v, %v", page, err)
	}
	b.openGate()
	<-ended
	rec, err := activations.New(pages{b.store}).Await(t.Context(), testTenant, req.ActivationID, 10*time.Second)
	if err != nil || rec.Status != "success" {
		t.Fatalf("the activation that ended = %+v, %v", rec, err)
	}
}

// Once the whole log is stored, the lines written live are removed, whether
// the record was written before the answer, after it, or for queued work,
// and the log is read as it was.
func TestTheLinesWrittenLiveAreRemovedOnceTheLogIsStored(t *testing.T) {
	for name, tt := range map[string]struct {
		durability string
		queued     bool
	}{"sync": {}, "async": {durability: domain.DurabilityAsync}, "queued": {queued: true}} {
		t.Run(name, func(t *testing.T) {
			b := liveBench(t, "", tt.durability)
			recorder := deferred.New(b.store, deferred.Options{})
			defer func() { _ = recorder.Close(t.Context()) }()
			b.exec.recorder = recorder
			req := waitingFor(testTenant, "gated", 20*time.Second)
			if tt.queued {
				req = queued("gated")
			}
			ended := b.startGated(req)
			eventually(t, "a live line", func() bool {
				page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
				return err == nil && len(page.Lines) == 1
			})
			if n := b.store.drops.Load(); n != 0 {
				t.Fatalf("%d removals while the function runs", n)
			}
			b.openGate()
			<-ended
			eventually(t, "the removal", func() bool { return b.store.drops.Load() == 1 })
			page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
			if err != nil || !page.End || !slices.Equal(page.Lines, []string{"[info] first [redacted]", "[warn] second"}) {
				t.Fatalf("the whole log = %+v, %v", page, err)
			}
		})
	}
}

// A run whose end cannot be stored tells those who follow its log that it is
// over, and keeps the lines that were written.
func TestTheLogOfARunWhoseEndIsNotStoredEnds(t *testing.T) {
	b := liveBench(t, "", "")
	req := waitingFor(testTenant, "gated", 20*time.Second)
	failed := make(chan error, 1)
	go func() {
		_, err := b.exec.Invoke(t.Context(), req)
		failed <- err
	}()
	eventually(t, "a live line", func() bool {
		page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10)
		return err == nil && len(page.Lines) == 1
	})
	b.store.failWrites.Store(true)
	b.openGate()
	if err := <-failed; errorCode(err) != cserrors.CSStorageUnavailable {
		t.Fatalf("the call whose end was not stored: %v", err)
	}
	eventually(t, "the end of its log", func() bool {
		page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 1, 10)
		return err == nil && page.End
	})
	if n := b.store.drops.Load(); n != 0 {
		t.Fatal("the lines of a log that was not stored were removed")
	}
	if page, err := b.store.ListLogs(t.Context(), testTenant, req.ActivationID, 0, 10); err != nil || len(page.Lines) != 1 {
		t.Fatalf("the lines written live = %+v, %v", page, err)
	}
}

// The function starts whether or not the record that it runs was written.
func TestALiveCallWhoseStartIsNotStoredRuns(t *testing.T) {
	b := liveBench(t, "", "")
	b.store.failLiveStart.Store(true)
	b.openGate()
	result, err := b.exec.Invoke(t.Context(), waitingFor(testTenant, "gated", 20*time.Second))
	if err != nil || result.Status != "success" {
		t.Fatalf("Invoke = %+v, %v", result, err)
	}
}
