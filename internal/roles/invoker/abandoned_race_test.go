package invoker

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// interposed is a store in which something happens right after the nth read
// of the state of an activation, before its reader gets the answer.
type interposed struct {
	persistence.Provider
	reads, nth int
	then       func()
}

func (s *interposed) IsActivationTerminal(ctx context.Context, tenant, activationID string) (bool, domain.Activation, error) {
	terminal, rec, err := s.Provider.IsActivationTerminal(ctx, tenant, activationID)
	if s.reads++; s.reads == s.nth {
		s.then()
	}
	return terminal, rec, err
}

// Delivery A of queued work finds its function gone and reads that the work
// is still queued. Before A writes, delivery B, which found the function
// while it was there, takes the work up. A then abandons nothing: neither
// the run of B in progress, which goes on to complete, nor the outcome, the
// log and the list entry of B when it ended. When nobody took it up, A ends
// it.
func TestWorkThatAnotherDeliveryTookUpIsNotAbandoned(t *testing.T) {
	for _, tt := range []struct {
		name              string
		starts, endsFirst bool // what B does between the read and the write of A
		status            string
		lines             []string
		told              bool // A tells who watches of the end it wrote
	}{
		{"control: nobody took it up", false, false, "error", []string{}, true},
		{"B runs", true, false, "success", []string{"[info] ran"}, false},
		{"B ended", true, true, "success", []string{"[info] ran"}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			b := newBench(t, nil)
			b.exec.watchers = &activations.Hub{}
			b.publish("gone", counting("ctr:gone", 0), 1, 1000)
			req := queued("gone")
			if ok, err := b.store.StartActivation(ctx, invocation.Queued(req, 1), time.Hour); err != nil || !ok {
				t.Fatalf("setup: the queued record: %v, %v", ok, err)
			}
			if err := b.store.SoftDeleteFunction(ctx, testTenant, "default", "gone", time.Now().UnixMilli()); err != nil {
				t.Fatalf("setup: delete the function: %v", err)
			}
			finished, stop := b.exec.Watch(testTenant, req.ActivationID)
			defer stop()

			// B makes the writes of DurableRecorder: Start, and Finish.
			rec := invocation.Running(req, 2)
			start := func() {
				if ok, err := b.store.StartActivation(ctx, rec, time.Hour); err != nil || !ok {
					t.Fatalf("setup: B did not start: %v, %v", ok, err)
				}
			}
			end := func() {
				rec.Status = "success"
				ok, err := b.store.CompleteActivation(ctx, rec, time.Hour)
				if err != nil {
					t.Fatalf("setup: B completes: %v", err)
				}
				if !ok {
					t.Error("B ran, and its outcome was refused")
					return
				}
				if err := b.store.SaveActivationLogs(ctx, rec, tt.lines, time.Hour); err != nil {
					t.Fatalf("setup: the log of B: %v", err)
				}
			}
			// A reads the state twice: before it resolves the function, and
			// before it abandons the work.
			store := &interposed{Provider: b.store, nth: 2, then: func() {
				if tt.starts {
					start()
				}
				if tt.endsFirst {
					end()
				}
			}}
			b.exec.store = store
			outcome := b.deliver(req, 1)
			if store.reads != 2 || !outcome.Failed {
				t.Fatalf("setup: A read the state %d times, want 2, and answered %+v", store.reads, outcome)
			}
			told := false
			select {
			case <-finished:
				told = true
			default:
			}
			if told != tt.told {
				t.Errorf("A told of an end: %v, want %v", told, tt.told)
			}
			if tt.starts && !tt.endsFirst {
				end()
			}

			got, err := b.store.GetActivation(ctx, testTenant, req.ActivationID)
			if err != nil {
				t.Fatalf("setup: read the record: %v", err)
			}
			if got.Status != tt.status {
				t.Errorf("the record is %q (error %+v), want %q", got.Status, got.Error, tt.status)
			}
			page, err := b.store.ListLogs(ctx, testTenant, req.ActivationID, 0, 10)
			if err != nil {
				t.Fatalf("setup: read the log: %v", err)
			}
			if !page.End || !slices.Equal(page.Lines, tt.lines) {
				t.Errorf("the log is %q, end %v, want %q, whole", page.Lines, page.End, tt.lines)
			}
			recs, _, err := b.store.ListActivations(ctx, testTenant, domain.ActivationFilter{}, "", 10)
			if err != nil {
				t.Fatalf("setup: read the list: %v", err)
			}
			states := []string{}
			for _, r := range recs {
				states = append(states, r.Status)
			}
			if !slices.Equal(states, []string{tt.status}) {
				t.Errorf("listed as %q, want %q once", states, tt.status)
			}
		})
	}
}
