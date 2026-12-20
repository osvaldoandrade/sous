package cefasdb

import (
	"context"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// queuedRecord is an activation that waits on the queue.
func queuedRecord(tenant, id string) domain.Activation {
	rec := running(tenant, id)
	rec.Status = domain.ActivationQueued
	return rec
}

// A queued activation is recorded where there is none, starts running once,
// and never comes back to the queue.
func testQueuedActivations(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	if won := race(t, 12, a, b, func(s *Store, _ int) (bool, error) {
		return s.StartActivation(ctx, queuedRecord(tenant, "q1"), time.Hour)
	}); won != 1 {
		t.Fatalf("%d of 12 queued records were written, want 1", won)
	}
	if rec := must(b.GetActivation(ctx, tenant, "q1")); rec.Status != domain.ActivationQueued {
		t.Fatalf("status = %q, want queued", rec.Status)
	}
	if terminal, _, err := a.IsActivationTerminal(ctx, tenant, "q1"); err != nil || terminal {
		t.Fatalf("a queued activation: terminal = %v, err = %v", terminal, err)
	}
	if done := must(a.CompleteActivation(ctx, finished(tenant, "q1"), time.Hour)); done {
		t.Fatal("completed an activation that never ran")
	}

	// An invoker takes it from the queue, and a second delivery takes over.
	for _, s := range []*Store{b, a} {
		if started := must(s.StartActivation(ctx, running(tenant, "q1"), time.Hour)); !started {
			t.Fatal("the queued activation did not start")
		}
	}
	if queued := must(b.StartActivation(ctx, queuedRecord(tenant, "q1"), time.Hour)); queued {
		t.Fatal("a running activation went back to the queue")
	}
	if done := must(b.CompleteActivation(ctx, finished(tenant, "q1"), time.Hour)); !done {
		t.Fatal("the running activation did not complete")
	}
	for _, rec := range []domain.Activation{running(tenant, "q1"), queuedRecord(tenant, "q1")} {
		if started := must(a.StartActivation(ctx, rec, time.Hour)); started {
			t.Fatalf("a finished activation became %s again", rec.Status)
		}
	}
	if terminal, rec, err := b.IsActivationTerminal(ctx, tenant, "q1"); err != nil || !terminal || rec.Status != "success" {
		t.Fatalf("terminal = %v, status = %q, err = %v", terminal, rec.Status, err)
	}

	// A queued record that expired is forgotten: the same activation can be
	// queued again.
	check(t, wantTrue(a.StartActivation(ctx, queuedRecord(tenant, "q2"), time.Hour)))
	if queued := must(later(b, 2*time.Hour).StartActivation(ctx, queuedRecord(tenant, "q2"), time.Hour)); !queued {
		t.Fatal("an expired queued activation cannot be queued again")
	}
}
