package invocation

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

func codeOf(err error) cserrors.Code {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) {
		return csErr.Code
	}
	return ""
}

// A version has one line of max_concurrency places while it is in use,
// whatever it is asked with meanwhile, and no other version shares it.
func TestOneLinePerVersion(t *testing.T) {
	g := NewGate(1, nil)
	req := domain.InvocationRequest{Tenant: "t", Namespace: "n", Ref: domain.Ref{Function: "f", Version: 1}}
	first := g.join(req, 2)
	if again := g.join(req, 5); again != first || cap(again.places) != 2 {
		t.Fatal("one version got two lines")
	}
	other := req
	other.Ref.Version = 2
	if g.join(other, 2) == first {
		t.Fatal("two versions share a line")
	}
}

// A caller that waits is refused at once at a full invoker or a full share of
// its tenant, and holds nothing after the refusal.
func TestACallerIsRefusedAtOnceAtALimit(t *testing.T) {
	shares := NewTenantShares(1)
	g := NewGate(2, shares)
	release, err := g.AdmitCaller("acme")
	if err != nil || g.Running() != 1 {
		t.Fatalf("first caller: %v, %d running", err, g.Running())
	}
	if _, err := g.AdmitCaller("acme"); codeOf(err) != cserrors.CSTenantInflightLim || g.Running() != 1 {
		t.Fatalf("second caller of the tenant: %v, %d running", err, g.Running())
	}
	other, err := g.AdmitCaller("globex")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.AdmitCaller("initech"); codeOf(err) != cserrors.CSConcurrencyLimit {
		t.Fatalf("a caller at a full invoker: %v", err)
	}
	release()
	other()
	if g.Running() != 0 || shares.Rejected() != 1 {
		t.Fatalf("after the releases: %d running, %d refusals", g.Running(), shares.Rejected())
	}
}

// Queued work waits for no place: without its tenant's, or without one in
// the invoker, it fails with ErrNoRoom at once and holds nothing, so that its
// consumer gives it back to the queue.
func TestQueuedWorkWaitsForNoPlace(t *testing.T) {
	shares := NewTenantShares(1)
	g := NewGate(1, shares)
	held, err := g.AdmitQueued("acme")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.AdmitQueued("acme"); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("work of a tenant without room: %v", err)
	}
	// The invoker is full, with the work of another tenant.
	began := time.Now()
	if _, err := g.AdmitQueued("globex"); !errors.Is(err, ErrNoRoom) || !strings.Contains(err.Error(), "the invoker runs") {
		t.Fatalf("work at a full invoker: %v", err)
	}
	if waited := time.Since(began); waited > time.Second {
		t.Fatalf("work at a full invoker waited %v for a place", waited)
	}
	if g.Running() != 1 {
		t.Fatalf("%d places are taken, want the one that is held", g.Running())
	}
	held()
	// The work that found the invoker full holds its tenant's place no longer.
	again, err := g.AdmitQueued("globex")
	if err != nil {
		t.Fatal(err)
	}
	again()
	if shares.Rejected() != 0 {
		t.Fatal("queued work counted as a refused caller")
	}
	// Without shares of tenants, the invoker's own limit still holds.
	alone := NewGate(1, nil)
	if _, err := alone.AdmitQueued("acme"); err != nil {
		t.Fatal(err)
	}
	if _, err := alone.Admit(domain.InvocationRequest{Tenant: "globex"}); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("queued work at a full invoker without shares: %v", err)
	}
}

// At max_concurrency, queued work fails with ErrNoRoom and a caller waits in
// line until its deadline.
func TestAVersionAtMaxConcurrency(t *testing.T) {
	g := NewGate(4, nil)
	queued := domain.InvocationRequest{Tenant: "t", Namespace: "n", Ref: domain.Ref{Function: "f", Version: 1}}
	leave, err := g.EnterVersion(context.Background(), queued, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.EnterVersion(context.Background(), queued, 1); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("queued work at max_concurrency: %v", err)
	}
	caller := queued
	caller.Trigger = domain.Trigger{Type: "http"}
	caller.DeadlineMS = time.Now().Add(40 * time.Millisecond).UnixMilli()
	started := time.Now()
	if _, err := g.EnterVersion(context.Background(), caller, 1); codeOf(err) != cserrors.CSConcurrencyLimit || time.Since(started) < 30*time.Millisecond {
		t.Fatalf("a caller past its deadline in line: %v after %v", err, time.Since(started))
	}
	leave()
	leave()
	caller.DeadlineMS = time.Now().Add(time.Second).UnixMilli()
	if _, err := g.EnterVersion(context.Background(), caller, 1); err != nil {
		t.Fatalf("a caller once the place is free: %v", err)
	}
}
