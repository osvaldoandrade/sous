package invocation

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// size is how many tenants the shares hold an entry for.
func (t *TenantShares) size() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.tenants)
}

// size is how many versions the gate holds a line for.
func (g *Gate) size() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.versions)
}

// users is how many invocations hold or wait for a place of the version of
// req.
func (g *Gate) users(req domain.InvocationRequest) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if l := g.versions[versionOf(req)]; l != nil {
		return l.users
	}
	return 0
}

func requestOf(tenant, function string, version int64, waits bool) domain.InvocationRequest {
	req := domain.InvocationRequest{Tenant: tenant, Namespace: "default", Ref: domain.Ref{Function: function, Version: version}, Trigger: domain.Trigger{Type: "queue"}}
	if waits {
		req.Trigger.Type = "http"
		req.DeadlineMS = time.Now().Add(time.Minute).UnixMilli()
	}
	return req
}

// The places of a tenant and of a version are kept only while an invocation
// holds or waits for one: once invocations of many tenants and versions are
// over, refused or gave up, nothing of them is left.
func TestPlacesAreForgottenOnceFree(t *testing.T) {
	shares := NewTenantShares(1)
	gate := NewGate(4, shares)
	for i := range 1000 {
		req := requestOf(fmt.Sprintf("tenant-%d", i), fmt.Sprintf("fn-%d", i%7), int64(i), i%2 == 0)
		release, err := gate.Admit(t.Context(), req)
		if err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
		leave, err := gate.EnterVersion(t.Context(), req, 1)
		if err != nil {
			t.Fatalf("enter %d: %v", i, err)
		}
		// A second invocation of the same tenant and version finds no
		// place, and keeps none.
		if _, err := gate.AdmitCaller(req.Tenant); err == nil {
			t.Fatalf("a second caller of tenant %d got in", i)
		}
		if _, err := gate.AdmitQueued(t.Context(), req.Tenant); !errors.Is(err, ErrNoRoom) {
			t.Fatalf("second queued work of tenant %d: %v", i, err)
		}
		if _, err := gate.EnterVersion(t.Context(), requestOf(req.Tenant, req.Ref.Function, req.Ref.Version, false), 1); !errors.Is(err, ErrNoRoom) {
			t.Fatalf("second queued work of version %d: %v", i, err)
		}
		waiting, giveUp := context.WithTimeout(t.Context(), time.Millisecond)
		if _, err := gate.EnterVersion(waiting, req, 1); err == nil {
			t.Fatalf("a second caller of version %d got in", i)
		}
		giveUp()
		leave()
		leave() // a second call changes nothing
		release()
	}
	if n := shares.size(); n != 0 {
		t.Errorf("%d tenants are held after every invocation ended", n)
	}
	if n := gate.size(); n != 0 {
		t.Errorf("%d versions are held after every invocation ended", n)
	}
}

// A version keeps its one line while invocations hold or wait for its places:
// one that waits gets in when the one before leaves, and no invocation finds a
// second line beside it.
func TestALineInUseIsTheOnlyOne(t *testing.T) {
	gate := NewGate(4, nil)
	req := requestOf("acme", "fn", 1, true)
	first, err := gate.EnterVersion(t.Context(), req, 1)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan func(), 1)
	go func() {
		leave, err := gate.EnterVersion(context.Background(), req, 1)
		if err != nil {
			t.Error(err)
		}
		entered <- leave
	}()
	// The second invocation waits in the line before the first leaves it.
	for gate.users(req) != 2 {
		time.Sleep(time.Millisecond)
	}
	first()
	second := <-entered
	if _, err := gate.EnterVersion(t.Context(), requestOf("acme", "fn", 1, false), 1); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("with the second invocation in, a third found room: %v", err)
	}
	second()
	if n := gate.size(); n != 0 {
		t.Fatalf("%d versions held after both left", n)
	}
}
