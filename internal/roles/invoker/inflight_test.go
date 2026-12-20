package invoker

import (
	"errors"
	"testing"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/limits"
)

func TestTenantInflightSyncAllowsThenRejects(t *testing.T) {
	ti := newTenantInflight(1)

	release1, err := ti.acquireSync("t1")
	if err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}

	// Second sync acquire while the first holds the slot must reject.
	_, err = ti.acquireSync("t1")
	if err == nil {
		t.Fatal("expected second sync acquire to be rejected")
	}
	var csErr *cserrors.CSError
	if !errors.As(err, &csErr) || csErr.Code != cserrors.CSTenantInflightLim {
		t.Fatalf("expected CS_TENANT_INFLIGHT_LIMIT, got %v", err)
	}
	if got := ti.rejectCount(); got != 1 {
		t.Fatalf("rejectCount=%d want=1", got)
	}

	// A different tenant has its own bucket.
	release2, err := ti.acquireSync("t2")
	if err != nil {
		t.Fatalf("second tenant acquire failed: %v", err)
	}
	release2()

	// Releasing the first should re-open the slot.
	release1()
	release3, err := ti.acquireSync("t1")
	if err != nil {
		t.Fatalf("acquire after release failed: %v", err)
	}
	release3()
}

// Queued work tries for a slot and does not wait for one. Its failure is no
// refusal of a caller.
func TestTenantInflightTryAcquireDoesNotWait(t *testing.T) {
	ti := newTenantInflight(1)
	release, ok := ti.tryAcquire("t1")
	if !ok {
		t.Fatal("the first try found no slot")
	}
	if _, ok := ti.tryAcquire("t1"); ok {
		t.Fatal("a second try took a slot of a full tenant")
	}
	other, ok := ti.tryAcquire("t2")
	if !ok {
		t.Fatal("another tenant found no slot")
	}
	other()
	release()
	again, ok := ti.tryAcquire("t1")
	if !ok {
		t.Fatal("no slot after the release")
	}
	again()
	if got := ti.rejectCount(); got != 0 {
		t.Fatalf("rejectCount=%d, want 0: queued work is not refused", got)
	}
}

func TestTenantInflightDefaultCapacity(t *testing.T) {
	ti := newTenantInflight(0)
	if ti.capacity != limits.DefaultTenantMaxInflight {
		t.Fatalf("capacity=%d want default %d", ti.capacity, limits.DefaultTenantMaxInflight)
	}
}
