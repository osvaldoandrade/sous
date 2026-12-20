package invoker

import (
	"sync"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/limits"
)

// tenantInflight enforces a per-tenant cap on concurrent activations inside
// cs-invoker-pool. It complements the global `inflight` channel (which caps
// total worker concurrency for the whole pool) and prevents a single tenant
// from exhausting the worker fleet.
//
// Capacity is taken from internal/limits.TenantMaxInflight (default 64).
// Neither way to take a slot waits for one:
//
//   - acquireSync returns CS_TENANT_INFLIGHT_LIMIT when the semaphore is
//     full, for invocations whose caller waits and sees a 429.
//   - tryAcquire reports that there is no slot, for queued work, which goes
//     back to its queue or waits outside the invoker. Work of one tenant
//     waiting for a slot must not keep the work of other tenants waiting.
type tenantInflight struct {
	capacity int

	mu      sync.Mutex
	rejects uint64
	tenants map[string]chan struct{}
}

// newTenantInflight returns an inflight limiter with the configured per-tenant
// capacity. A zero or negative capacity falls back to
// limits.DefaultTenantMaxInflight.
func newTenantInflight(capacity int) *tenantInflight {
	if capacity <= 0 {
		capacity = limits.DefaultTenantMaxInflight
	}
	return &tenantInflight{
		capacity: capacity,
		tenants:  make(map[string]chan struct{}),
	}
}

func (t *tenantInflight) semaphoreFor(tenant string) chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	sem, ok := t.tenants[tenant]
	if !ok {
		sem = make(chan struct{}, t.capacity)
		t.tenants[tenant] = sem
	}
	return sem
}

// acquireSync attempts to take a slot without blocking. When the semaphore is
// full it returns a CS_TENANT_INFLIGHT_LIMIT error so the caller can map it
// to HTTP 429.
func (t *tenantInflight) acquireSync(tenant string) (release func(), err error) {
	if release, ok := t.tryAcquire(tenant); ok {
		return release, nil
	}
	t.mu.Lock()
	t.rejects++
	t.mu.Unlock()
	return nil, cserrors.New(cserrors.CSTenantInflightLim, "tenant inflight activation limit exceeded")
}

// tryAcquire takes a slot of the tenant if one is free.
func (t *tenantInflight) tryAcquire(tenant string) (release func(), ok bool) {
	sem := t.semaphoreFor(tenant)
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	default:
		return nil, false
	}
}

// rejectCount returns the number of synchronous acquires that were rejected.
// Used by tests and exposed for future metrics integration
// (cs_invoker_inflight_rejected_total per wiki/Operators-Observability.md).
func (t *tenantInflight) rejectCount() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.rejects
}
