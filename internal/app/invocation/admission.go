package invocation

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ErrNoRoom says that queued work found no room for now: its tenant runs its
// share of the invoker, or its function runs max_concurrency times. Nothing
// ran, and nothing was recorded.
var ErrNoRoom = errors.New("no room in the invoker for the work now")

// Gate admits invocations into an invoker. It keeps the places of the
// invoker, each tenant's share of them, and the max_concurrency places of
// each function version.
//
// A caller that waits is refused at once, with an error it sees as 429, when
// the invoker or its tenant's share is full; at a function's max_concurrency
// it stands in line until its deadline. Work that nobody waits for takes its
// tenant's place and its function's place without waiting, or fails with
// ErrNoRoom holding nothing, so that it does not keep the work of other
// tenants waiting; it waits only for a place in the invoker, as all work does
// alike.
type Gate struct {
	places  chan struct{}
	tenants *TenantShares

	mu       sync.Mutex
	versions map[versionKey]chan struct{}
}

// NewGate returns a gate with places places in the invoker, at least one,
// and tenants as the share of each tenant. Without tenants a tenant may take
// every place.
func NewGate(places int, tenants *TenantShares) *Gate {
	return &Gate{
		places:   make(chan struct{}, max(1, places)),
		tenants:  tenants,
		versions: make(map[versionKey]chan struct{}),
	}
}

// Running returns how many places of the invoker are taken.
func (g *Gate) Running() int { return len(g.places) }

// Admit takes a place in the invoker and in the tenant's share of it, for a
// caller that waits or for queued work, as the request says.
func (g *Gate) Admit(ctx context.Context, req domain.InvocationRequest) (release func(), err error) {
	if req.CallerWaits() {
		return g.AdmitCaller(req.Tenant)
	}
	return g.AdmitQueued(ctx, req.Tenant)
}

// AdmitCaller admits an invocation whose caller waits, or refuses it at once
// with CS_CONCURRENCY_LIMIT when the invoker is full and with
// CS_TENANT_INFLIGHT_LIMIT when the tenant's share is.
func (g *Gate) AdmitCaller(tenant string) (release func(), err error) {
	select {
	case g.places <- struct{}{}:
	default:
		return nil, cserrors.New(cserrors.CSConcurrencyLimit, "the invoker runs as many functions as it is allowed to")
	}
	leave := func() { <-g.places }
	if g.tenants == nil {
		return leave, nil
	}
	leaveTenant, err := g.tenants.Acquire(tenant)
	if err != nil {
		leave()
		return nil, err
	}
	return func() { leaveTenant(); leave() }, nil
}

// AdmitQueued admits work that nobody waits for. It takes the tenant's place
// first and does not wait for one: without it the work fails with ErrNoRoom
// at once. It then waits for a place in the invoker until ctx ends.
func (g *Gate) AdmitQueued(ctx context.Context, tenant string) (release func(), err error) {
	leaveTenant := func() {}
	if g.tenants != nil {
		var ok bool
		if leaveTenant, ok = g.tenants.TryAcquire(tenant); !ok {
			return nil, fmt.Errorf("tenant %s runs its share of the invoker: %w", tenant, ErrNoRoom)
		}
	}
	select {
	case g.places <- struct{}{}:
		return func() { <-g.places; leaveTenant() }, nil
	case <-ctx.Done():
		leaveTenant()
		return nil, ctx.Err()
	}
}

// EnterVersion takes one of the max_concurrency places of the version the
// request names. A caller that waits stands in line until the deadline of its
// invocation or until ctx ends, and is then refused with
// CS_CONCURRENCY_LIMIT. A function that another called (TriggerInvoke) does
// not: its caller holds a place meanwhile, and functions that call each other
// would wait for one another until their deadlines, so it is refused with
// CS_CONCURRENCY_LIMIT at once. Other work does not wait either: without a
// place it fails with ErrNoRoom at once. The returned function may be called
// more than once.
func (g *Gate) EnterVersion(ctx context.Context, req domain.InvocationRequest, maxConcurrency int) (leave func(), err error) {
	line := g.line(req, maxConcurrency)
	if req.Trigger.Type == domain.TriggerInvoke {
		select {
		case line <- struct{}{}:
			return sync.OnceFunc(func() { <-line }), nil
		default:
			return nil, cserrors.New(cserrors.CSConcurrencyLimit, "the function runs max_concurrency times, and a call of another function does not wait for it")
		}
	}
	if !req.CallerWaits() {
		select {
		case line <- struct{}{}:
			return sync.OnceFunc(func() { <-line }), nil
		default:
			return nil, fmt.Errorf("function %s runs max_concurrency times: %w", req.Ref.Function, ErrNoRoom)
		}
	}
	if req.DeadlineMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.UnixMilli(req.DeadlineMS))
		defer cancel()
	}
	select {
	case line <- struct{}{}:
		return sync.OnceFunc(func() { <-line }), nil
	case <-ctx.Done():
		return nil, cserrors.New(cserrors.CSConcurrencyLimit, "the function ran max_concurrency times until this invocation gave up waiting")
	}
}

// versionKey names a version of a function of a tenant.
type versionKey struct {
	tenant, namespace, function string
	version                     int64
}

// line returns the places of the version the request names. A version has
// one line, whose size is the max_concurrency it was first asked with.
func (g *Gate) line(req domain.InvocationRequest, maxConcurrency int) chan struct{} {
	key := versionKey{tenant: req.Tenant, namespace: req.Namespace, function: req.Ref.Function, version: req.Ref.Version}
	g.mu.Lock()
	defer g.mu.Unlock()
	if line, ok := g.versions[key]; ok {
		return line
	}
	line := make(chan struct{}, max(1, maxConcurrency))
	g.versions[key] = line
	return line
}

// TenantShares caps how many invocations of each tenant run at once, apart
// from the places of the whole invoker: one tenant must not take them all.
// Neither way to take a place waits for one.
type TenantShares struct {
	capacity int

	mu      sync.Mutex
	rejects uint64
	tenants map[string]chan struct{}
}

// NewTenantShares gives each tenant capacity places, at least one.
func NewTenantShares(capacity int) *TenantShares {
	return &TenantShares{capacity: max(1, capacity), tenants: make(map[string]chan struct{})}
}

// Capacity returns how many places each tenant has.
func (t *TenantShares) Capacity() int { return t.capacity }

// Acquire takes a place of the tenant for an invocation whose caller waits.
// Without one it fails with CS_TENANT_INFLIGHT_LIMIT, which the caller sees
// as 429, and counts the refusal.
func (t *TenantShares) Acquire(tenant string) (release func(), err error) {
	if release, ok := t.TryAcquire(tenant); ok {
		return release, nil
	}
	t.mu.Lock()
	t.rejects++
	t.mu.Unlock()
	return nil, cserrors.New(cserrors.CSTenantInflightLim, "tenant inflight activation limit exceeded")
}

// TryAcquire takes a place of the tenant if one is free.
func (t *TenantShares) TryAcquire(tenant string) (release func(), ok bool) {
	sem := t.semaphore(tenant)
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	default:
		return nil, false
	}
}

// Rejected returns how many times Acquire refused a caller.
func (t *TenantShares) Rejected() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.rejects
}

func (t *TenantShares) semaphore(tenant string) chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	sem, ok := t.tenants[tenant]
	if !ok {
		sem = make(chan struct{}, t.capacity)
		t.tenants[tenant] = sem
	}
	return sem
}
