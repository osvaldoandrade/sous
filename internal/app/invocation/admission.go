package invocation

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// ErrNoRoom says that queued work found no room for now: its tenant runs its
// share of the invoker, its function runs max_concurrency times, or the
// invoker runs as many functions as it may. Nothing ran, and nothing was
// recorded.
var ErrNoRoom = errors.New("no room in the invoker for the work now")

// Gate admits invocations into an invoker. It keeps the places of the
// invoker, each tenant's share of them, and the max_concurrency places of
// each function version.
//
// A caller that waits is refused at once, with an error it sees as 429, when
// the invoker or its tenant's share is full; at a function's max_concurrency
// it stands in line until its deadline. Work that nobody waits for takes
// every place without waiting, its tenant's, the invoker's and its
// function's, or fails with ErrNoRoom holding nothing: its consumer gives it
// back to the queue, which holds it meanwhile, and no message is kept in
// hand, with its lease, for room that may come anywhere else sooner.
type Gate struct {
	places  chan struct{}
	tenants *TenantShares

	mu sync.Mutex
	// versions holds the line of each version whose places an invocation
	// holds or waits for, and of no other.
	versions map[versionKey]*line
}

// NewGate returns a gate with places places in the invoker, at least one,
// and tenants as the share of each tenant. Without tenants a tenant may take
// every place.
func NewGate(places int, tenants *TenantShares) *Gate {
	return &Gate{
		places:   make(chan struct{}, max(1, places)),
		tenants:  tenants,
		versions: make(map[versionKey]*line),
	}
}

// Running returns how many places of the invoker are taken.
func (g *Gate) Running() int { return len(g.places) }

// Admit takes a place in the invoker and in the tenant's share of it, for a
// caller that waits or for queued work, as the request says.
func (g *Gate) Admit(req domain.InvocationRequest) (release func(), err error) {
	if req.CallerWaits() {
		return g.AdmitCaller(req.Tenant)
	}
	return g.AdmitQueued(req.Tenant)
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
// and then a place in the invoker, and waits for neither: without one the
// work fails with ErrNoRoom at once, holding nothing.
func (g *Gate) AdmitQueued(tenant string) (release func(), err error) {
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
	default:
		leaveTenant()
		return nil, fmt.Errorf("the invoker runs as many functions as it is allowed to: %w", ErrNoRoom)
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
	line := g.join(req, maxConcurrency)
	enter := func() func() {
		return sync.OnceFunc(func() {
			<-line.places
			g.quit(line)
		})
	}
	if req.Trigger.Type == domain.TriggerInvoke {
		select {
		case line.places <- struct{}{}:
			return enter(), nil
		default:
			g.quit(line)
			return nil, cserrors.New(cserrors.CSConcurrencyLimit, "the function runs max_concurrency times, and a call of another function does not wait for it")
		}
	}
	if !req.CallerWaits() {
		select {
		case line.places <- struct{}{}:
			return enter(), nil
		default:
			g.quit(line)
			return nil, fmt.Errorf("function %s runs max_concurrency times: %w", req.Ref.Function, ErrNoRoom)
		}
	}
	if req.DeadlineMS > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.UnixMilli(req.DeadlineMS))
		defer cancel()
	}
	select {
	case line.places <- struct{}{}:
		return enter(), nil
	case <-ctx.Done():
		g.quit(line)
		return nil, cserrors.New(cserrors.CSConcurrencyLimit, "the function ran max_concurrency times until this invocation gave up waiting")
	}
}

// versionKey names a version of a function of a tenant.
type versionKey struct {
	tenant, namespace, function string
	version                     int64
}

func versionOf(req domain.InvocationRequest) versionKey {
	return versionKey{tenant: req.Tenant, namespace: req.Namespace, function: req.Ref.Function, version: req.Ref.Version}
}

// line is the max_concurrency places of a version.
type line struct {
	key    versionKey
	places chan struct{}
	// users counts the invocations that hold a place or wait for one,
	// under Gate.mu.
	users int
}

// join returns the line of the version the request names, and counts the
// caller among its users until it calls quit. A version has one line while
// it has users, whose size is the max_concurrency it was made with; the
// first user after none makes it anew.
func (g *Gate) join(req domain.InvocationRequest, maxConcurrency int) *line {
	key := versionOf(req)
	g.mu.Lock()
	defer g.mu.Unlock()
	l, ok := g.versions[key]
	if !ok {
		l = &line{key: key, places: make(chan struct{}, max(1, maxConcurrency))}
		g.versions[key] = l
	}
	l.users++
	return l
}

// quit says that a user of l no longer holds or waits for a place of it. The
// gate forgets a line without users, so that it holds the lines of the
// versions that run, not of every version that ever ran.
func (g *Gate) quit(l *line) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if l.users--; l.users == 0 {
		delete(g.versions, l.key)
	}
}

// TenantShares caps how many invocations of each tenant run at once, apart
// from the places of the whole invoker: one tenant must not take them all.
// Neither way to take a place waits for one.
type TenantShares struct {
	capacity int
	rejects  atomic.Uint64

	mu sync.Mutex
	// tenants holds how many places each tenant holds. A tenant that holds
	// none has no entry: the map holds the tenants that run, not every
	// tenant that ever ran.
	tenants map[string]int
}

// NewTenantShares gives each tenant capacity places, at least one.
func NewTenantShares(capacity int) *TenantShares {
	return &TenantShares{capacity: max(1, capacity), tenants: make(map[string]int)}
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
	t.rejects.Add(1)
	return nil, cserrors.New(cserrors.CSTenantInflightLim, "tenant inflight activation limit exceeded")
}

// TryAcquire takes a place of the tenant if one is free. release gives it
// back, and is called once.
func (t *TenantShares) TryAcquire(tenant string) (release func(), ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tenants[tenant] >= t.capacity {
		return nil, false
	}
	t.tenants[tenant]++
	return func() { t.release(tenant) }, true
}

// release gives back a place of the tenant.
func (t *TenantShares) release(tenant string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if held := t.tenants[tenant]; held > 1 {
		t.tenants[tenant] = held - 1
	} else {
		delete(t.tenants, tenant)
	}
}

// Rejected returns how many times Acquire refused a caller.
func (t *TenantShares) Rejected() uint64 { return t.rejects.Load() }
