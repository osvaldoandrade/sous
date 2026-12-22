// Package ratelimit limits the request rate of each tenant with a token
// bucket of its own. The gateway applies it to its invoke routes and the
// control plane to its :invoke route, each with buckets of its own process.
package ratelimit

import (
	"math"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/limits"
)

// tokenBucket is a minimal time-based token bucket: a single mutex guards
// two scalar fields, so the steady-state path allocates nothing.
type tokenBucket struct {
	mu         sync.Mutex
	tokens     float64 // current balance, in tokens; capped at burst
	lastRefill time.Time
	rps        float64 // refill rate (tokens per second)
	burst      float64 // bucket capacity
}

func newTokenBucket(rps float64, burst int, now time.Time) *tokenBucket {
	b := float64(burst)
	if b < 1 {
		b = 1
	}
	return &tokenBucket{
		tokens:     b,
		lastRefill: now,
		rps:        rps,
		burst:      b,
	}
}

// allow attempts to consume one token. It returns (true, 0) when permitted
// and (false, retryAfter) when the bucket is empty, where retryAfter is the
// time until the next token will be available.
func (b *tokenBucket) allow(now time.Time) (bool, time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	elapsed := now.Sub(b.lastRefill).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	b.tokens += elapsed * b.rps
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
	b.lastRefill = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	// Tokens missing: 1 - tokens, at rate b.rps tokens/sec.
	missing := 1 - b.tokens
	if b.rps <= 0 {
		// Pathological config; surface a one-second retry rather than
		// dividing by zero.
		return false, time.Second
	}
	retry := time.Duration(math.Ceil(missing/b.rps*1000)) * time.Millisecond
	if retry < time.Millisecond {
		retry = time.Millisecond
	}
	return false, retry
}

// bucketEntry tracks a bucket together with its last-used timestamp for LRU
// eviction.
type bucketEntry struct {
	bucket   *tokenBucket
	lastSeen time.Time
}

// Limiter is the per-tenant rate limiter: a token bucket per tenant, RPS
// tokens a second up to Burst, in a map that a janitor keeps bounded by
// evicting the buckets of tenants idle for longer than evictAfter.
type Limiter struct {
	rps        float64
	burst      int
	now        func() time.Time
	evictAfter time.Duration

	mu      sync.Mutex
	tenants map[string]*bucketEntry

	// rejects counts the requests this limiter refused, by tenant. It is a
	// best-effort, in-process counter.
	rejects map[string]uint64
}

// Option changes a Limiter.
type Option func(*Limiter)

// WithClock makes the limiter read the time from now.
func WithClock(now func() time.Time) Option { return func(l *Limiter) { l.now = now } }

// WithEvictAfter sets how long the bucket of an idle tenant is kept: 10
// minutes without it.
func WithEvictAfter(d time.Duration) Option { return func(l *Limiter) { l.evictAfter = d } }

// New returns a limiter that lets each tenant make rps requests a second,
// with bursts of up to burst.
func New(rps float64, burst int, opts ...Option) *Limiter {
	l := &Limiter{
		rps:        rps,
		burst:      burst,
		now:        time.Now,
		evictAfter: 10 * time.Minute,
		tenants:    make(map[string]*bucketEntry),
		rejects:    make(map[string]uint64),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// ForTenants returns the limiter of the tenant rate an installation sets
// (cs_http_gateway.rate_limits.tenant_rps): that many requests a second, in
// bursts of as many, or limits.DefaultTenantRPS when it is not set.
func ForTenants(l limits.Limits, opts ...Option) *Limiter {
	rps := l.TenantRPS
	if rps <= 0 {
		rps = limits.DefaultTenantRPS
	}
	return New(float64(rps), rps, opts...)
}

// Allow reports whether a request of tenant may go on, and when it may not,
// how long until it would.
func (l *Limiter) Allow(tenant string) (allowed bool, retryAfter time.Duration) {
	now := l.now()
	l.mu.Lock()
	entry, ok := l.tenants[tenant]
	if !ok {
		entry = &bucketEntry{bucket: newTokenBucket(l.rps, l.burst, now)}
		l.tenants[tenant] = entry
	}
	entry.lastSeen = now
	bucket := entry.bucket
	// Opportunistic janitor: every call may evict a single stale entry to
	// keep map size bounded without holding the mutex across allow().
	l.evictOneLocked(now)
	l.mu.Unlock()

	ok, retry := bucket.allow(now)
	if !ok {
		l.mu.Lock()
		l.rejects[tenant]++
		l.mu.Unlock()
	}
	return ok, retry
}

func (l *Limiter) evictOneLocked(now time.Time) {
	for key, entry := range l.tenants {
		if now.Sub(entry.lastSeen) > l.evictAfter {
			delete(l.tenants, key)
			return
		}
	}
}

// Rejected returns how many requests of tenant this limiter refused.
func (l *Limiter) Rejected(tenant string) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.rejects[tenant]
}

// RetryAfterSeconds is the value of the header Retry-After for a request that
// may go on after wait: whole seconds, rounded up, and at least 1.
func RetryAfterSeconds(wait time.Duration) int {
	return max(1, int(math.Ceil(wait.Seconds())))
}
