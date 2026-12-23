// Package ratelimit limits the request rate of each tenant, and of each
// function of a tenant, with a token bucket of its own. The gateway applies
// it to its invoke routes and the control plane to its :invoke route, each
// with buckets of its own process.
//
// No lock is shared between buckets: a bucket is one number that a request
// moves with compare-and-swap, the buckets are in a sync.Map, and the sweep
// that forgets idle ones retires one bucket at a time while requests go on.
package ratelimit

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osvaldoandrade/sous/internal/limits"
)

// retired marks a bucket that a sweep took out of use. A request that finds
// it looks the key up again.
const retired = math.MinInt64

// rate is the token bucket every key has: burst tokens at most, and one
// more every interval.
type rate struct {
	// interval is the time one token takes to come back, in nanoseconds.
	interval int64
	// capacity is the time the whole bucket takes to fill up from empty,
	// in nanoseconds: burst intervals.
	capacity int64
	// refills is false for a rate of zero or less: the bucket never fills
	// up again.
	refills bool
}

func newRate(rps float64, burst int) rate {
	tokens := max(1, int64(burst))
	// The longest interval with which a bucket, which runs at most capacity
	// and one interval ahead of the clock, cannot pass the largest time.
	longest := float64(math.MaxInt64/4) / float64(tokens+1)
	interval := longest
	if rps > 0 {
		interval = min(float64(time.Second)/rps, longest)
	}
	step := max(1, int64(interval))
	return rate{interval: step, capacity: tokens * step, refills: rps > 0}
}

// bucket is the token bucket of one key: a tenant, or a function of a tenant.
type bucket struct {
	// full is when the bucket holds all its tokens again, in nanoseconds of
	// the limiter's clock. Until then it lacks a token for every interval
	// left; from then on it is full. A request takes a token by moving full
	// one interval later. It is retired once a sweep took the bucket out of
	// use.
	full atomic.Int64
	// rejects counts the requests the bucket refused.
	rejects atomic.Uint64
}

// take takes a token of b at now, or says how long until there is one. live
// is false when a sweep retired b: nothing was taken from it.
func (r rate) take(b *bucket, now int64) (allowed bool, wait time.Duration, live bool) {
	for {
		full := b.full.Load()
		if full == retired {
			return false, 0, false
		}
		next := max(full, now) + r.interval
		if missing := next - now - r.capacity; missing > 0 {
			return false, r.retryAfter(missing), true
		}
		if b.full.CompareAndSwap(full, next) {
			return true, 0, true
		}
	}
}

// retryAfter is when a request refused for want of a token may come back:
// once the time missing for it passed, rounded up to the millisecond. A
// bucket that never fills up again asks for a second.
func (r rate) retryAfter(missing int64) time.Duration {
	if !r.refills {
		return time.Second
	}
	return max(time.Millisecond, (time.Duration(missing) + time.Millisecond - 1).Truncate(time.Millisecond))
}

// give puts back into b the token a request took from it. A bucket that
// filled up meanwhile stays full: take never finds more than capacity in it.
// A retired bucket is left alone.
func (r rate) give(b *bucket) {
	for {
		full := b.full.Load()
		if full == retired || b.full.CompareAndSwap(full, full-r.interval) {
			return
		}
	}
}

// retire takes b out of use when it has been full since before cutoff. A
// bucket that is full holds nothing a new one would not: retiring it loses
// no state.
func (b *bucket) retire(cutoff int64) bool {
	full := b.full.Load()
	return full != retired && full < cutoff && b.full.CompareAndSwap(full, retired)
}

// Limiter is a rate limiter by key, such as a tenant: a token bucket per key,
// RPS tokens a second up to Burst. A bucket that has been full for
// evictAfter, because its key made no request, is forgotten; the next request
// of that key starts a full one, as it would have found it.
type Limiter struct {
	rate       rate
	now        func() time.Time
	evictAfter time.Duration

	// buckets holds the *bucket of every key.
	buckets sync.Map
	// nextSweep is when, in nanoseconds of the clock, a request next
	// starts a sweep.
	nextSweep atomic.Int64
}

// Option changes a Limiter.
type Option func(*Limiter)

// WithClock makes the limiter read the time from now.
func WithClock(now func() time.Time) Option { return func(l *Limiter) { l.now = now } }

// WithEvictAfter sets how long the bucket of an idle key is kept: 10
// minutes without it.
func WithEvictAfter(d time.Duration) Option { return func(l *Limiter) { l.evictAfter = d } }

// New returns a limiter that lets each key make rps requests a second,
// with bursts of up to burst.
func New(rps float64, burst int, opts ...Option) *Limiter {
	l := &Limiter{
		rate:       newRate(rps, burst),
		now:        time.Now,
		evictAfter: 10 * time.Minute,
	}
	for _, opt := range opts {
		opt(l)
	}
	l.nextSweep.Store(l.now().UnixNano() + l.sweepEvery())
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

// Allow reports whether a request of key may go on, and when it may not, how
// long until it would.
func (l *Limiter) Allow(key string) (allowed bool, retryAfter time.Duration) {
	now := l.now().UnixNano()
	l.sweepIfDue(now)
	for {
		b := l.bucket(key, now)
		allowed, wait, live := l.rate.take(b, now)
		if live {
			if !allowed {
				b.rejects.Add(1)
			}
			return allowed, wait
		}
		// A sweep retired the bucket after it was looked up. It leaves
		// the map, if the sweep has not taken it out yet, for a new one.
		l.buckets.CompareAndDelete(key, b)
	}
}

// Refund gives back the token that a request of key took, for a request that
// went no further because another limit refused it. A key without a bucket
// has nothing to get back, and a bucket never holds more than its burst.
func (l *Limiter) Refund(key string) {
	if found, ok := l.buckets.Load(key); ok {
		if b, _ := found.(*bucket); b != nil {
			l.rate.give(b)
		}
	}
}

// bucket returns the bucket of key, and makes a full one when it has none.
func (l *Limiter) bucket(key string, now int64) *bucket {
	if found, ok := l.buckets.Load(key); ok {
		b, _ := found.(*bucket)
		return b
	}
	fresh := &bucket{}
	fresh.full.Store(now)
	found, _ := l.buckets.LoadOrStore(key, fresh)
	b, _ := found.(*bucket)
	return b
}

// sweepEvery is how often a sweep runs: twice in the time a bucket is kept
// idle, so that none is kept much longer.
func (l *Limiter) sweepEvery() int64 {
	return max(int64(time.Millisecond), int64(l.evictAfter/2))
}

// sweepIfDue starts a sweep when one is due. Of the requests that find it
// due, one starts it, beside itself: no request waits for a sweep.
func (l *Limiter) sweepIfDue(now int64) {
	due := l.nextSweep.Load()
	if now < due || !l.nextSweep.CompareAndSwap(due, now+l.sweepEvery()) {
		return
	}
	go l.sweep(now)
}

// sweep forgets the buckets that have been full for evictAfter. It retires
// one bucket at a time: requests of every key go on meanwhile, and one
// that finds its bucket retired makes another.
func (l *Limiter) sweep(now int64) {
	cutoff := now - int64(l.evictAfter)
	l.buckets.Range(func(key, found any) bool {
		if b, _ := found.(*bucket); b != nil && b.retire(cutoff) {
			l.buckets.CompareAndDelete(key, b)
		}
		return true
	})
}

// Rejected returns how many requests of key this limiter refused since it
// last made a bucket for the key.
func (l *Limiter) Rejected(key string) uint64 {
	if found, ok := l.buckets.Load(key); ok {
		if b, _ := found.(*bucket); b != nil {
			return b.rejects.Load()
		}
	}
	return 0
}

// RetryAfterSeconds is the value of the header Retry-After for a request that
// may go on after wait: whole seconds, rounded up, and at least 1.
func RetryAfterSeconds(wait time.Duration) int {
	return max(1, int(math.Ceil(wait.Seconds())))
}
