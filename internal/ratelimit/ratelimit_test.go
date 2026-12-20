package ratelimit

import (
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/limits"
)

// fakeClock is a manually advanced clock used to keep the token-bucket tests
// deterministic without sleeping.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock { return &fakeClock{now: start} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestTokenBucketAllow(t *testing.T) {
	clk := newFakeClock(time.Unix(0, 0))
	bucket := newTokenBucket(2, 2, clk.Now())

	// Burst of 2 should pass.
	for i := 0; i < 2; i++ {
		ok, _ := bucket.allow(clk.Now())
		if !ok {
			t.Fatalf("expected burst request %d to pass", i)
		}
	}
	// Third request in the same instant should be denied with a positive
	// Retry-After.
	ok, retry := bucket.allow(clk.Now())
	if ok {
		t.Fatal("expected third request to be denied")
	}
	if retry <= 0 {
		t.Fatalf("expected positive Retry-After, got %s", retry)
	}

	// After 1 second the bucket should refill enough for 2 more requests.
	clk.advance(time.Second)
	for i := 0; i < 2; i++ {
		ok, _ := bucket.allow(clk.Now())
		if !ok {
			t.Fatalf("expected refilled request %d to pass", i)
		}
	}
}

func TestTokenBucketZeroRPS(t *testing.T) {
	clk := newFakeClock(time.Unix(0, 0))
	bucket := newTokenBucket(0, 1, clk.Now())
	// First token is in the bucket initially.
	if ok, _ := bucket.allow(clk.Now()); !ok {
		t.Fatal("expected initial token to be available")
	}
	ok, retry := bucket.allow(clk.Now())
	if ok {
		t.Fatal("expected zero-RPS bucket to deny once empty")
	}
	if retry != time.Second {
		t.Fatalf("expected 1s fallback retry, got %s", retry)
	}
}

func TestRateLimiterAllowAndReject(t *testing.T) {
	clk := newFakeClock(time.Unix(0, 0))
	limiter := New(1, 1, WithClock(clk.Now))

	if ok, _ := limiter.Allow("t1"); !ok {
		t.Fatal("first request must pass")
	}
	if ok, _ := limiter.Allow("t1"); ok {
		t.Fatal("second request in same instant must be denied")
	}
	if got := limiter.Rejected("t1"); got != 1 {
		t.Fatalf("rejectCount=%d want=1", got)
	}

	// A separate tenant has its own bucket.
	if ok, _ := limiter.Allow("t2"); !ok {
		t.Fatal("first request for new tenant must pass")
	}
}

func TestRateLimiterEvictsStaleTenants(t *testing.T) {
	clk := newFakeClock(time.Unix(0, 0))
	limiter := New(1, 1, WithClock(clk.Now), WithEvictAfter(100*time.Millisecond))

	for _, tenant := range []string{"t1", "t2", "t3"} {
		limiter.Allow(tenant)
	}
	if len(limiter.tenants) != 3 {
		t.Fatalf("expected 3 tenants tracked, got %d", len(limiter.tenants))
	}

	// Advance well past TTL and touch a fresh tenant; the janitor should
	// evict one stale entry.
	clk.advance(time.Second)
	limiter.Allow("t4")
	if len(limiter.tenants) > 3 {
		t.Fatalf("expected evictor to keep map bounded, got %d", len(limiter.tenants))
	}
}

// The tenant rate of an installation is its requests a second, in bursts of
// as many; without one, the default.
func TestTheLimiterOfTheTenantRate(t *testing.T) {
	for rate, want := range map[int]int{5: 5, 0: limits.DefaultTenantRPS, -1: limits.DefaultTenantRPS} {
		l := ForTenants(limits.Limits{TenantRPS: rate})
		if l.rps != float64(want) || l.burst != want {
			t.Errorf("tenant_rps %d: %v a second, bursts of %d; want %d", rate, l.rps, l.burst, want)
		}
	}
}

func TestRetryAfterIsWholeSecondsFromOne(t *testing.T) {
	for wait, want := range map[time.Duration]int{0: 1, time.Millisecond: 1, time.Second: 1, 1001 * time.Millisecond: 2, 3 * time.Second: 3} {
		if got := RetryAfterSeconds(wait); got != want {
			t.Errorf("RetryAfterSeconds(%v) = %d, want %d", wait, got, want)
		}
	}
}
