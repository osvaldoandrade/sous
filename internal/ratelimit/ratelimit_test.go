package ratelimit

import (
	"fmt"
	"sync"
	"sync/atomic"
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

// size is how many tenants have a bucket.
func (l *Limiter) size() int {
	n := 0
	l.buckets.Range(func(any, any) bool {
		n++
		return true
	})
	return n
}

func TestTokenBucketAllow(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	limiter := New(2, 2, WithClock(clk.Now))

	// Burst of 2 should pass.
	for i := 0; i < 2; i++ {
		ok, _ := limiter.Allow("t")
		if !ok {
			t.Fatalf("expected burst request %d to pass", i)
		}
	}
	// Third request in the same instant should be denied, until the
	// next token comes in half a second.
	ok, retry := limiter.Allow("t")
	if ok {
		t.Fatal("expected third request to be denied")
	}
	if retry != 500*time.Millisecond {
		t.Fatalf("expected a Retry-After of 500ms, got %s", retry)
	}

	// After 1 second the bucket should refill enough for 2 more requests.
	clk.advance(time.Second)
	for i := 0; i < 2; i++ {
		ok, _ := limiter.Allow("t")
		if !ok {
			t.Fatalf("expected refilled request %d to pass", i)
		}
	}
	// A wait is rounded up to the millisecond.
	clk.advance(time.Millisecond / 2)
	if ok, retry := limiter.Allow("t"); ok || retry != 500*time.Millisecond {
		t.Fatalf("half a millisecond after the bucket emptied = %v, retry %s", ok, retry)
	}
}

func TestTokenBucketZeroRPS(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	limiter := New(0, 1, WithClock(clk.Now))
	// First token is in the bucket initially.
	if ok, _ := limiter.Allow("t"); !ok {
		t.Fatal("expected initial token to be available")
	}
	clk.advance(time.Hour)
	ok, retry := limiter.Allow("t")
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
	if got := limiter.Rejected("t2"); got != 0 {
		t.Fatalf("rejectCount of t2=%d want=0", got)
	}
}

// A sweep forgets the buckets of the tenants idle for evictAfter, and only
// those; a request starts it once it is due.
func TestRateLimiterEvictsStaleTenants(t *testing.T) {
	clk := newFakeClock(time.Unix(0, 0))
	limiter := New(1, 1, WithClock(clk.Now), WithEvictAfter(100*time.Millisecond))

	for _, tenant := range []string{"t1", "t2", "t3"} {
		limiter.Allow(tenant)
	}
	if limiter.size() != 3 {
		t.Fatalf("expected 3 tenants tracked, got %d", limiter.size())
	}
	// A bucket that is not full yet is kept, idle or not: forgetting it
	// would give its tenant the tokens it took back.
	clk.advance(1050 * time.Millisecond)
	limiter.sweep(clk.Now().UnixNano())
	if limiter.size() != 3 {
		t.Fatalf("a sweep forgot buckets that were not full: %d left", limiter.size())
	}

	// Well past the TTL, the next request sweeps the idle tenants, and
	// not its own.
	clk.advance(time.Second)
	limiter.Allow("t4")
	deadline := time.Now().Add(5 * time.Second)
	for limiter.size() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("expected the idle tenants to be forgotten, %d tracked", limiter.size())
		}
		time.Sleep(time.Millisecond)
	}
	if ok, _ := limiter.Allow("t1"); !ok {
		t.Fatal("a forgotten tenant starts with a full bucket")
	}
}

// However many goroutines ask at once, and however the sweeps fall, a tenant
// gets its burst and no more at one instant.
func TestATenantGetsItsBurstAndNoMore(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	const burst = 50
	limiter := New(1, burst, WithClock(clk.Now), WithEvictAfter(time.Millisecond))
	for round := range 20 {
		tenant := fmt.Sprintf("t%d", round%2)
		// Idle long enough for the bucket of the tenant to be swept.
		clk.advance(time.Minute)
		now := clk.Now().UnixNano()
		var allowed atomic.Int64
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				for range 20 {
					if ok, _ := limiter.Allow(tenant); ok {
						allowed.Add(1)
					}
				}
			}()
			go func() {
				defer wg.Done()
				limiter.sweep(now)
			}()
		}
		wg.Wait()
		if got := allowed.Load(); got != burst {
			t.Fatalf("round %d: %d of 160 requests at one instant allowed with a burst of %d", round, got, burst)
		}
	}
}

// The tenant rate of an installation is its requests a second, in bursts of
// as many; without one, the default.
func TestTheLimiterOfTheTenantRate(t *testing.T) {
	for rate, want := range map[int]int{5: 5, 0: limits.DefaultTenantRPS, -1: limits.DefaultTenantRPS} {
		l := ForTenants(limits.Limits{TenantRPS: rate})
		if l.rate != newRate(float64(want), want) {
			t.Errorf("tenant_rps %d: %+v; want %d a second, in bursts of as many", rate, l.rate, want)
		}
	}
}

// A rate so slow that a token takes longer than the clock can count does not
// overflow: the bucket empties and stays so.
func TestAnExtremeRateDoesNotOverflow(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	limiter := New(1e-12, 1000, WithClock(clk.Now))
	for i := range 1000 {
		if ok, _ := limiter.Allow("t"); !ok {
			t.Fatalf("request %d of a burst of 1000 refused", i)
		}
	}
	if ok, retry := limiter.Allow("t"); ok || retry <= 0 {
		t.Fatalf("past the burst = %v, retry %s", ok, retry)
	}
}

func TestRetryAfterIsWholeSecondsFromOne(t *testing.T) {
	for wait, want := range map[time.Duration]int{0: 1, time.Millisecond: 1, time.Second: 1, 1001 * time.Millisecond: 2, 3 * time.Second: 3} {
		if got := RetryAfterSeconds(wait); got != want {
			t.Errorf("RetryAfterSeconds(%v) = %d, want %d", wait, got, want)
		}
	}
}
