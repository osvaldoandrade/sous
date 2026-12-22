package ratelimit

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/limits"
)

// A function has a bucket of function_rps of its own, on top of the bucket of
// its tenant. A request that the function's bucket refuses does not use up
// the rate of its tenant: the other functions of the tenant go on.
func TestAFunctionHasARateOfItsOwnWithinItsTenant(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	in := ForInvocations(limits.Limits{TenantRPS: 4, FunctionRPS: 2}, WithClock(clk.Now))
	for i := range 2 {
		if ok, refusal := in.Allow("t1", "ns", "hot"); !ok {
			t.Fatalf("call %d of hot within its burst: %+v", i, refusal)
		}
	}
	for i := range 5 {
		ok, refusal := in.Allow("t1", "ns", "hot")
		if ok || refusal.Scope != ScopeFunction || refusal.RetryAfter != 500*time.Millisecond {
			t.Fatalf("call %d of hot over its rate = %v, %+v", i, ok, refusal)
		}
		if refusal.Error() != "function rate limit exceeded" {
			t.Fatalf("the refusal says %q", refusal.Error())
		}
	}
	// The refused calls gave the tenant its tokens back: two are left.
	for _, fn := range []string{"cold", "other"} {
		if ok, refusal := in.Allow("t1", "ns", fn); !ok {
			t.Fatalf("a call of %s after hot was refused: %+v", fn, refusal)
		}
	}
	ok, refusal := in.Allow("t1", "ns", "third")
	if ok || refusal.Scope != ScopeTenant || refusal.Error() != "tenant rate limit exceeded" {
		t.Fatalf("a call over the rate of the tenant = %v, %+v (%q)", ok, refusal, refusal.Error())
	}
	// Each function is named by its tenant, its namespace and its name.
	for _, call := range [][3]string{{"t2", "ns", "hot"}, {"t2", "other", "hot"}} {
		if ok, refusal := in.Allow(call[0], call[1], call[2]); !ok {
			t.Fatalf("a call of %v: %+v", call, refusal)
		}
	}
	clk.advance(500 * time.Millisecond)
	if ok, refusal := in.Allow("t1", "ns", "hot"); !ok {
		t.Fatalf("a call of hot once a token came back: %+v", refusal)
	}
}

// Without function_rps there is no rate per function: a function may take
// the whole rate of its tenant.
func TestWithoutAFunctionRateAFunctionTakesTheTenantsRate(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	in := ForInvocations(limits.Limits{TenantRPS: 50}, WithClock(clk.Now))
	for i := range 50 {
		if ok, refusal := in.Allow("t1", "ns", "hot"); !ok {
			t.Fatalf("call %d: %+v", i, refusal)
		}
	}
	if ok, refusal := in.Allow("t1", "ns", "hot"); ok || refusal.Scope != ScopeTenant {
		t.Fatalf("the call over the rate of the tenant = %v, %+v", ok, refusal)
	}
	if in.functions != nil {
		t.Fatal("a limiter without a rate per function keeps buckets per function")
	}
}

// A token given back returns what the request took and no more: a bucket
// never holds more than its burst.
func TestARefundReturnsOneTokenAndNoMore(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	l := New(1, 2, WithClock(clk.Now))
	l.Refund("nobody") // a key without a bucket has nothing to get back
	if l.size() != 0 {
		t.Fatal("a refund made a bucket")
	}
	for range 2 {
		if ok, _ := l.Allow("t"); !ok {
			t.Fatal("the burst was refused")
		}
	}
	l.Refund("t")
	if ok, _ := l.Allow("t"); !ok {
		t.Fatal("the token given back was not there")
	}
	if ok, _ := l.Allow("t"); ok {
		t.Fatal("a refund gave back more than one token")
	}
	// Refunds to a full bucket keep it at its burst.
	clk.advance(time.Hour)
	for range 5 {
		l.Refund("t")
	}
	for i := range 2 {
		if ok, _ := l.Allow("t"); !ok {
			t.Fatalf("call %d of the burst was refused", i)
		}
	}
	if ok, _ := l.Allow("t"); ok {
		t.Fatal("refunds to a full bucket raised it above its burst")
	}
}

// Requests of one function at once take exactly function_rps tokens of it,
// and the tenant loses none for the ones refused.
func TestAFunctionGetsItsBurstAndNoMoreAtOnce(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	in := ForInvocations(limits.Limits{TenantRPS: 1000, FunctionRPS: 10}, WithClock(clk.Now))
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				if ok, _ := in.Allow("t1", "ns", "hot"); ok {
					mu.Lock()
					allowed++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if allowed != 10 {
		t.Fatalf("%d calls of the function went on, want 10", allowed)
	}
	for i := range 990 {
		if ok, refusal := in.Allow("t1", "ns", fmt.Sprintf("f%d", i)); !ok {
			t.Fatalf("call %d of the tenant's other functions: %+v", i, refusal)
		}
	}
	if ok, _ := in.Allow("t1", "ns", "last"); ok {
		t.Fatal("the tenant went over its rate")
	}
}
