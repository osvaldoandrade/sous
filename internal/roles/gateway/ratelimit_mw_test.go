package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/ratelimit"
)

// fakeClock is a clock that stands still, used to keep the middleware tests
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

// Advance moves the clock on by d.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestInvokeTargetOf(t *testing.T) {
	cases := []struct {
		path string
		want invokeTarget
	}{
		{"/v1/web/t1/ns/fn/prod", invokeTarget{"t1", "ns", "fn"}},
		{"/v1/web/t1/ns/fn/prod/sub/path", invokeTarget{"t1", "ns", "fn"}},
		{"/v1/web/t1/ns/fn", invokeTarget{"t1", "ns", "fn"}},
		{"/v1/web/t1", invokeTarget{tenant: "t1"}},
		{"/healthz", invokeTarget{}},
		{"/metrics", invokeTarget{}},
		{"/", invokeTarget{}},
	}
	for _, c := range cases {
		if got := invokeTargetOf(c.path); got != c.want {
			t.Fatalf("invokeTargetOf(%q) = %+v, want %+v", c.path, got, c.want)
		}
	}
}

func TestRateLimitMiddleware429Envelope(t *testing.T) {
	clk := newFakeClock(time.Unix(0, 0))
	limiter := ratelimit.ForInvocations(limits.Limits{TenantRPS: 1}, ratelimit.WithClock(clk.Now))

	calls := 0
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusNoContent)
	})
	handler := rateLimitMiddleware(limiter)(next)

	// First request: 204 from downstream.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/web/t1/ns/fn/prod", nil)
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent || calls != 1 {
		t.Fatalf("first call status=%d calls=%d", w.Code, calls)
	}

	// Second request: 429 + Retry-After.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/web/t1/ns/fn/prod", nil)
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d body=%s", w.Code, w.Body.String())
	}
	retryHeader := w.Header().Get("Retry-After")
	if retryHeader == "" {
		t.Fatal("missing Retry-After header")
	}
	if n, err := strconv.Atoi(retryHeader); err != nil || n < 1 {
		t.Fatalf("Retry-After=%q must parse to >=1", retryHeader)
	}
	if calls != 1 {
		t.Fatalf("downstream was called on rejection: calls=%d", calls)
	}
	// Decoded body must carry CS_RATE_LIMITED.
	if got := w.Body.String(); !strings.Contains(got, string(cserrors.CSRateLimited)) {
		t.Fatalf("expected envelope to contain %s, got %s", cserrors.CSRateLimited, got)
	}
}

func TestRateLimitMiddlewareBypassesNonInvokePaths(t *testing.T) {
	limiter := ratelimit.ForInvocations(limits.Limits{TenantRPS: 1, FunctionRPS: 1})
	called := false
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	handler := rateLimitMiddleware(limiter)(next)

	for range 3 {
		called = false
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		handler.ServeHTTP(w, req)
		if !called || w.Code != http.StatusOK {
			t.Fatalf("non-invoke paths must bypass limiter, got code=%d called=%v", w.Code, called)
		}
	}
}

// A function has a request rate of its own, function_rps, on top of the rate
// of its tenant. A function over its rate is refused with 429
// CS_RATE_LIMITED and a Retry-After, while the other functions of its tenant
// go on: its refused requests do not use up the rate of the tenant.
func TestAFunctionOverItsRateIsRefusedAlone(t *testing.T) {
	// The rates are counted on a clock that stands still: on the clock of
	// the machine, a run slow enough refills the function's rate after half
	// a second and the tenant's after a tenth, and finds a request let
	// through that should be refused.
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	server, _ := directGatewayAt(t, invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		return domain.InvocationResult{ActivationID: req.ActivationID, Status: "success", Result: &domain.FunctionResponse{StatusCode: 200, Body: "ok"}}, nil
	}), clk.Now, func(cfg *config.Config) {
		cfg.CSHTTPGateway.RateLimits.TenantRPS = 10
		cfg.CSHTTPGateway.RateLimits.FunctionRPS = 2
	})
	call := func(function string) (int, string, cserrors.Code, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, server.URL+"/v1/web/acme/shop/"+function+"/prod", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer acme/ana/cs:function:invoke:http+payer")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var env struct {
			Error struct {
				Code    cserrors.Code `json:"code"`
				Message string        `json:"message"`
			} `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&env)
		return resp.StatusCode, resp.Header.Get("Retry-After"), env.Error.Code, env.Error.Message
	}
	for i := range 2 {
		if status, _, code, _ := call("pay"); status != http.StatusOK {
			t.Fatalf("call %d of pay within its rate: %d %s", i, status, code)
		}
	}
	for range 20 {
		status, retry, code, message := call("pay")
		if status != http.StatusTooManyRequests || code != cserrors.CSRateLimited || retry != "1" || message != "function rate limit exceeded" {
			t.Fatalf("a call of pay over its rate: %d %s %q, Retry-After %q", status, code, message, retry)
		}
	}
	// The tenant has 8 of its 10 requests left: other functions, which do
	// not exist, get them, and the next is refused for the tenant's rate.
	for i := range 8 {
		if status, _, code, _ := call(fmt.Sprintf("other%d", i)); status == http.StatusTooManyRequests {
			t.Fatalf("call %d of another function of the tenant: %d %s", i, status, code)
		}
	}
	if status, _, code, message := call("last"); status != http.StatusTooManyRequests || code != cserrors.CSRateLimited || message != "tenant rate limit exceeded" {
		t.Fatalf("the call over the rate of the tenant: %d %s %q", status, code, message)
	}
	// Half a second on, the function has one request of its rate again, and
	// the tenant five of its own.
	clk.Advance(500 * time.Millisecond)
	if status, _, code, _ := call("pay"); status != http.StatusOK {
		t.Fatalf("a call of pay half a second later: %d %s", status, code)
	}
	if status, _, code, message := call("pay"); status != http.StatusTooManyRequests || message != "function rate limit exceeded" {
		t.Fatalf("the next call of pay: %d %s %q", status, code, message)
	}
}
