package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/authz"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// tokens accepts a token per principal.
type tokens map[string]authz.Principal

func (tokens) Name() string { return "test" }

func (t tokens) Introspect(_ context.Context, token string) (authz.Principal, error) {
	p, ok := t[token]
	if !ok {
		return authz.Principal{}, cserrors.New(cserrors.CSAuthnInvalidToken, "token signature is not valid")
	}
	return p, nil
}

// The :invoke route limits the request rate of a tenant as the gateway does,
// counting the tenant's own callers only, and no other route is limited.
func TestTheInvokeRouteLimitsTheRateOfATenant(t *testing.T) {
	s := newControlServer(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
	s.cfg.CSHTTPGateway.RateLimits.TenantRPS = 1
	router := s.router(tokens{
		"own":   {Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}},
		"other": {Sub: "u2", Tenant: "t_other", Roles: []string{"role:admin"}},
	})
	call := func(token, method, path string) (int, http.Header, cserrors.Code) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(`{"ref":{"alias":"prod"},"mode":"async"}`))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var env struct {
			Error struct {
				Code cserrors.Code `json:"code"`
			} `json:"error"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &env)
		return rec.Code, rec.Header(), env.Error.Code
	}
	invoke := nsPath + "functions/fn1:invoke"
	for range 3 {
		if status, _, code := call("other", http.MethodPost, invoke); status != http.StatusForbidden {
			t.Fatalf("a caller of another tenant: %d %s", status, code)
		}
	}
	if status, _, code := call("own", http.MethodPost, invoke); status == http.StatusTooManyRequests {
		t.Fatalf("the first call of the tenant: %d %s", status, code)
	}
	status, header, code := call("own", http.MethodPost, invoke)
	if status != http.StatusTooManyRequests || code != cserrors.CSRateLimited || header.Get("Retry-After") != "1" {
		t.Fatalf("a call over the rate: %d %s, Retry-After %q", status, code, header.Get("Retry-After"))
	}
	if status, _, code := call("own", http.MethodGet, nsPath+"functions/fn1"); status == http.StatusTooManyRequests {
		t.Fatalf("another route: %d %s", status, code)
	}
}

// The :invoke route also limits each function to function_rps, as the gateway
// does: a function over its rate is refused alone, and the other functions
// of its tenant go on.
func TestTheInvokeRouteLimitsTheRateOfAFunction(t *testing.T) {
	s := newControlServer(&testutil.FakePersistence{}, &testutil.FakeMessaging{})
	s.cfg.CSHTTPGateway.RateLimits.TenantRPS = 10
	s.cfg.CSHTTPGateway.RateLimits.FunctionRPS = 1
	router := s.router(tokens{"own": {Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}})
	call := func(function string) (int, http.Header, cserrors.Code, string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, nsPath+"functions/"+function+":invoke", strings.NewReader(`{"ref":{"alias":"prod"},"mode":"async"}`))
		req.Header.Set("Authorization", "Bearer own")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var env struct {
			Error struct {
				Code    cserrors.Code `json:"code"`
				Message string        `json:"message"`
			} `json:"error"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &env)
		return rec.Code, rec.Header(), env.Error.Code, env.Error.Message
	}
	if status, _, code, _ := call("fn1"); status == http.StatusTooManyRequests {
		t.Fatalf("the first call of fn1: %d %s", status, code)
	}
	status, header, code, message := call("fn1")
	if status != http.StatusTooManyRequests || code != cserrors.CSRateLimited || header.Get("Retry-After") != "1" || message != "function rate limit exceeded" {
		t.Fatalf("a call of fn1 over its rate: %d %s %q, Retry-After %q", status, code, message, header.Get("Retry-After"))
	}
	if status, _, code, _ := call("fn2"); status == http.StatusTooManyRequests {
		t.Fatalf("a call of another function: %d %s", status, code)
	}
}
