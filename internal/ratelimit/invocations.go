package ratelimit

import (
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/limits"
)

// Scope is the rate a request went over.
type Scope string

// The rates of Invocations.
const (
	// ScopeTenant is the request rate of a tenant
	// (cs_http_gateway.rate_limits.tenant_rps).
	ScopeTenant Scope = "tenant"
	// ScopeFunction is the request rate of one function of a tenant
	// (cs_http_gateway.rate_limits.function_rps).
	ScopeFunction Scope = "function"
)

// Refusal is why a request may not go on: the rate it went over, and how long
// until it would not.
type Refusal struct {
	Scope      Scope
	RetryAfter time.Duration
}

// Error says which rate the request went over, as the 429 answer says it.
func (r Refusal) Error() string { return string(r.Scope) + " rate limit exceeded" }

// Invocations limits the invocations a router takes: those of each tenant to
// its rate, and, when the installation sets one, those of each function of a
// tenant to the rate of a function on top. A function is named by its
// tenant, its namespace and its name; the alias or version it is called by
// does not count.
type Invocations struct {
	tenants *Limiter
	// functions is nil when there is no rate per function.
	functions *Limiter
}

// ForInvocations returns the limiter of the rates an installation sets:
// tenant_rps for each tenant, as ForTenants, and function_rps for each
// function, in bursts of as many, when it is above 0. Without it a function
// may take the whole rate of its tenant.
func ForInvocations(l limits.Limits, opts ...Option) *Invocations {
	in := &Invocations{tenants: ForTenants(l, opts...)}
	if l.FunctionRPS > 0 {
		in.functions = New(float64(l.FunctionRPS), l.FunctionRPS, opts...)
	}
	return in
}

// Allow reports whether an invocation of function, of namespace in tenant,
// may go on, and when it may not, why. The tenant's token is taken first,
// so that requests refused for the rate of their tenant make no bucket for
// the functions they name; a request the function's bucket then refuses
// gives the tenant's token back, so that a function over its own rate does
// not use up the rate of the other functions of its tenant.
func (in *Invocations) Allow(tenant, namespace, function string) (bool, Refusal) {
	if ok, wait := in.tenants.Allow(tenant); !ok {
		return false, Refusal{Scope: ScopeTenant, RetryAfter: wait}
	}
	if in.functions == nil {
		return true, Refusal{}
	}
	if ok, wait := in.functions.Allow(functionKey(tenant, namespace, function)); !ok {
		in.tenants.Refund(tenant)
		return false, Refusal{Scope: ScopeFunction, RetryAfter: wait}
	}
	return true, Refusal{}
}

// functionKey is the key of the bucket of a function. No name holds a NUL.
func functionKey(tenant, namespace, function string) string {
	return strings.Join([]string{tenant, namespace, function}, "\x00")
}
