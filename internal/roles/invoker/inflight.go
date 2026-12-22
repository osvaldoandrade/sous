package invoker

import (
	"os"
	"strconv"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/limits"
)

// newTenantInflight returns the per-tenant cap on concurrent activations in
// this invoker, capacity places each or, without a positive capacity,
// limits.DefaultTenantMaxInflight. It complements the places of the whole
// invoker, so that a single tenant cannot take every one of them.
func newTenantInflight(capacity int) *invocation.TenantShares {
	if capacity <= 0 {
		capacity = limits.DefaultTenantMaxInflight
	}
	return invocation.NewTenantShares(capacity)
}

// tenantInflightCapacity returns the per-tenant inflight cap. It is
// independent of the global worker pool capacity: a single tenant must not
// be able to exhaust the pool for everyone else. The CS_INVOKER_TENANT_INFLIGHT
// env var allows an operator override without a config-schema change. See
// wiki/Operators-Capacity-and-Limits.md.
func tenantInflightCapacity() int {
	if v := os.Getenv("CS_INVOKER_TENANT_INFLIGHT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return limits.DefaultTenantMaxInflight
}
