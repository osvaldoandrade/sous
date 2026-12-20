package gateway

import (
	"net/http"
	"strconv"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/ratelimit"
)

// rateLimitConfig captures the per-tenant token-bucket parameters. RPS is the
// steady-state replenishment rate and Burst is the maximum bucket capacity.
// Zero or negative values fall back to the documented defaults in
// internal/limits.
type rateLimitConfig struct {
	TenantRPS   float64
	TenantBurst int
}

// rateLimitConfigFromLimits projects a limits.Limits value into the
// middleware configuration. Burst defaults to TenantRPS when no explicit
// burst is documented (matches the contract in wiki/Operators-Capacity-and-Limits.md).
func rateLimitConfigFromLimits(l limits.Limits) rateLimitConfig {
	rps := float64(l.TenantRPS)
	if rps <= 0 {
		rps = float64(limits.DefaultTenantRPS)
	}
	burst := l.TenantRPS
	if burst <= 0 {
		burst = limits.DefaultTenantRPS
	}
	return rateLimitConfig{TenantRPS: rps, TenantBurst: burst}
}

// rateLimiter is the per-tenant rate limiter of the gateway.
type rateLimiter = ratelimit.Limiter

// newRateLimiter constructs the rate limiter of cfg.
func newRateLimiter(cfg rateLimitConfig, opts ...ratelimit.Option) *rateLimiter {
	return ratelimit.New(cfg.TenantRPS, cfg.TenantBurst, opts...)
}

// rateLimitMiddleware enforces a per-tenant token bucket on all requests
// whose path matches the gateway invoke prefix. Requests that do not embed a
// tenant (health/metrics/etc.) are passed through unchanged.
func rateLimitMiddleware(limiter *rateLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tenant := tenantFromInvokePath(r.URL.Path)
			if tenant == "" {
				next.ServeHTTP(w, r)
				return
			}
			ok, retry := limiter.Allow(tenant)
			if !ok {
				w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(retry)))
				httpx.WriteHTTP(w,
					cserrors.New(cserrors.CSRateLimited, "tenant rate limit exceeded"),
					observability.RequestIDFromContext(r.Context()))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// tenantFromInvokePath extracts {tenant} from a /v1/web/{tenant}/... URL.
// Returns "" when the path is not an invoke route so health endpoints and
// other middleware-irrelevant paths bypass quota accounting.
func tenantFromInvokePath(path string) string {
	const prefix = "/v1/web/"
	if !strings.HasPrefix(path, prefix) {
		return ""
	}
	rest := strings.TrimPrefix(path, prefix)
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		return strings.TrimSpace(rest)
	}
	return strings.TrimSpace(rest[:slash])
}
