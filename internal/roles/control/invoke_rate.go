package control

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/authz"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/ratelimit"
)

// invocationRate is the middleware of the :invoke route that limits the
// request rate of each tenant as the gateway limits its own: the same token
// bucket per tenant, of cs_http_gateway.rate_limits.tenant_rps, in buckets of
// this router. Only a caller of the tenant in the path counts against it:
// another one goes on to the handler, which refuses it.
func (s *server) invocationRate() func(http.Handler) http.Handler {
	limiter := ratelimit.ForTenants(limits.FromConfig(&s.cfg))
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tenant := chi.URLParam(r, "tenant")
			principal, ok := authz.PrincipalFromContext(r.Context())
			if !ok || !authz.TenantMatches(principal, tenant) {
				next.ServeHTTP(w, r)
				return
			}
			if allowed, wait := limiter.Allow(tenant); !allowed {
				w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(wait)))
				httpx.WriteHTTP(w, cserrors.New(cserrors.CSRateLimited, "tenant rate limit exceeded"), requestID(r))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
