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
// request rate as the gateway limits its own: the same token bucket per
// tenant, of cs_http_gateway.rate_limits.tenant_rps, and per function, of
// function_rps when it is set, in buckets of this router. Only a caller of
// the tenant in the path counts against it: another one goes on to the
// handler, which refuses it.
func (s *server) invocationRate() func(http.Handler) http.Handler {
	limiter := ratelimit.ForInvocations(limits.FromConfig(&s.cfg))
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tenant := chi.URLParam(r, "tenant")
			principal, ok := authz.PrincipalFromContext(r.Context())
			if !ok || !authz.TenantMatches(principal, tenant) {
				next.ServeHTTP(w, r)
				return
			}
			if allowed, refusal := limiter.Allow(tenant, chi.URLParam(r, "namespace"), chi.URLParam(r, "name")); !allowed {
				w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(refusal.RetryAfter)))
				httpx.WriteHTTP(w, cserrors.New(cserrors.CSRateLimited, refusal.Error()), requestID(r))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
