package gateway

import (
	"net/http"
	"strconv"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/ratelimit"
)

// rateLimitMiddleware limits the requests whose path is an invoke route: those
// of each tenant to its rate, and those of each function to the rate of a
// function, when the installation sets one (ratelimit.Invocations). A request
// over a rate is answered 429 CS_RATE_LIMITED with a Retry-After. Requests
// that name no tenant (health, metrics and the like) pass unchanged.
func rateLimitMiddleware(limiter *ratelimit.Invocations) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			target := invokeTargetOf(r.URL.Path)
			if target.tenant == "" {
				next.ServeHTTP(w, r)
				return
			}
			if ok, refusal := limiter.Allow(target.tenant, target.namespace, target.function); !ok {
				w.Header().Set("Retry-After", strconv.Itoa(ratelimit.RetryAfterSeconds(refusal.RetryAfter)))
				httpx.WriteHTTP(w,
					cserrors.New(cserrors.CSRateLimited, refusal.Error()),
					observability.RequestIDFromContext(r.Context()))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// invokeTarget is what a /v1/web/{tenant}/{namespace}/{function}/... path
// names.
type invokeTarget struct {
	tenant, namespace, function string
}

// invokeTargetOf reads the tenant, namespace and function of a
// /v1/web/{tenant}/{namespace}/{function}/... path. A path that is not an
// invoke route names no tenant, so that health endpoints and the like are not
// counted; the parts a shorter path leaves out are empty.
func invokeTargetOf(path string) invokeTarget {
	const prefix = "/v1/web/"
	rest, ok := strings.CutPrefix(path, prefix)
	if !ok {
		return invokeTarget{}
	}
	parts := strings.SplitN(rest, "/", 4)
	part := func(i int) string {
		if i < len(parts) {
			return strings.TrimSpace(parts[i])
		}
		return ""
	}
	return invokeTarget{tenant: part(0), namespace: part(1), function: part(2)}
}
