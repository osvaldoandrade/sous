// Package authz reads who calls the API and what they may do: the principal
// an authentication provider finds in the bearer token, and the checks of
// its tenant and actions.
package authz

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// Principal is who a request comes from: the subject of its token, the
// tenant the token belongs to, its roles and when it expires (Unix
// seconds).
type Principal struct {
	Sub    string   `json:"sub"`
	Tenant string   `json:"tenant"`
	Roles  []string `json:"roles"`
	Exp    int64    `json:"exp"`
}

// Provider reads the principal of a bearer token. Introspect fails with a
// CSError for a token it does not accept.
type Provider interface {
	Name() string
	Introspect(ctx context.Context, token string) (Principal, error)
}

type contextKey string

const principalKey contextKey = "principal"

// PrincipalFromContext returns the principal of the request, if
// AuthnMiddleware or WithPrincipal put one in ctx.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey).(Principal)
	return p, ok
}

// WithPrincipal returns a copy of ctx that carries principal.
func WithPrincipal(ctx context.Context, principal Principal) context.Context {
	return context.WithValue(ctx, principalKey, principal)
}

// AuthnMiddleware refuses a request without a bearer token the provider
// accepts, and puts the principal of the token in the context of the others.
func AuthnMiddleware(provider Provider) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			if !strings.HasPrefix(authHeader, "Bearer ") {
				httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnMissingToken, "missing bearer token"), "")
				return
			}
			token := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
			principal, err := provider.Introspect(r.Context(), token)
			if err != nil {
				httpx.WriteHTTP(w, err, "")
				return
			}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), principal)))
		})
	}
}

// CheckAction reports whether principal may perform action: an admin may do
// everything, another principal what one of its roles names, as action or
// action:<action>.
func CheckAction(principal Principal, action string) bool {
	for _, role := range principal.Roles {
		if role == "role:admin" || role == "admin" {
			return true
		}
		if role == action || role == "action:"+action {
			return true
		}
	}
	return false
}

// RequireAction refuses a request whose principal may not perform action.
// resourceFn names the resource in the refusal.
func RequireAction(action string, resourceFn func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			principal, ok := PrincipalFromContext(r.Context())
			if !ok {
				httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing in context"), "")
				return
			}
			if !CheckAction(principal, action) {
				msg := fmt.Sprintf("action denied: %s resource=%s", action, resourceFn(r))
				httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, msg), "")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequireRoleIntersection fails with CS_AUTHZ_ROLE_MISSING unless principal
// holds one of the required roles. An empty list admits no one.
func RequireRoleIntersection(required []string, principal Principal) error {
	if len(required) == 0 {
		return cserrors.New(cserrors.CSAuthzRoleMissing, "role allowlist is empty")
	}
	set := make(map[string]struct{}, len(principal.Roles))
	for _, role := range principal.Roles {
		set[role] = struct{}{}
	}
	for _, role := range required {
		if _, ok := set[role]; ok {
			return nil
		}
	}
	return cserrors.New(cserrors.CSAuthzRoleMissing, "role missing")
}

// TenantMatches reports whether principal may act on resources of tenant.
// A principal without a tenant matches no tenant: a token whose identity
// provider returned no tenant must not be usable against every tenant.
func TenantMatches(principal Principal, tenant string) bool {
	return principal.Tenant != "" && principal.Tenant == tenant
}
