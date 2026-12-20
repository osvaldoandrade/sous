package control

import (
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/authz"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// loginInfo answers GET /v1/auth/provider: what a client needs to get a token
// this installation accepts. All of it is public; the issuer is in every token.
func (s *server) loginInfo(w http.ResponseWriter, r *http.Request) {
	identity := s.cfg.Plugins.AuthN.Tikti
	issuer := strings.TrimRight(strings.TrimSpace(identity.IssuerURL), "/")
	httpx.WriteJSON(w, http.StatusOK, api.LoginInfo{
		Provider: s.cfg.Plugins.AuthN.Driver,
		Issuer:   issuer,
		TokenURL: issuer + tikti.TokenPath,
		Audience: strings.TrimSpace(identity.Audience),
	})
}

// whoamiRoutes registers GET /v1/auth/whoami behind the authentication of pr.
func (s *server) whoamiRoutes(pr chi.Router) {
	pr.Get("/v1/auth/whoami", s.whoami)
}

// whoami tells the caller how this installation reads the token: whose it is,
// its tenant and what it may do. It is how a client proves a login worked.
func (s *server) whoami(w http.ResponseWriter, r *http.Request) {
	principal, ok := authz.PrincipalFromContext(r.Context())
	if !ok {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
		return
	}
	roles := principal.Roles
	if roles == nil {
		roles = []string{}
	}
	httpx.WriteJSON(w, http.StatusOK, api.Whoami{Sub: principal.Sub, Tenant: principal.Tenant, Roles: roles, ExpiresAt: principal.Exp})
}
