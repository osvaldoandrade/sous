package control

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/app/egress"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// egressRoutes wires the per-tenant egress allowlist CRUD surface
// (roadmap E6.02). Routes mirror the other tenant-scoped, non-namespaced
// resources (e.g. signing keys) so the API surface stays uniform — see
// wiki/Developers-REST-API.md "Egress policy".
func (s *server) egressRoutes(pr chi.Router) {
	pr.Get("/v1/tenants/{tenant}/egress-policy", s.getEgressPolicy)
	pr.Put("/v1/tenants/{tenant}/egress-policy", s.putEgressPolicy)
}

// appliedEgressPolicy is what the egress routes answer: the policy that
// applies to the functions of the tenant, and whether the tenant configured
// it (egress.Applied).
type appliedEgressPolicy struct {
	domain.EgressPolicy
	// Configured is false for a tenant without a policy of its own.
	Configured bool `json:"configured"`
}

// egressService is the use case of egress policies, over the storage of the
// server.
func (s *server) egressService() *egress.Service {
	return egress.New(s.store, s.trail())
}

func (s *server) getEgressPolicy(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:egress:policy:read")
	if !ok {
		return
	}
	applied, err := s.egressService().Get(r.Context(), tenant)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, appliedEgressPolicy{EgressPolicy: applied.Policy, Configured: applied.Configured})
}

func (s *server) putEgressPolicy(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:egress:policy:write")
	if !ok {
		return
	}
	// A tenant that is not one is refused before its body is read.
	if err := egress.ValidateTenant(tenant); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	// The body may be what the GET answered, configured included, which
	// the server decides, as it does updated_at_ms.
	var body appliedEgressPolicy
	if err := httpx.ReadJSON(r, &body); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	applied, err := s.egressService().Put(r.Context(), tenant, body.EgressPolicy)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, appliedEgressPolicy{EgressPolicy: applied.Policy, Configured: applied.Configured})
}
