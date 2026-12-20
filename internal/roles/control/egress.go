package control

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/runtime/egress"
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
// it.
type appliedEgressPolicy struct {
	domain.EgressPolicy
	// Configured is false for a tenant without a policy of its own. Nothing
	// then limits its functions beyond their manifests' http.allowHosts and
	// the block of private addresses, which is what the policy of the
	// answer, default_deny false with no lists, does too.
	Configured bool `json:"configured"`
}

func (s *server) getEgressPolicy(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:egress:policy:read")
	if !ok {
		return
	}
	if err := domain.ValidateTenant(tenant); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	policy, err := s.store.GetEgressPolicy(r.Context(), tenant)
	switch {
	case errors.Is(err, persistence.ErrNotFound):
		// The invoker runs the functions of a tenant without a policy with
		// no tenant matcher at all (loadEgressPolicy), and so says the
		// answer.
		httpx.WriteJSON(w, http.StatusOK, appliedEgressPolicy{})
	case err != nil:
		httpx.WriteHTTP(w, err, requestID(r))
	default:
		httpx.WriteJSON(w, http.StatusOK, appliedEgressPolicy{EgressPolicy: policy, Configured: true})
	}
}

func (s *server) putEgressPolicy(w http.ResponseWriter, r *http.Request) {
	principal, tenant, _, _, ok := s.authorize(w, r, "cs:egress:policy:write")
	if !ok {
		return
	}
	if err := domain.ValidateTenant(tenant); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	// The body may be what the GET answered, configured included, which
	// the server decides, as it does updated_at_ms.
	var body appliedEgressPolicy
	if err := httpx.ReadJSON(r, &body); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	policy := body.EgressPolicy
	policy.UpdatedAtMS = 0
	if err := egress.Validate(egress.Policy{
		AllowedHosts: policy.AllowedHosts,
		AllowedCIDRs: policy.AllowedCIDRs,
		DeniedHosts:  policy.DeniedHosts,
		DefaultDeny:  policy.DefaultDeny,
	}); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "invalid egress policy: "+err.Error()), requestID(r))
		return
	}
	if err := s.store.PutEgressPolicy(r.Context(), tenant, policy); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	// Re-read so the response carries the server-stamped UpdatedAtMS.
	stored, err := s.store.GetEgressPolicy(r.Context(), tenant)
	if err != nil {
		// Treat read-after-write failure as a soft error: the write
		// landed, but we couldn't echo the timestamp. Return the
		// caller's payload as best-effort.
		stored = policy
	}
	s.auditAfterCommit(r, principal, "egress.policy.write",
		fmt.Sprintf("egress://%s", tenant),
		map[string]any{
			"allowed_hosts": len(stored.AllowedHosts),
			"allowed_cidrs": len(stored.AllowedCIDRs),
			"denied_hosts":  len(stored.DeniedHosts),
			"default_deny":  stored.DefaultDeny,
		})
	httpx.WriteJSON(w, http.StatusOK, appliedEgressPolicy{EgressPolicy: stored, Configured: true})
}
