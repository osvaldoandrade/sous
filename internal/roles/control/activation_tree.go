package control

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/app/activations"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// The caps of the /tree endpoint, echoed in its response so that CLIs and
// dashboards can tell a partial view. See wiki/Operators-Observability.md.
const (
	activationTreeMaxDepth = activations.MaxTreeDepth
	activationTreeMaxNodes = activations.MaxTreeNodes
)

// getActivationTree serves GET /v1/tenants/{tenant}/activations/{id}/tree:
// the activations that one started, and theirs, within the caps. Missing or
// expired records are nodes with empty function and status fields, so that
// callers still see the shape of the tree.
func (s *server) getActivationTree(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:activation:read")
	if !ok {
		return
	}
	activationID := chi.URLParam(r, "activation_id")
	tree, err := s.activationReads().Tree(r.Context(), tenant, activationID)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, activationTreeOf(activationID, tree))
}
