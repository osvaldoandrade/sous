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

// activationTreeNode is the JSON shape returned by the /tree endpoint. It
// is intentionally compact: only the per-node identity, lifecycle, and
// trigger fields needed to draw an ASCII / web tree. Full activation
// records remain reachable via GET /v1/tenants/{tenant}/activations/{id}.
type activationTreeNode struct {
	ActivationID       string                `json:"activation_id"`
	ParentActivationID string                `json:"parent_activation_id,omitempty"`
	RootActivationID   string                `json:"root_activation_id,omitempty"`
	Function           string                `json:"function,omitempty"`
	Version            int64                 `json:"version,omitempty"`
	TriggerType        string                `json:"trigger_type,omitempty"`
	Status             string                `json:"status,omitempty"`
	StartMS            int64                 `json:"start_ms,omitempty"`
	DurationMS         int64                 `json:"duration_ms,omitempty"`
	Children           []*activationTreeNode `json:"children,omitempty"`
}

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
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"activation_id": activationID,
		"tree":          treeNodeOf(tree.Root),
		"truncated":     tree.Truncated,
		"max_depth":     activationTreeMaxDepth,
		"max_nodes":     activationTreeMaxNodes,
	})
}

// treeNodeOf is the JSON shape of a node and its children.
func treeNodeOf(n *activations.Node) *activationTreeNode {
	out := &activationTreeNode{
		ActivationID:       n.ActivationID,
		ParentActivationID: n.ParentActivationID,
		RootActivationID:   n.RootActivationID,
		Function:           n.Function,
		Version:            n.Version,
		TriggerType:        n.TriggerType,
		Status:             n.Status,
		StartMS:            n.StartMS,
		DurationMS:         n.DurationMS,
	}
	for _, child := range n.Children {
		out.Children = append(out.Children, treeNodeOf(child))
	}
	return out
}
