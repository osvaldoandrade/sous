package control

import (
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

func (s *server) setAlias(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:alias:set")
	if !ok {
		return
	}
	if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	alias := chi.URLParam(r, "alias")
	if err := domain.ValidateAlias(alias); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	var req api.SetAliasRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if req.Version <= 0 {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "version must be positive"), requestID(r))
		return
	}
	if _, err := s.store.GetVersion(r.Context(), tenant, namespace, name, req.Version); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.SetAlias(r.Context(), tenant, namespace, name, alias, req.Version); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.alias.set", fmt.Sprintf("fn://%s/%s/%s/alias/%s", tenant, namespace, name, alias), map[string]any{"version": req.Version})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"alias": alias, "version": req.Version, "updated_at_ms": time.Now().UnixMilli()})
}

func (s *server) listAliases(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	aliases, err := s.store.ListAliases(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"aliases": aliases})
}
