package control

import (
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/app/aliases"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// aliasService is the aliases of functions over the server's storage.
func (s *server) aliasService() *aliases.Service {
	return aliases.New(s.store, time.Now)
}

// setAlias checks the function and the alias of the path before it reads the
// body.
func (s *server) setAlias(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:alias:set")
	if !ok {
		return
	}
	id := functions.ID{Tenant: tenant, Namespace: namespace, Name: name}
	fn, err := s.functionService().Live(r.Context(), id)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	target, err := aliases.NewTarget(fn, chi.URLParam(r, "alias"))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	var req api.SetAliasRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	alias, err := s.aliasService().Set(r.Context(), target, req.Version)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.alias.set", fmt.Sprintf("%s/alias/%s", functionURN(id), alias.Alias), map[string]any{"version": alias.Version})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"alias": alias.Alias, "version": alias.Version, "updated_at_ms": alias.UpdatedAtMS})
}

func (s *server) listAliases(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	list, err := s.aliasService().List(r.Context(), functions.ID{Tenant: tenant, Namespace: namespace, Name: name})
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"aliases": list})
}
