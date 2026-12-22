package control

import (
	"fmt"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/app/aliases"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// The routes of one alias of a function, GET and DELETE
// .../functions/{name}/aliases/{alias}. PUT, which sets it, is in
// aliases.go.

// aliasTarget returns the alias of the path, of a function that exists and
// is not deleted, or answers the error and returns false.
func (s *server) aliasTarget(w http.ResponseWriter, r *http.Request, id functions.ID) (aliases.Target, bool) {
	fn, err := s.functionService().Live(r.Context(), id)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return aliases.Target{}, false
	}
	target, err := aliases.NewTarget(fn, chi.URLParam(r, "alias"))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return aliases.Target{}, false
	}
	return target, true
}

func (s *server) getAlias(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	target, ok := s.aliasTarget(w, r, functions.ID{Tenant: tenant, Namespace: namespace, Name: name})
	if !ok {
		return
	}
	alias, err := s.aliasService().Get(r.Context(), target)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, aliasOf(alias))
}

// deleteAlias answers 204 No Content once the alias is gone.
func (s *server) deleteAlias(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:alias:delete")
	if !ok {
		return
	}
	id := functions.ID{Tenant: tenant, Namespace: namespace, Name: name}
	target, ok := s.aliasTarget(w, r, id)
	if !ok {
		return
	}
	if err := s.aliasService().Delete(r.Context(), target); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAliasDeleted(r, principal, id, target.Name())
	w.WriteHeader(http.StatusNoContent)
}

// auditAliasDeleted records the delete of an alias in the audit log.
func (s *server) auditAliasDeleted(r *http.Request, principal authz.Principal, id functions.ID, alias string) {
	s.auditAfterCommit(r, principal, "function.alias.delete", fmt.Sprintf("%s/alias/%s", functionURN(id), alias), nil)
}
