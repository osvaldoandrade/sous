package control

import (
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// functionReads lists the functions of a tenant and reads their versions,
// over the server's storage.
func (s *server) functionReads() *functions.Reads {
	return functions.NewReads(s.store)
}

// namespaceOf is the wire form of the name of a namespace.
func namespaceOf(name string) api.Namespace { return api.Namespace{Name: name} }

func (s *server) listNamespaces(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	page, err := pageOf(r)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	items, next, err := s.functionReads().Namespaces(r.Context(), tenant, page)
	writeList(w, r, listOf(items, namespaceOf, next), err)
}

func (s *server) listFunctions(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	page, err := pageOf(r)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	items, next, err := s.functionReads().Functions(r.Context(), tenant, namespace, page)
	writeList(w, r, listOf(items, functionOf, next), err)
}

func (s *server) listVersions(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	page, err := pageOf(r)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	id := functions.ID{Tenant: tenant, Namespace: namespace, Name: name}
	items, next, err := s.functionReads().Versions(r.Context(), id, page)
	writeList(w, r, listOf(items, versionOf, next), err)
}

func (s *server) getVersion(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	version, err := strconv.ParseInt(chi.URLParam(r, "version"), 10, 64)
	if err != nil {
		version = 0 // not a number: refused as invalid, like any version below 1
	}
	v, err := s.functionReads().Version(r.Context(), functions.ID{Tenant: tenant, Namespace: namespace, Name: name}, version)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, versionOf(v))
}
