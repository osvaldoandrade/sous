package control

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/cadence"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	cadencewire "github.com/osvaldoandrade/sous/internal/cadence"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// workerRoutes are the routes of the Cadence worker bindings of a namespace.
func (s *server) workerRoutes(pr chi.Router) {
	const workers = "/v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers"
	pr.Post(workers, s.createWorkerBinding)
	pr.Get(workers, s.listWorkerBindings)
	pr.Get(workers+"/{name}", s.getWorkerBinding)
	pr.Put(workers+"/{name}", s.updateWorkerBinding)
	pr.Delete(workers+"/{name}", s.deleteWorkerBinding)
}

func (s *server) createWorkerBinding(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:cadence:worker:create")
	if !ok {
		return
	}
	req, ok := readWorkerRequest(w, r)
	if !ok {
		return
	}
	rec, err := s.workerService().CreateWorker(r.Context(), tenant, namespace, req)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, workerBindingOf(rec))
}

func (s *server) updateWorkerBinding(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:cadence:worker:update")
	if !ok {
		return
	}
	req, ok := readWorkerRequest(w, r)
	if !ok {
		return
	}
	rec, err := s.workerService().UpdateWorker(r.Context(), tenant, namespace, name, req)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, workerBindingOf(rec))
}

func (s *server) getWorkerBinding(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:cadence:worker:read")
	if !ok {
		return
	}
	rec, err := s.workerService().GetWorker(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, workerBindingOf(rec))
}

func (s *server) listWorkerBindings(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:cadence:worker:read")
	if !ok {
		return
	}
	query := r.URL.Query()
	page, err := paging.Parse(query.Get("limit"), query.Get("cursor"))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	out, next, err := s.workerService().ListWorkers(r.Context(), tenant, namespace, page)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, api.List[api.WorkerBinding]{Items: mapSlice(out, workerBindingOf), NextCursor: next})
}

func (s *server) deleteWorkerBinding(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:cadence:worker:delete")
	if !ok {
		return
	}
	if err := s.workerService().DeleteWorker(r.Context(), tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// workerService is the use case of worker bindings, over the storage of the
// server, the codecs of the poller and the Cadence domains of the tenants.
func (s *server) workerService() *cadence.Service {
	return cadence.New(s.store, s.trail(), cadence.Options{
		MaxInflightTasksDefault: s.cfg.CSCadencePoller.Limits.MaxInflightTasksDefault,
		CodecKnown:              cadencewire.IsCodecRegistered,
		Domains:                 s.cadenceDomains,
	})
}

// readWorkerRequest decodes the body of a create or an update of a worker
// binding. It answers the error of ReadJSON itself when the body cannot be
// read.
func readWorkerRequest(w http.ResponseWriter, r *http.Request) (cadence.WorkerRequest, bool) {
	var req api.CreateWorkerBindingRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return cadence.WorkerRequest{}, false
	}
	return workerRequest(req), true
}

// workerRequest is the request of the worker bindings use case for the body
// of POST or PUT .../cadence/workers.
func workerRequest(req api.CreateWorkerBindingRequest) cadence.WorkerRequest {
	return cadence.WorkerRequest{
		Name:             req.Name,
		Domain:           req.Domain,
		Tasklist:         req.Tasklist,
		WorkerID:         req.WorkerID,
		ActivityMap:      refsToDomain(req.ActivityMap),
		ActivityPollers:  req.Pollers.Activity,
		MaxInflightTasks: req.Limits.MaxInflightTasks,
		Kind:             req.Kind,
		InputCodec:       req.InputCodec,
		OutputCodec:      req.OutputCodec,
		Enabled:          req.Enabled,
	}
}
