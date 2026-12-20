package control

import (
	"net/http"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/cadence"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

func (s *server) createWorkerBinding(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:cadence:worker:create")
	if !ok {
		return
	}
	var req api.CreateWorkerBindingRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	rec, err := s.workerService().CreateWorker(r.Context(), tenant, namespace, workerRequest(req))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, workerBindingOf(rec))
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
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusDeleted})
}

// workerService is the use case of worker bindings, over the storage of the
// server.
func (s *server) workerService() *cadence.Service {
	return cadence.New(s.store, s.trail(), cadence.Options{
		MaxInflightTasksDefault: s.cfg.CSCadencePoller.Limits.MaxInflightTasksDefault,
	})
}

// workerRequest is the request of the worker bindings use case for the body
// of POST .../cadence/workers. The codecs of the body are not taken: the
// bindings use JSON.
func workerRequest(req api.CreateWorkerBindingRequest) cadence.WorkerRequest {
	return cadence.WorkerRequest{
		Name:             req.Name,
		Domain:           req.Domain,
		Tasklist:         req.Tasklist,
		WorkerID:         req.WorkerID,
		ActivityMap:      refsToDomain(req.ActivityMap),
		ActivityPollers:  req.Pollers.Activity,
		MaxInflightTasks: req.Limits.MaxInflightTasks,
	}
}
