package control

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/subscriptions"
	"github.com/osvaldoandrade/sous/internal/codeq"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// subscriptionRoutes wires the CRUD surface for codeQ subscription bindings.
// The route layout mirrors schedules and worker bindings to keep the API
// uniform (see wiki/Developers-REST-API.md). The control plane owns the bindings;
// the invoker role reads them on a refresh tick and runs their consumers.
func (s *server) subscriptionRoutes(pr chi.Router) {
	pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/subscriptions", s.createSubscription)
	pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/subscriptions", s.listSubscriptions)
	pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}", s.readSubscription)
	pr.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/subscriptions/{name}", s.deleteSubscription)
}

// subscriptionService is the use case of subscriptions, over the storage of
// the server and the filter grammar of the consumers.
func (s *server) subscriptionService() *subscriptions.Service {
	return subscriptions.New(s.store, checkSubscriptionFilter, s.trail(), subscriptions.Options{
		PoolDefault: s.cfg.CSControl.Subscriptions.WorkerPoolDefault,
		Now:         time.Now,
	})
}

// checkSubscriptionFilter reports whether the consumers of subscriptions can
// evaluate filter.
func checkSubscriptionFilter(filter string) error {
	_, err := codeq.ParseFilter(filter)
	return err
}

func (s *server) createSubscription(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:subscription:create")
	if !ok {
		return
	}
	var req api.CreateSubscriptionRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	rec, err := s.subscriptionService().Create(r.Context(), tenant, namespace, subscriptions.Request{
		Name:           req.Name,
		Topic:          req.Topic,
		Filter:         req.Filter,
		FunctionRef:    refToDomain(req.FunctionRef),
		Mode:           req.Mode,
		MaxConcurrency: req.MaxConcurrency,
	})
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, subscriptionOf(rec))
}

func (s *server) readSubscription(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:subscription:read")
	if !ok {
		return
	}
	rec, err := s.subscriptionService().Get(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, subscriptionOf(rec))
}

func (s *server) listSubscriptions(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:subscription:read")
	if !ok {
		return
	}
	out, err := s.subscriptionService().List(r.Context(), tenant, namespace)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, api.SubscriptionList{Subscriptions: mapSlice(out, subscriptionOf)})
}

func (s *server) deleteSubscription(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:subscription:delete")
	if !ok {
		return
	}
	if err := s.subscriptionService().Delete(r.Context(), tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusDeleted})
}
