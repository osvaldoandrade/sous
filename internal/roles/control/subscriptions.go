package control

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/app/subscriptions"
	"github.com/osvaldoandrade/sous/internal/codeq"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// subscriptionRoutes wires the routes of codeQ subscriptions: create, list,
// read, update, delete, and the :enable and :disable actions. The layout
// mirrors schedules and worker bindings to keep the API uniform (see
// wiki/Developers-REST-API.md). The control plane owns the subscriptions;
// the invoker role reads them on a refresh tick and runs their consumers.
func (s *server) subscriptionRoutes(pr chi.Router) {
	const list = "/v1/tenants/{tenant}/namespaces/{namespace}/subscriptions"
	const one = list + "/{name}"
	pr.Post(list, s.createSubscription)
	pr.Get(list, s.listSubscriptions)
	pr.Get(one, s.readSubscription)
	pr.Put(one, s.updateSubscription)
	pr.Delete(one, s.deleteSubscription)
	pr.Post(one+":enable", s.enableSubscription)
	pr.Post(one+":disable", s.disableSubscription)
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
		Ref:            refToDomain(req.Ref),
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

// listSubscriptions answers a page of the subscriptions of the namespace,
// by name, as ?limit and ?cursor ask.
func (s *server) listSubscriptions(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:subscription:read")
	if !ok {
		return
	}
	query := r.URL.Query()
	page, err := paging.Parse(query.Get("limit"), query.Get("cursor"))
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	out, next, err := s.subscriptionService().List(r.Context(), tenant, namespace, page)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, api.List[api.Subscription]{Items: mapSlice(out, subscriptionOf), NextCursor: next})
}

// updateSubscription replaces the topic, filter, mode, function and
// concurrency of a subscription.
func (s *server) updateSubscription(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:subscription:update")
	if !ok {
		return
	}
	var req api.UpdateSubscriptionRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	rec, err := s.subscriptionService().Update(r.Context(), tenant, namespace, name, subscriptions.Request{
		Topic:          req.Topic,
		Filter:         req.Filter,
		Ref:            refToDomain(req.Ref),
		Mode:           req.Mode,
		MaxConcurrency: req.MaxConcurrency,
	})
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, subscriptionOf(rec))
}

// enableSubscription is POST .../subscriptions/{name}:enable.
func (s *server) enableSubscription(w http.ResponseWriter, r *http.Request) {
	s.setSubscriptionEnabled(w, r, true)
}

// disableSubscription is POST .../subscriptions/{name}:disable.
func (s *server) disableSubscription(w http.ResponseWriter, r *http.Request) {
	s.setSubscriptionEnabled(w, r, false)
}

func (s *server) setSubscriptionEnabled(w http.ResponseWriter, r *http.Request, enabled bool) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:subscription:update")
	if !ok {
		return
	}
	rec, err := s.subscriptionService().SetEnabled(r.Context(), tenant, namespace, name, enabled)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, subscriptionOf(rec))
}

// deleteSubscription deletes a subscription and answers 204 with no body.
func (s *server) deleteSubscription(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:subscription:delete")
	if !ok {
		return
	}
	if err := s.subscriptionService().Delete(r.Context(), tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
