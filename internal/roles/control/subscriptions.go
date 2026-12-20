package control

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/codeq"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// subscriptionMaxConcurrencyCap bounds the per-binding worker pool size for
// unordered mode. Tenants can request any value up to this ceiling; values
// above it are clamped at create time. The cap is intentionally small for
// v0.1 — see wiki/Event-Sources-codeQ-Topics.md ("Subscription triggers") for the
// design rationale.
const subscriptionMaxConcurrencyCap = 64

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

func (s *server) createSubscription(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, _, ok := s.authorize(w, r, "cs:subscription:create")
	if !ok {
		return
	}
	var req api.CreateSubscriptionRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	rec, err := s.buildSubscription(tenant, namespace, req)
	if err != nil {
		httpx.WriteHTTP(w, refusal(err), requestID(r))
		return
	}
	// The storage refuses a second subscription to a topic (409): codeQ
	// gives each message to one consumer, so two subscriptions would split
	// the messages and each would miss the other's share.
	if err := s.store.PutSubscriptionBinding(r.Context(), rec); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "subscription.create", subscriptionResource(tenant, namespace, rec.Name),
		map[string]any{"topic": rec.Topic, "function": rec.Ref.Function, "mode": rec.Mode})
	httpx.WriteJSON(w, http.StatusCreated, rec)
}

func (s *server) readSubscription(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:subscription:read")
	if !ok {
		return
	}
	if err := validateName("subscription", name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	rec, err := s.store.GetSubscriptionBinding(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, rec)
}

func (s *server) listSubscriptions(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, _, ok := s.authorize(w, r, "cs:subscription:read")
	if !ok {
		return
	}
	out, err := s.store.ListSubscriptionBindings(r.Context(), tenant, namespace)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if out == nil {
		out = []domain.Subscription{}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"subscriptions": out})
}

func (s *server) deleteSubscription(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:subscription:delete")
	if !ok {
		return
	}
	if err := validateName("subscription", name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.DeleteSubscriptionBinding(r.Context(), tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "subscription.delete", subscriptionResource(tenant, namespace, name), nil)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "deleted"})
}

func subscriptionResource(tenant, namespace, name string) string {
	return fmt.Sprintf("subscription://%s/%s/%s", tenant, namespace, name)
}

// buildSubscription validates the request and produces the persisted record.
// Errors here surface as 400 CS_VALIDATION_FAILED so misconfigured filters or
// bad refs are rejected at create time, matching the acceptance criteria in
// issue #7.
func (s *server) buildSubscription(tenant, namespace string, req api.CreateSubscriptionRequest) (domain.Subscription, error) {
	name := strings.TrimSpace(req.Name)
	if err := validateName("subscription", name); err != nil {
		return domain.Subscription{}, err
	}
	topic := strings.TrimSpace(req.Topic)
	if topic == "" || len(topic) > 256 {
		return domain.Subscription{}, fmt.Errorf("invalid topic")
	}
	if domain.IsReservedTopic(topic) {
		return domain.Subscription{}, fmt.Errorf("topics starting with %q are reserved for the platform", domain.ReservedTopicPrefix)
	}
	if strings.TrimSpace(req.FunctionRef.Function) == "" {
		return domain.Subscription{}, fmt.Errorf("function_ref.function is required")
	}
	if err := domain.ValidateAlias(req.FunctionRef.Alias); err != nil {
		return domain.Subscription{}, err
	}
	if req.FunctionRef.Version < 0 {
		return domain.Subscription{}, fmt.Errorf("invalid function_ref.version")
	}
	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		mode = domain.SubscriptionModeOrdered
	}
	if mode != domain.SubscriptionModeOrdered && mode != domain.SubscriptionModeUnordered {
		return domain.Subscription{}, fmt.Errorf("invalid mode (must be ordered or unordered)")
	}
	if _, err := codeq.ParseFilter(req.Filter); err != nil {
		return domain.Subscription{}, err
	}
	maxConcurrency := req.MaxConcurrency
	if mode == domain.SubscriptionModeUnordered {
		if maxConcurrency <= 0 {
			maxConcurrency = s.subscriptionPoolDefault()
		}
		if maxConcurrency > subscriptionMaxConcurrencyCap {
			maxConcurrency = subscriptionMaxConcurrencyCap
		}
	} else {
		maxConcurrency = 1
	}
	return domain.Subscription{
		Tenant:         tenant,
		Namespace:      namespace,
		Name:           name,
		Topic:          topic,
		Filter:         strings.TrimSpace(req.Filter),
		Ref:            req.FunctionRef,
		Mode:           mode,
		MaxConcurrency: maxConcurrency,
		CreatedAtMS:    time.Now().UnixMilli(),
		Enabled:        true,
	}, nil
}

// subscriptionPoolDefault returns the default unordered worker pool size,
// reading the config knob with a documented fallback.
func (s *server) subscriptionPoolDefault() int {
	if v := s.cfg.CSControl.Subscriptions.WorkerPoolDefault; v > 0 {
		return v
	}
	return 4
}
