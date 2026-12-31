// Package control is the control plane of Sous: the HTTP API that creates,
// publishes, deletes and inspects functions, and manages what triggers them.
// Its handlers decode a request, authorize it, call a use case of
// internal/app and encode the answer.
package control

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/api/openapi"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/roles"
)

type server struct {
	cfg      config.Config
	store    persistence.Provider
	broker   messaging.Provider
	invoker  invoke.Invoker
	logger   *observability.Logger
	recorder *audit.Recorder
	metrics  *observability.Metrics
	// tracing continues the trace of a caller in the span of its request.
	// Nil traces nothing.
	tracing *observability.Tracing
	// runtimes are the runtimes the installation runs functions on.
	runtimes []string
	// reading is how the invocations of the control plane read what they
	// name. Its other reads keep the bounds of the storage.
	reading invocation.Reading
	// cadenceDomains are the Cadence domains of each tenant: a worker
	// binding names only a domain of its tenant.
	cadenceDomains domain.CadenceDomains
}

// Run serves the control plane role until ctx ends.
func Run(ctx context.Context, deps roles.Deps) error {
	cfg := deps.Config
	logger := observability.NewLogger("cs-control")
	auditSink, err := audit.NewSinkFromConfig(audit.Config{
		Sink:         cfg.Plugins.Audit.Sink,
		TopicPrefix:  cfg.Plugins.Audit.TopicPrefix,
		WebhookURL:   cfg.Plugins.Audit.WebhookURL,
		HMACSecret:   cfg.Plugins.Audit.HMACSecret,
		HistoryLimit: cfg.Plugins.Audit.HistoryLimit,
	}, deps.Broker, os.Stdout)
	if err != nil {
		return err
	}
	recorder := audit.NewRecorder(
		auditSink,
		deps.Store,
		logger,
		time.Duration(cfg.CSControl.Limits.ActTTLSeconds)*time.Second,
		cfg.Plugins.Audit.HistoryLimit,
	)
	s := &server{cfg: cfg, store: deps.Store, broker: deps.Broker, invoker: deps.Invoker, logger: logger, recorder: recorder, metrics: deps.Metrics, tracing: deps.Tracing, runtimes: wiredRuntimes(deps.Runtimes), reading: deps.Reading, cadenceDomains: deps.CadenceDomains}
	go s.reconcileSchedules(ctx, scheduleReconcileInterval)
	logger.Info(ctx, "cs-control starting on "+cfg.CSControl.HTTP.Addr)
	timeouts := cfg.ControlTimeouts()
	return roles.Serve(ctx, &http.Server{
		Addr:         cfg.CSControl.HTTP.Addr,
		Handler:      s.router(deps.AuthN),
		ReadTimeout:  timeouts.Read,
		WriteTimeout: timeouts.Write,
		IdleTimeout:  timeouts.Idle,
	}, cfg.ShutdownGrace())
}

func (s *server) router(authnProvider authz.Provider) http.Handler {
	r := chi.NewRouter()
	r.Use(observability.RequestIDMiddleware)
	r.Use(httpx.Recover(requestID))
	r.Use(s.metrics.Middleware("control"))
	r.Use(s.tracing.Middleware("control"))
	httpx.AnswerUnrouted(r, requestID)

	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)

	if s.cfg.MetricsAddr() == "" {
		r.Handle("/metrics", s.metrics.Handler())
	}
	r.Get("/v1/auth/provider", s.loginInfo)
	r.Get("/v1/info", s.info)
	r.Method(http.MethodGet, openapi.JSONPath, openapi.Handler())
	r.Method(http.MethodGet, openapi.YAMLPath, openapi.Handler())

	r.Group(func(pr chi.Router) {
		pr.Use(authz.AuthnMiddleware(authnProvider))
		pr.Use(s.idempotent())
		s.whoamiRoutes(pr)
		pr.Get("/v1/tenants/{tenant}/namespaces", s.listNamespaces)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions", s.createFunction)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions", s.listFunctions)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}", s.readFunction)
		pr.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}", s.deleteFunction)
		pr.Put("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/draft", s.uploadDraft)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions", s.publishVersion)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions", s.listVersions)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}", s.getVersion)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom", s.getVersionSBOM)
		pr.Put("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}", s.setAlias)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}", s.getAlias)
		pr.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}", s.deleteAlias)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases", s.listAliases)
		pr.With(s.invocationRate()).Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke", s.invokeAPI)
		pr.Get("/v1/tenants/{tenant}/activations", s.listActivations)
		pr.Get("/v1/tenants/{tenant}/activations/{activation_id}", s.getActivation)
		pr.Get("/v1/tenants/{tenant}/activations/{activation_id}/logs", s.getActivationLogs)
		pr.Get("/v1/tenants/{tenant}/activations/{activation_id}/tree", s.getActivationTree)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/schedules", s.createSchedule)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/schedules", s.listSchedules)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}", s.getSchedule)
		pr.Put("/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}", s.updateSchedule)
		pr.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}", s.deleteSchedule)
		s.workerRoutes(pr)
		s.subscriptionRoutes(pr)
		s.egressRoutes(pr)
		pr.Get("/v1/tenants/{tenant}/audit", s.getAuditHistory)
		// E5.02: tenant Ed25519 signing-key management. Rotate returns
		// the private key bytes exactly once; subsequent GETs expose
		// only the public half. See wiki/Operators-Security.md.
		pr.Post("/v1/tenants/{tenant}/signing-keys/rotate", s.rotateSigningKey)
		pr.Get("/v1/tenants/{tenant}/signing-keys/active", s.getActiveSigningKey)
		pr.Post("/v1/tenants/{tenant}/signing-keys/{kid}:revoke", s.revokeSigningKey)
	})
	return r
}

func (s *server) healthz(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusOK})
}

func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	err := s.store.Ping(r.Context())
	if err == nil {
		err = s.broker.Ping(r.Context())
	}
	if err != nil {
		httpx.WriteHTTP(w, err, observability.RequestIDFromContext(r.Context()))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusReady})
}

func (s *server) authorize(w http.ResponseWriter, r *http.Request, action string) (authz.Principal, string, string, string, bool) {
	principal, ok := authz.PrincipalFromContext(r.Context())
	if !ok {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
		return authz.Principal{}, "", "", "", false
	}
	tenant := chi.URLParam(r, "tenant")
	namespace := chi.URLParam(r, "namespace")
	name := chi.URLParam(r, "name")
	if !authz.TenantMatches(principal, tenant) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
		return authz.Principal{}, "", "", "", false
	}
	if !authz.CheckAction(principal, action) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "action denied"), requestID(r))
		return authz.Principal{}, "", "", "", false
	}
	return principal, tenant, namespace, name, true
}

func requestID(r *http.Request) string {
	return observability.RequestIDFromContext(r.Context())
}

// auditAfterCommit emits a success-outcome audit event for a
// control-plane mutation handler. Call after the kv mutation commits
// — the function name is the load-bearing contract documented in
// wiki/Operators-Observability.md (we never log a phantom mutation).
//
// principal carries the actor sub. resource is a URN-style identifier
// (e.g., fn://tenant/ns/name@v3). detail is an optional structured
// map; secret material must NOT be passed in.
func (s *server) auditAfterCommit(r *http.Request, principal authz.Principal, action, resource string, detail map[string]any) {
	if s.recorder == nil {
		return
	}
	tenant := chi.URLParam(r, "tenant")
	if principal.Tenant != "" {
		tenant = principal.Tenant
	}
	event := audit.NewEvent(tenant, principal.Sub, action, resource, audit.OutcomeSuccess)
	event.RequestID = requestID(r)
	event.Detail = detail
	_ = s.recorder.AfterCommit(r.Context(), event)
}
