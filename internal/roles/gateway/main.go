// Package gateway is the role that serves functions over HTTP: a request to
// /v1/web/{tenant}/{namespace}/{function}/{ref} runs the function, whose
// answer is the HTTP response. The caller waits, so the function runs now,
// through the invocation use case, on the invoker of this process or of
// another one.
package gateway

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/api/openapi"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/ratelimit"
	"github.com/osvaldoandrade/sous/internal/roles"
)

type server struct {
	cfg       config.Config
	store     persistence.Provider
	broker    messaging.Provider
	invoker   invoke.Invoker
	idemStore idempotency.Store
	metrics   *observability.Metrics
	// tracing continues the trace of a caller in the span of its request.
	// Nil traces nothing.
	tracing *observability.Tracing
	logger  *observability.Logger
	// reading is how the gateway reads what an invocation names.
	reading invocation.Reading
	// now is the clock the request rates are counted on: time.Now when nil.
	now func() time.Time
}

// Run serves the HTTP gateway role until ctx ends.
func Run(ctx context.Context, deps roles.Deps) error {
	s := &server{
		cfg: deps.Config, store: deps.Store, broker: deps.Broker, invoker: deps.Invoker, idemStore: deps.Store.Idempotency(),
		metrics: deps.Metrics, tracing: deps.Tracing, logger: observability.NewLogger("cs-http-gateway"), reading: deps.Reading,
	}
	return roles.Serve(ctx, s.httpServer(s.router(deps.AuthN)), s.cfg.ShutdownGrace())
}

// calls is the invocation use case of the gateway.
func (s *server) calls() *invocation.Calls {
	return invocation.NewCalls(s.store, s.invoker, s.broker, uuid.NewString, invocation.WithReading(s.reading))
}

// rates is the limiter of the request rates the installation sets, counted
// on the clock of the server.
func (s *server) rates() *ratelimit.Invocations {
	var opts []ratelimit.Option
	if s.now != nil {
		opts = append(opts, ratelimit.WithClock(s.now))
	}
	return ratelimit.ForInvocations(limits.FromConfig(&s.cfg), opts...)
}

// httpServer is the gateway's listener, with the configured timeouts.
func (s *server) httpServer(handler http.Handler) *http.Server {
	timeouts := s.cfg.GatewayTimeouts()
	return &http.Server{
		Addr:         s.cfg.CSHTTPGateway.HTTP.Addr,
		Handler:      handler,
		ReadTimeout:  timeouts.Read,
		WriteTimeout: timeouts.Write,
		IdleTimeout:  timeouts.Idle,
	}
}

func (s *server) router(authnProvider authz.Provider) http.Handler {
	r := chi.NewRouter()
	r.Use(observability.RequestIDMiddleware)
	r.Use(httpx.Recover(requestID))
	r.Use(s.metrics.Middleware("gateway"))
	r.Use(s.tracing.Middleware("gateway"))
	httpx.AnswerUnrouted(r, requestID)

	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)
	r.Method(http.MethodGet, openapi.JSONPath, openapi.Handler())
	r.Method(http.MethodGet, openapi.YAMLPath, openapi.Handler())
	if s.cfg.MetricsAddr() == "" {
		r.Handle("/metrics", s.metrics.Handler())
	}

	r.Group(func(pr chi.Router) {
		pr.Use(authz.AuthnMiddleware(authnProvider))
		pr.Use(ownTenantMiddleware)
		pr.Use(rateLimitMiddleware(s.rates()))
		pr.HandleFunc("/v1/web/{tenant}/{namespace}/{function}/{ref}", s.invokeHTTP)
		pr.HandleFunc("/v1/web/{tenant}/{namespace}/{function}/{ref}/*", s.invokeHTTP)
	})

	return r
}

// ownTenantMiddleware refuses callers of other tenants before anything is
// counted against the tenant in the URL, such as its request rate.
func ownTenantMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := authz.PrincipalFromContext(r.Context())
		if !ok || !authz.TenantMatches(principal, chi.URLParam(r, "tenant")) {
			httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *server) healthz(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusOK})
}

// readyz says whether the gateway can serve calls: whether it reaches the
// storage, which every call reads. The queue is not asked: every call of the
// gateway has a caller that waits and goes straight to an invoker, so an
// outage of the queue must not take the gateway out of the load balancer.
func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, api.Status{Status: api.StatusReady})
}

func requestID(r *http.Request) string {
	return observability.RequestIDFromContext(r.Context())
}
