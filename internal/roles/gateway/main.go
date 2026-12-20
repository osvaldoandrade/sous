package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api/openapi"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

type server struct {
	cfg       config.Config
	store     persistence.Provider
	broker    messaging.Provider
	invoker   invoke.Invoker
	idemStore idempotency.Store
	metrics   *observability.Metrics
	logger    *observability.Logger
}

// Run serves the HTTP gateway role until ctx ends.
func Run(ctx context.Context, deps roles.Deps) error {
	s := &server{
		cfg: deps.Config, store: deps.Store, broker: deps.Broker, invoker: deps.Invoker, idemStore: deps.Store.Idempotency(),
		metrics: deps.Metrics, logger: observability.NewLogger("cs-http-gateway"),
	}
	return roles.Serve(ctx, s.httpServer(s.router(deps.AuthN)), s.cfg.ShutdownGrace())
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
	r.Use(middleware.Recoverer)
	r.Use(observability.RequestIDMiddleware)
	r.Use(s.metrics.Middleware("gateway"))

	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	r.Get("/readyz", s.readyz)
	r.Method(http.MethodGet, openapi.JSONPath, openapi.Handler())
	r.Method(http.MethodGet, openapi.YAMLPath, openapi.Handler())
	r.Handle("/metrics", s.metrics.Handler())

	r.Group(func(pr chi.Router) {
		pr.Use(authz.AuthnMiddleware(authnProvider))
		pr.Use(ownTenantMiddleware)
		pr.Use(rateLimitMiddleware(newRateLimiter(rateLimitConfigFromLimits(limits.FromConfig(&s.cfg)))))
		pr.HandleFunc("/v1/web/{tenant}/{namespace}/{function}/{ref}", s.invokeHTTP)
		pr.HandleFunc("/v1/web/{tenant}/{namespace}/{function}/{ref}/*", s.invokeHTTP)
	})

	return r
}

// failureCode names the failure of a function for an HTTP client: a function
// stopped at its deadline or at its memory limit is told apart from one that
// threw.
func failureCode(result domain.InvocationResult) cserrors.Code {
	switch {
	case result.Status == "timeout":
		return cserrors.CSRuntimeTimeout
	case result.Error != nil && result.Error.Type == runtime.ErrorTypeMemoryLimit:
		return cserrors.CSRuntimeMemory
	}
	return cserrors.CSRuntimeException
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

// invokeHTTP checks that the caller may invoke the function, and only then
// looks for an answer that an Idempotency-Key refers to.
func (s *server) invokeHTTP(w http.ResponseWriter, r *http.Request) {
	principal, ok := authz.PrincipalFromContext(r.Context())
	if !ok {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
		return
	}
	if !authz.CheckAction(principal, "cs:function:invoke:http") {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "action denied"), requestID(r))
		return
	}
	tenant := chi.URLParam(r, "tenant")
	namespace := chi.URLParam(r, "namespace")
	function := chi.URLParam(r, "function")
	ref := chi.URLParam(r, "ref")
	if !authz.TenantMatches(principal, tenant) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
		return
	}

	var version int64
	alias := ""
	if parsed, err := strconv.ParseInt(ref, 10, 64); err == nil && parsed > 0 {
		version = parsed
	} else {
		alias = ref
	}
	resolvedVersion, err := s.store.ResolveVersion(r.Context(), tenant, namespace, function, alias, version)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	meta, err := s.store.GetVersion(r.Context(), tenant, namespace, function, resolvedVersion)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := authz.RequireRoleIntersection(meta.Config.Authz.InvokeHTTPRoles, principal); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if len(r.URL.RawQuery) > applyDefaultLimit(s.cfg.CSHTTPGateway.Limits.MaxQueryBytes, 16*1024) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "query string too large"), requestID(r))
		return
	}
	if estimateHeaderBytes(r.Header) > applyDefaultLimit(s.cfg.CSHTTPGateway.Limits.MaxHeaderBytes, 64*1024) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "headers too large"), requestID(r))
		return
	}

	body, err := readBoundedBody(r, int64(s.cfg.CSHTTPGateway.Limits.MaxBodyBytes))
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			httpx.WriteHTTP(w, cserrors.New(cserrors.CSBodyTooLarge, "request body too large"), requestID(r))
			return
		}
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	target := domain.Ref{Function: function, Alias: alias, Version: resolvedVersion}
	deadline := time.Now().Add(time.Duration(meta.Config.TimeoutMS) * time.Millisecond)
	run := func(w http.ResponseWriter, r *http.Request) { s.runInvocation(w, r, principal, target, deadline, body) }
	hold := time.Until(deadline) + idempotencyHoldGrace
	idempotencyMiddleware(s.idemStore, 0, hold)(http.HandlerFunc(run)).ServeHTTP(w, r)
}

// runInvocation runs the function, which must answer by deadline, and writes
// its result.
func (s *server) runInvocation(w http.ResponseWriter, r *http.Request, principal authz.Principal, ref domain.Ref, deadline time.Time, body []byte) {
	tenant := chi.URLParam(r, "tenant")
	activationID := activationIDFrom(r.Context())
	reqID := "req_" + strings.ReplaceAll(uuid.NewString(), "-", "")

	event := map[string]any{
		"version":         "2.0",
		"routeKey":        "$default",
		"rawPath":         r.URL.Path,
		"rawQueryString":  r.URL.RawQuery,
		"headers":         flattenHeaders(r.Header),
		"requestContext":  map[string]any{"http": map[string]any{"method": r.Method, "path": r.URL.Path}},
		"body":            base64.StdEncoding.EncodeToString(body),
		"isBase64Encoded": true,
	}

	triggerSource := map[string]any{
		"path":        r.URL.Path,
		"traceparent": r.Header.Get("traceparent"),
	}
	// Propagate the calling activation when this invoke originated from
	// another cs function. The runtime egress shim stamps
	// X-CS-Parent-Activation on outbound HTTP calls; we forward the value
	// onto the new InvocationRequest so the invoker can persist
	// ParentActivationID/RootActivationID and the control plane can later
	// materialize an agent decision tree. See wiki/Operators-Observability.md.
	if parent := strings.TrimSpace(r.Header.Get(observability.ParentActivationHeader)); parent != "" {
		triggerSource["parent_activation_id"] = parent
	}
	invocation := domain.InvocationRequest{
		ActivationID: activationID,
		RequestID:    reqID,
		Tenant:       tenant,
		Namespace:    chi.URLParam(r, "namespace"),
		Ref:          ref,
		Trigger:      domain.Trigger{Type: "http", Source: triggerSource},
		Principal:    domain.Principal{Sub: principal.Sub, Roles: principal.Roles},
		DeadlineMS:   deadline.UnixMilli(),
		Event:        event,
	}

	// The function runs now, in this process or on an invoker it reaches
	// directly. When the client goes away the request's context ends and
	// the function is interrupted. Not so for a request with an
	// Idempotency-Key: its client means to ask again and get the answer of
	// this one run, so the run goes on to its end.
	ctx := r.Context()
	if keyed(ctx) {
		ctx = context.WithoutCancel(ctx)
	}
	// The function may run for longer than the server's write timeout
	// allows for the whole request.
	if err := invoke.ExtendWriteDeadline(w, deadline, s.cfg.GatewayTimeouts().Write); err != nil && s.logger != nil {
		s.logger.Warn(ctx, "the answer of a long invocation may be cut at the write timeout: "+err.Error())
	}
	result, err := s.invoker.Invoke(ctx, invocation)
	if err != nil {
		markNotRun(r.Context())
		writeInvokeError(w, err, requestID(r))
		return
	}
	if result.Result == nil {
		if result.Error != nil {
			httpx.WriteHTTP(w, cserrors.New(failureCode(result), result.Error.Message), requestID(r))
			return
		}
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSRuntimeException, "missing function result"), requestID(r))
		return
	}

	for k, v := range result.Result.Headers {
		w.Header().Set(k, v)
	}
	w.WriteHeader(result.Result.StatusCode)
	if result.Result.IsBase64Encoded {
		decoded, err := base64.StdEncoding.DecodeString(result.Result.Body)
		if err == nil {
			_, _ = w.Write(decoded)
			return
		}
	}
	_, _ = w.Write([]byte(result.Result.Body))
}

func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	err := s.store.Ping(r.Context())
	if err == nil {
		err = s.broker.Ping(r.Context())
	}
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

// writeInvokeError answers an invocation that did not run. A refusal for
// lack of room tells the client when to come back.
func writeInvokeError(w http.ResponseWriter, err error, reqID string) {
	var csErr *cserrors.CSError
	if errors.As(err, &csErr) && (csErr.Code == cserrors.CSConcurrencyLimit || csErr.Code == cserrors.CSTenantInflightLim) {
		w.Header().Set("Retry-After", "1")
	}
	httpx.WriteHTTP(w, err, reqID)
}

func requestID(r *http.Request) string {
	return observability.RequestIDFromContext(r.Context())
}

// flattenHeaders turns the request headers into the function's event. The
// Authorization header stays behind: it is the caller's credential for Sous,
// and with it the function's author could act as the caller. It would also
// travel to the invoker with the invocation. The function gets the verified
// caller in ctx.principal.
func flattenHeaders(header http.Header) map[string]string {
	out := make(map[string]string, len(header))
	for k, values := range header {
		if strings.EqualFold(k, "Authorization") {
			continue
		}
		if len(values) > 0 {
			out[strings.ToLower(k)] = strings.Join(values, ",")
		}
	}
	return out
}

// errBodyTooLarge is returned by readBoundedBody when the incoming request body
// exceeds the configured max. Callers map it to CS_BODY_TOO_LARGE / HTTP 413.
var errBodyTooLarge = errors.New("request body too large")

func readBoundedBody(r *http.Request, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = 6 * 1024 * 1024
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		return nil, errBodyTooLarge
	}
	return body, nil
}

func applyDefaultLimit(v, defaultValue int) int {
	if v <= 0 {
		return defaultValue
	}
	return v
}

func estimateHeaderBytes(header http.Header) int {
	size := 0
	for key, values := range header {
		size += len(key) + 2
		for idx, value := range values {
			size += len(value)
			if idx < len(values)-1 {
				size++
			}
		}
		size += 2
	}
	return size
}
