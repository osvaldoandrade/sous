package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"flag"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/limits"
	"github.com/osvaldoandrade/sous/internal/observability"
	_ "github.com/osvaldoandrade/sous/internal/plugins/drivers"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/registry"
)

type server struct {
	cfg       config.Config
	store     persistence.Provider
	broker    messaging.Provider
	idemStore idempotency.Store
}

func main() {
	var configPath string
	flag.StringVar(&configPath, "config", "config.yaml", "Path to config YAML")
	flag.Parse()

	cfg, err := config.Load(configPath)
	if err != nil {
		panic(err)
	}
	store, err := registry.NewPersistence(cfg)
	if err != nil {
		panic(err)
	}
	defer store.Close()
	broker, err := registry.NewMessaging(cfg)
	if err != nil {
		panic(err)
	}
	defer broker.Close()

	s := &server{cfg: cfg, store: store, broker: broker, idemStore: store.Idempotency()}
	if err := s.serve(); err != nil {
		panic(err)
	}
}

func (s *server) serve() error {
	authnProvider, err := registry.NewAuthN(s.cfg)
	if err != nil {
		return err
	}
	httpServer := &http.Server{
		Addr:         s.cfg.CSHTTPGateway.HTTP.Addr,
		Handler:      s.router(authnProvider),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	return httpServer.ListenAndServe()
}

func (s *server) router(authnProvider authz.Provider) http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)
	r.Use(observability.RequestIDMiddleware)

	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		api.WriteJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	r.Get("/readyz", s.readyz)
	r.Handle("/metrics", observability.MetricsHandler(prometheus.NewRegistry()))

	r.Group(func(pr chi.Router) {
		pr.Use(authz.AuthnMiddleware(authnProvider))
		pr.Use(ownTenantMiddleware)
		pr.Use(rateLimitMiddleware(newRateLimiter(rateLimitConfigFromLimits(limits.FromConfig(&s.cfg)))))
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
			cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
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
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
		return
	}
	if !authz.CheckAction(principal, "cs:function:invoke:http") {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "action denied"), requestID(r))
		return
	}
	tenant := chi.URLParam(r, "tenant")
	namespace := chi.URLParam(r, "namespace")
	function := chi.URLParam(r, "function")
	ref := chi.URLParam(r, "ref")
	if !authz.TenantMatches(principal, tenant) {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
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
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	meta, err := s.store.GetVersion(r.Context(), tenant, namespace, function, resolvedVersion)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := authz.RequireRoleIntersection(meta.Config.Authz.InvokeHTTPRoles, principal); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if len(r.URL.RawQuery) > applyDefaultLimit(s.cfg.CSHTTPGateway.Limits.MaxQueryBytes, 16*1024) {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "query string too large"), requestID(r))
		return
	}
	if estimateHeaderBytes(r.Header) > applyDefaultLimit(s.cfg.CSHTTPGateway.Limits.MaxHeaderBytes, 64*1024) {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "headers too large"), requestID(r))
		return
	}

	body, err := readBoundedBody(r, int64(s.cfg.CSHTTPGateway.Limits.MaxBodyBytes))
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			cserrors.WriteHTTP(w, cserrors.New(cserrors.CSBodyTooLarge, "request body too large"), requestID(r))
			return
		}
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	target := api.FunctionRef{Function: function, Alias: alias, Version: resolvedVersion}
	run := func(w http.ResponseWriter, r *http.Request) { s.runInvocation(w, r, principal, target, meta, body) }
	idempotencyMiddleware(s.idemStore, 0)(http.HandlerFunc(run)).ServeHTTP(w, r)
}

// runInvocation queues the invocation and writes its result.
func (s *server) runInvocation(w http.ResponseWriter, r *http.Request, principal authz.Principal, ref api.FunctionRef, meta api.VersionRecord, body []byte) {
	tenant := chi.URLParam(r, "tenant")
	activationID := activationIDFrom(r.Context())
	reqID := "req_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	deadline := time.Now().Add(time.Duration(meta.Config.TimeoutMS) * time.Millisecond).UnixMilli()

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
	// materialize an agent decision tree. See docs/14-observability.md.
	if parent := strings.TrimSpace(r.Header.Get(observability.ParentActivationHeader)); parent != "" {
		triggerSource["parent_activation_id"] = parent
	}
	invocation := api.InvocationRequest{
		ActivationID: activationID,
		RequestID:    reqID,
		Tenant:       tenant,
		Namespace:    chi.URLParam(r, "namespace"),
		Ref:          ref,
		Trigger:      api.Trigger{Type: "http", Source: triggerSource},
		Principal:    api.Principal{Sub: principal.Sub, Roles: principal.Roles},
		DeadlineMS:   deadline,
		Event:        event,
	}

	if err := s.broker.PublishInvocation(r.Context(), invocation); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}

	waitCtx, cancel := context.WithTimeout(r.Context(), time.Duration(meta.Config.TimeoutMS+250)*time.Millisecond)
	defer cancel()
	result, err := waitForResultByRequestID(waitCtx, s.store, tenant, reqID)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if result.Result == nil {
		if result.Error != nil {
			cserrors.WriteHTTP(w, cserrors.New(cserrors.CSRuntimeException, result.Error.Message), requestID(r))
			return
		}
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSRuntimeException, "missing function result"), requestID(r))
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
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	api.WriteJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

func waitForResultByRequestID(ctx context.Context, store persistence.Provider, tenant, requestID string) (api.InvocationResult, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		res, err := store.GetResultByRequestID(ctx, tenant, requestID)
		if err == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			return api.InvocationResult{}, cserrors.New(cserrors.CSCodeQTimeout, "result wait timed out")
		}
		if isResultNotReady(err) {
			select {
			case <-ctx.Done():
				return api.InvocationResult{}, cserrors.New(cserrors.CSCodeQTimeout, "result wait timed out")
			case <-ticker.C:
				continue
			}
		}
		return api.InvocationResult{}, err
	}
}

func isResultNotReady(err error) bool {
	var csErr *cserrors.CSError
	if !errors.As(err, &csErr) {
		return false
	}
	return csErr.Code == cserrors.CSCodeQTimeout && strings.Contains(csErr.Message, "result not found")
}

func requestID(r *http.Request) string {
	return observability.RequestIDFromContext(r.Context())
}

// flattenHeaders turns the request headers into the function's event. The
// Authorization header stays behind: it is the caller's credential for Sous,
// and with it the function's author could act as the caller. It would also be
// stored with the invocation in the queue. The function gets the verified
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
