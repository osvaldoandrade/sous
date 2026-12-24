package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/runtime"
)

// invokeHTTP checks that the caller may invoke the function, and only then
// looks for an answer that an Idempotency-Key refers to.
func (s *server) invokeHTTP(w http.ResponseWriter, r *http.Request) {
	principal, ok := authorizeInvoke(w, r)
	if !ok {
		return
	}
	calls := s.calls()
	ref := invocation.RefOf(chi.URLParam(r, "function"), chi.URLParam(r, "ref"))
	target, err := calls.Resolve(r.Context(), chi.URLParam(r, "tenant"), chi.URLParam(r, "namespace"), ref)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := authz.RequireRoleIntersection(target.Version.Config.Authz.InvokeHTTPRoles, principal); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	body, err := s.readRequest(r)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	deadline := target.Deadline(time.Now())
	run := func(w http.ResponseWriter, r *http.Request) {
		s.runInvocation(w, r, calls, invocation.Call{
			Target:       target,
			ActivationID: keyedActivation(r.Context()),
			Principal:    domain.Principal{Sub: principal.Sub, Roles: principal.Roles},
			Trigger:      httpTrigger(r),
			Event:        httpEvent(r, body),
			Deadline:     deadline,
		})
	}
	hold := time.Until(deadline) + idempotencyHoldGrace
	idempotencyMiddleware(s.idemStore, 0, hold)(http.HandlerFunc(run)).ServeHTTP(w, r)
}

// authorizeInvoke returns the caller, when it may invoke functions over HTTP
// of the tenant in the path, and refuses it otherwise.
func authorizeInvoke(w http.ResponseWriter, r *http.Request) (authz.Principal, bool) {
	principal, ok := authz.PrincipalFromContext(r.Context())
	if !ok {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
		return principal, false
	}
	if !authz.CheckAction(principal, "cs:function:invoke:http") {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "action denied"), requestID(r))
		return principal, false
	}
	if !authz.TenantMatches(principal, chi.URLParam(r, "tenant")) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
		return principal, false
	}
	return principal, true
}

// runInvocation runs the function, which must answer by the deadline of the
// call, and writes its answer.
func (s *server) runInvocation(w http.ResponseWriter, r *http.Request, calls *invocation.Calls, call invocation.Call) {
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
	if err := invoke.ExtendWriteDeadline(w, call.Deadline, s.cfg.GatewayTimeouts().Write); err != nil && s.logger != nil {
		s.logger.Warn(ctx, "the answer of a long invocation may be cut at the write timeout: "+err.Error())
	}
	result, err := calls.Run(ctx, call.Target, calls.Request(call))
	if err != nil {
		markNotRun(r.Context())
		invoke.WriteError(w, err, requestID(r))
		return
	}
	writeAnswer(w, r, result)
}

// writeAnswer writes what the function answered as the HTTP response, marked
// as the function's (api.HeaderAnswerFrom), since its body may look like the
// error envelope. A function that failed, or answered nothing, is answered
// with an error, which has no mark.
func writeAnswer(w http.ResponseWriter, r *http.Request, result domain.InvocationResult) {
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
	// After the function's headers: the mark is the gateway's to set. It is
	// stored and replayed with them for a request with an Idempotency-Key.
	w.Header().Set(api.HeaderAnswerFrom, api.AnswerFromFunction)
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

// failureCode names the failure of a function for an HTTP client: a function
// stopped at its deadline (504) or at its memory limit is told apart from one
// that threw.
func failureCode(result domain.InvocationResult) cserrors.Code {
	switch {
	case result.TimedOut():
		return cserrors.CSRuntimeTimeout
	case result.Error != nil && result.Error.Type == runtime.ErrorTypeMemoryLimit:
		return cserrors.CSRuntimeMemory
	}
	return cserrors.CSRuntimeException
}

// httpEvent is the event of the function: the request, in the shape of an
// HTTP API payload (version 2.0), with the body in base64.
func httpEvent(r *http.Request, body []byte) map[string]any {
	return map[string]any{
		"version":         "2.0",
		"routeKey":        "$default",
		"rawPath":         r.URL.Path,
		"rawQueryString":  r.URL.RawQuery,
		"headers":         flattenHeaders(r.Header),
		"requestContext":  map[string]any{"http": map[string]any{"method": r.Method, "path": r.URL.Path}},
		"body":            base64.StdEncoding.EncodeToString(body),
		"isBase64Encoded": true,
	}
}

// httpTrigger says the invocation came over HTTP, on which path and with
// which trace.
//
// When the request came from another function, the runtime's egress shim
// stamped X-CS-Parent-Activation on it. The invocation carries that
// activation along, so that the invoker records its parent and root and the
// control plane can later show the tree of calls. See
// wiki/Operators-Observability.md.
func httpTrigger(r *http.Request) domain.Trigger {
	source := map[string]any{
		"path":        r.URL.Path,
		"traceparent": r.Header.Get("traceparent"),
	}
	if parent := strings.TrimSpace(r.Header.Get(observability.ParentActivationHeader)); parent != "" {
		source["parent_activation_id"] = parent
	}
	return domain.Trigger{Type: "http", Source: source}
}
