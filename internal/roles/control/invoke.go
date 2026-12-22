package control

import (
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/httpx/idempotent"
	"github.com/osvaldoandrade/sous/internal/invoke"
)

// invocations is the invocation use case of the control plane.
func (s *server) invocations() *invocation.Calls {
	ttl := time.Duration(s.cfg.CSControl.Limits.ActTTLSeconds) * time.Second
	return invocation.NewCalls(s.store, s.invoker, s.broker, uuid.NewString, invocation.WithActivationTTL(ttl), invocation.WithReading(s.reading))
}

// invokeAPI serves POST .../functions/{name}:invoke. A call that waits runs
// the function now, without a queue in between; one that does not wait is
// queued and answered at once. A mode other than sync or async is refused.
func (s *server) invokeAPI(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:invoke:api")
	if !ok {
		return
	}
	var body api.InvokeAPIRequest
	if err := httpx.ReadJSON(r, &body); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	mode, err := invocation.ParseMode(body.Mode)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	calls := s.invocations()
	target, err := calls.Resolve(r.Context(), tenant, namespace, domain.Ref{Function: name, Alias: body.Ref.Alias, Version: body.Ref.Version})
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := authz.RequireRoleIntersection(target.Version.Config.Authz.InvokeHTTPRoles, principal); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	req := calls.Request(invocation.Call{
		// With an Idempotency-Key, the activation is the one the key names,
		// so that a retry of an attempt that failed runs the same one.
		ActivationID: idempotent.KeyedID(r.Context()),
		Target:       target,
		Principal:    domain.Principal{Sub: principal.Sub, Roles: principal.Roles},
		Trigger:      domain.Trigger{Type: "api", Source: map[string]any{"path": r.URL.Path, "mode": mode}},
		Event:        body.Event,
		Deadline:     target.Deadline(time.Now()),
	})
	if mode == domain.InvokeModeAsync {
		s.enqueueInvocation(w, r, calls, req)
		return
	}
	s.runInvocation(w, r, calls, target, req)
}

// enqueueInvocation queues an invocation that nobody waits for, and answers
// with the activation it will run as, which can be read at Location at once.
func (s *server) enqueueInvocation(w http.ResponseWriter, r *http.Request, calls *invocation.Calls, req domain.InvocationRequest) {
	if err := calls.Enqueue(r.Context(), req); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	w.Header().Set("Location", activationPath(req.Tenant, req.ActivationID))
	httpx.WriteJSON(w, http.StatusAccepted, api.InvokeQueued{ActivationID: req.ActivationID, Status: api.InvokeStatusQueued})
}

// activationPath is where GET reads an activation.
func activationPath(tenant, activationID string) string {
	return "/v1/tenants/" + url.PathEscape(tenant) + "/activations/" + url.PathEscape(activationID)
}

// runInvocation runs an invocation whose caller waits, which may run for
// longer than the server's write timeout allows, and answers with its
// outcome.
func (s *server) runInvocation(w http.ResponseWriter, r *http.Request, calls *invocation.Calls, target invocation.Target, req domain.InvocationRequest) {
	if err := invoke.ExtendWriteDeadline(w, time.UnixMilli(req.DeadlineMS), s.cfg.ControlTimeouts().Write); err != nil {
		s.logger.Warn(r.Context(), "the answer of a long invocation may be cut at the write timeout: "+err.Error())
	}
	res, err := calls.Run(r.Context(), target, req)
	if err != nil {
		invoke.WriteError(w, err, requestID(r))
		return
	}
	writeInvokeResult(w, r, res)
}
