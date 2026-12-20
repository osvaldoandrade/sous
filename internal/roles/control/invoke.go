package control

import (
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
)

// invocations is the invocation use case of the control plane.
func (s *server) invocations() *invocation.Calls {
	return invocation.NewCalls(s.store, s.invoker, s.broker, uuid.NewString)
}

// invokeAPI serves POST .../functions/{name}:invoke. A call that waits runs
// the function now, without a queue in between; one that does not wait is
// queued and answered at once.
func (s *server) invokeAPI(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:invoke:api")
	if !ok {
		return
	}
	var body api.InvokeAPIRequest
	if err := httpx.ReadJSON(r, &body); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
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
	mode := invocation.ModeOf(body.Mode)
	req := calls.Request(invocation.Call{
		Target:    target,
		Principal: domain.Principal{Sub: principal.Sub, Roles: principal.Roles},
		Trigger:   domain.Trigger{Type: "api", Source: map[string]any{"path": r.URL.Path, "mode": mode}},
		Event:     body.Event,
		Deadline:  target.Deadline(time.Now()),
	})
	if mode == domain.InvokeModeAsync {
		s.enqueueInvocation(w, r, calls, req)
		return
	}
	s.runInvocation(w, r, calls, target, req)
}

// enqueueInvocation queues an invocation that nobody waits for, and answers
// with the activation it will run as.
func (s *server) enqueueInvocation(w http.ResponseWriter, r *http.Request, calls *invocation.Calls, req domain.InvocationRequest) {
	if err := calls.Enqueue(r.Context(), req); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"activation_id": req.ActivationID, "status": "queued"})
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
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"activation_id": res.ActivationID,
		"status":        res.Status,
		"result":        res.Result,
		"duration_ms":   res.DurationMS,
		"error":         res.Error,
	})
}
