package control

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

func (s *server) invokeAPI(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:invoke:api")
	if !ok {
		return
	}
	var req api.InvokeAPIRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	version, err := s.store.ResolveVersion(r.Context(), tenant, namespace, name, req.Ref.Alias, req.Ref.Version)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	meta, err := s.store.GetVersion(r.Context(), tenant, namespace, name, version)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := authz.RequireRoleIntersection(meta.Config.Authz.InvokeHTTPRoles, principal); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	mode := domain.InvokeModeSync
	if strings.EqualFold(req.Mode, domain.InvokeModeAsync) {
		mode = domain.InvokeModeAsync
	}
	activationID := uuid.NewString()
	reqID := "req_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	deadline := time.Now().Add(time.Duration(meta.Config.TimeoutMS) * time.Millisecond).UnixMilli()
	inv := domain.InvocationRequest{
		ActivationID: activationID,
		RequestID:    reqID,
		Tenant:       tenant,
		Namespace:    namespace,
		Ref:          domain.Ref{Function: name, Alias: req.Ref.Alias, Version: version},
		Trigger:      domain.Trigger{Type: "api", Source: map[string]any{"path": r.URL.Path, "mode": mode}},
		Principal:    domain.Principal{Sub: principal.Sub, Roles: principal.Roles},
		DeadlineMS:   deadline,
		Event:        req.Event,
	}
	if mode == domain.InvokeModeAsync {
		// Nobody waits: the invocation goes to the queue, and an invoker
		// takes it from there. A deleted function is refused here, where
		// the caller still hears of it; the invoker's refusal would reach
		// nobody. A call that waits hears the invoker's.
		if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
			httpx.WriteHTTP(w, err, requestID(r))
			return
		}
		if err := s.broker.PublishInvocation(r.Context(), inv); err != nil {
			httpx.WriteHTTP(w, err, requestID(r))
			return
		}
		httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"activation_id": activationID, "status": "queued"})
		return
	}
	// The caller waits: the function runs now, without a queue in between,
	// and may run for longer than the server's write timeout allows.
	if err := invoke.ExtendWriteDeadline(w, time.UnixMilli(deadline), s.cfg.ControlTimeouts().Write); err != nil {
		s.logger.Warn(r.Context(), "the answer of a long invocation may be cut at the write timeout: "+err.Error())
	}
	res, err := s.invoker.Invoke(r.Context(), inv)
	if err != nil {
		var csErr *cserrors.CSError
		if errors.As(err, &csErr) && (csErr.Code == cserrors.CSConcurrencyLimit || csErr.Code == cserrors.CSTenantInflightLim) {
			w.Header().Set("Retry-After", "1")
		}
		httpx.WriteHTTP(w, err, requestID(r))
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
