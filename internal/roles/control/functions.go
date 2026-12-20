package control

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// functionService is the lifecycle of functions over the server's storage,
// with its limits.
func (s *server) functionService() *functions.Service {
	limits := s.cfg.CSControl.Limits
	return functions.New(s.store, functions.UnscheduleFunc(s.unschedule), functions.Options{
		DraftTTL:       time.Duration(limits.DraftTTLSeconds) * time.Second,
		MaxBundleBytes: limits.MaxBundleBytes,
		NewID:          func() string { return strings.ReplaceAll(uuid.NewString(), "-", "") },
	})
}

// functionURN is the audit resource of a function.
func functionURN(id functions.ID) string {
	return fmt.Sprintf("fn://%s/%s/%s", id.Tenant, id.Namespace, id.Name)
}

func (s *server) createFunction(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, _, ok := s.authorize(w, r, "cs:function:create")
	if !ok {
		return
	}
	var req api.CreateFunctionRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	stored, created, err := s.functionService().Create(r.Context(), functions.Spec{
		Tenant: tenant, Namespace: namespace, Name: req.Name,
		Runtime: req.Runtime, Entry: req.Entry, Handler: req.Handler,
	})
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		id := functions.ID{Tenant: tenant, Namespace: namespace, Name: stored.Name}
		s.auditAfterCommit(r, principal, "function.create", functionURN(id), map[string]any{"runtime": stored.Runtime})
	}
	httpx.WriteJSON(w, status, stored)
}

func (s *server) readFunction(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	id := functions.ID{Tenant: tenant, Namespace: namespace, Name: name}
	view, err := s.functionService().Read(r.Context(), id, r.URL.Query().Get("include_deleted") == "true")
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"function": view.Function, "aliases": view.Aliases, "latest_version": view.LatestVersion})
}

// uploadDraft checks that the function is live before it reads the body, so
// that a draft of a function that is not there is not found whatever it
// carries.
func (s *server) uploadDraft(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:draft:upload")
	if !ok {
		return
	}
	svc := s.functionService()
	id := functions.ID{Tenant: tenant, Namespace: namespace, Name: name}
	fn, err := svc.Live(r.Context(), id)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	var req api.UploadDraftRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	receipt, err := svc.UploadDraft(r.Context(), fn, req.Files)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.draft.upload", functionURN(id)+"/draft/"+receipt.DraftID,
		map[string]any{"sha256": receipt.SHA256, "size_bytes": receipt.SizeBytes})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"draft_id":      receipt.DraftID,
		"sha256":        receipt.SHA256,
		"size_bytes":    receipt.SizeBytes,
		"expires_at_ms": receipt.ExpiresAtMS,
	})
}
