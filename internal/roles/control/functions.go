package control

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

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
	if err := domain.ValidateTenant(tenant); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	if err := domain.ValidateNamespace(namespace); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	if err := domain.ValidateFunction(req.Name); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	rec := domain.Function{
		Tenant:      tenant,
		Namespace:   namespace,
		Name:        req.Name,
		Runtime:     req.Runtime,
		Entry:       req.Entry,
		Handler:     req.Handler,
		CreatedAtMS: time.Now().UnixMilli(),
	}
	if rec.Runtime == "" {
		rec.Runtime = "cs-js"
	}
	if rec.Entry == "" {
		rec.Entry = "function.js"
	}
	if rec.Handler == "" {
		rec.Handler = "default"
	}
	stored, created, err := createFunctionIdempotent(r.Context(), s.store, rec)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	if created {
		s.auditAfterCommit(r, principal, "function.create", fmt.Sprintf("fn://%s/%s/%s", tenant, namespace, stored.Name), map[string]any{"runtime": stored.Runtime})
	}
	httpx.WriteJSON(w, status, stored)
}

func (s *server) readFunction(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	rec, err := s.store.GetFunction(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if rec.DeletedAtMS != nil {
		if r.URL.Query().Get("include_deleted") != "true" {
			httpx.WriteHTTP(w, persistence.NotFound("function"), requestID(r))
			return
		}
	}
	aliases, err := s.store.ListAliases(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	var latestVersion *domain.Version
	latest, err := s.store.GetLatestVersion(r.Context(), tenant, namespace, name)
	switch {
	case err == nil:
		latestVersion = &latest
	case !errors.Is(err, persistence.ErrNotFound):
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"function": rec, "aliases": aliases, "latest_version": latestVersion})
}

func (s *server) deleteFunction(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:delete")
	if !ok {
		return
	}
	removed, err := s.removeFunction(r.Context(), tenant, namespace, name)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.delete", fmt.Sprintf("fn://%s/%s/%s", tenant, namespace, name), removed.detail())
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"status": "deleted"})
}

func (s *server) uploadDraft(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:draft:upload")
	if !ok {
		return
	}
	if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	var req api.UploadDraftRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if len(req.Files) == 0 {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "files are required"), requestID(r))
		return
	}

	decoded := make(map[string][]byte, len(req.Files))
	for name, b64 := range req.Files {
		b, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "files must be base64"), requestID(r))
			return
		}
		decoded[name] = b
	}
	bundleBytes, sha, size, err := bundle.BuildCanonical(decoded)
	if err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	if size > s.cfg.CSControl.Limits.MaxBundleBytes {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large"), requestID(r))
		return
	}
	draftID := "drf_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	now := time.Now().UnixMilli()
	expires := time.Now().Add(time.Duration(s.cfg.CSControl.Limits.DraftTTLSeconds) * time.Second).UnixMilli()

	rec := domain.Draft{
		DraftID:     draftID,
		SHA256:      sha,
		Files:       req.Files,
		CreatedAtMS: now,
		ExpiresAtMS: expires,
	}
	if err := s.store.PutDraft(r.Context(), tenant, namespace, name, rec, time.Duration(s.cfg.CSControl.Limits.DraftTTLSeconds)*time.Second); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	_ = bundleBytes
	s.auditAfterCommit(r, principal, "function.draft.upload", fmt.Sprintf("fn://%s/%s/%s/draft/%s", tenant, namespace, name, draftID), map[string]any{"sha256": sha, "size_bytes": size})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"draft_id":      draftID,
		"sha256":        sha,
		"size_bytes":    size,
		"expires_at_ms": expires,
	})
}
