package control

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/api/openapi"
	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cadence/determinism"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
	"github.com/osvaldoandrade/sous/internal/roles"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

type server struct {
	cfg      config.Config
	store    persistence.Provider
	broker   messaging.Provider
	invoker  invoke.Invoker
	logger   *observability.Logger
	recorder *audit.Recorder
	metrics  *observability.Metrics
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
	s := &server{cfg: cfg, store: deps.Store, broker: deps.Broker, invoker: deps.Invoker, logger: logger, recorder: recorder, metrics: deps.Metrics}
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
	r.Use(middleware.Recoverer)
	r.Use(observability.RequestIDMiddleware)
	r.Use(s.metrics.Middleware("control"))

	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)

	r.Handle("/metrics", s.metrics.Handler())
	r.Get("/v1/auth/provider", s.loginInfo)
	r.Method(http.MethodGet, openapi.JSONPath, openapi.Handler())
	r.Method(http.MethodGet, openapi.YAMLPath, openapi.Handler())

	r.Group(func(pr chi.Router) {
		pr.Use(authz.AuthnMiddleware(authnProvider))
		s.whoamiRoutes(pr)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions", s.createFunction)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}", s.readFunction)
		pr.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}", s.deleteFunction)
		pr.Put("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/draft", s.uploadDraft)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions", s.publishVersion)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/versions/{version}/sbom", s.getVersionSBOM)
		pr.Put("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases/{alias}", s.setAlias)
		pr.Get("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}/aliases", s.listAliases)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke", s.invokeAPI)
		pr.Get("/v1/tenants/{tenant}/activations/{activation_id}", s.getActivation)
		pr.Get("/v1/tenants/{tenant}/activations/{activation_id}/logs", s.getActivationLogs)
		pr.Get("/v1/tenants/{tenant}/activations/{activation_id}/tree", s.getActivationTree)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/schedules", s.createSchedule)
		pr.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/schedules/{name}", s.deleteSchedule)
		pr.Post("/v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers", s.createWorkerBinding)
		pr.Delete("/v1/tenants/{tenant}/namespaces/{namespace}/cadence/workers/{name}", s.deleteWorkerBinding)
		s.subscriptionRoutes(pr)
		s.egressRoutes(pr)
		pr.Get("/v1/tenants/{tenant}/audit", s.getAuditHistory)
		// E5.02: tenant Ed25519 signing-key management. Rotate returns
		// the private key bytes exactly once; subsequent GETs expose
		// only the public half. See wiki/Operators-Security.md.
		pr.Post("/v1/tenants/{tenant}/signing-keys/rotate", s.rotateSigningKey)
		pr.Get("/v1/tenants/{tenant}/signing-keys/active", s.getActiveSigningKey)
	})
	return r
}

func (s *server) healthz(w http.ResponseWriter, r *http.Request) {
	api.WriteJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	err := s.store.Ping(r.Context())
	if err == nil {
		err = s.broker.Ping(r.Context())
	}
	if err != nil {
		cserrors.WriteHTTP(w, err, observability.RequestIDFromContext(r.Context()))
		return
	}
	api.WriteJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

func (s *server) authorize(w http.ResponseWriter, r *http.Request, action string) (authz.Principal, string, string, string, bool) {
	principal, ok := authz.PrincipalFromContext(r.Context())
	if !ok {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthnInvalidToken, "principal missing"), requestID(r))
		return authz.Principal{}, "", "", "", false
	}
	tenant := chi.URLParam(r, "tenant")
	namespace := chi.URLParam(r, "namespace")
	name := chi.URLParam(r, "name")
	if !authz.TenantMatches(principal, tenant) {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthzResourceMis, "tenant mismatch"), requestID(r))
		return authz.Principal{}, "", "", "", false
	}
	if !authz.CheckAction(principal, action) {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "action denied"), requestID(r))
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

func (s *server) createFunction(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, _, ok := s.authorize(w, r, "cs:function:create")
	if !ok {
		return
	}
	var req api.CreateFunctionRequest
	if err := api.ReadJSON(r, &req); err != nil {
		cserrors.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if err := api.ValidateTenant(tenant); err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	if err := api.ValidateNamespace(namespace); err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	if err := api.ValidateFunction(req.Name); err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	rec := api.FunctionRecord{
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
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	if created {
		s.auditAfterCommit(r, principal, "function.create", fmt.Sprintf("fn://%s/%s/%s", tenant, namespace, stored.Name), map[string]any{"runtime": stored.Runtime})
	}
	api.WriteJSON(w, status, stored)
}

func (s *server) readFunction(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	rec, err := s.store.GetFunction(r.Context(), tenant, namespace, name)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if rec.DeletedAtMS != nil {
		if r.URL.Query().Get("include_deleted") != "true" {
			cserrors.WriteHTTP(w, persistence.NotFound("function"), requestID(r))
			return
		}
	}
	aliases, err := s.store.ListAliases(r.Context(), tenant, namespace, name)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	var latestVersion *api.VersionRecord
	latest, err := s.store.GetLatestVersion(r.Context(), tenant, namespace, name)
	switch {
	case err == nil:
		latestVersion = &latest
	case !errors.Is(err, persistence.ErrNotFound):
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	api.WriteJSON(w, http.StatusOK, map[string]any{"function": rec, "aliases": aliases, "latest_version": latestVersion})
}

func (s *server) deleteFunction(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:delete")
	if !ok {
		return
	}
	removed, err := s.removeFunction(r.Context(), tenant, namespace, name)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.delete", fmt.Sprintf("fn://%s/%s/%s", tenant, namespace, name), removed.detail())
	api.WriteJSON(w, http.StatusOK, map[string]any{"status": "deleted"})
}

func (s *server) uploadDraft(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:draft:upload")
	if !ok {
		return
	}
	if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	var req api.UploadDraftRequest
	if err := api.ReadJSON(r, &req); err != nil {
		cserrors.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if len(req.Files) == 0 {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "files are required"), requestID(r))
		return
	}

	decoded := make(map[string][]byte, len(req.Files))
	for name, b64 := range req.Files {
		b, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "files must be base64"), requestID(r))
			return
		}
		decoded[name] = b
	}
	bundleBytes, sha, size, err := bundle.BuildCanonical(decoded)
	if err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	if size > s.cfg.CSControl.Limits.MaxBundleBytes {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large"), requestID(r))
		return
	}
	draftID := "drf_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	now := time.Now().UnixMilli()
	expires := time.Now().Add(time.Duration(s.cfg.CSControl.Limits.DraftTTLSeconds) * time.Second).UnixMilli()

	rec := api.DraftRecord{
		DraftID:     draftID,
		SHA256:      sha,
		Files:       req.Files,
		CreatedAtMS: now,
		ExpiresAtMS: expires,
	}
	if err := s.store.PutDraft(r.Context(), tenant, namespace, name, rec, time.Duration(s.cfg.CSControl.Limits.DraftTTLSeconds)*time.Second); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	_ = bundleBytes
	s.auditAfterCommit(r, principal, "function.draft.upload", fmt.Sprintf("fn://%s/%s/%s/draft/%s", tenant, namespace, name, draftID), map[string]any{"sha256": sha, "size_bytes": size})
	api.WriteJSON(w, http.StatusOK, map[string]any{
		"draft_id":      draftID,
		"sha256":        sha,
		"size_bytes":    size,
		"expires_at_ms": expires,
	})
}

func (s *server) publishVersion(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:publish")
	if !ok {
		return
	}
	if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	var req api.PublishVersionRequest
	if err := api.ReadJSON(r, &req); err != nil {
		cserrors.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if req.DraftID == "" {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "draft_id is required"), requestID(r))
		return
	}
	if err := validatePublishConfig(req.Config); err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	draft, err := s.store.GetDraft(r.Context(), tenant, namespace, name, req.DraftID)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if draft.Consumed {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "draft already consumed"), requestID(r))
		return
	}
	if draftExpired(draft, time.Now()) {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "draft expired"), requestID(r))
		return
	}

	decoded := make(map[string][]byte, len(draft.Files))
	for fn, v := range draft.Files {
		b, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "invalid draft file encoding"), requestID(r))
			return
		}
		decoded[fn] = b
	}
	// The draft sha256 covers the *uploaded* file set. Recompute it
	// before the import resolver mutates the file map; the agent must
	// see the same sha256 it computed locally.
	_, draftSHA, _, err := bundle.BuildCanonical(decoded)
	if err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	if draftSHA != draft.SHA256 {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "sha256 mismatch with draft"), requestID(r))
		return
	}
	manifest, err := api.ParseManifest(decoded["manifest.json"])
	if err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationManifest, err.Error()), requestID(r))
		return
	}

	// E8.03: publish-time static determinism linter for Cadence
	// workflows. When the manifest declares cadence.kind == "workflow"
	// the runtime will replay the function against its history on every
	// Decision, so any call to Date.now / Math.random / setTimeout /
	// bare fetch / etc. corrupts replay state. We scan function.js plus
	// any deps/*.js and reject the publish with
	// CS_WORKFLOW_NON_DETERMINISTIC + violations[] so the publishing
	// agent gets actionable feedback before the bad code reaches
	// production. Activity-kind functions (the default) skip this hook
	// because they only run forward and may freely call nondeterministic
	// APIs. See wiki/Development-Tools-Determinism-Linter.md "Determinism rules".
	if manifest.Cadence != nil && manifest.Cadence.Kind == api.CadenceKindWorkflow {
		if violations := determinism.ScanWorkflow(decoded); len(violations) > 0 {
			writeDeterminismViolations(w, violations, requestID(r))
			return
		}
	}

	// E5.01: resolve declared imports into a frozen deps/ subtree and a
	// generated import-map.json. The resolver applies the curated mirror
	// allowlist and a per-import size cap from config; bytes never leave
	// the control plane at invoke time. See wiki/Creating-Functions-JavaScript.md.
	resolver := bundle.NewResolver(bundle.ResolverOptions{
		AllowedMirrors:    s.cfg.CSControl.Publish.Imports.AllowedMirrors,
		MaxBytesPerImport: s.cfg.CSControl.Publish.Imports.MaxBytesPerImport,
		Timeout:           time.Duration(s.cfg.CSControl.Publish.Imports.TimeoutMS) * time.Millisecond,
	})
	resolved, err := resolver.Resolve(r.Context(), manifest, decoded)
	if err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	bundleBytes, sha, size, err := bundle.BuildCanonical(resolved.Files)
	if err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	// The frozen bundle (uploaded files + deps/ + import-map.json) must
	// still fit the 16 MiB cap. Hard ceiling per wiki/Operators-Capacity-and-Limits.md.
	if size > s.cfg.CSControl.Limits.MaxBundleBytes {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large after freezing imports"), requestID(r))
		return
	}

	if req.Config.TimeoutMS == 0 {
		req.Config.TimeoutMS = manifest.Limits.TimeoutMS
	}
	if req.Config.MemoryMB == 0 {
		req.Config.MemoryMB = manifest.Limits.MemoryMB
	}
	if req.Config.MaxConcurrency == 0 {
		req.Config.MaxConcurrency = manifest.Limits.MaxConcurrency
	}
	if req.Config.Capabilities == nil {
		req.Config.Capabilities = map[string]any{
			"kv":    map[string]any{"prefixes": manifest.Capabilities.KV.Prefixes, "ops": manifest.Capabilities.KV.Ops},
			"codeq": map[string]any{"publish_topics": manifest.Capabilities.CodeQ.PublishTopics},
			"http":  map[string]any{"allow_hosts": manifest.Capabilities.HTTP.AllowHosts, "timeout_ms": manifest.Capabilities.HTTP.TimeoutMS},
		}
	}

	// E5.02: publish-time signature gate. The signature covers the
	// configuration the version is stored with, so it is checked once the
	// manifest's defaults are in. See wiki/Managing-Functions-Signing-and-SBOM.md.
	sig, sigErr := verifyPublishSignature(r, s.store, s.cfg.Plugins.Signing.Required, sha, tenant, namespace, name, req.Config)
	if sigErr != nil {
		cserrors.WriteHTTP(w, sigErr, requestID(r))
		return
	}

	// The draft keeps its version number, so a publish that fails from here on
	// can be repeated with the same draft and does not create a second version.
	version, err := s.store.ReserveVersion(r.Context(), tenant, namespace, name, draft.DraftID)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	// The CycloneDX 1.5 SBOM describes the files of the draft, which are
	// already decoded here. See wiki/Operators-Security.md "Supply chain artifacts"
	// and E5.03 (#15).
	sbomDoc, err := buildSBOM(tenant, namespace, name, version, manifest, decoded, len(bundleBytes), sha)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	now := time.Now().UnixMilli()
	if err := s.store.PublishVersion(r.Context(), persistence.Publication{
		Tenant:    tenant,
		Namespace: namespace,
		Function:  name,
		DraftID:   draft.DraftID,
		Version: api.VersionRecord{
			Version:       version,
			SHA256:        sha,
			Config:        req.Config,
			PublishedAtMS: now,
			Signature:     sig,
		},
		Bundle: bundleBytes,
		SBOM:   sbomDoc,
		Alias:  req.Alias,
	}); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.MarkDraftConsumed(r.Context(), tenant, namespace, name, draft.DraftID, time.Duration(s.cfg.CSControl.Limits.DraftTTLSeconds)*time.Second); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.publish", fmt.Sprintf("fn://%s/%s/%s@v%d", tenant, namespace, name, version), map[string]any{"sha256": sha, "alias": req.Alias, "draft_id": draft.DraftID})
	api.WriteJSON(w, http.StatusCreated, map[string]any{"version": version, "sha256": sha, "published_at_ms": now})
}

func (s *server) setAlias(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:alias:set")
	if !ok {
		return
	}
	if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	alias := chi.URLParam(r, "alias")
	if err := api.ValidateAlias(alias); err != nil {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationName, err.Error()), requestID(r))
		return
	}
	var req api.SetAliasRequest
	if err := api.ReadJSON(r, &req); err != nil {
		cserrors.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if req.Version <= 0 {
		cserrors.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "version must be positive"), requestID(r))
		return
	}
	if _, err := s.store.GetVersion(r.Context(), tenant, namespace, name, req.Version); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.SetAlias(r.Context(), tenant, namespace, name, alias, req.Version); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.alias.set", fmt.Sprintf("fn://%s/%s/%s/alias/%s", tenant, namespace, name, alias), map[string]any{"version": req.Version})
	api.WriteJSON(w, http.StatusOK, map[string]any{"alias": alias, "version": req.Version, "updated_at_ms": time.Now().UnixMilli()})
}

func (s *server) listAliases(w http.ResponseWriter, r *http.Request) {
	_, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:read")
	if !ok {
		return
	}
	aliases, err := s.store.ListAliases(r.Context(), tenant, namespace, name)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	api.WriteJSON(w, http.StatusOK, map[string]any{"aliases": aliases})
}

func (s *server) invokeAPI(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:invoke:api")
	if !ok {
		return
	}
	var req api.InvokeAPIRequest
	if err := api.ReadJSON(r, &req); err != nil {
		cserrors.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	version, err := s.store.ResolveVersion(r.Context(), tenant, namespace, name, req.Ref.Alias, req.Ref.Version)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	meta, err := s.store.GetVersion(r.Context(), tenant, namespace, name, version)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := authz.RequireRoleIntersection(meta.Config.Authz.InvokeHTTPRoles, principal); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	mode := api.InvokeModeSync
	if strings.EqualFold(req.Mode, api.InvokeModeAsync) {
		mode = api.InvokeModeAsync
	}
	activationID := uuid.NewString()
	reqID := "req_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	deadline := time.Now().Add(time.Duration(meta.Config.TimeoutMS) * time.Millisecond).UnixMilli()
	inv := api.InvocationRequest{
		ActivationID: activationID,
		RequestID:    reqID,
		Tenant:       tenant,
		Namespace:    namespace,
		Ref:          api.FunctionRef{Function: name, Alias: req.Ref.Alias, Version: version},
		Trigger:      api.Trigger{Type: "api", Source: map[string]any{"path": r.URL.Path, "mode": mode}},
		Principal:    api.Principal{Sub: principal.Sub, Roles: principal.Roles},
		DeadlineMS:   deadline,
		Event:        req.Event,
	}
	if mode == api.InvokeModeAsync {
		// Nobody waits: the invocation goes to the queue, and an invoker
		// takes it from there. A deleted function is refused here, where
		// the caller still hears of it; the invoker's refusal would reach
		// nobody. A call that waits hears the invoker's.
		if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
			cserrors.WriteHTTP(w, err, requestID(r))
			return
		}
		if err := s.broker.PublishInvocation(r.Context(), inv); err != nil {
			cserrors.WriteHTTP(w, err, requestID(r))
			return
		}
		api.WriteJSON(w, http.StatusAccepted, map[string]any{"activation_id": activationID, "status": "queued"})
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
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	api.WriteJSON(w, http.StatusOK, map[string]any{
		"activation_id": res.ActivationID,
		"status":        res.Status,
		"result":        res.Result,
		"duration_ms":   res.DurationMS,
		"error":         res.Error,
	})
}

func (s *server) getActivation(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:activation:read")
	if !ok {
		return
	}
	activationID := chi.URLParam(r, "activation_id")
	rec, err := s.store.GetActivation(r.Context(), tenant, activationID)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if rec.ResultTruncated {
		// Surface the truncation flag in the response header so CLIs and
		// dashboards can flag oversized results without having to inspect
		// the body. See wiki/Developers-REST-API.md "Activations" and
		// wiki/Operators-Capacity-and-Limits.md.
		w.Header().Set("X-CS-Truncated", "result")
	}
	api.WriteJSON(w, http.StatusOK, rec)
}

// logsLimitFallback is the default page size for GET .../logs.
// logsLimitMax is the per-request cap; clients beyond it must paginate via next_cursor.
const (
	logsLimitFallback int64 = 100
	logsLimitMax      int64 = 500
)

func (s *server) getActivationLogs(w http.ResponseWriter, r *http.Request) {
	_, tenant, _, _, ok := s.authorize(w, r, "cs:activation:read")
	if !ok {
		return
	}
	activationID := chi.URLParam(r, "activation_id")
	cursor := parseCursor(r.URL.Query().Get("cursor"))
	limit := logsLimitFallback
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil && parsed > 0 && parsed <= logsLimitMax {
			limit = parsed
		}
	}

	// Detect whether the caller wants the ndjson streaming variant. The
	// presence of application/x-ndjson or text/event-stream in Accept (or the
	// equivalent ?format=ndjson|sse query knob) flips the response into a
	// chunked stream so CLIs can tail without buffering. See
	// wiki/Developers-REST-API.md "Activations" for the contract.
	streamMode := negotiateLogStream(r)

	page, err := s.store.ListLogs(r.Context(), tenant, activationID, cursor, limit)
	if err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	chunks, next, truncated := page.Lines, page.Next, page.Truncated
	if truncated {
		w.Header().Set("X-CS-Truncated", "logs")
	}

	switch streamMode {
	case "ndjson":
		writeLogsNDJSON(w, chunks, next, truncated)
	case "sse":
		writeLogsSSE(w, chunks, next, truncated)
	default:
		// Backwards-compatible JSON body: emit both "cursor" (the legacy
		// field name) and "next_cursor" (the contract documented in
		// wiki/Developers-REST-API.md) so existing CLI callers keep working while
		// new clients can rely on the documented name.
		nextCursor := ""
		if int64(len(chunks)) >= limit {
			nextCursor = encodeCursor(next)
		}
		body := map[string]any{
			"chunks":      chunks,
			"cursor":      encodeCursor(next),
			"next_cursor": nextCursor,
			"truncated":   truncated,
		}
		api.WriteJSON(w, http.StatusOK, body)
	}
}

// parseCursor and encodeCursor convert a log offset. A missing or malformed
// cursor starts at the beginning.
func parseCursor(v string) int64 {
	offset, err := strconv.ParseInt(v, 10, 64)
	if err != nil || offset < 0 {
		return 0
	}
	return offset
}

func encodeCursor(offset int64) string { return strconv.FormatInt(max(0, offset), 10) }

// negotiateLogStream returns the streaming mode requested by the client:
// "ndjson" for application/x-ndjson, "sse" for text/event-stream, "" for the
// default JSON envelope. The ?format= query parameter wins over the Accept
// header so CLIs can opt in without juggling headers.
func negotiateLogStream(r *http.Request) string {
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format"))) {
	case "ndjson":
		return "ndjson"
	case "sse":
		return "sse"
	}
	accept := strings.ToLower(r.Header.Get("Accept"))
	if strings.Contains(accept, "application/x-ndjson") {
		return "ndjson"
	}
	if strings.Contains(accept, "text/event-stream") {
		return "sse"
	}
	return ""
}

// writeLogsNDJSON emits one JSON object per line: each chunk first, then a
// trailing object that carries the next cursor and truncation flag so the
// client can stop or paginate cleanly. The response is flushed eagerly so
// `cs activation logs --follow` can stream without buffering.
func writeLogsNDJSON(w http.ResponseWriter, chunks []string, next int64, truncated bool) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	for _, c := range chunks {
		_, _ = w.Write([]byte(c))
		_, _ = w.Write([]byte("\n"))
		if flusher != nil {
			flusher.Flush()
		}
	}
	trailer, _ := json.Marshal(map[string]any{
		"next_cursor": encodeCursor(next),
		"truncated":   truncated,
		"eof":         true,
	})
	_, _ = w.Write(trailer)
	_, _ = w.Write([]byte("\n"))
	if flusher != nil {
		flusher.Flush()
	}
}

// writeLogsSSE emits chunks as Server-Sent Events. Each chunk becomes a "log"
// event; a final "eof" event carries the next cursor and truncation flag.
func writeLogsSSE(w http.ResponseWriter, chunks []string, next int64, truncated bool) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	for _, c := range chunks {
		_, _ = w.Write([]byte("event: log\ndata: "))
		_, _ = w.Write([]byte(c))
		_, _ = w.Write([]byte("\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
	}
	trailer, _ := json.Marshal(map[string]any{
		"next_cursor": encodeCursor(next),
		"truncated":   truncated,
	})
	_, _ = w.Write([]byte("event: eof\ndata: "))
	_, _ = w.Write(trailer)
	_, _ = w.Write([]byte("\n\n"))
	if flusher != nil {
		flusher.Flush()
	}
}

func (s *server) createSchedule(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, _, ok := s.authorize(w, r, "cs:schedule:create")
	if !ok {
		return
	}
	var req api.CreateScheduleRequest
	if err := api.ReadJSON(r, &req); err != nil {
		cserrors.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if err := validateScheduleRequest(&req); err != nil {
		cserrors.WriteHTTP(w, refusal(err), requestID(r))
		return
	}
	rec := api.ScheduleRecord{
		Tenant:        tenant,
		Namespace:     namespace,
		Name:          req.Name,
		EverySeconds:  req.EverySeconds,
		OverlapPolicy: req.OverlapPolicy,
		Ref:           req.Ref,
		Payload:       req.Payload,
		Enabled:       true,
		CreatedAtMS:   time.Now().UnixMilli(),
		Kind:          req.Kind,
		Cron:          req.Cron,
		TZ:            req.TZ,
		JitterMs:      req.JitterMs,
	}
	// The queue produces the ticks. It is asked first: it is the judge of
	// the rule, and a schedule it produces ticks for without a record here
	// removes itself at its first tick.
	if err := s.broker.PutSchedule(r.Context(), cronpkg.ForQueue(rec)); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.PutSchedule(r.Context(), rec); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "schedule.create", fmt.Sprintf("schedule://%s/%s/%s", tenant, namespace, rec.Name), map[string]any{"every_seconds": rec.EverySeconds, "overlap_policy": rec.OverlapPolicy})
	api.WriteJSON(w, http.StatusCreated, rec)
}

func (s *server) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:schedule:delete")
	if !ok {
		return
	}
	if err := validateName("schedule", name); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.DeleteSchedule(r.Context(), tenant, namespace, name); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	s.unschedule(r.Context(), tenant, namespace, name)
	s.auditAfterCommit(r, principal, "schedule.delete", fmt.Sprintf("schedule://%s/%s/%s", tenant, namespace, name), nil)
	api.WriteJSON(w, http.StatusOK, map[string]any{"status": "deleted"})
}

func (s *server) createWorkerBinding(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, _, ok := s.authorize(w, r, "cs:cadence:worker:create")
	if !ok {
		return
	}
	var req api.CreateWorkerBindingRequest
	if err := api.ReadJSON(r, &req); err != nil {
		cserrors.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if err := validateWorkerBindingRequest(req); err != nil {
		cserrors.WriteHTTP(w, refusal(err), requestID(r))
		return
	}
	rec := api.WorkerBinding{
		Tenant:      tenant,
		Namespace:   namespace,
		Name:        req.Name,
		Domain:      req.Domain,
		Tasklist:    req.Tasklist,
		WorkerID:    req.WorkerID,
		ActivityMap: req.ActivityMap,
		Enabled:     true,
	}
	rec.Pollers.Activity = req.Pollers.Activity
	rec.Limits.MaxInflightTasks = req.Limits.MaxInflightTasks
	if rec.Pollers.Activity <= 0 {
		rec.Pollers.Activity = 1
	}
	if rec.Limits.MaxInflightTasks <= 0 {
		rec.Limits.MaxInflightTasks = s.cfg.CSCadencePoller.Limits.MaxInflightTasksDefault
	}
	if err := s.store.PutWorkerBinding(r.Context(), rec); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "cadence.worker.create", fmt.Sprintf("cadence://%s/%s/%s", tenant, namespace, rec.Name), map[string]any{"domain": rec.Domain, "tasklist": rec.Tasklist})
	api.WriteJSON(w, http.StatusCreated, rec)
}

func (s *server) deleteWorkerBinding(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:cadence:worker:delete")
	if !ok {
		return
	}
	if err := validateName("worker binding", name); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.DeleteWorkerBinding(r.Context(), tenant, namespace, name); err != nil {
		cserrors.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "cadence.worker.delete", fmt.Sprintf("cadence://%s/%s/%s", tenant, namespace, name), nil)
	api.WriteJSON(w, http.StatusOK, map[string]any{"status": "deleted"})
}

func validatePublishConfig(cfg api.VersionConfig) error {
	if cfg.TimeoutMS != 0 && (cfg.TimeoutMS < 1 || cfg.TimeoutMS > 900000) {
		return fmt.Errorf("timeout_ms out of range")
	}
	if cfg.MemoryMB != 0 && (cfg.MemoryMB < 16 || cfg.MemoryMB > 4096) {
		return fmt.Errorf("memory_mb out of range")
	}
	if cfg.MaxConcurrency != 0 && (cfg.MaxConcurrency < 1 || cfg.MaxConcurrency > 100) {
		return fmt.Errorf("max_concurrency out of range")
	}
	// Secret references resolve inside the publishing tenant's subtree. A
	// path that tries to leave it is refused here rather than at the first
	// invocation.
	for _, raw := range cfg.Secrets {
		ref, err := secrets.ParseRef(raw)
		if err != nil {
			return fmt.Errorf("secrets: %w", err)
		}
		if _, err := secrets.TenantPath("t_publish", ref); err != nil {
			return fmt.Errorf("secrets: %w", err)
		}
	}
	return nil
}

func validateScheduleRequest(req *api.CreateScheduleRequest) error {
	req.Name = strings.TrimSpace(req.Name)
	if err := validateName("schedule", req.Name); err != nil {
		return err
	}
	// E4.01: schedules are either interval (every_seconds) or cron, never
	// both. Default Kind from whichever field the caller supplied so the
	// CLI does not need to set kind explicitly.
	req.Kind = strings.TrimSpace(req.Kind)
	req.Cron = strings.TrimSpace(req.Cron)
	req.TZ = strings.TrimSpace(req.TZ)
	if req.Kind == "" {
		if req.Cron != "" {
			req.Kind = "cron"
		} else {
			req.Kind = "interval"
		}
	}
	// Mutual-exclusion check is the same regardless of which side of the
	// pair the user populated, so fail-fast before the kind-specific
	// validation below.
	if req.Cron != "" && req.EverySeconds != 0 {
		return fmt.Errorf("cron and every_seconds are mutually exclusive")
	}
	switch req.Kind {
	case "interval":
		if req.EverySeconds < 1 || req.EverySeconds > 86400 {
			return fmt.Errorf("every_seconds out of range")
		}
	case "cron":
		if req.Cron == "" {
			return fmt.Errorf("cron expression required when kind=cron")
		}
		if err := cronpkg.ValidateCron(req.Cron); err != nil {
			return fmt.Errorf("invalid cron expression: %v", err)
		}
		if _, err := cronpkg.LoadLocation(req.TZ); err != nil {
			return fmt.Errorf("invalid timezone: %v", err)
		}
	default:
		return fmt.Errorf("invalid schedule kind: %q", req.Kind)
	}
	if req.JitterMs < 0 || req.JitterMs > 3_600_000 {
		return fmt.Errorf("jitter_ms out of range")
	}
	if req.OverlapPolicy == "" {
		req.OverlapPolicy = "skip"
	}
	switch req.OverlapPolicy {
	case "skip", "queue", "parallel":
	default:
		return fmt.Errorf("invalid overlap_policy")
	}
	req.Ref.Function = strings.TrimSpace(req.Ref.Function)
	if req.Ref.Function == "" || len(req.Ref.Function) > 64 {
		return fmt.Errorf("invalid schedule function reference")
	}
	if err := api.ValidateAlias(req.Ref.Alias); err != nil {
		return err
	}
	if req.Ref.Version < 0 {
		return fmt.Errorf("invalid schedule version reference")
	}
	return nil
}

func validateWorkerBindingRequest(req api.CreateWorkerBindingRequest) error {
	if err := validateName("worker binding", req.Name); err != nil {
		return err
	}
	domain := strings.TrimSpace(req.Domain)
	if domain == "" || len(domain) > 128 {
		return fmt.Errorf("invalid cadence domain")
	}
	tasklist := strings.TrimSpace(req.Tasklist)
	if tasklist == "" || len(tasklist) > 128 {
		return fmt.Errorf("invalid cadence tasklist")
	}
	workerID := strings.TrimSpace(req.WorkerID)
	if workerID == "" || len(workerID) > 128 {
		return fmt.Errorf("invalid cadence worker_id")
	}
	if len(req.ActivityMap) == 0 {
		return fmt.Errorf("activity_map is required")
	}
	for activityType, ref := range req.ActivityMap {
		if strings.TrimSpace(activityType) == "" {
			return fmt.Errorf("invalid activity map entry")
		}
		if strings.TrimSpace(ref.Function) == "" || len(ref.Function) > 64 {
			return fmt.Errorf("invalid function reference in activity_map")
		}
		if err := api.ValidateAlias(ref.Alias); err != nil {
			return err
		}
		if ref.Version < 0 {
			return fmt.Errorf("invalid version reference in activity_map")
		}
	}
	if req.Pollers.Activity < 0 || req.Pollers.Activity > 256 {
		return fmt.Errorf("pollers.activity out of range")
	}
	if req.Limits.MaxInflightTasks < 0 || req.Limits.MaxInflightTasks > 100000 {
		return fmt.Errorf("limits.max_inflight_tasks out of range")
	}
	return nil
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func parseInt(v string, fallback int) int {
	x, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return x
}

func clamp(v, min, max int) int {
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

func fmtErr(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func debugf(format string, args ...any) string {
	return fmt.Sprintf(format, args...)
}

// writeDeterminismViolations emits the structured 422 response the
// publish-time determinism linter returns when a workflow bundle has at
// least one banned-API call site. The body extends the standard error
// envelope with a `violations[]` array so the publishing agent (cs CLI
// or any other client) can render a per-call-site diagnostic without
// re-parsing the message string. See wiki/Event-Sources-Cadence-Activities.md
// "Determinism rules" and roadmap task E8.03.
func writeDeterminismViolations(w http.ResponseWriter, violations []determinism.Violation, reqID string) {
	api.WriteJSON(w, cserrors.StatusCode(cserrors.CSWorkflowNonDeterministic), map[string]any{
		"error": map[string]any{
			"code":       cserrors.CSWorkflowNonDeterministic,
			"message":    fmt.Sprintf("workflow function contains %d nondeterministic call(s); see violations[]", len(violations)),
			"request_id": reqID,
			"violations": violations,
		},
	})
}
