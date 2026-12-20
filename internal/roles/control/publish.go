package control

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cadence/determinism"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
)

func (s *server) publishVersion(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:publish")
	if !ok {
		return
	}
	if err := persistence.RequireLiveFunction(r.Context(), s.store, tenant, namespace, name); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	var req api.PublishVersionRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, cserrors.Wrap(cserrors.CSValidationFailed, "invalid request body", err), requestID(r))
		return
	}
	if req.DraftID == "" {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "draft_id is required"), requestID(r))
		return
	}
	if err := validatePublishConfig(req.Config); err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	draft, err := s.store.GetDraft(r.Context(), tenant, namespace, name, req.DraftID)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if draft.Consumed {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "draft already consumed"), requestID(r))
		return
	}
	if draftExpired(draft, time.Now()) {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "draft expired"), requestID(r))
		return
	}

	decoded := make(map[string][]byte, len(draft.Files))
	for fn, v := range draft.Files {
		b, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "invalid draft file encoding"), requestID(r))
			return
		}
		decoded[fn] = b
	}
	// The draft sha256 covers the *uploaded* file set. Recompute it
	// before the import resolver mutates the file map; the agent must
	// see the same sha256 it computed locally.
	_, draftSHA, _, err := bundle.BuildCanonical(decoded)
	if err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	if draftSHA != draft.SHA256 {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, "sha256 mismatch with draft"), requestID(r))
		return
	}
	manifest, err := domain.ParseManifest(decoded["manifest.json"])
	if err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationManifest, err.Error()), requestID(r))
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
	if manifest.Cadence != nil && manifest.Cadence.Kind == domain.CadenceKindWorkflow {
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
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	bundleBytes, sha, size, err := bundle.BuildCanonical(resolved.Files)
	if err != nil {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSValidationFailed, err.Error()), requestID(r))
		return
	}
	// The frozen bundle (uploaded files + deps/ + import-map.json) must
	// still fit the 16 MiB cap. Hard ceiling per wiki/Operators-Capacity-and-Limits.md.
	if size > s.cfg.CSControl.Limits.MaxBundleBytes {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSBundleTooLarge, "bundle too large after freezing imports"), requestID(r))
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
		httpx.WriteHTTP(w, sigErr, requestID(r))
		return
	}

	// The draft keeps its version number, so a publish that fails from here on
	// can be repeated with the same draft and does not create a second version.
	version, err := s.store.ReserveVersion(r.Context(), tenant, namespace, name, draft.DraftID)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	// The CycloneDX 1.5 SBOM describes the files of the draft, which are
	// already decoded here. See wiki/Operators-Security.md "Supply chain artifacts"
	// and E5.03 (#15).
	sbomDoc, err := buildSBOM(tenant, namespace, name, version, manifest, decoded, len(bundleBytes), sha)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	now := time.Now().UnixMilli()
	if err := s.store.PublishVersion(r.Context(), persistence.Publication{
		Tenant:    tenant,
		Namespace: namespace,
		Function:  name,
		DraftID:   draft.DraftID,
		Version: domain.Version{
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
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if err := s.store.MarkDraftConsumed(r.Context(), tenant, namespace, name, draft.DraftID, time.Duration(s.cfg.CSControl.Limits.DraftTTLSeconds)*time.Second); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	s.auditAfterCommit(r, principal, "function.publish", fmt.Sprintf("fn://%s/%s/%s@v%d", tenant, namespace, name, version), map[string]any{"sha256": sha, "alias": req.Alias, "draft_id": draft.DraftID})
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{"version": version, "sha256": sha, "published_at_ms": now})
}

func validatePublishConfig(cfg domain.VersionConfig) error {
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

// writeDeterminismViolations emits the structured 422 response the
// publish-time determinism linter returns when a workflow bundle has at
// least one banned-API call site. The body extends the standard error
// envelope with a `violations[]` array so the publishing agent (cs CLI
// or any other client) can render a per-call-site diagnostic without
// re-parsing the message string. See wiki/Event-Sources-Cadence-Activities.md
// "Determinism rules" and roadmap task E8.03.
func writeDeterminismViolations(w http.ResponseWriter, violations []determinism.Violation, reqID string) {
	httpx.WriteJSON(w, httpx.StatusCode(cserrors.CSWorkflowNonDeterministic), map[string]any{
		"error": map[string]any{
			"code":       cserrors.CSWorkflowNonDeterministic,
			"message":    fmt.Sprintf("workflow function contains %d nondeterministic call(s); see violations[]", len(violations)),
			"request_id": reqID,
			"violations": violations,
		},
	})
}
