package control

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/app/publish"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
)

// publishService is the publish of the request r: the server's storage, the
// import resolver of its configuration, the signature r carries and the
// Cadence domains the configuration gives each tenant.
func (s *server) publishService(r *http.Request) *publish.Service {
	imports := s.cfg.CSControl.Publish.Imports
	limits := s.cfg.CSControl.Limits
	return publish.New(
		publishStore{s.store},
		bundle.NewResolver(bundle.ResolverOptions{
			AllowedMirrors:    imports.AllowedMirrors,
			MaxBytesPerImport: imports.MaxBytesPerImport,
			Timeout:           time.Duration(imports.TimeoutMS) * time.Millisecond,
		}),
		headerSignature{r: r, store: s.store, required: s.cfg.Plugins.Signing.Required},
		secretRefs{},
		publish.Options{
			MaxBundleBytes: limits.MaxBundleBytes,
			DraftTTL:       time.Duration(limits.DraftTTLSeconds) * time.Second,
			CadenceDomains: s.cadenceDomains,
		},
	)
}

// publishVersion checks that the function is live before it reads the body,
// so that a publish for a function that is not there is not found whatever
// it carries. A publish that names an alias sets it, and so requires the
// action of setAlias too. It answers 201 with the version it made, or 200
// with the version an earlier publish of the draft made.
func (s *server) publishVersion(w http.ResponseWriter, r *http.Request) {
	principal, tenant, namespace, name, ok := s.authorize(w, r, "cs:function:publish")
	if !ok {
		return
	}
	id := functions.ID{Tenant: tenant, Namespace: namespace, Name: name}
	fn, err := s.functionService().Live(r.Context(), id)
	if err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	var req api.PublishVersionRequest
	if err := httpx.ReadJSON(r, &req); err != nil {
		httpx.WriteHTTP(w, err, requestID(r))
		return
	}
	if req.Alias != "" && !authz.CheckAction(principal, "cs:function:alias:set") {
		httpx.WriteHTTP(w, cserrors.New(cserrors.CSAuthzDenied, "a publish with an alias also requires the action cs:function:alias:set"), requestID(r))
		return
	}
	res, err := s.publishService(r).Publish(r.Context(), fn, publish.Request{DraftID: req.DraftID, Config: versionConfigToDomain(req.Config), Alias: req.Alias})
	if err != nil {
		writePublishError(w, err, requestID(r))
		return
	}
	if res.Repeated {
		// An earlier publish of the draft made the version; nothing changed.
		httpx.WriteJSON(w, http.StatusOK, versionPublishedOf(res))
		return
	}
	s.auditAfterCommit(r, principal, "function.publish", fmt.Sprintf("%s@v%d", functionURN(id), res.Version),
		map[string]any{"sha256": res.SHA256, "alias": req.Alias, "draft_id": res.DraftID})
	httpx.WriteJSON(w, http.StatusCreated, versionPublishedOf(res))
}

// writePublishError answers a refused publish: a workflow that breaks
// replay with its violations, any other error with the envelope.
func writePublishError(w http.ResponseWriter, err error, reqID string) {
	var nonDeterministic *publish.NonDeterministicError
	if errors.As(err, &nonDeterministic) {
		writeDeterminismViolations(w, nonDeterministic, reqID)
		return
	}
	httpx.WriteHTTP(w, err, reqID)
}

// writeDeterminismViolations emits the structured 422 response the
// publish-time determinism linter returns when a workflow bundle has at
// least one banned-API call site. The body extends the standard error
// envelope with a `violations[]` array so the publishing agent (cs CLI
// or any other client) can render a per-call-site diagnostic without
// re-parsing the message string. See wiki/Event-Sources-Cadence-Activities.md
// "Determinism rules" and roadmap task E8.03.
func writeDeterminismViolations(w http.ResponseWriter, err *publish.NonDeterministicError, reqID string) {
	code := cserrors.CSWorkflowNonDeterministic
	httpx.WriteJSON(w, httpx.StatusCode(code), nonDeterministicOf(err, api.ErrorCode(code), reqID))
}

// publishStore is the persistence provider as the storage of a publish,
// which hands it the publication in the use case's own type.
type publishStore struct {
	persistence.Provider
}

// PublishVersion stores the publication.
func (p publishStore) PublishVersion(ctx context.Context, pub publish.Publication) error {
	return p.Provider.PublishVersion(ctx, persistence.Publication(pub))
}

// headerSignature verifies the signature a publisher sent in the
// X-CS-Signature header of r (see verifyPublishSignature).
type headerSignature struct {
	r        *http.Request
	store    persistence.Provider
	required bool
}

// Verify checks the signature of r against the active key of the tenant.
// The request's own context bounds the key's read.
func (h headerSignature) Verify(_ context.Context, v publish.Signed) (*domain.BundleSignature, error) {
	return verifyPublishSignature(h.r, h.store, h.required, v.SHA256, v.Tenant, v.Namespace, v.Function, v.Config)
}

// secretRefs checks secret references with the rules of the secret
// providers: the reference parses, and its path stays inside a tenant's
// subtree.
type secretRefs struct{}

// CheckSecretRef refuses a reference that does not parse or whose path
// leaves the tenant's subtree.
func (secretRefs) CheckSecretRef(raw string) error {
	ref, err := secrets.ParseRef(raw)
	if err != nil {
		return err
	}
	// Any valid tenant shows whether the path stays inside its subtree.
	_, err = secrets.TenantPath("t_publish", ref)
	return err
}
