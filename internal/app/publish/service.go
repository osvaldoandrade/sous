// Package publish holds the use case that turns a draft into a version. A
// publish runs in small steps, each of which can refuse it:
//
//  1. the request: a draft ID and a configuration within the limits;
//  2. the draft: not expired, and its files still the ones uploaded. A
//     draft that a publish consumed answers with the version it became;
//  3. the manifest: parsed and valid, the capabilities the request names,
//     if any, its own, and the Cadence domains it names the tenant's;
//  4. determinism: a workflow calls no API that breaks replay;
//  5. imports: frozen into the bundle, which must still fit the size cap;
//  6. configuration: what the request leaves out comes from the manifest,
//     and the capabilities always do;
//  7. signature: verified over the bundle and that configuration;
//  8. storage: the draft gets its version number, then the version appears
//     with its bundle and SBOM, and the alias, if any, moves to it.
//
// Each draft has one version number, so a publish that failed after step 8
// began can be repeated with the same draft and does not create a second
// version, and one repeated after it ended, whose answer was lost, gets the
// version it created.
//
// The function a publish is given was found live before step 1. Its delete,
// and the create of another function under its name, can come between any
// two steps: the storage stores the version, and moves the alias, only for
// the function given, so that such a publish fails as not found, and the
// function created again gets nothing of it.
package publish

import (
	"context"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/functions"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Drafts reads the draft to publish and marks it consumed once published.
type Drafts interface {
	GetDraft(ctx context.Context, tenant, namespace, function, draftID string) (domain.Draft, error)
	MarkDraftConsumed(ctx context.Context, tenant, namespace, function, draftID string, ttl time.Duration) error
}

// Versions numbers the versions of a function and stores them.
type Versions interface {
	// ReserveVersion gives a draft the version number it is published
	// under. Repeating it returns the same number.
	ReserveVersion(ctx context.Context, tenant, namespace, function, draftID string) (int64, error)
	// PublishVersion makes a version exist with its bundle and SBOM, or not
	// at all, and then moves the alias. Repeating it succeeds. The version
	// appears, and the alias moves, only while the function is the one
	// p.Incarnation names, and is not deleted: otherwise it fails with
	// domain.ErrNotFound, and no read sees the version, nor the alias moved.
	PublishVersion(ctx context.Context, p Publication) error
	// GetVersion reads a version of a function.
	GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error)
}

// Store is the storage a publish needs.
type Store interface {
	Drafts
	Versions
}

// ImportResolver freezes the imports a manifest declares into the files of
// the bundle. *bundle.Resolver is one.
type ImportResolver interface {
	Resolve(ctx context.Context, manifest domain.Manifest, files map[string][]byte) (bundle.ResolveResult, error)
}

// Signatures verifies the signature a publisher sent with a version.
type Signatures interface {
	// Verify returns the signature to store with the version: nil when the
	// publisher sent none and none is required. It refuses a signature
	// that does not verify, and a missing one when one is required.
	Verify(ctx context.Context, v Signed) (*domain.BundleSignature, error)
}

// SecretRefs checks the secret references of a configuration.
type SecretRefs interface {
	// CheckSecretRef refuses a reference that does not parse or that leaves
	// the publishing tenant's subtree.
	CheckSecretRef(raw string) error
}

// Publication is everything a publish makes durable.
type Publication struct {
	Tenant    string
	Namespace string
	Function  string
	// Incarnation is that of the function the publish was given live:
	// nothing of the publication is stored for another function of the
	// name.
	Incarnation domain.Incarnation
	DraftID     string
	// Version carries the number that ReserveVersion gave the draft.
	Version domain.Version
	Bundle  []byte
	SBOM    []byte
	// Alias, if set, points to the version once it is published.
	Alias string
}

// Signed is what the signature of a version covers.
type Signed struct {
	Tenant    string
	Namespace string
	Function  string
	// SHA256 is the hash of the frozen bundle.
	SHA256 string
	// Config is the configuration the version is stored with.
	Config domain.VersionConfig
}

// Options are the limits, the clock and the Cadence domains of a publish.
type Options struct {
	// MaxBundleBytes is the largest bundle a version may have, imports
	// included.
	MaxBundleBytes int
	// DraftTTL is how long a consumed draft stays, so that a repeated
	// publish finds it.
	DraftTTL time.Duration
	// Now tells the time; time.Now when nil.
	Now func() time.Time
	// CadenceDomains are the Cadence domains of each tenant, the only ones
	// the manifest of a version of the tenant may name. Nil gives no tenant
	// any.
	CadenceDomains domain.CadenceDomains
}

// Service publishes drafts.
type Service struct {
	store      Store
	imports    ImportResolver
	signatures Signatures
	secrets    SecretRefs
	opts       Options
}

// New returns the publish use case.
func New(store Store, imports ImportResolver, signatures Signatures, secrets SecretRefs, opts Options) *Service {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Service{store: store, imports: imports, signatures: signatures, secrets: secrets, opts: opts}
}

// Request is what a publisher asks: the draft to publish, the configuration
// of the version, whose zero fields the manifest fills, and an alias to
// point at it.
type Request struct {
	DraftID string
	Config  domain.VersionConfig
	Alias   string
}

// Result is the version a publish made, and the draft it consumed.
type Result struct {
	Version       int64
	SHA256        string
	PublishedAtMS int64
	DraftID       string
	// Repeated says that an earlier publish consumed the draft and made the
	// version: this one changed nothing.
	Repeated bool
}

// Publish publishes the draft req names as the next version of fn.
func (s *Service) Publish(ctx context.Context, fn functions.Live, req Request) (Result, error) {
	if err := validateRequest(req, s.secrets); err != nil {
		return Result{}, err
	}
	id := fn.ID()
	draft, err := s.loadDraft(ctx, id, req.DraftID)
	if err != nil {
		return Result{}, err
	}
	if draft.Consumed {
		return s.published(ctx, id, draft.DraftID, req.Config)
	}
	files, err := s.draftFiles(draft)
	if err != nil {
		return Result{}, err
	}
	manifest, err := parseManifest(files)
	if err != nil {
		return Result{}, err
	}
	if err := checkRuntime(fn, manifest); err != nil {
		return Result{}, err
	}
	if err := checkCapabilities(req.Config.Capabilities, manifest); err != nil {
		return Result{}, err
	}
	if err := checkCadenceDomains(id.Tenant, manifest, s.opts.CadenceDomains); err != nil {
		return Result{}, err
	}
	if err := checkDeterminism(manifest, files); err != nil {
		return Result{}, err
	}
	frozen, err := s.freezeImports(ctx, manifest, files)
	if err != nil {
		return Result{}, err
	}
	// The version is stored and signed with the capabilities of the
	// manifest, those the runtimes apply, whether the request repeated them
	// or left them out: both have one canonical form.
	asked := req.Config
	asked.Capabilities = nil
	cfg := asked.WithManifestDefaults(manifest)
	sig, err := s.signatures.Verify(ctx, Signed{Tenant: id.Tenant, Namespace: id.Namespace, Function: id.Name, SHA256: frozen.sha, Config: cfg})
	if err != nil {
		return Result{}, fmt.Errorf("verify the signature: %w", err)
	}
	return s.commit(ctx, candidate{
		id: id, incarnation: fn.Incarnation(), draftID: draft.DraftID, alias: req.Alias, config: cfg, signature: sig,
		manifest: manifest, files: files, bundle: frozen,
	})
}
