// Package invocation holds the rules of running a function, apart from how
// a function runs: what an invocation names (the Resolver), whether there is
// room for it (the Gate), one run per activation at a time (Flights), when
// queued work runs again (RetryRules), what an activation leaves on record
// (the Recorder and the result rules), and how a caller asks for an
// invocation (Calls).
package invocation

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// FunctionReader reads the record of a function.
type FunctionReader interface {
	GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error)
}

// VersionReader resolves an alias to its version and reads the record of a
// version.
type VersionReader interface {
	ResolveVersion(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error)
	GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error)
}

// BundleReader reads the code of a version by its digest.
type BundleReader interface {
	GetBundle(ctx context.Context, tenant, namespace, function, sha256 string) ([]byte, error)
}

// KeyReader reads a signing key of a tenant by its id, the active one or one
// a rotation replaced.
type KeyReader interface {
	GetSigningKeyByKID(ctx context.Context, tenant, kid string) (domain.SigningKey, error)
}

// Store is the storage the Resolver reads.
type Store interface {
	FunctionReader
	VersionReader
	BundleReader
	KeyReader
}

// BundleCache keeps bundles that were read and checked, by digest. A digest
// names its content, so an entry never goes stale.
type BundleCache interface {
	Get(sha256 string) ([]byte, bool)
	Put(sha256 string, raw []byte)
}

// Step names a step of a resolution, for whoever must tell the failures of
// the steps apart.
type Step string

// The steps of a resolution, in their order.
const (
	StepFunction  Step = "function"
	StepAlias     Step = "alias"
	StepVersion   Step = "version"
	StepBundle    Step = "bundle"
	StepSignature Step = "signature"
)

// StepError is the failure of a step of a resolution. It reads as its cause
// and unwraps to it, so errors.Is and errors.As see the cause.
type StepError struct {
	Step Step
	Err  error
}

func (e *StepError) Error() string { return e.Err.Error() }

// Unwrap returns the cause.
func (e *StepError) Unwrap() error { return e.Err }

// FailedStep returns the step of a resolution that err comes from, or "" for
// an error that does not come from one.
func FailedStep(err error) Step {
	var step *StepError
	if errors.As(err, &step) {
		return step.Step
	}
	return ""
}

func failed(step Step, err error) error {
	if err == nil {
		return nil
	}
	return &StepError{Step: step, Err: err}
}

// Target is the version a reference resolved to: the function, the alias the
// caller named, if any, and the record of the version.
type Target struct {
	Tenant    string
	Namespace string
	Function  string
	Alias     string
	Version   domain.Version
}

// Ref is the reference to the target with its version number, the one an
// invocation of it carries.
func (t Target) Ref() domain.Ref {
	return domain.Ref{Function: t.Function, Alias: t.Alias, Version: t.Version.Version}
}

// Timeout is how long the version may run.
func (t Target) Timeout() time.Duration {
	return time.Duration(t.Version.Config.TimeoutMS) * time.Millisecond
}

// Deadline is when an invocation of the version that starts at now must end.
func (t Target) Deadline(now time.Time) time.Time { return now.Add(t.Timeout()) }

// names reports whether the target is what an invocation request names.
func (t Target) names(req domain.InvocationRequest) bool {
	return t.Tenant == req.Tenant && t.Namespace == req.Namespace && t.Function == req.Ref.Function &&
		req.Ref.Version > 0 && t.Version.Version == req.Ref.Version
}

// Code is the bundle of a target, checked against its digest and, when the
// version is signed, against its signature.
type Code struct {
	Bundle []byte
	// Cold says that the bundle had to be read.
	Cold bool
}

// Resolver finds what an invocation runs: the function, which must exist and
// not be deleted, the version an alias or number names, the record of that
// version, and its code.
type Resolver struct {
	store Store
	cache BundleCache
}

// NewResolver returns a resolver over store. cache keeps the bundles it
// read; nil keeps none.
func NewResolver(store Store, cache BundleCache) *Resolver {
	if cache == nil {
		cache = noCache{}
	}
	return &Resolver{store: store, cache: cache}
}

// Live fails with domain.NotFound("function") unless the function exists and
// is not deleted. A deleted function runs nowhere, whatever of its aliases
// and versions its delete has not removed yet. It reads one record.
func (r *Resolver) Live(ctx context.Context, tenant, namespace, function string) error {
	rec, err := r.store.GetFunction(ctx, tenant, namespace, function)
	if err != nil {
		return failed(StepFunction, err)
	}
	if rec.DeletedAtMS != nil {
		return failed(StepFunction, domain.NotFound("function"))
	}
	return nil
}

// Version resolves ref to the version it names and reads the record of that
// version. It does not check that the function is live.
func (r *Resolver) Version(ctx context.Context, tenant, namespace string, ref domain.Ref) (Target, error) {
	number, err := r.store.ResolveVersion(ctx, tenant, namespace, ref.Function, ref.Alias, ref.Version)
	if err != nil {
		return Target{}, failed(StepAlias, err)
	}
	rec, err := r.store.GetVersion(ctx, tenant, namespace, ref.Function, number)
	if err != nil {
		return Target{}, failed(StepVersion, err)
	}
	rec.Version = number
	return Target{Tenant: tenant, Namespace: namespace, Function: ref.Function, Alias: ref.Alias, Version: rec}, nil
}

// Resolve checks that the function of an invocation is live and resolves
// what it names. A target that the caller resolved already and passed in ctx
// (WithTarget) is not read again: a version never changes.
func (r *Resolver) Resolve(ctx context.Context, req domain.InvocationRequest) (Target, error) {
	if err := r.Live(ctx, req.Tenant, req.Namespace, req.Ref.Function); err != nil {
		return Target{}, err
	}
	if known, ok := targetFrom(ctx); ok && known.names(req) {
		return known, nil
	}
	return r.Version(ctx, req.Tenant, req.Namespace, req.Ref)
}

// Code reads the bundle of a target, or takes it from the cache, and checks
// it: a bundle that does not match its digest never runs and is not kept,
// and a signed version runs only while its signature verifies.
func (r *Resolver) Code(ctx context.Context, t Target) (Code, error) {
	raw, cold, err := r.bundle(ctx, t)
	if err != nil {
		return Code{}, failed(StepBundle, err)
	}
	if err := verifySignature(ctx, r.store, t); err != nil {
		return Code{}, failed(StepSignature, err)
	}
	return Code{Bundle: raw, Cold: cold}, nil
}

func (r *Resolver) bundle(ctx context.Context, t Target) (raw []byte, cold bool, err error) {
	sha := t.Version.SHA256
	if cached, ok := r.cache.Get(sha); ok {
		return cached, false, nil
	}
	raw, err = r.store.GetBundle(ctx, t.Tenant, t.Namespace, t.Function, sha)
	if err != nil {
		return nil, true, err
	}
	if !bundle.VerifySHA256(raw, sha) {
		return nil, true, cserrors.New(cserrors.CSValidationFailed, "bundle sha mismatch")
	}
	r.cache.Put(sha, raw)
	return raw, true, nil
}

type noCache struct{}

func (noCache) Get(string) ([]byte, bool) { return nil, false }
func (noCache) Put(string, []byte)        {}

type targetKey struct{}

// WithTarget returns ctx carrying the target a caller resolved for an
// invocation, so that an invoker in the same process does not read the
// version again. Nothing outlives the request.
func WithTarget(ctx context.Context, t Target) context.Context {
	return context.WithValue(ctx, targetKey{}, t)
}

func targetFrom(ctx context.Context) (Target, bool) {
	t, ok := ctx.Value(targetKey{}).(Target)
	return t, ok
}
