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
// names its content, so an entry never goes stale. Get returns the bytes Put
// was given, the same ones every time, and nobody changes the bytes of a
// bundle: whoever runs the function knows a bundle again by them.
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

	// created is the CreatedAtMS of the function the version was found
	// for, by a resolver that keeps versions; 0 for one that keeps none.
	created int64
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
	// Bundle are the bytes of the bundle, which are never changed: those a
	// cache keeps are given to every invocation of the version.
	Bundle []byte
	// Cold says that the bundle had to be read.
	Cold bool
}

// Resolver finds what an invocation runs: the function, which must exist and
// not be deleted, the version an alias or number names, the record of that
// version, and its code.
//
// A resolver may keep what it read in caches (Reading), for the invocations
// that follow. It keeps the aliases and versions of a function for the
// function as it was created, so that it finds the function first: one
// deleted and created again under the same name runs nothing of the one
// before, whatever a cache still holds of that one.
type Resolver struct {
	store  Store
	cache  BundleCache
	caches Caches
	budget ReadBudget
	trace  Tracer
}

// NewResolver returns a resolver over store. cache keeps the bundles it
// read; nil keeps none.
func NewResolver(store Store, cache BundleCache) *Resolver {
	return NewReadingResolver(store, cache, Reading{})
}

// NewReadingResolver is NewResolver that reads the rest as reading says:
// what it keeps, and how long each read of the records may take. The read of
// a bundle, which may be large and is kept by its digest, takes the time of
// its caller.
func NewReadingResolver(store Store, cache BundleCache, reading Reading) *Resolver {
	if cache == nil {
		cache = noCache{}
	}
	trace := reading.Trace
	if trace == nil {
		trace = noTrace{}
	}
	return &Resolver{store: store, cache: cache, caches: reading.Caches, budget: reading.Budget, trace: trace}
}

// Live fails with domain.NotFound("function") unless the function exists and
// is not deleted. A deleted function runs nowhere, whatever of its aliases
// and versions its delete has not removed yet. It reads one record, or none
// while the cache keeps the function.
func (r *Resolver) Live(ctx context.Context, tenant, namespace, function string) error {
	_, err := r.function(ctx, FunctionKey{Tenant: tenant, Namespace: namespace, Function: function})
	return err
}

// function returns the record of a live function.
func (r *Resolver) function(ctx context.Context, key FunctionKey) (domain.Function, error) {
	rec, err := Load(ctx, r.caches.Functions, key, func(ctx context.Context) (domain.Function, error) {
		rec, err := traced(ctx, r, StepFunction, func(ctx context.Context) (domain.Function, error) {
			return r.store.GetFunction(ctx, key.Tenant, key.Namespace, key.Function)
		})
		if err == nil && rec.DeletedAtMS != nil {
			err = domain.NotFound("function")
		}
		return rec, err
	})
	if err != nil {
		return domain.Function{}, failed(StepFunction, err)
	}
	return rec, nil
}

// created returns what tells the function apart from one created before or
// after it under the same name, for a resolver that keeps versions, and 0
// for one that keeps none.
func (r *Resolver) created(rec domain.Function) int64 {
	if !r.caches.keepsVersions() {
		return 0
	}
	return rec.CreatedAtMS
}

// Version resolves ref to the version it names and reads the record of that
// version. A resolver that keeps no versions does not check that the
// function is live; one that keeps them finds the function first, from its
// cache as a rule, and fails for one that is not live.
func (r *Resolver) Version(ctx context.Context, tenant, namespace string, ref domain.Ref) (Target, error) {
	key := FunctionKey{Tenant: tenant, Namespace: namespace, Function: ref.Function}
	var rec domain.Function
	if r.caches.keepsVersions() {
		var err error
		if rec, err = r.function(ctx, key); err != nil {
			return Target{}, err
		}
	}
	return r.version(ctx, key, r.created(rec), ref)
}

func (r *Resolver) version(ctx context.Context, fn FunctionKey, created int64, ref domain.Ref) (Target, error) {
	number, err := r.number(ctx, fn, created, ref)
	if err != nil {
		return Target{}, failed(StepAlias, err)
	}
	rec, err := Load(ctx, r.caches.Versions, VersionKey{FunctionKey: fn, Created: created, Version: number}, func(ctx context.Context) (domain.Version, error) {
		rec, err := traced(ctx, r, StepVersion, func(ctx context.Context) (domain.Version, error) {
			return r.store.GetVersion(ctx, fn.Tenant, fn.Namespace, fn.Function, number)
		})
		rec.Version = number
		return rec, err
	})
	if err != nil {
		return Target{}, failed(StepVersion, err)
	}
	return Target{Tenant: fn.Tenant, Namespace: fn.Namespace, Function: fn.Function, Alias: ref.Alias, Version: rec, created: created}, nil
}

// number returns the version ref names: its number, or the one its alias
// points at.
func (r *Resolver) number(ctx context.Context, fn FunctionKey, created int64, ref domain.Ref) (int64, error) {
	read := func(ctx context.Context) (int64, error) {
		return traced(ctx, r, StepAlias, func(ctx context.Context) (int64, error) {
			return r.store.ResolveVersion(ctx, fn.Tenant, fn.Namespace, fn.Function, ref.Alias, ref.Version)
		})
	}
	if ref.Version > 0 || ref.Alias == "" {
		return read(ctx)
	}
	return Load(ctx, r.caches.Aliases, AliasKey{FunctionKey: fn, Created: created, Alias: ref.Alias}, read)
}

// Resolve checks that the function of an invocation is live and resolves
// what it names. A target that the caller resolved already and passed in ctx
// (WithTarget) is not read again, as long as it was found for the function
// that is live: a version never changes.
func (r *Resolver) Resolve(ctx context.Context, req domain.InvocationRequest) (Target, error) {
	fn := FunctionKey{Tenant: req.Tenant, Namespace: req.Namespace, Function: req.Ref.Function}
	rec, err := r.function(ctx, fn)
	if err != nil {
		return Target{}, err
	}
	created := r.created(rec)
	if known, ok := targetFrom(ctx); ok && known.names(req) && known.created == created {
		return known, nil
	}
	return r.version(ctx, fn, created, req.Ref)
}

// Code reads the bundle of a target, or takes it from the cache, and checks
// it: a bundle that does not match its digest never runs and is not kept,
// and a signed version runs only while its signature verifies.
func (r *Resolver) Code(ctx context.Context, t Target) (Code, error) {
	raw, cold, err := r.bundle(ctx, t)
	if err != nil {
		return Code{}, failed(StepBundle, err)
	}
	if err := r.verify(ctx, t); err != nil {
		return Code{}, failed(StepSignature, err)
	}
	return Code{Bundle: raw, Cold: cold}, nil
}

func (r *Resolver) bundle(ctx context.Context, t Target) (raw []byte, cold bool, err error) {
	sha := t.Version.SHA256
	if cached, ok := r.cache.Get(sha); ok {
		return cached, false, nil
	}
	readCtx, read := r.trace.Span(ctx, readSpan(StepBundle))
	raw, err = r.store.GetBundle(readCtx, t.Tenant, t.Namespace, t.Function, sha)
	read(err)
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
