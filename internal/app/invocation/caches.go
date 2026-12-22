package invocation

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Cache keeps values by key for the invocations that follow, as many as it
// holds and, of those that may change, for as long as it trusts them. Load
// returns the value kept for key, or the one read returns, which it keeps
// unless read failed or the cache was told to forget something meanwhile. A
// failure is never kept.
type Cache[K comparable, V any] interface {
	Load(ctx context.Context, key K, read func(context.Context) (V, error)) (V, error)
}

// Load returns the value of key from cache, or what read returns when there
// is no cache.
func Load[K comparable, V any](ctx context.Context, cache Cache[K, V], key K, read func(context.Context) (V, error)) (V, error) {
	if cache == nil {
		return read(ctx)
	}
	return cache.Load(ctx, key, read)
}

// FunctionKey names a function.
type FunctionKey struct {
	Tenant, Namespace, Function string
}

// AliasKey names an alias of a function as it was created (Created, the
// CreatedAtMS of its record): a function deleted and created again under the
// same name is another, which has none of the aliases of the one before.
type AliasKey struct {
	FunctionKey
	Created int64
	Alias   string
}

// VersionKey names a version of a function as it was created, as AliasKey
// does an alias.
type VersionKey struct {
	FunctionKey
	Created int64
	Version int64
}

// SignatureKey names a signature that a key of a tenant verified: the
// signature, and the payload it signs, which holds the digest of the bundle
// and the configuration of the version.
type SignatureKey struct {
	Tenant, KID, Payload, Signature string
}

// Caches keep what a Resolver read, for the resolutions that follow. A nil
// cache keeps nothing.
type Caches struct {
	// Functions keeps the records of the functions found live. A function
	// found deleted, or not found, is read again each time.
	Functions Cache[FunctionKey, domain.Function]
	// Aliases keeps the version each alias points at.
	Aliases Cache[AliasKey, int64]
	// Versions keeps the records of versions, which do not change.
	Versions Cache[VersionKey, domain.Version]
	// Signatures keeps the signatures that verified.
	Signatures Cache[SignatureKey, struct{}]
}

// keepsVersions reports whether the caches keep aliases or versions, which
// they keep for the function as it was created.
func (c Caches) keepsVersions() bool {
	return c.Aliases != nil || c.Versions != nil
}

// Reading is how invocations read the storage: the caches that keep what
// they read for the invocations that follow, the budget of each read, and
// who follows the reads (Trace). The zero value keeps nothing, gives each
// read the time of its caller and marks nothing.
type Reading struct {
	Caches Caches
	Budget ReadBudget
	// Trace marks each read of the storage; nil marks none.
	Trace Tracer
}
