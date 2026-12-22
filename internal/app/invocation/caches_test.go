package invocation

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// kept is a cache that keeps whatever was read, for as long as the test runs.
type kept[K comparable, V any] map[K]V

func (c kept[K, V]) Load(ctx context.Context, key K, read func(context.Context) (V, error)) (V, error) {
	if v, ok := c[key]; ok {
		return v, nil
	}
	v, err := read(ctx)
	if err == nil {
		c[key] = v
	}
	return v, err
}

func keeping() Caches {
	return Caches{
		Functions:  kept[FunctionKey, domain.Function]{},
		Aliases:    kept[AliasKey, int64]{},
		Versions:   kept[VersionKey, domain.Version]{},
		Signatures: kept[SignatureKey, struct{}]{},
	}
}

// signed signs the version of store with a new key of the tenant.
func signed(t *testing.T, store *memStore) {
	t.Helper()
	pair := signing.Generate()
	store.keys = map[string]domain.SigningKey{"kid_1": {KID: "kid_1", Algorithm: signing.Algorithm, PublicKey: pair.Public}}
	payload, err := signing.VersionPayload("kid_1", store.version.SHA256, "acme", "shop", "pay", store.version.Config)
	if err != nil {
		t.Fatal(err)
	}
	store.version.Signature = &domain.BundleSignature{KID: "kid_1", Algorithm: signing.Algorithm, Sig: signing.Sign(payload, pair.Private)}
}

// A resolver with caches reads the function, the alias, the version, the
// bundle and the signing key of a signed version once, and the invocations
// that follow read nothing.
func TestAResolverWithCachesReadsEachRecordOnce(t *testing.T) {
	store := newMemStore("code")
	store.created = 100
	signed(t, store)
	resolver := NewReadingResolver(store, mapCache{}, Reading{Caches: keeping()})
	resolve := func() {
		t.Helper()
		target, err := resolver.Version(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
		if err != nil {
			t.Fatal(err)
		}
		ctx := WithTarget(context.Background(), target)
		target, err = resolver.Resolve(ctx, invocationOf(target.Ref()))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := resolver.Code(ctx, target); err != nil {
			t.Fatal(err)
		}
	}
	resolve()
	once := map[string]int{"GetFunction": 1, "ResolveVersion": 1, "GetVersion": 1, "GetBundle": 1, "GetSigningKeyByKID": 1}
	if !maps.Equal(store.reads, once) {
		t.Fatalf("the first invocation read %v, want %v", store.reads, once)
	}
	resolve()
	if !maps.Equal(store.reads, once) {
		t.Fatalf("the second invocation read %v, want nothing more than %v", store.reads, once)
	}
}

// What could not be read, or was refused, is not kept: a deleted function,
// an alias that is not there, a signature that does not verify. Each is read
// again, and found once it is there.
func TestACacheKeepsNoFailure(t *testing.T) {
	store := newMemStore("code")
	resolver := NewReadingResolver(store, nil, Reading{Caches: keeping()})
	ctx := context.Background()
	store.deleted = true
	for range 2 {
		if err := resolver.Live(ctx, "acme", "shop", "pay"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("a deleted function: %v", err)
		}
	}
	store.deleted = false
	if err := resolver.Live(ctx, "acme", "shop", "pay"); err != nil || store.reads["GetFunction"] != 3 {
		t.Fatalf("the function once live: %v after %d reads", err, store.reads["GetFunction"])
	}
	for range 2 {
		if _, err := resolver.Version(ctx, "acme", "shop", domain.Ref{Function: "pay", Alias: "beta"}); FailedStep(err) != StepAlias {
			t.Fatalf("an alias that is not there: %v", err)
		}
	}
	if store.reads["ResolveVersion"] != 2 {
		t.Fatalf("an alias that is not there was read %d times", store.reads["ResolveVersion"])
	}
	signed(t, store)
	keys := store.keys
	store.keys = nil
	target, err := resolver.Version(ctx, "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := resolver.Code(ctx, target); codeOf(err) != cserrors.CSSignatureInvalid {
			t.Fatalf("a signature without its key: %v", err)
		}
	}
	store.keys = keys
	if _, err := resolver.Code(ctx, target); err != nil || store.reads["GetSigningKeyByKID"] != 3 {
		t.Fatalf("the signature once its key is there: %v after %d reads", err, store.reads["GetSigningKeyByKID"])
	}
}

// What a resolver keeps of a function, it keeps for the function as it was
// created. A function deleted and created again under the same name runs
// none of the versions of the one before, nor does an alias of the one
// before lead anywhere: the versions are gone with it, whatever a cache of
// another process still holds.
func TestAFunctionCreatedAgainRunsNothingOfTheOneBefore(t *testing.T) {
	store := newMemStore("code")
	store.created = 100
	caches := keeping()
	resolver := NewReadingResolver(store, nil, Reading{Caches: caches})
	ctx := context.Background()
	if _, err := resolver.Resolve(ctx, invocationOf(domain.Ref{Function: "pay", Alias: "prod"})); err != nil {
		t.Fatal(err)
	}
	known, err := resolver.Version(ctx, "acme", "shop", domain.Ref{Function: "pay", Version: 3})
	if err != nil {
		t.Fatal(err)
	}
	// The function is deleted and created again, and this process hears
	// of it from the storage alone: its cache of functions expired.
	store.created, store.withdrawn = 200, true
	clear(caches.Functions.(kept[FunctionKey, domain.Function]))
	for name, ref := range map[string]domain.Ref{
		"by its number": {Function: "pay", Version: 3},
		"by an alias":   {Function: "pay", Alias: "prod"},
	} {
		if _, err := resolver.Resolve(ctx, invocationOf(ref)); !errors.Is(err, domain.ErrNotFound) || FailedStep(err) != StepVersion {
			t.Errorf("a version of the function before, %s: %v at step %q", name, err, FailedStep(err))
		}
	}
	// A target resolved for the function before is resolved again.
	if _, err := resolver.Resolve(WithTarget(ctx, known), invocationOf(known.Ref())); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("a target of the function before: %v", err)
	}
}

// A resolver without caches does not read the function to resolve a
// version, and trusts a target that travels with the request, as it did.
func TestAResolverWithoutCachesReadsAsBefore(t *testing.T) {
	store := newMemStore("code")
	store.created = 100
	resolver := NewReadingResolver(store, nil, Reading{})
	target, err := resolver.Version(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	if err != nil || store.reads["GetFunction"] != 0 {
		t.Fatalf("Version = %v after %d reads of the function", err, store.reads["GetFunction"])
	}
	if _, err := resolver.Resolve(WithTarget(context.Background(), target), invocationOf(target.Ref())); err != nil || store.reads["GetVersion"] != 1 {
		t.Fatalf("Resolve with the target = %v after %d reads of the version", err, store.reads["GetVersion"])
	}
}
