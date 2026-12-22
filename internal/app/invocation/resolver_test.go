package invocation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// memStore is a function of one tenant with the alias "prod" on version 3,
// and a count of the reads.
type memStore struct {
	deleted bool
	// created is when the function was created.
	created int64
	// withdrawn makes the version gone, as a purge leaves it.
	withdrawn bool
	// stall makes GetFunction answer only when its ctx ends.
	stall   bool
	version domain.Version
	bundle  []byte
	keys    map[string]domain.SigningKey
	reads   map[string]int
	down    error
	// activations are the records StartActivation wrote, by activation.
	activations map[string]domain.Activation
	// writeDown fails the writes of records.
	writeDown error
}

func newMemStore(code string) *memStore {
	sum := sha256.Sum256([]byte(code))
	return &memStore{
		version: domain.Version{Version: 3, SHA256: hex.EncodeToString(sum[:]), Config: domain.VersionConfig{TimeoutMS: 1500}},
		bundle:  []byte(code),
		reads:   map[string]int{},
	}
}

func (s *memStore) GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error) {
	s.reads["GetFunction"]++
	if s.stall {
		<-ctx.Done()
		return domain.Function{}, ctx.Err()
	}
	if s.down != nil {
		return domain.Function{}, s.down
	}
	rec := domain.Function{Tenant: tenant, Namespace: namespace, Name: function, CreatedAtMS: s.created}
	if s.deleted {
		at := int64(1)
		rec.DeletedAtMS = &at
	}
	return rec, nil
}

func (s *memStore) ResolveVersion(_ context.Context, _, _, _, alias string, version int64) (int64, error) {
	s.reads["ResolveVersion"]++
	if version > 0 {
		return version, nil
	}
	if alias != "prod" {
		return 0, domain.NotFound("alias")
	}
	return 3, nil
}

func (s *memStore) GetVersion(_ context.Context, _, _, _ string, version int64) (domain.Version, error) {
	s.reads["GetVersion"]++
	if version != 3 || s.withdrawn {
		return domain.Version{}, domain.NotFound("version")
	}
	rec := s.version
	rec.Version = 0 // the record does not always carry its number
	return rec, nil
}

func (s *memStore) GetBundle(context.Context, string, string, string, string) ([]byte, error) {
	s.reads["GetBundle"]++
	return s.bundle, nil
}

func (s *memStore) GetSigningKeyByKID(_ context.Context, _, kid string) (domain.SigningKey, error) {
	s.reads["GetSigningKeyByKID"]++
	key, ok := s.keys[kid]
	if !ok {
		return domain.SigningKey{}, domain.NotFound("signing key")
	}
	return key, nil
}

type mapCache map[string][]byte

func (c mapCache) Get(sha string) ([]byte, bool) { raw, ok := c[sha]; return raw, ok }
func (c mapCache) Put(sha string, raw []byte)    { c[sha] = raw }

func invocationOf(ref domain.Ref) domain.InvocationRequest {
	return domain.InvocationRequest{Tenant: "acme", Namespace: "shop", Ref: ref}
}

func TestTheResolverFindsTheVersionAnAliasNames(t *testing.T) {
	store := newMemStore("code")
	target, err := NewResolver(store, nil).Resolve(context.Background(), invocationOf(domain.Ref{Function: "pay", Alias: "prod"}))
	if err != nil {
		t.Fatal(err)
	}
	if target.Ref() != (domain.Ref{Function: "pay", Alias: "prod", Version: 3}) || target.Version.Version != 3 || target.Timeout() != 1500*time.Millisecond {
		t.Fatalf("target = %+v", target)
	}
	if store.reads["GetFunction"] != 1 || store.reads["ResolveVersion"] != 1 || store.reads["GetVersion"] != 1 {
		t.Fatalf("reads = %v", store.reads)
	}
}

// Each failure says which step it comes from, and keeps its cause.
func TestAFailedResolutionSaysWhichStepFailed(t *testing.T) {
	store := newMemStore("code")
	resolver := NewResolver(store, nil)
	for name, tc := range map[string]struct {
		ref  domain.Ref
		prep func()
		step Step
	}{
		"a deleted function": {domain.Ref{Function: "pay", Alias: "prod"}, func() { store.deleted = true }, StepFunction},
		"a missing alias":    {domain.Ref{Function: "pay", Alias: "beta"}, func() { store.deleted = false }, StepAlias},
		"a missing version":  {domain.Ref{Function: "pay", Version: 9}, func() { store.deleted = false }, StepVersion},
	} {
		tc.prep()
		_, err := resolver.Resolve(context.Background(), invocationOf(tc.ref))
		if !errors.Is(err, domain.ErrNotFound) || codeOf(err) != cserrors.CSNotFound || FailedStep(err) != tc.step {
			t.Errorf("%s: %v at step %q", name, err, FailedStep(err))
		}
	}
	store.down = cserrors.New(cserrors.CSStorageUnavailable, "down")
	if _, err := resolver.Resolve(context.Background(), invocationOf(domain.Ref{Function: "pay", Alias: "prod"})); codeOf(err) != cserrors.CSStorageUnavailable || err.Error() != store.down.Error() {
		t.Fatalf("with the storage down: %v", err)
	}
	if FailedStep(errors.New("other")) != "" {
		t.Fatal("an error of no resolution names a step")
	}
}

// A target that travels with the request is not read again, but the
// function is still checked: it may have been deleted since.
func TestATargetInTheContextIsNotReadAgain(t *testing.T) {
	store := newMemStore("code")
	resolver := NewResolver(store, nil)
	target, err := resolver.Version(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	if err != nil {
		t.Fatal(err)
	}
	clear(store.reads)
	ctx := WithTarget(context.Background(), target)
	got, err := resolver.Resolve(ctx, invocationOf(target.Ref()))
	if err != nil || got.Version.SHA256 != target.Version.SHA256 || store.reads["GetVersion"]+store.reads["ResolveVersion"] != 0 || store.reads["GetFunction"] != 1 {
		t.Fatalf("Resolve with the target in ctx = %+v, %v; reads %v", got, err, store.reads)
	}
	// Another function, or another version, is read.
	if _, err := resolver.Resolve(ctx, invocationOf(domain.Ref{Function: "refund", Version: 3})); err != nil || store.reads["GetVersion"] != 1 {
		t.Fatalf("another function: %v; reads %v", err, store.reads)
	}
	store.deleted = true
	if _, err := resolver.Resolve(ctx, invocationOf(target.Ref())); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("a deleted function with its target in ctx: %v", err)
	}
}

// A bundle is read once and kept; one that does not match its digest is
// neither run nor kept.
func TestTheCodeOfATargetIsCheckedAndKept(t *testing.T) {
	store := newMemStore("code")
	cache := mapCache{}
	resolver := NewResolver(store, cache)
	target, _ := resolver.Version(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	first, err := resolver.Code(context.Background(), target)
	if err != nil || !first.Cold || string(first.Bundle) != "code" {
		t.Fatalf("first Code = %+v, %v", first, err)
	}
	second, err := resolver.Code(context.Background(), target)
	if err != nil || second.Cold || store.reads["GetBundle"] != 1 {
		t.Fatalf("second Code = %+v, %v; %d bundle reads", second, err, store.reads["GetBundle"])
	}
	tampered := newMemStore("code")
	tampered.bundle = []byte("other")
	cache = mapCache{}
	if _, err := NewResolver(tampered, cache).Code(context.Background(), target); codeOf(err) != cserrors.CSValidationFailed || FailedStep(err) != StepBundle || len(cache) != 0 {
		t.Fatalf("a tampered bundle: %v, %d kept", err, len(cache))
	}
}

// A signed version runs while its signature verifies with the key it names.
func TestASignedVersionRunsOnlyWhileItsSignatureVerifies(t *testing.T) {
	store := newMemStore("code")
	pair := signing.Generate()
	store.keys = map[string]domain.SigningKey{"kid_1": {KID: "kid_1", Algorithm: signing.Algorithm, PublicKey: pair.Public}}
	resolver := NewResolver(store, nil)
	target, _ := resolver.Version(context.Background(), "acme", "shop", domain.Ref{Function: "pay", Alias: "prod"})
	payload, err := signing.VersionPayload("kid_1", target.Version.SHA256, "acme", "shop", "pay", target.Version.Config)
	if err != nil {
		t.Fatal(err)
	}
	target.Version.Signature = &domain.BundleSignature{KID: "kid_1", Algorithm: signing.Algorithm, Sig: signing.Sign(payload, pair.Private)}
	if _, err := resolver.Code(context.Background(), target); err != nil {
		t.Fatalf("a valid signature: %v", err)
	}
	for name, change := range map[string]func(*Target){
		"another configuration": func(t *Target) { t.Version.Config.TimeoutMS = 1 },
		"an unknown key":        func(t *Target) { sig := *t.Version.Signature; sig.KID = "kid_2"; t.Version.Signature = &sig },
		"another algorithm":     func(t *Target) { sig := *t.Version.Signature; sig.Algorithm = "rsa"; t.Version.Signature = &sig },
	} {
		changed := target
		change(&changed)
		if _, err := resolver.Code(context.Background(), changed); codeOf(err) != cserrors.CSSignatureInvalid || FailedStep(err) != StepSignature {
			t.Errorf("%s: %v", name, err)
		}
	}
}
