package invocation

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// verify checks, on every invocation, the signature a version was published
// with, with the key of the tenant that the signature names: the active one,
// or one a rotation replaced. The payload is rebuilt from the record of the
// version: the digest of its bundle and its configuration. A signature that
// verified is kept by the cache of signatures, with the payload it signs, for
// as long as the cache trusts it.
//
// A version without a signature, published unsigned or before signatures
// existed, runs. Every failure is CS_SIGNATURE_INVALID, a key that is not
// found as well: a signed bundle that cannot be verified now is not to be
// trusted now. Storage failures keep their own code.
func (r *Resolver) verify(ctx context.Context, t Target) error {
	sig := t.Version.Signature
	if sig == nil {
		return nil
	}
	if sig.Algorithm != signing.Algorithm {
		return cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("unsupported signature algorithm %q", sig.Algorithm))
	}
	payload, err := signing.VersionPayload(sig.KID, t.Version.SHA256, t.Tenant, t.Namespace, t.Function, t.Version.Config)
	if err != nil {
		return cserrors.Wrap(cserrors.CSSignatureInvalid,
			"cannot rebuild the signed payload of the version", err)
	}
	key := SignatureKey{Tenant: t.Tenant, KID: sig.KID, Payload: string(payload), Signature: string(sig.Sig)}
	_, err = Load(ctx, r.caches.Signatures, key, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, r.verifyWithKey(ctx, t.Tenant, sig, payload)
	})
	return err
}

// verifyWithKey reads the key a signature names and checks the signature of
// payload with it.
func (r *Resolver) verifyWithKey(ctx context.Context, tenant string, sig *domain.BundleSignature, payload []byte) error {
	key, err := signing.LoadTenantKey(ctx, budgetedKeys{resolver: r}, tenant, sig.KID, cserrors.CSSignatureInvalid)
	if err != nil {
		return err
	}
	if key.Algorithm != signing.Algorithm {
		return cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("signing key %s uses unsupported algorithm %q", key.KID, key.Algorithm))
	}
	if !signing.Verify(payload, sig.Sig, key.PublicKey) {
		return cserrors.New(cserrors.CSSignatureInvalid,
			"persisted signature does not verify for the bundle and configuration of the version")
	}
	return nil
}

// budgetedKeys reads the keys of tenants within the budget of a resolver,
// each read in a span of its own.
type budgetedKeys struct{ resolver *Resolver }

func (k budgetedKeys) GetSigningKeyByKID(ctx context.Context, tenant, kid string) (domain.SigningKey, error) {
	return traced(ctx, k.resolver, StepSignature, func(ctx context.Context) (domain.SigningKey, error) {
		return k.resolver.store.GetSigningKeyByKID(ctx, tenant, kid)
	})
}
