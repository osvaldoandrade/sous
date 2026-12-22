package invocation

import (
	"context"
	"fmt"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// verifySignature checks, on every invocation, the signature a version was
// published with, with the key of the tenant that the signature names: the
// active one, or one a rotation replaced. The payload is rebuilt from the
// record of the version: the digest of its bundle and its configuration.
//
// A version without a signature, published unsigned or before signatures
// existed, runs. Every failure is CS_SIGNATURE_INVALID, a key that is not
// found as well: a signed bundle that cannot be verified now is not to be
// trusted now. Storage failures keep their own code.
func verifySignature(ctx context.Context, keys KeyReader, t Target) error {
	sig := t.Version.Signature
	if sig == nil {
		return nil
	}
	if sig.Algorithm != signing.Algorithm {
		return cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("unsupported signature algorithm %q", sig.Algorithm))
	}
	key, err := signing.LoadTenantKey(ctx, keys, t.Tenant, sig.KID, cserrors.CSSignatureInvalid)
	if err != nil {
		return err
	}
	if key.Algorithm != signing.Algorithm {
		return cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("signing key %s uses unsupported algorithm %q", key.KID, key.Algorithm))
	}
	payload, err := signing.VersionPayload(sig.KID, t.Version.SHA256, t.Tenant, t.Namespace, t.Function, t.Version.Config)
	if err != nil {
		return cserrors.Wrap(cserrors.CSSignatureInvalid,
			"cannot rebuild the signed payload of the version", err)
	}
	if !signing.Verify(payload, sig.Sig, key.PublicKey) {
		return cserrors.New(cserrors.CSSignatureInvalid,
			"persisted signature does not verify for the bundle and configuration of the version")
	}
	return nil
}
