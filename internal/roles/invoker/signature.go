package invoker

// Invoker-side bundle signature verification for E5.02. We re-verify the
// publish-time signature on every invocation, with the key of the tenant
// that the signature names: the active one, or one a rotation replaced.
// Versions persisted without a signature (legacy or unsigned upload under
// plugins.signing.required=false) skip this path entirely — the caller
// checks Signature != nil before invoking us. See
// wiki/Managing-Functions-Signing-and-SBOM.md.

import (
	"context"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// verifyInvokeSignature loads the tenant's key that signed the version and
// checks that the persisted signature still verifies against the payload
// derived from the version metadata: the bundle sha256 and the stored
// configuration. On any failure returns CS_SIGNATURE_INVALID so the
// dispatcher can reject the activation — even a "key not found" maps to
// invalid here because the runtime view is "this signed bundle cannot be
// trusted right now".
func verifyInvokeSignature(ctx context.Context, store persistence.Provider, meta domain.Version, req domain.InvocationRequest) error {
	if meta.Signature == nil {
		return nil
	}
	if meta.Signature.Algorithm != signing.Algorithm {
		return cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("unsupported signature algorithm %q", meta.Signature.Algorithm))
	}
	key, err := signing.LoadTenantKey(ctx, store, req.Tenant, meta.Signature.KID, cserrors.CSSignatureInvalid)
	if err != nil {
		return err
	}
	if key.Algorithm != signing.Algorithm {
		return cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("signing key %s uses unsupported algorithm %q", key.KID, key.Algorithm))
	}
	payload, err := signing.VersionPayload(meta.Signature.KID, meta.SHA256, req.Tenant, req.Namespace, req.Ref.Function, meta.Config)
	if err != nil {
		return cserrors.Wrap(cserrors.CSSignatureInvalid,
			"cannot rebuild the signed payload of the version", err)
	}
	if !signing.Verify(payload, meta.Signature.Sig, key.PublicKey) {
		return cserrors.New(cserrors.CSSignatureInvalid,
			"persisted signature does not verify for the bundle and configuration of the version")
	}
	return nil
}
