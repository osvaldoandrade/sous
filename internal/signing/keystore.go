package signing

// The loaders of a tenant's Ed25519 public keys from a store: the active
// one, which signs new versions, and any one by its id, which verifies the
// versions it signed. A store reports a key it does not have with
// domain.ErrNotFound; the loaders turn that into the code the caller picks.
// They depend on the store through the small interfaces below alone.

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// KeyReader reads the active signing key of a tenant.
type KeyReader interface {
	GetSigningKey(ctx context.Context, tenant string) (domain.SigningKey, error)
}

// LoadActiveTenantKey reads the active signing key of a tenant. The
// notFoundCode lets callers pick the typed error they want surfaced
// when the tenant has not rotated yet: cs-control uses
// CS_SIGNATURE_KEY_NOT_FOUND (404) at publish; the invoker uses
// CS_SIGNATURE_INVALID (so a tampered/rotated key drops with the same
// code as a bad signature). Storage failures keep their own code.
func LoadActiveTenantKey(ctx context.Context, store KeyReader, tenant string, notFoundCode cserrors.Code) (domain.SigningKey, error) {
	key, err := store.GetSigningKey(ctx, tenant)
	if stderrors.Is(err, domain.ErrNotFound) {
		return domain.SigningKey{}, cserrors.New(notFoundCode,
			fmt.Sprintf("tenant %s has no active signing key", tenant))
	}
	return key, err
}

// KeyHistoryReader reads a key of a tenant by its id, the active one or one a
// rotation replaced.
type KeyHistoryReader interface {
	GetSigningKeyByKID(ctx context.Context, tenant, kid string) (domain.SigningKey, error)
}

// LoadTenantKey reads the key kid of a tenant to verify a signature with,
// whether it is still active or a rotation replaced it. A key the tenant
// never had is reported with notFoundCode, and one the tenant revoked with
// CS_SIGNATURE_INVALID: what it signed is not to be trusted any more.
// Storage failures keep their own code.
func LoadTenantKey(ctx context.Context, store KeyHistoryReader, tenant, kid string, notFoundCode cserrors.Code) (domain.SigningKey, error) {
	key, err := store.GetSigningKeyByKID(ctx, tenant, kid)
	switch {
	case stderrors.Is(err, domain.ErrNotFound):
		return domain.SigningKey{}, cserrors.New(notFoundCode,
			fmt.Sprintf("tenant %s has no signing key %s", tenant, kid))
	case err == nil && key.Revoked():
		return domain.SigningKey{}, cserrors.New(cserrors.CSSignatureInvalid,
			fmt.Sprintf("the signing key %s of tenant %s was revoked", kid, tenant))
	}
	return key, err
}
