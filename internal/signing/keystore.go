package signing

// The persistence-aware loaders of a tenant's Ed25519 public keys: the active
// one, which signs new versions, and any one by its id, which verifies the
// versions it signed. They live here (rather than in cs-control's main
// package) so internal/roles/control and internal/roles/invoker can both call
// them without cross-importing each other's main package.

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// KeyReader is the part of persistence.Provider this loader needs.
type KeyReader interface {
	GetSigningKey(ctx context.Context, tenant string) (api.TenantSigningKey, error)
}

// LoadActiveTenantKey reads the active signing key of a tenant. The
// notFoundCode lets callers pick the typed error they want surfaced
// when the tenant has not rotated yet: cs-control uses
// CS_SIGNATURE_KEY_NOT_FOUND (404) at publish; the invoker uses
// CS_SIGNATURE_INVALID (so a tampered/rotated key drops with the same
// code as a bad signature). Storage failures keep their own code.
func LoadActiveTenantKey(ctx context.Context, store KeyReader, tenant string, notFoundCode cserrors.Code) (api.TenantSigningKey, error) {
	key, err := store.GetSigningKey(ctx, tenant)
	if stderrors.Is(err, persistence.ErrNotFound) {
		return api.TenantSigningKey{}, cserrors.New(notFoundCode,
			fmt.Sprintf("tenant %s has no active signing key", tenant))
	}
	return key, err
}

// KeyHistoryReader is the part of persistence.Provider that reads a key of a
// tenant by its id, the active one or one a rotation replaced.
type KeyHistoryReader interface {
	GetSigningKeyByKID(ctx context.Context, tenant, kid string) (api.TenantSigningKey, error)
}

// LoadTenantKey reads the key kid of a tenant, whether it is still active or a
// rotation replaced it. A key the tenant never had is reported with
// notFoundCode; storage failures keep their own code.
func LoadTenantKey(ctx context.Context, store KeyHistoryReader, tenant, kid string, notFoundCode cserrors.Code) (api.TenantSigningKey, error) {
	key, err := store.GetSigningKeyByKID(ctx, tenant, kid)
	if stderrors.Is(err, persistence.ErrNotFound) {
		return api.TenantSigningKey{}, cserrors.New(notFoundCode,
			fmt.Sprintf("tenant %s has no signing key %s", tenant, kid))
	}
	return key, err
}
