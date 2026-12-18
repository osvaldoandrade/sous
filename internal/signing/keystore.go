package signing

// LoadActiveTenantKey is the shared persistence-aware loader for the
// tenant's active Ed25519 public-key record. It lives here (rather
// than in cs-control's main package) so internal/roles/control and
// internal/roles/invoker can both call it without cross-importing each
// other's main package.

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
