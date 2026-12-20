// Package signing holds the use cases of a tenant's signing keys (E5.02):
// rotating the Ed25519 key that publish verifies signatures against, and
// reading the active one. The private half of a key is returned once, by
// the rotation that makes it; the control plane keeps only the public
// material, of the active key and of every key a rotation replaced, which
// still verifies the versions it signed.
package signing

import (
	"context"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/signing"
)

// KeyStore keeps the signing keys of the tenants. persistence.Provider
// satisfies it.
type KeyStore interface {
	// GetSigningKey returns the active key of the tenant, or fails with
	// domain.ErrNotFound.
	GetSigningKey(ctx context.Context, tenant string) (domain.SigningKey, error)
	// PutSigningKey makes the key the active one and keeps the one it
	// replaces.
	PutSigningKey(ctx context.Context, tenant string, key domain.SigningKey) error
}

// Options are the sources of the new keys.
type Options struct {
	// NewKID names a new key. It must not be nil.
	NewKID func() string
	// Now is the clock that stamps new keys: time.Now when nil.
	Now func() time.Time
	// Generate makes a key pair: signing.Generate when nil.
	Generate func() signing.KeyPair
}

// Rotated is a key that a rotation made active, with its private half,
// which nothing keeps.
type Rotated struct {
	Key        domain.SigningKey
	PrivateKey []byte
}

// Service holds the use cases of signing keys.
type Service struct {
	store KeyStore
	trail audit.Trail
	opts  Options
}

// New returns the Service over its ports. A nil trail records nothing.
func New(store KeyStore, trail audit.Trail, opts Options) *Service {
	if trail == nil {
		trail = audit.Discard
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Generate == nil {
		opts.Generate = signing.Generate
	}
	return &Service{store: store, trail: trail, opts: opts}
}

// Rotate makes a fresh key pair the active key of the tenant and returns it
// with its private half, this once. The key it replaces still verifies the
// versions it signed.
func (s *Service) Rotate(ctx context.Context, tenant string) (Rotated, error) {
	if err := validateTenant(tenant); err != nil {
		return Rotated{}, err
	}
	pair := s.opts.Generate()
	key := domain.SigningKey{
		KID:         s.opts.NewKID(),
		Algorithm:   signing.Algorithm,
		PublicKey:   pair.Public,
		CreatedAtMS: s.opts.Now().UnixMilli(),
	}
	if err := s.store.PutSigningKey(ctx, tenant, key); err != nil {
		return Rotated{}, err
	}
	s.trail.Committed(ctx, audit.Change{
		Tenant:   tenant,
		Action:   "tenant.signing_key.rotate",
		Resource: fmt.Sprintf("tenant://%s/signing-keys/%s", tenant, key.KID),
		Detail:   map[string]any{"kid": key.KID, "algorithm": key.Algorithm},
	})
	return Rotated{Key: key, PrivateKey: pair.Private}, nil
}

// Active returns the public half of the tenant's active key. A tenant that
// never rotated has none: 404 CS_SIGNATURE_KEY_NOT_FOUND.
func (s *Service) Active(ctx context.Context, tenant string) (domain.SigningKey, error) {
	if err := validateTenant(tenant); err != nil {
		return domain.SigningKey{}, err
	}
	return signing.LoadActiveTenantKey(ctx, s.store, tenant, cserrors.CSSignatureKeyNotFound)
}

// validateTenant refuses a tenant id that is not one, with 400
// CS_VALIDATION_NAME.
func validateTenant(tenant string) error {
	if err := domain.ValidateTenant(tenant); err != nil {
		return cserrors.New(cserrors.CSValidationName, err.Error())
	}
	return nil
}
