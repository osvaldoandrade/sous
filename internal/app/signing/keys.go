// Package signing holds the use cases of a tenant's signing keys (E5.02):
// rotating the Ed25519 key that publish verifies signatures against, reading
// the active one, and revoking a key. The private half of a key is returned
// once, by the rotation that makes it; the control plane keeps only the
// public material, of the active key and of every key a rotation replaced,
// which still verifies the versions it signed until the tenant revokes it.
package signing

import (
	"context"
	"fmt"
	"regexp"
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

// KeyRevoker marks a key of a tenant revoked, in the history of its keys and,
// when it is the active key, in the active slot. A key revoked before keeps
// the time of its first revocation; one the tenant never had fails with
// domain.ErrNotFound. The CefasDB store is one.
type KeyRevoker interface {
	RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error)
}

// Options are the sources of the new keys, and the storage that revokes them.
type Options struct {
	// NewKID names a new key. It must not be nil.
	NewKID func() string
	// Now is the clock that stamps new keys: time.Now when nil.
	Now func() time.Time
	// Generate makes a key pair: signing.Generate when nil.
	Generate func() signing.KeyPair
	// Revoker revokes keys. Without one, Revoke fails.
	Revoker KeyRevoker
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

// Revoke revokes the key kid of the tenant, active or replaced, and returns
// it as revoked. From then on a publish signed with it is refused, and every
// version it signed fails its verification when it is invoked, with
// CS_SIGNATURE_INVALID. Revoking a revoked key changes nothing; a key the
// tenant never had is 404 CS_NOT_FOUND. The first revocation is audited.
func (s *Service) Revoke(ctx context.Context, tenant, kid string) (domain.SigningKey, error) {
	if err := validateTenant(tenant); err != nil {
		return domain.SigningKey{}, err
	}
	if !kidPattern.MatchString(kid) {
		return domain.SigningKey{}, cserrors.Invalid("kid", "must be 1 to 64 letters, digits, - and _")
	}
	if s.opts.Revoker == nil {
		return domain.SigningKey{}, cserrors.New(cserrors.CSInternal, "the storage of this installation cannot revoke signing keys")
	}
	now := s.opts.Now().UnixMilli()
	key, err := s.opts.Revoker.RevokeSigningKey(ctx, tenant, kid, now)
	if err != nil {
		return domain.SigningKey{}, err
	}
	if key.RevokedAtMS == now {
		s.trail.Committed(ctx, audit.Change{
			Tenant:   tenant,
			Action:   "tenant.signing_key.revoke",
			Resource: fmt.Sprintf("tenant://%s/signing-keys/%s", tenant, kid),
			Detail:   map[string]any{"kid": kid, "revoked_at_ms": now},
		})
	}
	return key, nil
}

// kidPattern is the form of a key id, as X-CS-Signature carries it.
var kidPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// validateTenant refuses a tenant id that is not one, with 400
// CS_VALIDATION_NAME.
func validateTenant(tenant string) error {
	if err := domain.ValidateTenant(tenant); err != nil {
		return cserrors.New(cserrors.CSValidationName, err.Error())
	}
	return nil
}
