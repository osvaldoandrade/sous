package cache

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// Store is the storage of a process wrapped so that every change made
// through it makes the caches of the process forget what the change
// touches, once the change was made or tried, whatever its outcome. The
// roles of the process change the storage through it; a change made by
// another process is not seen here, and the caches trust what they hold for
// their TTL.
type Store struct {
	persistence.Provider
	caches *Invocations
}

var _ persistence.Provider = (*Store)(nil)

// Store returns store wrapped so that its changes make these caches forget
// what they touch.
func (c *Invocations) Store(store persistence.Provider) *Store {
	return &Store{Provider: store, caches: c}
}

func function(tenant, namespace, name string) invocation.FunctionKey {
	return invocation.FunctionKey{Tenant: tenant, Namespace: namespace, Function: name}
}

// SoftDeleteFunction marks the function deleted, and forgets it.
func (s *Store) SoftDeleteFunction(ctx context.Context, tenant, namespace, name string, deletedAtMS int64) error {
	defer s.caches.functionChanged(function(tenant, namespace, name))
	return s.Provider.SoftDeleteFunction(ctx, tenant, namespace, name, deletedAtMS)
}

// PurgeFunction removes the function, and forgets it.
func (s *Store) PurgeFunction(ctx context.Context, tenant, namespace, name string) error {
	defer s.caches.functionChanged(function(tenant, namespace, name))
	return s.Provider.PurgeFunction(ctx, tenant, namespace, name)
}

// PublishVersion publishes a version, and forgets where the alias it moves
// pointed.
func (s *Store) PublishVersion(ctx context.Context, pub persistence.Publication) error {
	if pub.Alias != "" {
		defer s.caches.aliasChanged(function(pub.Tenant, pub.Namespace, pub.Function), pub.Alias)
	}
	return s.Provider.PublishVersion(ctx, pub)
}

// SetAlias points an alias at a version, and forgets where it pointed.
func (s *Store) SetAlias(ctx context.Context, tenant, namespace, name string, of domain.Incarnation, alias string, version int64) error {
	defer s.caches.aliasChanged(function(tenant, namespace, name), alias)
	return s.Provider.SetAlias(ctx, tenant, namespace, name, of, alias, version)
}

// DeleteAlias removes an alias, and forgets where it pointed.
func (s *Store) DeleteAlias(ctx context.Context, tenant, namespace, name, alias string) error {
	defer s.caches.aliasChanged(function(tenant, namespace, name), alias)
	return s.Provider.DeleteAlias(ctx, tenant, namespace, name, alias)
}

// PutEgressPolicy stores the egress policy of a tenant, and forgets the one
// before.
func (s *Store) PutEgressPolicy(ctx context.Context, tenant string, policy domain.EgressPolicy) error {
	defer s.caches.egressChanged(tenant)
	return s.Provider.PutEgressPolicy(ctx, tenant, policy)
}

// PutSigningKey makes a key the active one of a tenant, and forgets the
// signatures the keys of the tenant verified.
func (s *Store) PutSigningKey(ctx context.Context, tenant string, key domain.SigningKey) error {
	defer s.caches.signingKeysChanged(tenant)
	return s.Provider.PutSigningKey(ctx, tenant, key)
}

// keyRevoker is a storage that revokes signing keys.
type keyRevoker interface {
	RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error)
}

// RevokeSigningKey revokes a key of a tenant, when the storage it wraps can,
// and forgets the signatures the keys of the tenant verified.
func (s *Store) RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error) {
	revoker, ok := s.Provider.(keyRevoker)
	if !ok {
		return domain.SigningKey{}, cserrors.New(cserrors.CSInternal, "the storage of this installation cannot revoke signing keys")
	}
	defer s.caches.signingKeysChanged(tenant)
	return revoker.RevokeSigningKey(ctx, tenant, kid, atMS)
}
