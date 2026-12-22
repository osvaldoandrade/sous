package runtime

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// TenantKV is the key space of one tenant, as a function sees it through
// cs.kv. The runtimes bind it to the tenant of the invocation, so whatever
// prefixes a manifest declares, a function can neither read another tenant's
// data nor reach the platform's own records.
type TenantKV struct {
	inner  KVProvider
	tenant string
}

// ScopeKV confines inner to one tenant.
func ScopeKV(inner KVProvider, tenant string) TenantKV {
	return TenantKV{inner: inner, tenant: tenant}
}

var errKVTenant = cserrors.New(cserrors.CSRuntimeCapDenied, "kv access requires a tenant")

// Get returns the value of key in the tenant's key space.
func (k TenantKV) Get(ctx context.Context, key string) (string, error) {
	if k.tenant == "" {
		return "", errKVTenant
	}
	return k.inner.Get(ctx, k.tenant, key)
}

// Set stores value under key in the tenant's key space.
func (k TenantKV) Set(ctx context.Context, key, value string, ttlSeconds int) error {
	if k.tenant == "" {
		return errKVTenant
	}
	return k.inner.Set(ctx, k.tenant, key, value, ttlSeconds)
}

// Del removes key from the tenant's key space.
func (k TenantKV) Del(ctx context.Context, key string) error {
	if k.tenant == "" {
		return errKVTenant
	}
	return k.inner.Del(ctx, k.tenant, key)
}

// Incr adds delta to the integer under key in the tenant's key space.
func (k TenantKV) Incr(ctx context.Context, key string, delta int64, ttlSeconds int) (int64, error) {
	if k.tenant == "" {
		return 0, errKVTenant
	}
	return k.inner.Incr(ctx, k.tenant, key, delta, ttlSeconds)
}

// SetIf stores value under key in the tenant's key space when cond holds.
func (k TenantKV) SetIf(ctx context.Context, key, value string, cond domain.KVCondition, ttlSeconds int) (bool, error) {
	if k.tenant == "" {
		return false, errKVTenant
	}
	return k.inner.SetIf(ctx, k.tenant, key, value, cond, ttlSeconds)
}

// IsReservedTopic reports whether topic belongs to the platform namespace.
// It is checked at publish time, before the manifest's topic list, so a
// wildcard such as "*" can never open the namespace.
func IsReservedTopic(topic string) bool {
	return domain.IsReservedTopic(topic)
}
