package runtime

import (
	"context"
	"strings"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// tenantKVPrefix is the key family that holds data written by functions
// through cs.kv. Every key is stored as cs:kv:<tenant>:<key>, so a function
// can neither read another tenant's data nor reach the platform's own
// records, whatever prefixes its manifest declares.
const tenantKVPrefix = "cs:kv:"

// TenantKVKey returns the storage key for a function-visible key. It fails
// closed when the tenant is missing or could make the result ambiguous.
func TenantKVKey(tenant, key string) (string, error) {
	if tenant == "" || strings.ContainsAny(tenant, ":*?[]\\ \t\r\n") {
		return "", cserrors.New(cserrors.CSRuntimeCapDenied, "kv access requires a valid tenant")
	}
	return tenantKVPrefix + tenant + ":" + key, nil
}

// ScopeKV confines inner to one tenant's key space. The runtimes wrap their
// provider with it on every execution, so the isolation holds for any
// KVProvider implementation.
func ScopeKV(inner KVProvider, tenant string) KVProvider {
	return tenantKV{inner: inner, tenant: tenant}
}

type tenantKV struct {
	inner  KVProvider
	tenant string
}

func (k tenantKV) Get(ctx context.Context, key string) (string, error) {
	scoped, err := TenantKVKey(k.tenant, key)
	if err != nil {
		return "", err
	}
	return k.inner.Get(ctx, scoped)
}

func (k tenantKV) Set(ctx context.Context, key string, value string, ttlSeconds int) error {
	scoped, err := TenantKVKey(k.tenant, key)
	if err != nil {
		return err
	}
	return k.inner.Set(ctx, scoped, value, ttlSeconds)
}

func (k tenantKV) Del(ctx context.Context, key string) error {
	scoped, err := TenantKVKey(k.tenant, key)
	if err != nil {
		return err
	}
	return k.inner.Del(ctx, scoped)
}

// IsReservedTopic reports whether topic belongs to the platform namespace.
// It is checked at publish time, before the manifest's topic list, so a
// wildcard such as "*" can never open the namespace.
func IsReservedTopic(topic string) bool {
	return api.IsReservedTopic(topic)
}
