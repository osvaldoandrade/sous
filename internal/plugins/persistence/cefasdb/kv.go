package cefasdb

import (
	"context"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// errNoTenant refuses a call on the data of functions that names no tenant.
var errNoTenant = cserrors.New(cserrors.CSValidationFailed, "a tenant is required to reach function data")

// KVGet reads a key that a function of the tenant stored. A missing or
// expired key reads as "".
func (s *Store) KVGet(ctx context.Context, tenant, key string) (string, error) {
	if tenant == "" {
		return "", errNoTenant
	}
	r, _, err := s.db.get(ctx, kvKey(tenant, key))
	return string(r.doc), readFailure("key", err)
}

// KVSet stores a key of the tenant's functions for ttl, or until deleted when
// ttl is not positive.
func (s *Store) KVSet(ctx context.Context, tenant, key, value string, ttl time.Duration) error {
	if tenant == "" {
		return errNoTenant
	}
	_, err := s.db.put(ctx, row{key: kvKey(tenant, key), doc: []byte(value), expires: s.db.expiry(ttl)}, condition{})
	return writeFailure("key", err)
}

// KVDel deletes a key of the tenant's functions.
func (s *Store) KVDel(ctx context.Context, tenant, key string) error {
	if tenant == "" {
		return errNoTenant
	}
	return writeFailure("key", s.db.remove(ctx, kvKey(tenant, key)))
}
