package testutil

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// KVGet calls KVGetFn; without it, the value is empty.
func (f *FakePersistence) KVGet(ctx context.Context, tenant string, key string) (string, error) {
	if f.KVGetFn != nil {
		return f.KVGetFn(ctx, tenant, key)
	}
	return "", nil
}

// KVSet calls KVSetFn; without it, it succeeds.
func (f *FakePersistence) KVSet(ctx context.Context, tenant string, key string, value string, ttl time.Duration) error {
	if f.KVSetFn != nil {
		return f.KVSetFn(ctx, tenant, key, value, ttl)
	}
	return nil
}

// KVDel calls KVDelFn; without it, it succeeds.
func (f *FakePersistence) KVDel(ctx context.Context, tenant string, key string) error {
	if f.KVDelFn != nil {
		return f.KVDelFn(ctx, tenant, key)
	}
	return nil
}

// KVIncr calls KVIncrFn; without it, the sum is delta.
func (f *FakePersistence) KVIncr(ctx context.Context, tenant, key string, delta int64, ttl time.Duration) (int64, error) {
	if f.KVIncrFn != nil {
		return f.KVIncrFn(ctx, tenant, key, delta, ttl)
	}
	return delta, nil
}

// KVSetIf calls KVSetIfFn; without it, it writes.
func (f *FakePersistence) KVSetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttl time.Duration) (bool, error) {
	if f.KVSetIfFn != nil {
		return f.KVSetIfFn(ctx, tenant, key, value, cond, ttl)
	}
	return true, nil
}

// GetEgressPolicy calls GetEgressPolicyFn; without it, the tenant has no
// policy: it fails as not found.
func (f *FakePersistence) GetEgressPolicy(ctx context.Context, tenant string) (domain.EgressPolicy, error) {
	if f.GetEgressPolicyFn != nil {
		return f.GetEgressPolicyFn(ctx, tenant)
	}
	return domain.EgressPolicy{}, persistence.NotFound("egress policy")
}

// PutEgressPolicy calls PutEgressPolicyFn; without it, it succeeds.
func (f *FakePersistence) PutEgressPolicy(ctx context.Context, tenant string, policy domain.EgressPolicy) error {
	if f.PutEgressPolicyFn != nil {
		return f.PutEgressPolicyFn(ctx, tenant, policy)
	}
	return nil
}

// GetSigningKey calls GetSigningKeyFn; without it, the tenant has no key: it
// fails as not found.
func (f *FakePersistence) GetSigningKey(ctx context.Context, tenant string) (domain.SigningKey, error) {
	if f.GetSigningKeyFn != nil {
		return f.GetSigningKeyFn(ctx, tenant)
	}
	return domain.SigningKey{}, persistence.NotFound("signing key")
}

// GetSigningKeyByKID finds, without GetSigningKeyByKIDFn, the active key when
// it has the id.
func (f *FakePersistence) GetSigningKeyByKID(ctx context.Context, tenant, kid string) (domain.SigningKey, error) {
	if f.GetSigningKeyByKIDFn != nil {
		return f.GetSigningKeyByKIDFn(ctx, tenant, kid)
	}
	key, err := f.GetSigningKey(ctx, tenant)
	if err != nil || key.KID != kid {
		return domain.SigningKey{}, persistence.NotFound("signing key")
	}
	return key, nil
}

// PutSigningKey calls PutSigningKeyFn; without it, it succeeds.
func (f *FakePersistence) PutSigningKey(ctx context.Context, tenant string, key domain.SigningKey) error {
	if f.PutSigningKeyFn != nil {
		return f.PutSigningKeyFn(ctx, tenant, key)
	}
	return nil
}

// AppendAuditEvent calls AppendAuditEventFn; without it, it succeeds.
func (f *FakePersistence) AppendAuditEvent(ctx context.Context, tenant string, eventID string, at time.Time, event []byte, ttl time.Duration) error {
	if f.AppendAuditEventFn != nil {
		return f.AppendAuditEventFn(ctx, tenant, eventID, at, event, ttl)
	}
	return nil
}

// ListAuditEvents calls ListAuditEventsFn; without it, there are none.
func (f *FakePersistence) ListAuditEvents(ctx context.Context, tenant string, filter domain.AuditFilter, after string, limit int) ([]domain.AuditEvent, string, error) {
	if f.ListAuditEventsFn != nil {
		return f.ListAuditEventsFn(ctx, tenant, filter, after, limit)
	}
	return nil, "", nil
}
