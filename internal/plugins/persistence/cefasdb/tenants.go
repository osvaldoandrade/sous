package cefasdb

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// Rows of a tenant's partition.
const (
	egressPolicyRow = "egress-policy"
	signingKeyRow   = "signing-key"
	// signingKeysRow names the rows of a tenant's key history, one per id.
	signingKeysRow = "signing-keys"
	// attrKept marks an active key whose row of the history was written with
	// it, so that a rotation need not write that row again.
	attrKept = "kept"
)

// GetEgressPolicy reads the egress policy of a tenant.
func (s *Store) GetEgressPolicy(ctx context.Context, tenant string) (domain.EgressPolicy, error) {
	var policy domain.EgressPolicy
	_, err := s.getJSON(ctx, "egress policy", tenantPartition(tenant).row(egressPolicyRow), &policy)
	return policy, err
}

// PutEgressPolicy stores the egress policy of a tenant, stamped with the time
// of the change.
func (s *Store) PutEgressPolicy(ctx context.Context, tenant string, policy domain.EgressPolicy) error {
	policy.UpdatedAtMS = s.db.now().UnixMilli()
	return s.putJSON(ctx, "egress policy", tenantPartition(tenant).row(egressPolicyRow), policy, 0)
}

// GetSigningKey reads the active signing key of a tenant.
func (s *Store) GetSigningKey(ctx context.Context, tenant string) (domain.SigningKey, error) {
	var key domain.SigningKey
	_, err := s.getJSON(ctx, "signing key", tenantPartition(tenant).row(signingKeyRow), &key)
	return key, err
}

// GetSigningKeyByKID reads the key from the history, or from the active slot
// for a key stored there before the history was kept.
func (s *Store) GetSigningKeyByKID(ctx context.Context, tenant, kid string) (domain.SigningKey, error) {
	var key domain.SigningKey
	_, err := s.getJSON(ctx, "signing key", tenantPartition(tenant).row(signingKeysRow, kid), &key)
	if !errors.Is(err, persistence.ErrNotFound) {
		return key, err
	}
	active, activeErr := s.GetSigningKey(ctx, tenant)
	switch {
	case activeErr == nil && active.KID == kid:
		return active, nil
	case activeErr != nil && !errors.Is(activeErr, persistence.ErrNotFound):
		return domain.SigningKey{}, activeErr
	}
	return domain.SigningKey{}, err
}

// PutSigningKey makes key the active one and adds it to the history, in one
// batch. The key it replaces is written to the history too when it was stored
// before the history was kept; otherwise its row of the history, which a
// revocation may have changed since, is left as it is.
func (s *Store) PutSigningKey(ctx context.Context, tenant string, key domain.SigningKey) error {
	keys := []domain.SigningKey{key}
	var previous domain.SigningKey
	stored, err := s.getJSON(ctx, "signing key", tenantPartition(tenant).row(signingKeyRow), &previous)
	switch {
	case err == nil && previous.KID != key.KID && stored.attrs[attrKept] == "":
		keys = append(keys, previous)
	case err != nil && !errors.Is(err, persistence.ErrNotFound):
		return err
	}
	p := tenantPartition(tenant)
	rows := make([]row, 0, len(keys)+1)
	for i, k := range keys {
		doc, err := json.Marshal(k)
		if err != nil {
			return cserrors.Wrap(cserrors.CSValidationFailed, "failed to encode signing key", err)
		}
		if i == 0 {
			rows = append(rows, row{key: p.row(signingKeyRow), doc: doc, attrs: map[string]string{attrKept: "1"}})
		}
		rows = append(rows, row{key: p.row(signingKeysRow, k.KID), doc: doc})
	}
	return writeFailure("signing key", s.db.putAll(ctx, rows))
}
