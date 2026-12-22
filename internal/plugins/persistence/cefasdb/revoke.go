package cefasdb

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// revokeAttempts bounds how often a revocation of the active key starts again
// because a rotation changed the active key in between.
const revokeAttempts = 8

// RevokeSigningKey marks the key kid of a tenant revoked at atMS, in its row
// of the history and, when it is the active key, in the active slot, which is
// written only if no rotation changed it since it was read. A key revoked
// before keeps the time of its first revocation. It returns the key as
// revoked; a key the tenant never had is persistence.NotFound.
func (s *Store) RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error) {
	p := tenantPartition(tenant)
	for range revokeAttempts {
		var active domain.SigningKey
		stored, err := s.getJSON(ctx, "signing key", p.row(signingKeyRow), &active)
		switch {
		case err != nil && !errors.Is(err, persistence.ErrNotFound):
			return domain.SigningKey{}, err
		case err == nil && active.KID == kid:
			revoked := revokedAt(active, atMS)
			done, err := s.revokeActive(ctx, stored, revoked)
			if err != nil || !done {
				if err != nil {
					return domain.SigningKey{}, err
				}
				continue // a rotation came in between: the key is in the history now
			}
			return revoked, s.putJSON(ctx, "signing key", p.row(signingKeysRow, kid), revoked, 0)
		}
		var kept domain.SigningKey
		if _, err := s.getJSON(ctx, "signing key", p.row(signingKeysRow, kid), &kept); err != nil {
			return domain.SigningKey{}, err
		}
		revoked := revokedAt(kept, atMS)
		return revoked, s.putJSON(ctx, "signing key", p.row(signingKeysRow, kid), revoked, 0)
	}
	return domain.SigningKey{}, cserrors.New(cserrors.CSStorageCASFailed, "the active signing key kept changing while it was revoked")
}

// revokeActive writes the revoked active key over the row that was read, and
// reports false when the row changed in between.
func (s *Store) revokeActive(ctx context.Context, read row, revoked domain.SigningKey) (bool, error) {
	doc, err := json.Marshal(revoked)
	if err != nil {
		return false, cserrors.Wrap(cserrors.CSInternal, "failed to encode signing key", err)
	}
	done, err := s.db.put(ctx, row{key: read.key, doc: doc, attrs: map[string]string{attrKept: "1"}}, unchanged(read))
	return done, writeFailure("signing key", err)
}

// revokedAt returns the key revoked at atMS, or as it is when it was revoked
// before.
func revokedAt(key domain.SigningKey, atMS int64) domain.SigningKey {
	if !key.Revoked() {
		key.RevokedAtMS = atMS
	}
	return key
}
