package cefasdb

import (
	"context"
	"encoding/json"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// SetAlias points an alias of a function at a version, as a publish moves
// its alias (PublishVersion): over the row that was there, or that it staged,
// before it found the function to be still the one of names.
func (s *Store) SetAlias(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, alias string, version int64) error {
	rec := domain.Alias{Alias: alias, Version: version, UpdatedAtMS: s.db.now().UnixMilli()}
	slot, err := s.aliasSlot(ctx, functionPartition(tenant, namespace, function).row(aliasRow, alias), rec)
	if err != nil {
		return err
	}
	if err := s.checkIncarnation(ctx, tenant, namespace, function, of); err != nil {
		return err
	}
	return s.moveAlias(ctx, slot, rec)
}

// GetAlias reads an alias of a function.
func (s *Store) GetAlias(ctx context.Context, tenant, namespace, function, alias string) (domain.Alias, error) {
	var rec domain.Alias
	_, err := s.getJSON(ctx, "alias", functionPartition(tenant, namespace, function).row(aliasRow, alias), &rec)
	return rec, err
}

// ListAliases reads the aliases of a function, in the order of their names.
// One that is only staged is left out.
func (s *Store) ListAliases(ctx context.Context, tenant, namespace, function string) ([]domain.Alias, error) {
	return listJSON[domain.Alias](ctx, s, "aliases", functionPartition(tenant, namespace, function), aliasRow)
}

// DeleteAlias removes an alias of a function. One that is not there, or is
// only staged, is persistence.NotFound("alias").
func (s *Store) DeleteAlias(ctx context.Context, tenant, namespace, function, alias string) error {
	return s.removeRecord(ctx, "alias", functionPartition(tenant, namespace, function).row(aliasRow, alias))
}

// ResolveVersion returns version when it is set, and otherwise the version
// alias points at.
func (s *Store) ResolveVersion(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error) {
	if version > 0 {
		return version, nil
	}
	if alias == "" {
		return 0, cserrors.New(cserrors.CSValidationFailed, "either alias or version must be set")
	}
	rec, err := s.GetAlias(ctx, tenant, namespace, function, alias)
	if err != nil {
		return 0, err
	}
	return rec.Version, nil
}

// aliasAttempts bounds how often a request reads again the alias it moves,
// because another request created the alias between the read and the write
// that stages it.
const aliasAttempts = 8

// aliasSlot returns the row of an alias as it is stored or, where there is
// none, a row it stages for next, which no read sees. A request writes the
// alias over that row once it checked its function (moveAlias): a row read,
// or staged, before the check is one that a delete coming after the check
// lists and removes.
func (s *Store) aliasSlot(ctx context.Context, key rowKey, next domain.Alias) (row, error) {
	doc, err := json.Marshal(next)
	if err != nil {
		return row{}, cserrors.Wrap(cserrors.CSInternal, "failed to encode alias", err)
	}
	for range aliasAttempts {
		stored, found, err := s.db.get(ctx, key)
		if err != nil {
			return row{}, readFailure("alias", err)
		}
		if found {
			return stored, nil
		}
		staged, written, err := s.db.putAs(ctx, row{key: key, doc: doc, attrs: map[string]string{attrStaged: stagedMark}}, s.db.absent())
		if err != nil {
			return row{}, writeFailure("alias", err)
		}
		if written {
			return staged, nil
		}
	}
	return row{}, cserrors.New(cserrors.CSStorageCASFailed, "the alias kept changing while it was being set")
}

// moveAlias points an alias at a version, next, over slot: the row of the
// alias that aliasSlot returned before the function was checked. A write
// that took the row since, of another request or of the purge of the
// function, came after the move, and stays.
func (s *Store) moveAlias(ctx context.Context, slot row, next domain.Alias) error {
	_, err := s.putJSONIf(ctx, "alias", slot.key, next, unchanged(slot))
	return err
}
