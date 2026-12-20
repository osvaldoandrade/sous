package cefasdb

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// SetAlias points an alias of a function at a version.
func (s *Store) SetAlias(ctx context.Context, tenant, namespace, function, alias string, version int64) error {
	rec := domain.Alias{Alias: alias, Version: version, UpdatedAtMS: s.db.now().UnixMilli()}
	return s.putJSON(ctx, "alias", functionPartition(tenant, namespace, function).row(aliasRow, alias), rec, 0)
}

// GetAlias reads an alias of a function.
func (s *Store) GetAlias(ctx context.Context, tenant, namespace, function, alias string) (domain.Alias, error) {
	var rec domain.Alias
	_, err := s.getJSON(ctx, "alias", functionPartition(tenant, namespace, function).row(aliasRow, alias), &rec)
	return rec, err
}

// ListAliases reads the aliases of a function, in the order of their names.
func (s *Store) ListAliases(ctx context.Context, tenant, namespace, function string) ([]domain.Alias, error) {
	return listJSON[domain.Alias](ctx, s, "aliases", functionPartition(tenant, namespace, function), aliasRow)
}

// DeleteAlias removes an alias of a function. One that is not there is
// persistence.NotFound("alias").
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
