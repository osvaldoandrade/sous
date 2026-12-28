package testutil

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// CreateFunction calls CreateFunctionFn; without it, it succeeds.
func (f *FakePersistence) CreateFunction(ctx context.Context, rec domain.Function) error {
	if f.CreateFunctionFn != nil {
		return f.CreateFunctionFn(ctx, rec)
	}
	return nil
}

// GetFunction calls GetFunctionFn; without it, it answers that the function
// exists and is not deleted, so that the paths that run functions can run
// them.
func (f *FakePersistence) GetFunction(ctx context.Context, tenant string, namespace string, function string) (domain.Function, error) {
	if f.GetFunctionFn != nil {
		return f.GetFunctionFn(ctx, tenant, namespace, function)
	}
	return domain.Function{Tenant: tenant, Namespace: namespace, Name: function}, nil
}

// SoftDeleteFunction calls SoftDeleteFunctionFn; without it, it succeeds.
func (f *FakePersistence) SoftDeleteFunction(ctx context.Context, tenant string, namespace string, function string, deletedAtMS int64) error {
	if f.SoftDeleteFunctionFn != nil {
		return f.SoftDeleteFunctionFn(ctx, tenant, namespace, function, deletedAtMS)
	}
	return nil
}

// PurgeFunction calls PurgeFunctionFn; without it, it succeeds.
func (f *FakePersistence) PurgeFunction(ctx context.Context, tenant string, namespace string, function string) error {
	if f.PurgeFunctionFn != nil {
		return f.PurgeFunctionFn(ctx, tenant, namespace, function)
	}
	return nil
}

// PutDraft calls PutDraftFn; without it, it succeeds.
func (f *FakePersistence) PutDraft(ctx context.Context, tenant string, namespace string, function string, of domain.Incarnation, draft domain.Draft, ttl time.Duration) error {
	if f.PutDraftFn != nil {
		return f.PutDraftFn(ctx, tenant, namespace, function, of, draft, ttl)
	}
	return nil
}

// GetDraft calls GetDraftFn; without it, it fails as not implemented.
func (f *FakePersistence) GetDraft(ctx context.Context, tenant string, namespace string, function string, draftID string) (domain.Draft, error) {
	if f.GetDraftFn != nil {
		return f.GetDraftFn(ctx, tenant, namespace, function, draftID)
	}
	return domain.Draft{}, errors.New("not implemented")
}

// MarkDraftConsumed calls MarkDraftConsumedFn; without it, it succeeds.
func (f *FakePersistence) MarkDraftConsumed(ctx context.Context, tenant string, namespace string, function string, draftID string, ttl time.Duration) error {
	if f.MarkDraftConsumedFn != nil {
		return f.MarkDraftConsumedFn(ctx, tenant, namespace, function, draftID, ttl)
	}
	return nil
}

// ReserveVersion calls ReserveVersionFn; without it, every draft gets
// version 1.
func (f *FakePersistence) ReserveVersion(ctx context.Context, tenant string, namespace string, function string, draftID string) (int64, error) {
	if f.ReserveVersionFn != nil {
		return f.ReserveVersionFn(ctx, tenant, namespace, function, draftID)
	}
	return 1, nil
}

// PublishVersion calls PublishVersionFn; without it, it succeeds.
func (f *FakePersistence) PublishVersion(ctx context.Context, p persistence.Publication) error {
	if f.PublishVersionFn != nil {
		return f.PublishVersionFn(ctx, p)
	}
	return nil
}

// GetVersion calls GetVersionFn; without it, it fails as not implemented.
func (f *FakePersistence) GetVersion(ctx context.Context, tenant string, namespace string, function string, version int64) (domain.Version, error) {
	if f.GetVersionFn != nil {
		return f.GetVersionFn(ctx, tenant, namespace, function, version)
	}
	return domain.Version{}, errors.New("not implemented")
}

// GetBundle calls GetBundleFn; without it, the bundle is empty.
func (f *FakePersistence) GetBundle(ctx context.Context, tenant string, namespace string, function string, sha256 string) ([]byte, error) {
	if f.GetBundleFn != nil {
		return f.GetBundleFn(ctx, tenant, namespace, function, sha256)
	}
	return nil, nil
}

// GetLatestVersion calls GetLatestVersionFn; without it, the function has no
// version: it fails as not found.
func (f *FakePersistence) GetLatestVersion(ctx context.Context, tenant string, namespace string, function string) (domain.Version, error) {
	if f.GetLatestVersionFn != nil {
		return f.GetLatestVersionFn(ctx, tenant, namespace, function)
	}
	return domain.Version{}, persistence.NotFound("version")
}

// GetSBOM calls GetSBOMFn; without it, the version has no SBOM: it fails
// as not found.
func (f *FakePersistence) GetSBOM(ctx context.Context, tenant string, namespace string, function string, version int64) ([]byte, error) {
	if f.GetSBOMFn != nil {
		return f.GetSBOMFn(ctx, tenant, namespace, function, version)
	}
	return nil, persistence.NotFound("sbom")
}

// SetAlias calls SetAliasFn; without it, it succeeds.
func (f *FakePersistence) SetAlias(ctx context.Context, tenant string, namespace string, function string, of domain.Incarnation, alias string, version int64) error {
	if f.SetAliasFn != nil {
		return f.SetAliasFn(ctx, tenant, namespace, function, of, alias, version)
	}
	return nil
}

// GetAlias calls GetAliasFn; without it, it fails as not implemented.
func (f *FakePersistence) GetAlias(ctx context.Context, tenant string, namespace string, function string, alias string) (domain.Alias, error) {
	if f.GetAliasFn != nil {
		return f.GetAliasFn(ctx, tenant, namespace, function, alias)
	}
	return domain.Alias{}, errors.New("not implemented")
}

// ListAliases calls ListAliasesFn; without it, there are none.
func (f *FakePersistence) ListAliases(ctx context.Context, tenant string, namespace string, function string) ([]domain.Alias, error) {
	if f.ListAliasesFn != nil {
		return f.ListAliasesFn(ctx, tenant, namespace, function)
	}
	return nil, nil
}

// ResolveVersion calls ResolveVersionFn; without it, a version given is the
// answer, and an alias resolves to version 1.
func (f *FakePersistence) ResolveVersion(ctx context.Context, tenant string, namespace string, function string, alias string, version int64) (int64, error) {
	if f.ResolveVersionFn != nil {
		return f.ResolveVersionFn(ctx, tenant, namespace, function, alias, version)
	}
	if version > 0 {
		return version, nil
	}
	return 1, nil
}
