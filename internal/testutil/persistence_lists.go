package testutil

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// ListFunctions calls ListFunctionsFn; without it, there are none.
func (f *FakePersistence) ListFunctions(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Function, string, error) {
	if f.ListFunctionsFn != nil {
		return f.ListFunctionsFn(ctx, tenant, namespace, after, limit)
	}
	return nil, "", nil
}

// ListNamespaces calls ListNamespacesFn; without it, there are none.
func (f *FakePersistence) ListNamespaces(ctx context.Context, tenant, after string, limit int) ([]string, string, error) {
	if f.ListNamespacesFn != nil {
		return f.ListNamespacesFn(ctx, tenant, after, limit)
	}
	return nil, "", nil
}

// ListVersions calls ListVersionsFn; without it, there are none.
func (f *FakePersistence) ListVersions(ctx context.Context, tenant, namespace, function, after string, limit int) ([]domain.Version, string, error) {
	if f.ListVersionsFn != nil {
		return f.ListVersionsFn(ctx, tenant, namespace, function, after, limit)
	}
	return nil, "", nil
}

// DeleteAlias calls DeleteAliasFn; without it, it succeeds.
func (f *FakePersistence) DeleteAlias(ctx context.Context, tenant, namespace, function, alias string) error {
	if f.DeleteAliasFn != nil {
		return f.DeleteAliasFn(ctx, tenant, namespace, function, alias)
	}
	return nil
}

// ListActivations calls ListActivationsFn; without it, there are none.
func (f *FakePersistence) ListActivations(ctx context.Context, tenant string, filter domain.ActivationFilter, after string, limit int) ([]domain.Activation, string, error) {
	if f.ListActivationsFn != nil {
		return f.ListActivationsFn(ctx, tenant, filter, after, limit)
	}
	return nil, "", nil
}

// ListSchedules calls ListSchedulesFn; without it, there are none.
func (f *FakePersistence) ListSchedules(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Schedule, string, error) {
	if f.ListSchedulesFn != nil {
		return f.ListSchedulesFn(ctx, tenant, namespace, after, limit)
	}
	return nil, "", nil
}
