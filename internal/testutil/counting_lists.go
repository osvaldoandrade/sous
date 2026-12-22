package testutil

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// ListFunctions counts the call and passes it on.
func (c *CountingPersistence) ListFunctions(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Function, string, error) {
	c.count("ListFunctions")
	return c.Provider.ListFunctions(ctx, tenant, namespace, after, limit)
}

// ListNamespaces counts the call and passes it on.
func (c *CountingPersistence) ListNamespaces(ctx context.Context, tenant, after string, limit int) ([]string, string, error) {
	c.count("ListNamespaces")
	return c.Provider.ListNamespaces(ctx, tenant, after, limit)
}

// ListVersions counts the call and passes it on.
func (c *CountingPersistence) ListVersions(ctx context.Context, tenant, namespace, function, after string, limit int) ([]domain.Version, string, error) {
	c.count("ListVersions")
	return c.Provider.ListVersions(ctx, tenant, namespace, function, after, limit)
}

// DeleteAlias counts the call and passes it on.
func (c *CountingPersistence) DeleteAlias(ctx context.Context, tenant, namespace, function, alias string) error {
	c.count("DeleteAlias")
	return c.Provider.DeleteAlias(ctx, tenant, namespace, function, alias)
}

// ListActivations counts the call and passes it on.
func (c *CountingPersistence) ListActivations(ctx context.Context, tenant string, filter domain.ActivationFilter, after string, limit int) ([]domain.Activation, string, error) {
	c.count("ListActivations")
	return c.Provider.ListActivations(ctx, tenant, filter, after, limit)
}

// ListSchedules counts the call and passes it on.
func (c *CountingPersistence) ListSchedules(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Schedule, string, error) {
	c.count("ListSchedules")
	return c.Provider.ListSchedules(ctx, tenant, namespace, after, limit)
}
