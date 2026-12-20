package cefasdb

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// PutWorkerBinding stores a worker binding.
func (s *Store) PutWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error {
	return s.putJSON(ctx, "worker binding", workerBindings.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
}

// ListAllWorkerBindings reads the worker bindings of every tenant.
func (s *Store) ListAllWorkerBindings(ctx context.Context) ([]domain.WorkerBinding, error) {
	return listJSON[domain.WorkerBinding](ctx, s, "worker bindings", workerBindings)
}

// DeleteWorkerBinding removes a worker binding.
func (s *Store) DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error {
	return s.removeRecord(ctx, "worker binding", workerBindings.row(tenant, namespace, name))
}
