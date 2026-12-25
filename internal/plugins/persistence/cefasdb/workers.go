package cefasdb

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// PutWorkerBinding stores a worker binding, whatever is stored under its
// name.
func (s *Store) PutWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error {
	return s.putJSON(ctx, "worker binding", workerBindings.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
}

// CreateWorkerBinding stores a new worker binding. A name that is taken is
// persistence.ErrExists.
func (s *Store) CreateWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error {
	return s.createJSON(ctx, "worker binding", workerBindings.row(rec.Tenant, rec.Namespace, rec.Name), rec)
}

// ReplaceWorkerBinding stores next in place of read, the binding as
// GetWorkerBinding returned it. A binding that is no longer the one that was
// read, because it was deleted or written since, is persistence.ErrNotFound
// and stays as it is.
func (s *Store) ReplaceWorkerBinding(ctx context.Context, read, next domain.WorkerBinding) error {
	return replaceJSON(ctx, s, "worker binding", workerBindings.row(read.Tenant, read.Namespace, read.Name), read, next)
}

// DeleteWorkerBindingAsRead deletes read, the binding as GetWorkerBinding
// returned it. A binding that is no longer the one that was read, because it
// was deleted or written since, is persistence.ErrNotFound and stays as it is.
func (s *Store) DeleteWorkerBindingAsRead(ctx context.Context, read domain.WorkerBinding) error {
	_, err := removeJSON(ctx, s, "worker binding", workerBindings.row(read.Tenant, read.Namespace, read.Name), read)
	return err
}

// GetWorkerBinding reads a worker binding, or fails with ErrNotFound.
func (s *Store) GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error) {
	var rec domain.WorkerBinding
	_, err := s.getJSON(ctx, "worker binding", workerBindings.row(tenant, namespace, name), &rec)
	return rec, err
}

// ListWorkerBindings reads the worker bindings of a namespace, by name.
func (s *Store) ListWorkerBindings(ctx context.Context, tenant, namespace string) ([]domain.WorkerBinding, error) {
	return listJSON[domain.WorkerBinding](ctx, s, "worker bindings", workerBindings, tenant, namespace)
}

// ListAllWorkerBindings reads the worker bindings of every tenant.
func (s *Store) ListAllWorkerBindings(ctx context.Context) ([]domain.WorkerBinding, error) {
	return listJSON[domain.WorkerBinding](ctx, s, "worker bindings", workerBindings)
}

// DeleteWorkerBinding removes a worker binding.
func (s *Store) DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error {
	return s.removeRecord(ctx, "worker binding", workerBindings.row(tenant, namespace, name))
}
