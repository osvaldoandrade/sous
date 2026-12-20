// Package cadence holds the use cases of Cadence worker bindings: which
// function runs each activity type of a Cadence task list.
package cadence

import (
	"context"
	"fmt"
	"strings"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Store keeps the worker bindings. persistence.Provider satisfies it.
type Store interface {
	PutWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error
	// DeleteWorkerBinding fails with domain.ErrNotFound when there is no
	// binding.
	DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error
}

// Options are the settings of the worker bindings.
type Options struct {
	// MaxInflightTasksDefault is the limit of tasks in flight of a binding
	// that sets none.
	MaxInflightTasksDefault int
}

// Service holds the use cases of worker bindings.
type Service struct {
	store Store
	trail audit.Trail
	opts  Options
}

// New returns the Service over its ports. A nil trail records nothing.
func New(store Store, trail audit.Trail, opts Options) *Service {
	if trail == nil {
		trail = audit.Discard
	}
	return &Service{store: store, trail: trail, opts: opts}
}

// CreateWorker validates req and creates the worker binding in the
// namespace, with one activity poller and the default limit of tasks in
// flight unless req sets them.
func (s *Service) CreateWorker(ctx context.Context, tenant, namespace string, req WorkerRequest) (domain.WorkerBinding, error) {
	req.Name = strings.TrimSpace(req.Name)
	if err := ValidateWorker(req); err != nil {
		return domain.WorkerBinding{}, err
	}
	rec := domain.WorkerBinding{
		Tenant:      tenant,
		Namespace:   namespace,
		Name:        req.Name,
		Domain:      req.Domain,
		Tasklist:    req.Tasklist,
		WorkerID:    req.WorkerID,
		ActivityMap: req.ActivityMap,
		Enabled:     true,
	}
	rec.Pollers.Activity = req.ActivityPollers
	rec.Limits.MaxInflightTasks = req.MaxInflightTasks
	if rec.Pollers.Activity <= 0 {
		rec.Pollers.Activity = 1
	}
	if rec.Limits.MaxInflightTasks <= 0 {
		rec.Limits.MaxInflightTasks = s.opts.MaxInflightTasksDefault
	}
	if err := s.store.PutWorkerBinding(ctx, rec); err != nil {
		return domain.WorkerBinding{}, err
	}
	s.trail.Committed(ctx, audit.Change{
		Tenant:   tenant,
		Action:   "cadence.worker.create",
		Resource: resource(tenant, namespace, rec.Name),
		Detail:   map[string]any{"domain": rec.Domain, "tasklist": rec.Tasklist},
	})
	return rec, nil
}

// DeleteWorker deletes the worker binding.
func (s *Service) DeleteWorker(ctx context.Context, tenant, namespace, name string) error {
	if err := domain.ValidateResourceName("worker binding", name); err != nil {
		return err
	}
	if err := s.store.DeleteWorkerBinding(ctx, tenant, namespace, name); err != nil {
		return err
	}
	s.trail.Committed(ctx, audit.Change{Tenant: tenant, Action: "cadence.worker.delete", Resource: resource(tenant, namespace, name)})
	return nil
}

// resource names a worker binding in the audit log.
func resource(tenant, namespace, name string) string {
	return fmt.Sprintf("cadence://%s/%s/%s", tenant, namespace, name)
}
