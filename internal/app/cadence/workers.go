// Package cadence holds the use cases of Cadence worker bindings: which
// function runs each activity type, or each workflow type, of a Cadence task
// list.
package cadence

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Store keeps the worker bindings. persistence.Provider satisfies it.
type Store interface {
	PutWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error
	// GetWorkerBinding and DeleteWorkerBinding fail with domain.ErrNotFound
	// when there is no binding.
	GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error)
	ListWorkerBindings(ctx context.Context, tenant, namespace string) ([]domain.WorkerBinding, error)
	DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error
}

// Options are the settings of the worker bindings.
type Options struct {
	// MaxInflightTasksDefault is the limit of tasks in flight of a binding
	// that sets none.
	MaxInflightTasksDefault int
	// CodecKnown reports whether the poller has a codec of that name. Nil
	// knows the codecs every poller has: json, msgpack and raw.
	CodecKnown func(name string) bool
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
	if opts.CodecKnown == nil {
		opts.CodecKnown = builtinCodec
	}
	return &Service{store: store, trail: trail, opts: opts}
}

// CreateWorker validates req and creates the worker binding in the
// namespace. A name that is taken is domain.ErrExists (409
// CS_ALREADY_EXISTS) and changes nothing: UpdateWorker changes a binding.
func (s *Service) CreateWorker(ctx context.Context, tenant, namespace string, req WorkerRequest) (domain.WorkerBinding, error) {
	req.Name = strings.TrimSpace(req.Name)
	if err := validateWorker(req, s.opts.CodecKnown); err != nil {
		return domain.WorkerBinding{}, err
	}
	switch _, err := s.store.GetWorkerBinding(ctx, tenant, namespace, req.Name); {
	case err == nil:
		return domain.WorkerBinding{}, domain.Exists(fmt.Sprintf("a worker binding named %q exists: change it with PUT", req.Name))
	case !errors.Is(err, domain.ErrNotFound):
		return domain.WorkerBinding{}, err
	}
	return s.put(ctx, tenant, namespace, req, "cadence.worker.create")
}

// UpdateWorker replaces the settings of an existing worker binding with
// those of req. It fails with domain.ErrNotFound when there is none.
func (s *Service) UpdateWorker(ctx context.Context, tenant, namespace, name string, req WorkerRequest) (domain.WorkerBinding, error) {
	if _, err := s.GetWorker(ctx, tenant, namespace, name); err != nil {
		return domain.WorkerBinding{}, err
	}
	req.Name = name
	return s.put(ctx, tenant, namespace, req, "cadence.worker.update")
}

// GetWorker reads a worker binding.
func (s *Service) GetWorker(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error) {
	if err := domain.ValidateResourceName("worker binding", name); err != nil {
		return domain.WorkerBinding{}, err
	}
	return s.store.GetWorkerBinding(ctx, tenant, namespace, name)
}

// ListWorkers returns the page of the worker bindings of a namespace that
// page asks for, by name, and the cursor of the next page ("" after the
// last).
func (s *Service) ListWorkers(ctx context.Context, tenant, namespace string, page paging.Request) ([]domain.WorkerBinding, string, error) {
	bindings, err := s.store.ListWorkerBindings(ctx, tenant, namespace)
	if err != nil {
		return nil, "", err
	}
	slices.SortFunc(bindings, func(a, b domain.WorkerBinding) int { return strings.Compare(a.Name, b.Name) })
	items, next := paging.Slice(bindings, func(b domain.WorkerBinding) string { return b.Name }, page)
	if items == nil {
		items = []domain.WorkerBinding{}
	}
	return items, next, nil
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

// put validates req, stores the binding it describes and audits the change.
func (s *Service) put(ctx context.Context, tenant, namespace string, req WorkerRequest, action string) (domain.WorkerBinding, error) {
	if err := validateWorker(req, s.opts.CodecKnown); err != nil {
		return domain.WorkerBinding{}, err
	}
	rec := s.binding(tenant, namespace, req)
	if err := s.store.PutWorkerBinding(ctx, rec); err != nil {
		return domain.WorkerBinding{}, err
	}
	s.trail.Committed(ctx, audit.Change{
		Tenant:   tenant,
		Action:   action,
		Resource: resource(tenant, namespace, rec.Name),
		Detail:   map[string]any{"domain": rec.Domain, "tasklist": rec.Tasklist, "kind": rec.Kind},
	})
	return rec, nil
}

// binding is the record of a valid request: one poller and the default limit
// of tasks in flight unless the request sets them, an activity binding unless
// it says workflow, and enabled unless it says otherwise.
func (s *Service) binding(tenant, namespace string, req WorkerRequest) domain.WorkerBinding {
	rec := domain.WorkerBinding{
		Tenant:      tenant,
		Namespace:   namespace,
		Name:        req.Name,
		Domain:      req.Domain,
		Tasklist:    req.Tasklist,
		WorkerID:    req.WorkerID,
		ActivityMap: req.ActivityMap,
		Enabled:     req.Enabled == nil || *req.Enabled,
		InputCodec:  req.InputCodec,
		OutputCodec: req.OutputCodec,
		Kind:        req.Kind,
	}
	if rec.Kind == "" {
		rec.Kind = domain.CadenceBindingKindActivity
	}
	rec.Pollers.Activity = max(1, req.ActivityPollers)
	rec.Limits.MaxInflightTasks = req.MaxInflightTasks
	if rec.Limits.MaxInflightTasks <= 0 {
		rec.Limits.MaxInflightTasks = s.opts.MaxInflightTasksDefault
	}
	return rec
}

// resource names a worker binding in the audit log.
func resource(tenant, namespace, name string) string {
	return fmt.Sprintf("cadence://%s/%s/%s", tenant, namespace, name)
}
