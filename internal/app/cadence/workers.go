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
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// Store keeps the worker bindings. persistence.Provider satisfies it.
type Store interface {
	// CreateWorkerBinding stores a new binding. It fails with
	// domain.ErrExists while a binding of the name is there: of creates at
	// once, one stores.
	CreateWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error
	// ReplaceWorkerBinding stores next in place of read, the binding as
	// GetWorkerBinding returned it. It fails with domain.ErrNotFound,
	// storing nothing, when the binding is no longer the one that was read:
	// it was deleted, or written, since.
	ReplaceWorkerBinding(ctx context.Context, read, next domain.WorkerBinding) error
	// GetWorkerBinding and DeleteWorkerBinding fail with domain.ErrNotFound
	// when there is no binding.
	GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error)
	ListWorkerBindings(ctx context.Context, tenant, namespace string) ([]domain.WorkerBinding, error)
	DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error
}

// Domains tells which Cadence domains each tenant owns. Cadence keeps
// nothing apart but its domains: whoever names a domain and a task list takes
// their tasks. So a binding may name only a domain of its tenant.
// domain.CadenceDomains, which the operator gives in the configuration, is
// one.
type Domains interface {
	// Owns reports whether the domain is one of the tenant's.
	Owns(tenant, domain string) bool
}

// Options are the settings of the worker bindings.
type Options struct {
	// MaxInflightTasksDefault is the limit of tasks in flight of a binding
	// that sets none.
	MaxInflightTasksDefault int
	// CodecKnown reports whether the poller has a codec of that name. Nil
	// knows the codecs every poller has: json, msgpack and raw.
	CodecKnown func(name string) bool
	// Domains are the Cadence domains of each tenant. Nil gives no tenant a
	// domain, so that every binding is refused.
	Domains Domains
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
	if opts.Domains == nil {
		opts.Domains = domain.CadenceDomains(nil)
	}
	return &Service{store: store, trail: trail, opts: opts}
}

// CreateWorker validates req and creates the worker binding in the
// namespace. A domain the tenant does not own is 403 CS_AUTHZ_DENIED. A name
// that is taken is domain.ErrExists (409 CS_ALREADY_EXISTS) and changes
// nothing: UpdateWorker changes a binding. Of creates of one name at once,
// one stores its binding.
func (s *Service) CreateWorker(ctx context.Context, tenant, namespace string, req WorkerRequest) (domain.WorkerBinding, error) {
	req.Name = strings.TrimSpace(req.Name)
	if err := validateWorker(req, s.opts.CodecKnown); err != nil {
		return domain.WorkerBinding{}, err
	}
	if err := s.owned(tenant, req.Domain); err != nil {
		return domain.WorkerBinding{}, err
	}
	switch _, err := s.store.GetWorkerBinding(ctx, tenant, namespace, req.Name); {
	case err == nil:
		return domain.WorkerBinding{}, taken(req.Name)
	case !errors.Is(err, domain.ErrNotFound):
		return domain.WorkerBinding{}, err
	}
	rec := s.binding(tenant, namespace, req)
	switch err := s.store.CreateWorkerBinding(ctx, rec); {
	case errors.Is(err, domain.ErrExists):
		return domain.WorkerBinding{}, taken(req.Name)
	case err != nil:
		return domain.WorkerBinding{}, err
	}
	s.committed(ctx, "cadence.worker.create", rec)
	return rec, nil
}

// updateAttempts bounds how often an update of a binding writes again
// because another request wrote the binding between its read and its write.
const updateAttempts = 8

// UpdateWorker replaces the settings of an existing worker binding with
// those of req. It fails with domain.ErrNotFound when there is none, and
// when the binding is deleted while it is updated: the delete wins. A domain
// the tenant does not own is 403 CS_AUTHZ_DENIED, whatever the binding holds:
// a binding stored with such a domain is updated only to a domain of its
// tenant, or deleted.
func (s *Service) UpdateWorker(ctx context.Context, tenant, namespace, name string, req WorkerRequest) (domain.WorkerBinding, error) {
	current, err := s.GetWorker(ctx, tenant, namespace, name)
	if err != nil {
		return domain.WorkerBinding{}, err
	}
	req.Name = name
	if err := validateWorker(req, s.opts.CodecKnown); err != nil {
		return domain.WorkerBinding{}, err
	}
	if err := s.owned(tenant, req.Domain); err != nil {
		return domain.WorkerBinding{}, err
	}
	rec := s.binding(tenant, namespace, req)
	for range updateAttempts {
		switch err := s.store.ReplaceWorkerBinding(ctx, current, rec); {
		case err == nil:
			s.committed(ctx, "cadence.worker.update", rec)
			return rec, nil
		case !errors.Is(err, domain.ErrNotFound):
			return domain.WorkerBinding{}, err
		}
		// Deleted or written since it was read: the next read tells which.
		if current, err = s.store.GetWorkerBinding(ctx, tenant, namespace, name); err != nil {
			return domain.WorkerBinding{}, err
		}
	}
	return domain.WorkerBinding{}, cserrors.New(cserrors.CSStorageCASFailed, "the worker binding kept changing while it was updated")
}

// taken is the refusal of a name that a binding has.
func taken(name string) error {
	return domain.Exists(fmt.Sprintf("a worker binding named %q exists: change it with PUT", name))
}

// owned refuses a Cadence domain that the tenant does not own, 403
// CS_AUTHZ_DENIED. The refusal is the same whether another tenant owns the
// domain or none does.
func (s *Service) owned(tenant, cadenceDomain string) error {
	if s.opts.Domains.Owns(tenant, cadenceDomain) {
		return nil
	}
	return cserrors.New(cserrors.CSAuthzDenied, fmt.Sprintf(
		"tenant %q does not own the Cadence domain %q: the operator gives each tenant its domains in cs_cadence_poller.tenant_domains",
		tenant, cadenceDomain))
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

// committed audits a binding that was created or updated.
func (s *Service) committed(ctx context.Context, action string, rec domain.WorkerBinding) {
	s.trail.Committed(ctx, audit.Change{
		Tenant:   rec.Tenant,
		Action:   action,
		Resource: resource(rec.Tenant, rec.Namespace, rec.Name),
		Detail:   map[string]any{"domain": rec.Domain, "tasklist": rec.Tasklist, "kind": rec.Kind},
	})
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
