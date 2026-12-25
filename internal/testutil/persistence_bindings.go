package testutil

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// PutSchedule calls PutScheduleFn; without it, it succeeds.
func (f *FakePersistence) PutSchedule(ctx context.Context, rec domain.Schedule) error {
	if f.PutScheduleFn != nil {
		return f.PutScheduleFn(ctx, rec)
	}
	return nil
}

// CreateSchedule calls CreateScheduleFn; without it, it is PutSchedule: the
// fake keeps no records, so every name is free.
func (f *FakePersistence) CreateSchedule(ctx context.Context, rec domain.Schedule) error {
	if f.CreateScheduleFn != nil {
		return f.CreateScheduleFn(ctx, rec)
	}
	return f.PutSchedule(ctx, rec)
}

// ReplaceSchedule calls ReplaceScheduleFn; without it, it is PutSchedule of
// next: the fake keeps no records, so the one that was read is the one
// stored.
func (f *FakePersistence) ReplaceSchedule(ctx context.Context, read, next domain.Schedule) error {
	if f.ReplaceScheduleFn != nil {
		return f.ReplaceScheduleFn(ctx, read, next)
	}
	return f.PutSchedule(ctx, next)
}

// ListAllSchedules calls ListAllSchedulesFn; without it, there are none.
func (f *FakePersistence) ListAllSchedules(ctx context.Context) ([]domain.Schedule, error) {
	if f.ListAllSchedulesFn != nil {
		return f.ListAllSchedulesFn(ctx)
	}
	return nil, nil
}

// DeleteSchedule calls DeleteScheduleFn; without it, it succeeds.
func (f *FakePersistence) DeleteSchedule(ctx context.Context, tenant string, namespace string, name string) error {
	if f.DeleteScheduleFn != nil {
		return f.DeleteScheduleFn(ctx, tenant, namespace, name)
	}
	return nil
}

// DeleteScheduleAsRead calls DeleteScheduleAsReadFn; without it, it is
// DeleteSchedule of read: the fake keeps no records, so the one that was read
// is the one stored.
func (f *FakePersistence) DeleteScheduleAsRead(ctx context.Context, read domain.Schedule) error {
	if f.DeleteScheduleAsReadFn != nil {
		return f.DeleteScheduleAsReadFn(ctx, read)
	}
	return f.DeleteSchedule(ctx, read.Tenant, read.Namespace, read.Name)
}

// GetSchedule calls GetScheduleFn; without it, it fails with ErrNotFound.
func (f *FakePersistence) GetSchedule(ctx context.Context, tenant string, namespace string, name string) (domain.Schedule, error) {
	if f.GetScheduleFn != nil {
		return f.GetScheduleFn(ctx, tenant, namespace, name)
	}
	return domain.Schedule{}, persistence.ErrNotFound
}

// BeginScheduleRun calls BeginScheduleRunFn; without it, the run begins: it
// answers true.
func (f *FakePersistence) BeginScheduleRun(ctx context.Context, tenant string, namespace string, name string, holder string, ttl time.Duration) (bool, error) {
	if f.BeginScheduleRunFn != nil {
		return f.BeginScheduleRunFn(ctx, tenant, namespace, name, holder, ttl)
	}
	return true, nil
}

// EndScheduleRun calls EndScheduleRunFn; without it, it succeeds.
func (f *FakePersistence) EndScheduleRun(ctx context.Context, tenant string, namespace string, name string, holder string) error {
	if f.EndScheduleRunFn != nil {
		return f.EndScheduleRunFn(ctx, tenant, namespace, name, holder)
	}
	return nil
}

// PutWorkerBinding calls PutWorkerBindingFn; without it, it succeeds.
func (f *FakePersistence) PutWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error {
	if f.PutWorkerBindingFn != nil {
		return f.PutWorkerBindingFn(ctx, rec)
	}
	return nil
}

// CreateWorkerBinding calls CreateWorkerBindingFn; without it, it is
// PutWorkerBinding: the fake keeps no records, so every name is free.
func (f *FakePersistence) CreateWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error {
	if f.CreateWorkerBindingFn != nil {
		return f.CreateWorkerBindingFn(ctx, rec)
	}
	return f.PutWorkerBinding(ctx, rec)
}

// ReplaceWorkerBinding calls ReplaceWorkerBindingFn; without it, it is
// PutWorkerBinding of next: the fake keeps no records, so the one that was
// read is the one stored.
func (f *FakePersistence) ReplaceWorkerBinding(ctx context.Context, read, next domain.WorkerBinding) error {
	if f.ReplaceWorkerBindingFn != nil {
		return f.ReplaceWorkerBindingFn(ctx, read, next)
	}
	return f.PutWorkerBinding(ctx, next)
}

// GetWorkerBinding calls GetWorkerBindingFn; without it, there is no such
// binding.
func (f *FakePersistence) GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error) {
	if f.GetWorkerBindingFn != nil {
		return f.GetWorkerBindingFn(ctx, tenant, namespace, name)
	}
	return domain.WorkerBinding{}, persistence.NotFound("worker binding")
}

// ListWorkerBindings calls ListWorkerBindingsFn; without it, there are none.
func (f *FakePersistence) ListWorkerBindings(ctx context.Context, tenant, namespace string) ([]domain.WorkerBinding, error) {
	if f.ListWorkerBindingsFn != nil {
		return f.ListWorkerBindingsFn(ctx, tenant, namespace)
	}
	return nil, nil
}

// ListAllWorkerBindings calls ListAllWorkerBindingsFn; without it, there are
// none.
func (f *FakePersistence) ListAllWorkerBindings(ctx context.Context) ([]domain.WorkerBinding, error) {
	if f.ListAllWorkerBindingsFn != nil {
		return f.ListAllWorkerBindingsFn(ctx)
	}
	return nil, nil
}

// DeleteWorkerBinding calls DeleteWorkerBindingFn; without it, it succeeds.
func (f *FakePersistence) DeleteWorkerBinding(ctx context.Context, tenant string, namespace string, name string) error {
	if f.DeleteWorkerBindingFn != nil {
		return f.DeleteWorkerBindingFn(ctx, tenant, namespace, name)
	}
	return nil
}

// DeleteWorkerBindingAsRead calls DeleteWorkerBindingAsReadFn; without it, it
// is DeleteWorkerBinding of read.
func (f *FakePersistence) DeleteWorkerBindingAsRead(ctx context.Context, read domain.WorkerBinding) error {
	if f.DeleteWorkerBindingAsReadFn != nil {
		return f.DeleteWorkerBindingAsReadFn(ctx, read)
	}
	return f.DeleteWorkerBinding(ctx, read.Tenant, read.Namespace, read.Name)
}

// PutSubscriptionBinding calls PutSubscriptionBindingFn; without it, it
// succeeds.
func (f *FakePersistence) PutSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	if f.PutSubscriptionBindingFn != nil {
		return f.PutSubscriptionBindingFn(ctx, rec)
	}
	return nil
}

// CreateSubscriptionBinding calls CreateSubscriptionBindingFn; without it, it
// is PutSubscriptionBinding: the fake keeps no records, so every name is
// free.
func (f *FakePersistence) CreateSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	if f.CreateSubscriptionBindingFn != nil {
		return f.CreateSubscriptionBindingFn(ctx, rec)
	}
	return f.PutSubscriptionBinding(ctx, rec)
}

// ReplaceSubscriptionBinding calls ReplaceSubscriptionBindingFn; without it,
// it is PutSubscriptionBinding of next: the fake keeps no records, so the
// one that was read is the one stored.
func (f *FakePersistence) ReplaceSubscriptionBinding(ctx context.Context, read, next domain.Subscription) error {
	if f.ReplaceSubscriptionBindingFn != nil {
		return f.ReplaceSubscriptionBindingFn(ctx, read, next)
	}
	return f.PutSubscriptionBinding(ctx, next)
}

// GetSubscriptionBinding calls GetSubscriptionBindingFn; without it, it
// fails as not implemented.
func (f *FakePersistence) GetSubscriptionBinding(ctx context.Context, tenant string, namespace string, name string) (domain.Subscription, error) {
	if f.GetSubscriptionBindingFn != nil {
		return f.GetSubscriptionBindingFn(ctx, tenant, namespace, name)
	}
	return domain.Subscription{}, errors.New("not implemented")
}

// ListSubscriptionBindings calls ListSubscriptionBindingsFn; without it,
// there are none.
func (f *FakePersistence) ListSubscriptionBindings(ctx context.Context, tenant string, namespace string) ([]domain.Subscription, error) {
	if f.ListSubscriptionBindingsFn != nil {
		return f.ListSubscriptionBindingsFn(ctx, tenant, namespace)
	}
	return nil, nil
}

// ListAllSubscriptionBindings calls ListAllSubscriptionBindingsFn; without
// it, there are none.
func (f *FakePersistence) ListAllSubscriptionBindings(ctx context.Context) ([]domain.Subscription, error) {
	if f.ListAllSubscriptionBindingsFn != nil {
		return f.ListAllSubscriptionBindingsFn(ctx)
	}
	return nil, nil
}

// DeleteSubscriptionBinding calls DeleteSubscriptionBindingFn; without it,
// it succeeds.
func (f *FakePersistence) DeleteSubscriptionBinding(ctx context.Context, tenant string, namespace string, name string) error {
	if f.DeleteSubscriptionBindingFn != nil {
		return f.DeleteSubscriptionBindingFn(ctx, tenant, namespace, name)
	}
	return nil
}

// DeleteSubscriptionBindingAsRead calls DeleteSubscriptionBindingAsReadFn;
// without it, it is DeleteSubscriptionBinding of read.
func (f *FakePersistence) DeleteSubscriptionBindingAsRead(ctx context.Context, read domain.Subscription) error {
	if f.DeleteSubscriptionBindingAsReadFn != nil {
		return f.DeleteSubscriptionBindingAsReadFn(ctx, read)
	}
	return f.DeleteSubscriptionBinding(ctx, read.Tenant, read.Namespace, read.Name)
}
