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

// PutSubscriptionBinding calls PutSubscriptionBindingFn; without it, it
// succeeds.
func (f *FakePersistence) PutSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	if f.PutSubscriptionBindingFn != nil {
		return f.PutSubscriptionBindingFn(ctx, rec)
	}
	return nil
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
