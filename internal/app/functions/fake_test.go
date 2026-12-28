package functions

import (
	"context"
	"reflect"
	"slices"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// fakeStore is a Store over plain values. A field ending in Err makes the
// call of the same name fail.
//
// The schedules, subscriptions and bindings are what the store holds. A
// conditional write takes effect only on a trigger that is still the one it
// was given. crossSchedules, crossSubscriptions and crossBindings, when set,
// run once before the first write of a trigger of their kind, as another
// request that changes the triggers between the listing and the write.
type fakeStore struct {
	functions map[string]domain.Function
	drafts    []putDraft
	aliases   []domain.Alias
	latest    *domain.Version
	sbom      []byte

	schedules     []domain.Schedule
	subscriptions []domain.Subscription
	bindings      []domain.WorkerBinding

	crossSchedules, crossSubscriptions, crossBindings func(*fakeStore)

	createErr, softDeleteErr, latestErr error

	purged, deletedSchedules, deletedSubscriptions, deletedBindings []string
	putBindings                                                     []domain.WorkerBinding
	softDeletedAtMS                                                 int64
}

type putDraft struct {
	of       domain.Incarnation
	function string
	draft    domain.Draft
	ttl      time.Duration
}

func newFakeStore() *fakeStore {
	return &fakeStore{functions: map[string]domain.Function{}}
}

func (f *fakeStore) CreateFunction(_ context.Context, rec domain.Function) error {
	if f.createErr != nil {
		return f.createErr
	}
	if _, ok := f.functions[rec.Name]; ok {
		return domain.Exists("function already exists")
	}
	f.functions[rec.Name] = rec
	return nil
}

func (f *fakeStore) GetFunction(_ context.Context, _, _, function string) (domain.Function, error) {
	rec, ok := f.functions[function]
	if !ok {
		return domain.Function{}, domain.NotFound("function")
	}
	return rec, nil
}

func (f *fakeStore) SoftDeleteFunction(_ context.Context, _, _, function string, deletedAtMS int64) error {
	if f.softDeleteErr != nil {
		return f.softDeleteErr
	}
	f.softDeletedAtMS = deletedAtMS
	rec := f.functions[function]
	rec.DeletedAtMS = &deletedAtMS
	f.functions[function] = rec
	return nil
}

func (f *fakeStore) PurgeFunction(_ context.Context, _, _, function string) error {
	delete(f.functions, function)
	f.purged = append(f.purged, function)
	return nil
}

func (f *fakeStore) PutDraft(_ context.Context, _, _, function string, of domain.Incarnation, draft domain.Draft, ttl time.Duration) error {
	f.drafts = append(f.drafts, putDraft{function: function, of: of, draft: draft, ttl: ttl})
	return nil
}

func (f *fakeStore) ListAliases(context.Context, string, string, string) ([]domain.Alias, error) {
	return f.aliases, nil
}

func (f *fakeStore) GetLatestVersion(context.Context, string, string, string) (domain.Version, error) {
	if f.latestErr != nil {
		return domain.Version{}, f.latestErr
	}
	if f.latest == nil {
		return domain.Version{}, domain.NotFound("version")
	}
	return *f.latest, nil
}

func (f *fakeStore) GetSBOM(context.Context, string, string, string, int64) ([]byte, error) {
	return f.sbom, nil
}

// cross runs a crossing request, once.
func (f *fakeStore) cross(request *func(*fakeStore)) {
	if c := *request; c != nil {
		*request = nil
		c(f)
	}
}

func (f *fakeStore) ListAllSchedules(context.Context) ([]domain.Schedule, error) {
	return slices.Clone(f.schedules), nil
}

func (f *fakeStore) scheduleAt(tenant, namespace, name string) int {
	return slices.IndexFunc(f.schedules, func(s domain.Schedule) bool {
		return s.Tenant == tenant && s.Namespace == namespace && s.Name == name
	})
}

func (f *fakeStore) GetSchedule(_ context.Context, tenant, namespace, name string) (domain.Schedule, error) {
	i := f.scheduleAt(tenant, namespace, name)
	if i < 0 {
		return domain.Schedule{}, domain.NotFound("schedule")
	}
	return f.schedules[i], nil
}

func (f *fakeStore) DeleteScheduleAsRead(_ context.Context, read domain.Schedule) error {
	f.cross(&f.crossSchedules)
	i := f.scheduleAt(read.Tenant, read.Namespace, read.Name)
	if i < 0 || !reflect.DeepEqual(f.schedules[i], read) {
		return domain.NotFound("schedule")
	}
	f.schedules = slices.Delete(f.schedules, i, i+1)
	f.deletedSchedules = append(f.deletedSchedules, read.Name)
	return nil
}

func (f *fakeStore) ListSubscriptionBindings(context.Context, string, string) ([]domain.Subscription, error) {
	return slices.Clone(f.subscriptions), nil
}

// subscriptionAt finds a subscription by its name: the store holds those of
// one namespace.
func (f *fakeStore) subscriptionAt(name string) int {
	return slices.IndexFunc(f.subscriptions, func(s domain.Subscription) bool { return s.Name == name })
}

func (f *fakeStore) GetSubscriptionBinding(_ context.Context, _, _, name string) (domain.Subscription, error) {
	i := f.subscriptionAt(name)
	if i < 0 {
		return domain.Subscription{}, domain.NotFound("subscription")
	}
	return f.subscriptions[i], nil
}

func (f *fakeStore) DeleteSubscriptionBindingAsRead(_ context.Context, read domain.Subscription) error {
	f.cross(&f.crossSubscriptions)
	i := f.subscriptionAt(read.Name)
	if i < 0 || !reflect.DeepEqual(f.subscriptions[i], read) {
		return domain.NotFound("subscription")
	}
	f.subscriptions = slices.Delete(f.subscriptions, i, i+1)
	f.deletedSubscriptions = append(f.deletedSubscriptions, read.Name)
	return nil
}

func (f *fakeStore) ListAllWorkerBindings(context.Context) ([]domain.WorkerBinding, error) {
	return slices.Clone(f.bindings), nil
}

func (f *fakeStore) bindingAt(tenant, namespace, name string) int {
	return slices.IndexFunc(f.bindings, func(b domain.WorkerBinding) bool {
		return b.Tenant == tenant && b.Namespace == namespace && b.Name == name
	})
}

func (f *fakeStore) GetWorkerBinding(_ context.Context, tenant, namespace, name string) (domain.WorkerBinding, error) {
	i := f.bindingAt(tenant, namespace, name)
	if i < 0 {
		return domain.WorkerBinding{}, domain.NotFound("worker binding")
	}
	return f.bindings[i], nil
}

func (f *fakeStore) ReplaceWorkerBinding(_ context.Context, read, next domain.WorkerBinding) error {
	f.cross(&f.crossBindings)
	i := f.bindingAt(read.Tenant, read.Namespace, read.Name)
	if i < 0 || !reflect.DeepEqual(f.bindings[i], read) {
		return domain.NotFound("worker binding")
	}
	f.bindings[i] = next
	f.putBindings = append(f.putBindings, next)
	return nil
}

func (f *fakeStore) DeleteWorkerBindingAsRead(_ context.Context, read domain.WorkerBinding) error {
	f.cross(&f.crossBindings)
	i := f.bindingAt(read.Tenant, read.Namespace, read.Name)
	if i < 0 || !reflect.DeepEqual(f.bindings[i], read) {
		return domain.NotFound("worker binding")
	}
	f.bindings = slices.Delete(f.bindings, i, i+1)
	f.deletedBindings = append(f.deletedBindings, read.Name)
	return nil
}

// unscheduled records the schedules taken off the queue.
type unscheduled []string

func (u *unscheduled) Unschedule(_ context.Context, _, _, schedule string) {
	*u = append(*u, schedule)
}

// fixedClock is a clock that always tells t.
func fixedClock(t time.Time) func() time.Time { return func() time.Time { return t } }
