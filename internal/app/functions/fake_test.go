package functions

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// fakeStore is a Store over plain values. A field ending in Err makes the
// call of the same name fail.
type fakeStore struct {
	functions map[string]domain.Function
	drafts    []putDraft
	aliases   []domain.Alias
	latest    *domain.Version
	sbom      []byte

	schedules     []domain.Schedule
	subscriptions []domain.Subscription
	bindings      []domain.WorkerBinding

	createErr, softDeleteErr, latestErr, deleteScheduleErr error

	purged, deletedSchedules, deletedSubscriptions, deletedBindings []string
	putBindings                                                     []domain.WorkerBinding
	softDeletedAtMS                                                 int64
}

type putDraft struct {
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

func (f *fakeStore) PutDraft(_ context.Context, _, _, function string, draft domain.Draft, ttl time.Duration) error {
	f.drafts = append(f.drafts, putDraft{function: function, draft: draft, ttl: ttl})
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

func (f *fakeStore) ListAllSchedules(context.Context) ([]domain.Schedule, error) {
	return f.schedules, nil
}

func (f *fakeStore) DeleteSchedule(_ context.Context, _, _, name string) error {
	if f.deleteScheduleErr != nil {
		return f.deleteScheduleErr
	}
	f.deletedSchedules = append(f.deletedSchedules, name)
	return nil
}

func (f *fakeStore) ListSubscriptionBindings(context.Context, string, string) ([]domain.Subscription, error) {
	return f.subscriptions, nil
}

func (f *fakeStore) DeleteSubscriptionBinding(_ context.Context, _, _, name string) error {
	f.deletedSubscriptions = append(f.deletedSubscriptions, name)
	return nil
}

func (f *fakeStore) ListAllWorkerBindings(context.Context) ([]domain.WorkerBinding, error) {
	return f.bindings, nil
}

func (f *fakeStore) PutWorkerBinding(_ context.Context, rec domain.WorkerBinding) error {
	f.putBindings = append(f.putBindings, rec)
	return nil
}

func (f *fakeStore) DeleteWorkerBinding(_ context.Context, _, _, name string) error {
	f.deletedBindings = append(f.deletedBindings, name)
	return nil
}

// unscheduled records the schedules taken off the queue.
type unscheduled []string

func (u *unscheduled) Unschedule(_ context.Context, _, _, schedule string) {
	*u = append(*u, schedule)
}

// fixedClock is a clock that always tells t.
func fixedClock(t time.Time) func() time.Time { return func() time.Time { return t } }
