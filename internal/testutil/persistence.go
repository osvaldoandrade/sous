package testutil

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// FakePersistence answers each call with the function of the same name, if it
// is set, and with a plain default otherwise. Tests that depend on what the
// storage does run on cefastest instead.
type FakePersistence struct {
	CloseFn                           func() error
	PingFn                            func(context.Context) error
	CreateFunctionFn                  func(context.Context, domain.Function) error
	GetFunctionFn                     func(context.Context, string, string, string) (domain.Function, error)
	SoftDeleteFunctionFn              func(context.Context, string, string, string, int64) error
	PurgeFunctionFn                   func(context.Context, string, string, string) error
	PutDraftFn                        func(context.Context, string, string, string, domain.Incarnation, domain.Draft, time.Duration) error
	GetDraftFn                        func(context.Context, string, string, string, string) (domain.Draft, error)
	MarkDraftConsumedFn               func(context.Context, string, string, string, string, time.Duration) error
	ReserveVersionFn                  func(context.Context, string, string, string, string) (int64, error)
	PublishVersionFn                  func(context.Context, persistence.Publication) error
	GetVersionFn                      func(context.Context, string, string, string, int64) (domain.Version, error)
	GetBundleFn                       func(context.Context, string, string, string, string) ([]byte, error)
	GetLatestVersionFn                func(context.Context, string, string, string) (domain.Version, error)
	GetSBOMFn                         func(context.Context, string, string, string, int64) ([]byte, error)
	SetAliasFn                        func(context.Context, string, string, string, domain.Incarnation, string, int64) error
	GetAliasFn                        func(context.Context, string, string, string, string) (domain.Alias, error)
	ListAliasesFn                     func(context.Context, string, string, string) ([]domain.Alias, error)
	ResolveVersionFn                  func(context.Context, string, string, string, string, int64) (int64, error)
	StartActivationFn                 func(context.Context, domain.Activation, time.Duration) (bool, error)
	CompleteActivationFn              func(context.Context, domain.Activation, time.Duration) (bool, error)
	AbandonActivationFn               func(context.Context, domain.Activation, time.Duration) (bool, error)
	GetActivationFn                   func(context.Context, string, string) (domain.Activation, error)
	IsActivationTerminalFn            func(context.Context, string, string) (bool, domain.Activation, error)
	RecordActivationFn                func(context.Context, domain.Activation, []string, time.Duration) error
	RecordActivationsFn               func(context.Context, []domain.FinishedActivation) error
	GetScheduleFn                     func(context.Context, string, string, string) (domain.Schedule, error)
	BeginScheduleRunFn                func(context.Context, string, string, string, string, time.Duration) (bool, error)
	EndScheduleRunFn                  func(context.Context, string, string, string, string) error
	SaveActivationLogsFn              func(context.Context, domain.Activation, []string, time.Duration) error
	AppendLiveLogFn                   func(context.Context, domain.LiveLogPart) error
	ListLogsFn                        func(context.Context, string, string, int64, int64) (persistence.LogPage, error)
	AppendActivationChildFn           func(context.Context, string, string, string, time.Duration) error
	GetActivationChildrenFn           func(context.Context, string, string) ([]string, error)
	PutScheduleFn                     func(context.Context, domain.Schedule) error
	CreateScheduleFn                  func(context.Context, domain.Schedule) error
	ReplaceScheduleFn                 func(ctx context.Context, read, next domain.Schedule) error
	ListAllSchedulesFn                func(context.Context) ([]domain.Schedule, error)
	DeleteScheduleFn                  func(context.Context, string, string, string) error
	DeleteScheduleAsReadFn            func(ctx context.Context, read domain.Schedule) error
	PutWorkerBindingFn                func(context.Context, domain.WorkerBinding) error
	CreateWorkerBindingFn             func(context.Context, domain.WorkerBinding) error
	ReplaceWorkerBindingFn            func(ctx context.Context, read, next domain.WorkerBinding) error
	GetWorkerBindingFn                func(context.Context, string, string, string) (domain.WorkerBinding, error)
	ListWorkerBindingsFn              func(context.Context, string, string) ([]domain.WorkerBinding, error)
	ListAllWorkerBindingsFn           func(context.Context) ([]domain.WorkerBinding, error)
	DeleteWorkerBindingFn             func(context.Context, string, string, string) error
	DeleteWorkerBindingAsReadFn       func(ctx context.Context, read domain.WorkerBinding) error
	PutSubscriptionBindingFn          func(context.Context, domain.Subscription) error
	CreateSubscriptionBindingFn       func(context.Context, domain.Subscription) error
	ReplaceSubscriptionBindingFn      func(ctx context.Context, read, next domain.Subscription) error
	GetSubscriptionBindingFn          func(context.Context, string, string, string) (domain.Subscription, error)
	ListSubscriptionBindingsFn        func(context.Context, string, string) ([]domain.Subscription, error)
	ListAllSubscriptionBindingsFn     func(context.Context) ([]domain.Subscription, error)
	DeleteSubscriptionBindingFn       func(context.Context, string, string, string) error
	DeleteSubscriptionBindingAsReadFn func(ctx context.Context, read domain.Subscription) error
	KVGetFn                           func(context.Context, string, string) (string, error)
	KVSetFn                           func(context.Context, string, string, string, time.Duration) error
	KVDelFn                           func(context.Context, string, string) error
	KVIncrFn                          func(context.Context, string, string, int64, time.Duration) (int64, error)
	KVSetIfFn                         func(context.Context, string, string, string, domain.KVCondition, time.Duration) (bool, error)
	GetEgressPolicyFn                 func(context.Context, string) (domain.EgressPolicy, error)
	PutEgressPolicyFn                 func(context.Context, string, domain.EgressPolicy) error
	GetSigningKeyFn                   func(context.Context, string) (domain.SigningKey, error)
	GetSigningKeyByKIDFn              func(context.Context, string, string) (domain.SigningKey, error)
	PutSigningKeyFn                   func(context.Context, string, domain.SigningKey) error
	AppendAuditEventFn                func(context.Context, string, string, time.Time, []byte, time.Duration) error
	ListAuditEventsFn                 func(context.Context, string, domain.AuditFilter, string, int) ([]domain.AuditEvent, string, error)
	AcquireLeaseFn                    func(context.Context, string, string, time.Duration) (bool, error)
	IdempotencyFn                     func() idempotency.Store
	ListFunctionsFn                   func(context.Context, string, string, string, int) ([]domain.Function, string, error)
	ListNamespacesFn                  func(context.Context, string, string, int) ([]string, string, error)
	ListVersionsFn                    func(context.Context, string, string, string, string, int) ([]domain.Version, string, error)
	DeleteAliasFn                     func(context.Context, string, string, string, string) error
	ListActivationsFn                 func(context.Context, string, domain.ActivationFilter, string, int) ([]domain.Activation, string, error)
	ListSchedulesFn                   func(context.Context, string, string, string, int) ([]domain.Schedule, string, error)
}

var _ persistence.Provider = (*FakePersistence)(nil)

// Close calls CloseFn; without it, it succeeds.
func (f *FakePersistence) Close() error {
	if f.CloseFn != nil {
		return f.CloseFn()
	}
	return nil
}

// Ping calls PingFn; without it, the storage is up.
func (f *FakePersistence) Ping(ctx context.Context) error {
	if f.PingFn != nil {
		return f.PingFn(ctx)
	}
	return nil
}

// AcquireLease calls AcquireLeaseFn; without it, the lease is not acquired:
// it answers false.
func (f *FakePersistence) AcquireLease(ctx context.Context, name string, holder string, ttl time.Duration) (bool, error) {
	if f.AcquireLeaseFn != nil {
		return f.AcquireLeaseFn(ctx, name, holder, ttl)
	}
	return false, nil
}

// Idempotency calls IdempotencyFn; without it, it returns a new store in
// memory on every call.
func (f *FakePersistence) Idempotency() idempotency.Store {
	if f.IdempotencyFn != nil {
		return f.IdempotencyFn()
	}
	return idempotency.NewMemoryStore(nil)
}
