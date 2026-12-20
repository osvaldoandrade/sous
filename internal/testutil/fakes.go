package testutil

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// FakePersistence answers each call with the function of the same name, if it
// is set, and with a plain default otherwise. Tests that depend on what the
// storage does run on cefastest instead.
type FakePersistence struct {
	CloseFn                       func() error
	PingFn                        func(context.Context) error
	CreateFunctionFn              func(context.Context, api.FunctionRecord) error
	GetFunctionFn                 func(context.Context, string, string, string) (api.FunctionRecord, error)
	SoftDeleteFunctionFn          func(context.Context, string, string, string, int64) error
	PurgeFunctionFn               func(context.Context, string, string, string) error
	PutDraftFn                    func(context.Context, string, string, string, api.DraftRecord, time.Duration) error
	GetDraftFn                    func(context.Context, string, string, string, string) (api.DraftRecord, error)
	MarkDraftConsumedFn           func(context.Context, string, string, string, string, time.Duration) error
	ReserveVersionFn              func(context.Context, string, string, string, string) (int64, error)
	PublishVersionFn              func(context.Context, persistence.Publication) error
	GetVersionFn                  func(context.Context, string, string, string, int64) (api.VersionRecord, error)
	GetBundleFn                   func(context.Context, string, string, string, string) ([]byte, error)
	GetLatestVersionFn            func(context.Context, string, string, string) (api.VersionRecord, error)
	GetSBOMFn                     func(context.Context, string, string, string, int64) ([]byte, error)
	SetAliasFn                    func(context.Context, string, string, string, string, int64) error
	GetAliasFn                    func(context.Context, string, string, string, string) (api.AliasRecord, error)
	ListAliasesFn                 func(context.Context, string, string, string) ([]api.AliasRecord, error)
	ResolveVersionFn              func(context.Context, string, string, string, string, int64) (int64, error)
	StartActivationFn             func(context.Context, api.ActivationRecord, time.Duration) (bool, error)
	CompleteActivationFn          func(context.Context, api.ActivationRecord, time.Duration) (bool, error)
	GetActivationFn               func(context.Context, string, string) (api.ActivationRecord, error)
	IsActivationTerminalFn        func(context.Context, string, string) (bool, api.ActivationRecord, error)
	RecordActivationFn            func(context.Context, api.ActivationRecord, []string, time.Duration) error
	GetScheduleFn                 func(context.Context, string, string, string) (api.ScheduleRecord, error)
	BeginScheduleRunFn            func(context.Context, string, string, string, string, time.Duration) (bool, error)
	EndScheduleRunFn              func(context.Context, string, string, string, string) error
	SaveActivationLogsFn          func(context.Context, string, string, []string, time.Duration) error
	ListLogsFn                    func(context.Context, string, string, int64, int64) (persistence.LogPage, error)
	AppendActivationChildFn       func(context.Context, string, string, string, time.Duration) error
	GetActivationChildrenFn       func(context.Context, string, string) ([]string, error)
	PutScheduleFn                 func(context.Context, api.ScheduleRecord) error
	ListAllSchedulesFn            func(context.Context) ([]api.ScheduleRecord, error)
	DeleteScheduleFn              func(context.Context, string, string, string) error
	PutWorkerBindingFn            func(context.Context, api.WorkerBinding) error
	ListAllWorkerBindingsFn       func(context.Context) ([]api.WorkerBinding, error)
	DeleteWorkerBindingFn         func(context.Context, string, string, string) error
	PutSubscriptionBindingFn      func(context.Context, api.SubscriptionBinding) error
	GetSubscriptionBindingFn      func(context.Context, string, string, string) (api.SubscriptionBinding, error)
	ListSubscriptionBindingsFn    func(context.Context, string, string) ([]api.SubscriptionBinding, error)
	ListAllSubscriptionBindingsFn func(context.Context) ([]api.SubscriptionBinding, error)
	DeleteSubscriptionBindingFn   func(context.Context, string, string, string) error
	KVGetFn                       func(context.Context, string, string) (string, error)
	KVSetFn                       func(context.Context, string, string, string, time.Duration) error
	KVDelFn                       func(context.Context, string, string) error
	GetEgressPolicyFn             func(context.Context, string) (api.EgressPolicy, error)
	PutEgressPolicyFn             func(context.Context, string, api.EgressPolicy) error
	GetSigningKeyFn               func(context.Context, string) (api.TenantSigningKey, error)
	GetSigningKeyByKIDFn          func(context.Context, string, string) (api.TenantSigningKey, error)
	PutSigningKeyFn               func(context.Context, string, api.TenantSigningKey) error
	AppendAuditEventFn            func(context.Context, string, string, time.Time, []byte, time.Duration) error
	ListAuditEventsFn             func(context.Context, string, int) ([][]byte, error)
	AcquireLeaseFn                func(context.Context, string, string, time.Duration) (bool, error)
	IdempotencyFn                 func() idempotency.Store
}

var _ persistence.Provider = (*FakePersistence)(nil)

func (f *FakePersistence) Close() error {
	if f.CloseFn != nil {
		return f.CloseFn()
	}
	return nil
}

func (f *FakePersistence) Ping(ctx context.Context) error {
	if f.PingFn != nil {
		return f.PingFn(ctx)
	}
	return nil
}

func (f *FakePersistence) CreateFunction(ctx context.Context, rec api.FunctionRecord) error {
	if f.CreateFunctionFn != nil {
		return f.CreateFunctionFn(ctx, rec)
	}
	return nil
}

// GetFunction answers, by default, that the function exists and is not
// deleted, so that the paths that run functions can run them.
func (f *FakePersistence) GetFunction(ctx context.Context, tenant string, namespace string, function string) (api.FunctionRecord, error) {
	if f.GetFunctionFn != nil {
		return f.GetFunctionFn(ctx, tenant, namespace, function)
	}
	return api.FunctionRecord{Tenant: tenant, Namespace: namespace, Name: function}, nil
}

func (f *FakePersistence) SoftDeleteFunction(ctx context.Context, tenant string, namespace string, function string, deletedAtMS int64) error {
	if f.SoftDeleteFunctionFn != nil {
		return f.SoftDeleteFunctionFn(ctx, tenant, namespace, function, deletedAtMS)
	}
	return nil
}

func (f *FakePersistence) PurgeFunction(ctx context.Context, tenant string, namespace string, function string) error {
	if f.PurgeFunctionFn != nil {
		return f.PurgeFunctionFn(ctx, tenant, namespace, function)
	}
	return nil
}

func (f *FakePersistence) PutDraft(ctx context.Context, tenant string, namespace string, function string, draft api.DraftRecord, ttl time.Duration) error {
	if f.PutDraftFn != nil {
		return f.PutDraftFn(ctx, tenant, namespace, function, draft, ttl)
	}
	return nil
}

func (f *FakePersistence) GetDraft(ctx context.Context, tenant string, namespace string, function string, draftID string) (api.DraftRecord, error) {
	if f.GetDraftFn != nil {
		return f.GetDraftFn(ctx, tenant, namespace, function, draftID)
	}
	return api.DraftRecord{}, errors.New("not implemented")
}

func (f *FakePersistence) MarkDraftConsumed(ctx context.Context, tenant string, namespace string, function string, draftID string, ttl time.Duration) error {
	if f.MarkDraftConsumedFn != nil {
		return f.MarkDraftConsumedFn(ctx, tenant, namespace, function, draftID, ttl)
	}
	return nil
}

func (f *FakePersistence) ReserveVersion(ctx context.Context, tenant string, namespace string, function string, draftID string) (int64, error) {
	if f.ReserveVersionFn != nil {
		return f.ReserveVersionFn(ctx, tenant, namespace, function, draftID)
	}
	return 1, nil
}

func (f *FakePersistence) PublishVersion(ctx context.Context, p persistence.Publication) error {
	if f.PublishVersionFn != nil {
		return f.PublishVersionFn(ctx, p)
	}
	return nil
}

func (f *FakePersistence) GetVersion(ctx context.Context, tenant string, namespace string, function string, version int64) (api.VersionRecord, error) {
	if f.GetVersionFn != nil {
		return f.GetVersionFn(ctx, tenant, namespace, function, version)
	}
	return api.VersionRecord{}, errors.New("not implemented")
}

func (f *FakePersistence) GetBundle(ctx context.Context, tenant string, namespace string, function string, sha256 string) ([]byte, error) {
	if f.GetBundleFn != nil {
		return f.GetBundleFn(ctx, tenant, namespace, function, sha256)
	}
	return nil, nil
}

func (f *FakePersistence) GetLatestVersion(ctx context.Context, tenant string, namespace string, function string) (api.VersionRecord, error) {
	if f.GetLatestVersionFn != nil {
		return f.GetLatestVersionFn(ctx, tenant, namespace, function)
	}
	return api.VersionRecord{}, persistence.NotFound("version")
}

func (f *FakePersistence) GetSBOM(ctx context.Context, tenant string, namespace string, function string, version int64) ([]byte, error) {
	if f.GetSBOMFn != nil {
		return f.GetSBOMFn(ctx, tenant, namespace, function, version)
	}
	return nil, persistence.NotFound("sbom")
}

func (f *FakePersistence) SetAlias(ctx context.Context, tenant string, namespace string, function string, alias string, version int64) error {
	if f.SetAliasFn != nil {
		return f.SetAliasFn(ctx, tenant, namespace, function, alias, version)
	}
	return nil
}

func (f *FakePersistence) GetAlias(ctx context.Context, tenant string, namespace string, function string, alias string) (api.AliasRecord, error) {
	if f.GetAliasFn != nil {
		return f.GetAliasFn(ctx, tenant, namespace, function, alias)
	}
	return api.AliasRecord{}, errors.New("not implemented")
}

func (f *FakePersistence) ListAliases(ctx context.Context, tenant string, namespace string, function string) ([]api.AliasRecord, error) {
	if f.ListAliasesFn != nil {
		return f.ListAliasesFn(ctx, tenant, namespace, function)
	}
	return nil, nil
}

func (f *FakePersistence) ResolveVersion(ctx context.Context, tenant string, namespace string, function string, alias string, version int64) (int64, error) {
	if f.ResolveVersionFn != nil {
		return f.ResolveVersionFn(ctx, tenant, namespace, function, alias, version)
	}
	if version > 0 {
		return version, nil
	}
	return 1, nil
}

func (f *FakePersistence) StartActivation(ctx context.Context, rec api.ActivationRecord, ttl time.Duration) (bool, error) {
	if f.StartActivationFn != nil {
		return f.StartActivationFn(ctx, rec, ttl)
	}
	return true, nil
}

func (f *FakePersistence) CompleteActivation(ctx context.Context, rec api.ActivationRecord, ttl time.Duration) (bool, error) {
	if f.CompleteActivationFn != nil {
		return f.CompleteActivationFn(ctx, rec, ttl)
	}
	return true, nil
}

func (f *FakePersistence) GetActivation(ctx context.Context, tenant string, activationID string) (api.ActivationRecord, error) {
	if f.GetActivationFn != nil {
		return f.GetActivationFn(ctx, tenant, activationID)
	}
	return api.ActivationRecord{}, errors.New("not implemented")
}

func (f *FakePersistence) IsActivationTerminal(ctx context.Context, tenant string, activationID string) (bool, api.ActivationRecord, error) {
	if f.IsActivationTerminalFn != nil {
		return f.IsActivationTerminalFn(ctx, tenant, activationID)
	}
	return false, api.ActivationRecord{}, nil
}

func (f *FakePersistence) RecordActivation(ctx context.Context, rec api.ActivationRecord, logs []string, ttl time.Duration) error {
	if f.RecordActivationFn != nil {
		return f.RecordActivationFn(ctx, rec, logs, ttl)
	}
	return nil
}

func (f *FakePersistence) SaveActivationLogs(ctx context.Context, tenant string, activationID string, logs []string, ttl time.Duration) error {
	if f.SaveActivationLogsFn != nil {
		return f.SaveActivationLogsFn(ctx, tenant, activationID, logs, ttl)
	}
	return nil
}

func (f *FakePersistence) ListLogs(ctx context.Context, tenant string, activationID string, offset int64, limit int64) (persistence.LogPage, error) {
	if f.ListLogsFn != nil {
		return f.ListLogsFn(ctx, tenant, activationID, offset, limit)
	}
	return persistence.LogPage{}, nil
}

func (f *FakePersistence) AppendActivationChild(ctx context.Context, tenant string, parentID string, childID string, ttl time.Duration) error {
	if f.AppendActivationChildFn != nil {
		return f.AppendActivationChildFn(ctx, tenant, parentID, childID, ttl)
	}
	return nil
}

func (f *FakePersistence) GetActivationChildren(ctx context.Context, tenant string, parentID string) ([]string, error) {
	if f.GetActivationChildrenFn != nil {
		return f.GetActivationChildrenFn(ctx, tenant, parentID)
	}
	return nil, nil
}

func (f *FakePersistence) PutSchedule(ctx context.Context, rec api.ScheduleRecord) error {
	if f.PutScheduleFn != nil {
		return f.PutScheduleFn(ctx, rec)
	}
	return nil
}

func (f *FakePersistence) ListAllSchedules(ctx context.Context) ([]api.ScheduleRecord, error) {
	if f.ListAllSchedulesFn != nil {
		return f.ListAllSchedulesFn(ctx)
	}
	return nil, nil
}

func (f *FakePersistence) DeleteSchedule(ctx context.Context, tenant string, namespace string, name string) error {
	if f.DeleteScheduleFn != nil {
		return f.DeleteScheduleFn(ctx, tenant, namespace, name)
	}
	return nil
}

func (f *FakePersistence) GetSchedule(ctx context.Context, tenant string, namespace string, name string) (api.ScheduleRecord, error) {
	if f.GetScheduleFn != nil {
		return f.GetScheduleFn(ctx, tenant, namespace, name)
	}
	return api.ScheduleRecord{}, persistence.ErrNotFound
}

func (f *FakePersistence) BeginScheduleRun(ctx context.Context, tenant string, namespace string, name string, holder string, ttl time.Duration) (bool, error) {
	if f.BeginScheduleRunFn != nil {
		return f.BeginScheduleRunFn(ctx, tenant, namespace, name, holder, ttl)
	}
	return true, nil
}

func (f *FakePersistence) EndScheduleRun(ctx context.Context, tenant string, namespace string, name string, holder string) error {
	if f.EndScheduleRunFn != nil {
		return f.EndScheduleRunFn(ctx, tenant, namespace, name, holder)
	}
	return nil
}

func (f *FakePersistence) PutWorkerBinding(ctx context.Context, rec api.WorkerBinding) error {
	if f.PutWorkerBindingFn != nil {
		return f.PutWorkerBindingFn(ctx, rec)
	}
	return nil
}

func (f *FakePersistence) ListAllWorkerBindings(ctx context.Context) ([]api.WorkerBinding, error) {
	if f.ListAllWorkerBindingsFn != nil {
		return f.ListAllWorkerBindingsFn(ctx)
	}
	return nil, nil
}

func (f *FakePersistence) DeleteWorkerBinding(ctx context.Context, tenant string, namespace string, name string) error {
	if f.DeleteWorkerBindingFn != nil {
		return f.DeleteWorkerBindingFn(ctx, tenant, namespace, name)
	}
	return nil
}

func (f *FakePersistence) PutSubscriptionBinding(ctx context.Context, rec api.SubscriptionBinding) error {
	if f.PutSubscriptionBindingFn != nil {
		return f.PutSubscriptionBindingFn(ctx, rec)
	}
	return nil
}

func (f *FakePersistence) GetSubscriptionBinding(ctx context.Context, tenant string, namespace string, name string) (api.SubscriptionBinding, error) {
	if f.GetSubscriptionBindingFn != nil {
		return f.GetSubscriptionBindingFn(ctx, tenant, namespace, name)
	}
	return api.SubscriptionBinding{}, errors.New("not implemented")
}

func (f *FakePersistence) ListSubscriptionBindings(ctx context.Context, tenant string, namespace string) ([]api.SubscriptionBinding, error) {
	if f.ListSubscriptionBindingsFn != nil {
		return f.ListSubscriptionBindingsFn(ctx, tenant, namespace)
	}
	return nil, nil
}

func (f *FakePersistence) ListAllSubscriptionBindings(ctx context.Context) ([]api.SubscriptionBinding, error) {
	if f.ListAllSubscriptionBindingsFn != nil {
		return f.ListAllSubscriptionBindingsFn(ctx)
	}
	return nil, nil
}

func (f *FakePersistence) DeleteSubscriptionBinding(ctx context.Context, tenant string, namespace string, name string) error {
	if f.DeleteSubscriptionBindingFn != nil {
		return f.DeleteSubscriptionBindingFn(ctx, tenant, namespace, name)
	}
	return nil
}

func (f *FakePersistence) KVGet(ctx context.Context, tenant string, key string) (string, error) {
	if f.KVGetFn != nil {
		return f.KVGetFn(ctx, tenant, key)
	}
	return "", nil
}

func (f *FakePersistence) KVSet(ctx context.Context, tenant string, key string, value string, ttl time.Duration) error {
	if f.KVSetFn != nil {
		return f.KVSetFn(ctx, tenant, key, value, ttl)
	}
	return nil
}

func (f *FakePersistence) KVDel(ctx context.Context, tenant string, key string) error {
	if f.KVDelFn != nil {
		return f.KVDelFn(ctx, tenant, key)
	}
	return nil
}

func (f *FakePersistence) GetEgressPolicy(ctx context.Context, tenant string) (api.EgressPolicy, error) {
	if f.GetEgressPolicyFn != nil {
		return f.GetEgressPolicyFn(ctx, tenant)
	}
	return api.EgressPolicy{}, persistence.NotFound("egress policy")
}

func (f *FakePersistence) PutEgressPolicy(ctx context.Context, tenant string, policy api.EgressPolicy) error {
	if f.PutEgressPolicyFn != nil {
		return f.PutEgressPolicyFn(ctx, tenant, policy)
	}
	return nil
}

func (f *FakePersistence) GetSigningKey(ctx context.Context, tenant string) (api.TenantSigningKey, error) {
	if f.GetSigningKeyFn != nil {
		return f.GetSigningKeyFn(ctx, tenant)
	}
	return api.TenantSigningKey{}, persistence.NotFound("signing key")
}

// GetSigningKeyByKID finds, without GetSigningKeyByKIDFn, the active key when
// it has the id.
func (f *FakePersistence) GetSigningKeyByKID(ctx context.Context, tenant, kid string) (api.TenantSigningKey, error) {
	if f.GetSigningKeyByKIDFn != nil {
		return f.GetSigningKeyByKIDFn(ctx, tenant, kid)
	}
	key, err := f.GetSigningKey(ctx, tenant)
	if err != nil || key.KID != kid {
		return api.TenantSigningKey{}, persistence.NotFound("signing key")
	}
	return key, nil
}

func (f *FakePersistence) PutSigningKey(ctx context.Context, tenant string, key api.TenantSigningKey) error {
	if f.PutSigningKeyFn != nil {
		return f.PutSigningKeyFn(ctx, tenant, key)
	}
	return nil
}

func (f *FakePersistence) AppendAuditEvent(ctx context.Context, tenant string, eventID string, at time.Time, event []byte, ttl time.Duration) error {
	if f.AppendAuditEventFn != nil {
		return f.AppendAuditEventFn(ctx, tenant, eventID, at, event, ttl)
	}
	return nil
}

func (f *FakePersistence) ListAuditEvents(ctx context.Context, tenant string, limit int) ([][]byte, error) {
	if f.ListAuditEventsFn != nil {
		return f.ListAuditEventsFn(ctx, tenant, limit)
	}
	return nil, nil
}

func (f *FakePersistence) AcquireLease(ctx context.Context, name string, holder string, ttl time.Duration) (bool, error) {
	if f.AcquireLeaseFn != nil {
		return f.AcquireLeaseFn(ctx, name, holder, ttl)
	}
	return false, nil
}

func (f *FakePersistence) Idempotency() idempotency.Store {
	if f.IdempotencyFn != nil {
		return f.IdempotencyFn()
	}
	return idempotency.NewMemoryStore(nil)
}

type FakeMessaging struct {
	PingFn               func(context.Context) error
	PublishFn            func(context.Context, string, string, string, any) error
	ConsumeTopicFn       func(context.Context, string, string, messaging.Handler) error
	PublishPlatformFn    func(context.Context, string, string, string, any) error
	ConsumePlatformFn    func(context.Context, string, messaging.Handler) error
	PublishInvocationFn  func(context.Context, api.InvocationRequest) error
	ConsumeInvocationsFn func(context.Context, messaging.InvocationHandler) error
	PublishDLQInvokeFn   func(context.Context, string, string, string, any) error
	PutScheduleFn        func(context.Context, messaging.Schedule) error
	DeleteScheduleFn     func(context.Context, string) error
	ListSchedulesFn      func(context.Context) ([]messaging.Schedule, error)
	ConsumeSchedulesFn   func(context.Context, messaging.Handler) error
	CloseFn              func() error
}

func (f *FakeMessaging) Close() error {
	if f.CloseFn != nil {
		return f.CloseFn()
	}
	return nil
}

func (f *FakeMessaging) Ping(ctx context.Context) error {
	if f.PingFn != nil {
		return f.PingFn(ctx)
	}
	return nil
}

func (f *FakeMessaging) Publish(ctx context.Context, topic, tenant, typ string, body any) error {
	if f.PublishFn != nil {
		return f.PublishFn(ctx, topic, tenant, typ, body)
	}
	return nil
}

// The Consume methods without a function wait until ctx ends, as a consumer
// of an empty queue does.
func (f *FakeMessaging) ConsumeTopic(ctx context.Context, tenant, topic string, handler messaging.Handler) error {
	if f.ConsumeTopicFn != nil {
		return f.ConsumeTopicFn(ctx, tenant, topic, handler)
	}
	<-ctx.Done()
	return nil
}

func (f *FakeMessaging) PublishPlatform(ctx context.Context, topic, tenant, typ string, body any) error {
	if f.PublishPlatformFn != nil {
		return f.PublishPlatformFn(ctx, topic, tenant, typ, body)
	}
	return nil
}

func (f *FakeMessaging) ConsumePlatform(ctx context.Context, topic string, handler messaging.Handler) error {
	if f.ConsumePlatformFn != nil {
		return f.ConsumePlatformFn(ctx, topic, handler)
	}
	<-ctx.Done()
	return nil
}

func (f *FakeMessaging) PublishInvocation(ctx context.Context, req api.InvocationRequest) error {
	if f.PublishInvocationFn != nil {
		return f.PublishInvocationFn(ctx, req)
	}
	return nil
}

func (f *FakeMessaging) ConsumeInvocations(ctx context.Context, handler messaging.InvocationHandler) error {
	if f.ConsumeInvocationsFn != nil {
		return f.ConsumeInvocationsFn(ctx, handler)
	}
	<-ctx.Done()
	return nil
}

func (f *FakeMessaging) PublishDLQInvoke(ctx context.Context, tenant, topic, id string, body any) error {
	if f.PublishDLQInvokeFn != nil {
		return f.PublishDLQInvokeFn(ctx, tenant, topic, id, body)
	}
	return nil
}

func (f *FakeMessaging) PutSchedule(ctx context.Context, s messaging.Schedule) error {
	if f.PutScheduleFn != nil {
		return f.PutScheduleFn(ctx, s)
	}
	return nil
}

func (f *FakeMessaging) DeleteSchedule(ctx context.Context, name string) error {
	if f.DeleteScheduleFn != nil {
		return f.DeleteScheduleFn(ctx, name)
	}
	return nil
}

func (f *FakeMessaging) ListSchedules(ctx context.Context) ([]messaging.Schedule, error) {
	if f.ListSchedulesFn != nil {
		return f.ListSchedulesFn(ctx)
	}
	return nil, nil
}

func (f *FakeMessaging) ConsumeSchedules(ctx context.Context, handler messaging.Handler) error {
	if f.ConsumeSchedulesFn != nil {
		return f.ConsumeSchedulesFn(ctx, handler)
	}
	<-ctx.Done()
	return nil
}
