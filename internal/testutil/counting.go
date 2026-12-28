package testutil

import (
	"context"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// CountingPersistence is a store that counts the calls made to it, by
// method, and passes each one to the store it wraps. A test pins with it how
// many times a request path goes to the storage.
type CountingPersistence struct {
	persistence.Provider

	mu    sync.Mutex
	calls map[string]int
}

var _ persistence.Provider = (*CountingPersistence)(nil)

// NewCountingPersistence counts the calls to store.
func NewCountingPersistence(store persistence.Provider) *CountingPersistence {
	return &CountingPersistence{Provider: store, calls: map[string]int{}}
}

// Calls returns the count of calls by method since the last Reset.
func (c *CountingPersistence) Calls() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.calls))
	for k, v := range c.calls {
		out[k] = v
	}
	return out
}

// Reset forgets the calls counted so far.
func (c *CountingPersistence) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.calls)
}

func (c *CountingPersistence) count(method string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls[method]++
}

// Close counts the call and passes it on.
func (c *CountingPersistence) Close() error {
	c.count("Close")
	return c.Provider.Close()
}

// Ping counts the call and passes it on.
func (c *CountingPersistence) Ping(ctx context.Context) error {
	c.count("Ping")
	return c.Provider.Ping(ctx)
}

// CreateFunction counts the call and passes it on.
func (c *CountingPersistence) CreateFunction(ctx context.Context, rec domain.Function) error {
	c.count("CreateFunction")
	return c.Provider.CreateFunction(ctx, rec)
}

// GetFunction counts the call and passes it on.
func (c *CountingPersistence) GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error) {
	c.count("GetFunction")
	return c.Provider.GetFunction(ctx, tenant, namespace, function)
}

// SoftDeleteFunction counts the call and passes it on.
func (c *CountingPersistence) SoftDeleteFunction(ctx context.Context, tenant, namespace, function string, deletedAtMS int64) error {
	c.count("SoftDeleteFunction")
	return c.Provider.SoftDeleteFunction(ctx, tenant, namespace, function, deletedAtMS)
}

// PurgeFunction counts the call and passes it on.
func (c *CountingPersistence) PurgeFunction(ctx context.Context, tenant, namespace, function string) error {
	c.count("PurgeFunction")
	return c.Provider.PurgeFunction(ctx, tenant, namespace, function)
}

// PutDraft counts the call and passes it on.
func (c *CountingPersistence) PutDraft(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, draft domain.Draft, ttl time.Duration) error {
	c.count("PutDraft")
	return c.Provider.PutDraft(ctx, tenant, namespace, function, of, draft, ttl)
}

// GetDraft counts the call and passes it on.
func (c *CountingPersistence) GetDraft(ctx context.Context, tenant, namespace, function, draftID string) (domain.Draft, error) {
	c.count("GetDraft")
	return c.Provider.GetDraft(ctx, tenant, namespace, function, draftID)
}

// MarkDraftConsumed counts the call and passes it on.
func (c *CountingPersistence) MarkDraftConsumed(ctx context.Context, tenant, namespace, function, draftID string, ttl time.Duration) error {
	c.count("MarkDraftConsumed")
	return c.Provider.MarkDraftConsumed(ctx, tenant, namespace, function, draftID, ttl)
}

// ReserveVersion counts the call and passes it on.
func (c *CountingPersistence) ReserveVersion(ctx context.Context, tenant, namespace, function, draftID string) (int64, error) {
	c.count("ReserveVersion")
	return c.Provider.ReserveVersion(ctx, tenant, namespace, function, draftID)
}

// PublishVersion counts the call and passes it on.
func (c *CountingPersistence) PublishVersion(ctx context.Context, p persistence.Publication) error {
	c.count("PublishVersion")
	return c.Provider.PublishVersion(ctx, p)
}

// GetVersion counts the call and passes it on.
func (c *CountingPersistence) GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error) {
	c.count("GetVersion")
	return c.Provider.GetVersion(ctx, tenant, namespace, function, version)
}

// GetBundle counts the call and passes it on.
func (c *CountingPersistence) GetBundle(ctx context.Context, tenant, namespace, function, sha256 string) ([]byte, error) {
	c.count("GetBundle")
	return c.Provider.GetBundle(ctx, tenant, namespace, function, sha256)
}

// GetLatestVersion counts the call and passes it on.
func (c *CountingPersistence) GetLatestVersion(ctx context.Context, tenant, namespace, function string) (domain.Version, error) {
	c.count("GetLatestVersion")
	return c.Provider.GetLatestVersion(ctx, tenant, namespace, function)
}

// GetSBOM counts the call and passes it on.
func (c *CountingPersistence) GetSBOM(ctx context.Context, tenant, namespace, function string, version int64) ([]byte, error) {
	c.count("GetSBOM")
	return c.Provider.GetSBOM(ctx, tenant, namespace, function, version)
}

// SetAlias counts the call and passes it on.
func (c *CountingPersistence) SetAlias(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, alias string, version int64) error {
	c.count("SetAlias")
	return c.Provider.SetAlias(ctx, tenant, namespace, function, of, alias, version)
}

// GetAlias counts the call and passes it on.
func (c *CountingPersistence) GetAlias(ctx context.Context, tenant, namespace, function, alias string) (domain.Alias, error) {
	c.count("GetAlias")
	return c.Provider.GetAlias(ctx, tenant, namespace, function, alias)
}

// ListAliases counts the call and passes it on.
func (c *CountingPersistence) ListAliases(ctx context.Context, tenant, namespace, function string) ([]domain.Alias, error) {
	c.count("ListAliases")
	return c.Provider.ListAliases(ctx, tenant, namespace, function)
}

// ResolveVersion counts the call and passes it on.
func (c *CountingPersistence) ResolveVersion(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error) {
	c.count("ResolveVersion")
	return c.Provider.ResolveVersion(ctx, tenant, namespace, function, alias, version)
}

// StartActivation counts the call and passes it on.
func (c *CountingPersistence) StartActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	c.count("StartActivation")
	return c.Provider.StartActivation(ctx, rec, ttl)
}

// CompleteActivation counts the call and passes it on.
func (c *CountingPersistence) CompleteActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	c.count("CompleteActivation")
	return c.Provider.CompleteActivation(ctx, rec, ttl)
}

// AbandonActivation counts the call and passes it on.
func (c *CountingPersistence) AbandonActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error) {
	c.count("AbandonActivation")
	return c.Provider.AbandonActivation(ctx, rec, ttl)
}

// GetActivation counts the call and passes it on.
func (c *CountingPersistence) GetActivation(ctx context.Context, tenant, activationID string) (domain.Activation, error) {
	c.count("GetActivation")
	return c.Provider.GetActivation(ctx, tenant, activationID)
}

// IsActivationTerminal counts the call and passes it on.
func (c *CountingPersistence) IsActivationTerminal(ctx context.Context, tenant, activationID string) (bool, domain.Activation, error) {
	c.count("IsActivationTerminal")
	return c.Provider.IsActivationTerminal(ctx, tenant, activationID)
}

// RecordActivation counts the call and passes it on.
func (c *CountingPersistence) RecordActivation(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	c.count("RecordActivation")
	return c.Provider.RecordActivation(ctx, rec, logs, ttl)
}

// RecordActivations counts the call and passes it on.
func (c *CountingPersistence) RecordActivations(ctx context.Context, recs []domain.FinishedActivation) error {
	c.count("RecordActivations")
	return c.Provider.RecordActivations(ctx, recs)
}

// SaveActivationLogs counts the call and passes it on.
func (c *CountingPersistence) SaveActivationLogs(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error {
	c.count("SaveActivationLogs")
	return c.Provider.SaveActivationLogs(ctx, rec, logs, ttl)
}

// AppendLiveLog counts the call and passes it on.
func (c *CountingPersistence) AppendLiveLog(ctx context.Context, part domain.LiveLogPart) error {
	c.count("AppendLiveLog")
	return c.Provider.AppendLiveLog(ctx, part)
}

// StartLiveLog counts the call and passes it on.
func (c *CountingPersistence) StartLiveLog(ctx context.Context, run domain.LiveLogRun) error {
	c.count("StartLiveLog")
	return c.Provider.StartLiveLog(ctx, run)
}

// EndLiveLog counts the call and passes it on.
func (c *CountingPersistence) EndLiveLog(ctx context.Context, run domain.LiveLogRun) error {
	c.count("EndLiveLog")
	return c.Provider.EndLiveLog(ctx, run)
}

// DropLiveLog counts the call and passes it on.
func (c *CountingPersistence) DropLiveLog(ctx context.Context, tenant, activationID, run string) error {
	c.count("DropLiveLog")
	return c.Provider.DropLiveLog(ctx, tenant, activationID, run)
}

// ListLogs counts the call and passes it on.
func (c *CountingPersistence) ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (persistence.LogPage, error) {
	c.count("ListLogs")
	return c.Provider.ListLogs(ctx, tenant, activationID, offset, limit)
}

// AppendActivationChild counts the call and passes it on.
func (c *CountingPersistence) AppendActivationChild(ctx context.Context, tenant, parentID, childID string, ttl time.Duration) error {
	c.count("AppendActivationChild")
	return c.Provider.AppendActivationChild(ctx, tenant, parentID, childID, ttl)
}

// GetActivationChildren counts the call and passes it on.
func (c *CountingPersistence) GetActivationChildren(ctx context.Context, tenant, parentID string) ([]string, error) {
	c.count("GetActivationChildren")
	return c.Provider.GetActivationChildren(ctx, tenant, parentID)
}

// PutSchedule counts the call and passes it on.
func (c *CountingPersistence) PutSchedule(ctx context.Context, rec domain.Schedule) error {
	c.count("PutSchedule")
	return c.Provider.PutSchedule(ctx, rec)
}

// CreateSchedule counts the call and passes it on.
func (c *CountingPersistence) CreateSchedule(ctx context.Context, rec domain.Schedule) error {
	c.count("CreateSchedule")
	return c.Provider.CreateSchedule(ctx, rec)
}

// ReplaceSchedule counts the call and passes it on.
func (c *CountingPersistence) ReplaceSchedule(ctx context.Context, read, next domain.Schedule) error {
	c.count("ReplaceSchedule")
	return c.Provider.ReplaceSchedule(ctx, read, next)
}

// GetSchedule counts the call and passes it on.
func (c *CountingPersistence) GetSchedule(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error) {
	c.count("GetSchedule")
	return c.Provider.GetSchedule(ctx, tenant, namespace, name)
}

// ListAllSchedules counts the call and passes it on.
func (c *CountingPersistence) ListAllSchedules(ctx context.Context) ([]domain.Schedule, error) {
	c.count("ListAllSchedules")
	return c.Provider.ListAllSchedules(ctx)
}

// DeleteSchedule counts the call and passes it on.
func (c *CountingPersistence) DeleteSchedule(ctx context.Context, tenant, namespace, name string) error {
	c.count("DeleteSchedule")
	return c.Provider.DeleteSchedule(ctx, tenant, namespace, name)
}

// BeginScheduleRun counts the call and passes it on.
func (c *CountingPersistence) BeginScheduleRun(ctx context.Context, tenant, namespace, name, holder string, ttl time.Duration) (bool, error) {
	c.count("BeginScheduleRun")
	return c.Provider.BeginScheduleRun(ctx, tenant, namespace, name, holder, ttl)
}

// EndScheduleRun counts the call and passes it on.
func (c *CountingPersistence) EndScheduleRun(ctx context.Context, tenant, namespace, name, holder string) error {
	c.count("EndScheduleRun")
	return c.Provider.EndScheduleRun(ctx, tenant, namespace, name, holder)
}

// PutWorkerBinding counts the call and passes it on.
func (c *CountingPersistence) PutWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error {
	c.count("PutWorkerBinding")
	return c.Provider.PutWorkerBinding(ctx, rec)
}

// CreateWorkerBinding counts the call and passes it on.
func (c *CountingPersistence) CreateWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error {
	c.count("CreateWorkerBinding")
	return c.Provider.CreateWorkerBinding(ctx, rec)
}

// ReplaceWorkerBinding counts the call and passes it on.
func (c *CountingPersistence) ReplaceWorkerBinding(ctx context.Context, read, next domain.WorkerBinding) error {
	c.count("ReplaceWorkerBinding")
	return c.Provider.ReplaceWorkerBinding(ctx, read, next)
}

// GetWorkerBinding counts the call and passes it on.
func (c *CountingPersistence) GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error) {
	c.count("GetWorkerBinding")
	return c.Provider.GetWorkerBinding(ctx, tenant, namespace, name)
}

// ListWorkerBindings counts the call and passes it on.
func (c *CountingPersistence) ListWorkerBindings(ctx context.Context, tenant, namespace string) ([]domain.WorkerBinding, error) {
	c.count("ListWorkerBindings")
	return c.Provider.ListWorkerBindings(ctx, tenant, namespace)
}

// ListAllWorkerBindings counts the call and passes it on.
func (c *CountingPersistence) ListAllWorkerBindings(ctx context.Context) ([]domain.WorkerBinding, error) {
	c.count("ListAllWorkerBindings")
	return c.Provider.ListAllWorkerBindings(ctx)
}

// DeleteWorkerBinding counts the call and passes it on.
func (c *CountingPersistence) DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error {
	c.count("DeleteWorkerBinding")
	return c.Provider.DeleteWorkerBinding(ctx, tenant, namespace, name)
}

// PutSubscriptionBinding counts the call and passes it on.
func (c *CountingPersistence) PutSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	c.count("PutSubscriptionBinding")
	return c.Provider.PutSubscriptionBinding(ctx, rec)
}

// CreateSubscriptionBinding counts the call and passes it on.
func (c *CountingPersistence) CreateSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	c.count("CreateSubscriptionBinding")
	return c.Provider.CreateSubscriptionBinding(ctx, rec)
}

// ReplaceSubscriptionBinding counts the call and passes it on.
func (c *CountingPersistence) ReplaceSubscriptionBinding(ctx context.Context, read, next domain.Subscription) error {
	c.count("ReplaceSubscriptionBinding")
	return c.Provider.ReplaceSubscriptionBinding(ctx, read, next)
}

// GetSubscriptionBinding counts the call and passes it on.
func (c *CountingPersistence) GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (domain.Subscription, error) {
	c.count("GetSubscriptionBinding")
	return c.Provider.GetSubscriptionBinding(ctx, tenant, namespace, name)
}

// ListSubscriptionBindings counts the call and passes it on.
func (c *CountingPersistence) ListSubscriptionBindings(ctx context.Context, tenant, namespace string) ([]domain.Subscription, error) {
	c.count("ListSubscriptionBindings")
	return c.Provider.ListSubscriptionBindings(ctx, tenant, namespace)
}

// ListAllSubscriptionBindings counts the call and passes it on.
func (c *CountingPersistence) ListAllSubscriptionBindings(ctx context.Context) ([]domain.Subscription, error) {
	c.count("ListAllSubscriptionBindings")
	return c.Provider.ListAllSubscriptionBindings(ctx)
}

// DeleteSubscriptionBinding counts the call and passes it on.
func (c *CountingPersistence) DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error {
	c.count("DeleteSubscriptionBinding")
	return c.Provider.DeleteSubscriptionBinding(ctx, tenant, namespace, name)
}

// KVGet counts the call and passes it on.
func (c *CountingPersistence) KVGet(ctx context.Context, tenant, key string) (string, error) {
	c.count("KVGet")
	return c.Provider.KVGet(ctx, tenant, key)
}

// KVSet counts the call and passes it on.
func (c *CountingPersistence) KVSet(ctx context.Context, tenant, key, value string, ttl time.Duration) error {
	c.count("KVSet")
	return c.Provider.KVSet(ctx, tenant, key, value, ttl)
}

// KVDel counts the call and passes it on.
func (c *CountingPersistence) KVDel(ctx context.Context, tenant, key string) error {
	c.count("KVDel")
	return c.Provider.KVDel(ctx, tenant, key)
}

// KVIncr counts the call and passes it on.
func (c *CountingPersistence) KVIncr(ctx context.Context, tenant, key string, delta int64, ttl time.Duration) (int64, error) {
	c.count("KVIncr")
	return c.Provider.KVIncr(ctx, tenant, key, delta, ttl)
}

// KVSetIf counts the call and passes it on.
func (c *CountingPersistence) KVSetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttl time.Duration) (bool, error) {
	c.count("KVSetIf")
	return c.Provider.KVSetIf(ctx, tenant, key, value, cond, ttl)
}

// GetEgressPolicy counts the call and passes it on.
func (c *CountingPersistence) GetEgressPolicy(ctx context.Context, tenant string) (domain.EgressPolicy, error) {
	c.count("GetEgressPolicy")
	return c.Provider.GetEgressPolicy(ctx, tenant)
}

// PutEgressPolicy counts the call and passes it on.
func (c *CountingPersistence) PutEgressPolicy(ctx context.Context, tenant string, policy domain.EgressPolicy) error {
	c.count("PutEgressPolicy")
	return c.Provider.PutEgressPolicy(ctx, tenant, policy)
}

// GetSigningKey counts the call and passes it on.
func (c *CountingPersistence) GetSigningKey(ctx context.Context, tenant string) (domain.SigningKey, error) {
	c.count("GetSigningKey")
	return c.Provider.GetSigningKey(ctx, tenant)
}

// GetSigningKeyByKID counts the call and passes it on.
func (c *CountingPersistence) GetSigningKeyByKID(ctx context.Context, tenant, kid string) (domain.SigningKey, error) {
	c.count("GetSigningKeyByKID")
	return c.Provider.GetSigningKeyByKID(ctx, tenant, kid)
}

// PutSigningKey counts the call and passes it on.
func (c *CountingPersistence) PutSigningKey(ctx context.Context, tenant string, key domain.SigningKey) error {
	c.count("PutSigningKey")
	return c.Provider.PutSigningKey(ctx, tenant, key)
}

// AppendAuditEvent counts the call and passes it on.
func (c *CountingPersistence) AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error {
	c.count("AppendAuditEvent")
	return c.Provider.AppendAuditEvent(ctx, tenant, eventID, at, event, ttl)
}

// ListAuditEvents counts the call and passes it on.
func (c *CountingPersistence) ListAuditEvents(ctx context.Context, tenant string, filter domain.AuditFilter, after string, limit int) ([]domain.AuditEvent, string, error) {
	c.count("ListAuditEvents")
	return c.Provider.ListAuditEvents(ctx, tenant, filter, after, limit)
}

// AcquireLease counts the call and passes it on.
func (c *CountingPersistence) AcquireLease(ctx context.Context, name, holder string, ttl time.Duration) (bool, error) {
	c.count("AcquireLease")
	return c.Provider.AcquireLease(ctx, name, holder, ttl)
}

// Idempotency counts the call and passes it on.
func (c *CountingPersistence) Idempotency() idempotency.Store {
	c.count("Idempotency")
	return c.Provider.Idempotency()
}
