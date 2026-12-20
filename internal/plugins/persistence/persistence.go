// Package persistence defines the state Sous keeps: functions and their
// versions, activations, the data of functions, and the platform's own
// configuration and coordination records.
package persistence

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
)

// ErrNotFound and ErrExists are the causes of the errors that say a record is
// missing or already there. Code tests for them with errors.Is.
var (
	ErrNotFound = errors.New("no such record")
	ErrExists   = errors.New("the record exists")
)

// NotFound is the error for a record that does not exist or has expired. A
// client receives it as 404 CS_NOT_FOUND.
func NotFound(what string) error {
	return cserrors.Wrap(cserrors.CSNotFound, what+" not found", ErrNotFound)
}

// Exists is the error for a record that cannot be created because another one
// holds its place. A client receives it as 409 CS_IDEMPOTENCY_CONFLICT.
func Exists(what string) error {
	return cserrors.Wrap(cserrors.CSIdempotencyConflict, what, ErrExists)
}

// FunctionReader reads function records. It is the part of Provider that
// RequireLiveFunction needs.
type FunctionReader interface {
	GetFunction(ctx context.Context, tenant, namespace, function string) (api.FunctionRecord, error)
}

// RequireLiveFunction fails with NotFound("function") unless the function
// exists and is not deleted. Every path that runs a function calls it before
// it resolves the version, so that a deleted function runs nowhere, whatever
// of its aliases and versions a delete has not removed yet. It reads one
// record.
func RequireLiveFunction(ctx context.Context, store FunctionReader, tenant, namespace, function string) error {
	rec, err := store.GetFunction(ctx, tenant, namespace, function)
	if err != nil {
		return err
	}
	if rec.DeletedAtMS != nil {
		return NotFound("function")
	}
	return nil
}

// Publication is everything a publish makes durable.
type Publication struct {
	Tenant    string
	Namespace string
	Function  string
	DraftID   string
	// Version carries the number that ReserveVersion gave the draft.
	Version api.VersionRecord
	Bundle  []byte
	SBOM    []byte
	// Alias, if set, points to the version once it is published.
	Alias string
}

// LogPage is a part of an activation's log.
type LogPage struct {
	Lines []string
	// Next is the offset of the line after the page.
	Next int64
	// Truncated says that the log reached the size limit and was cut.
	Truncated bool
}

// Provider is the storage behind every Sous service. All services of an
// installation share it, so each method is safe under concurrent use by
// several processes.
type Provider interface {
	Close() error
	// Ping reports whether the storage can serve this installation now.
	Ping(ctx context.Context) error

	// CreateFunction fails with ErrExists while a record of the function is
	// there, deleted or not.
	CreateFunction(ctx context.Context, rec api.FunctionRecord) error
	// GetFunction also returns a function that is marked deleted and not
	// yet purged; see RequireLiveFunction.
	GetFunction(ctx context.Context, tenant, namespace, function string) (api.FunctionRecord, error)
	// SoftDeleteFunction marks a function deleted, the first step of a
	// delete. It fails with ErrNotFound when there is no record of the
	// function, and succeeds again on a marked one, so that an interrupted
	// delete can be repeated.
	SoftDeleteFunction(ctx context.Context, tenant, namespace, function string, deletedAtMS int64) error
	// PurgeFunction is the last step of a delete: it removes a function
	// marked deleted, with its aliases, versions and drafts, and frees the
	// name. The sequence of version numbers stays, so a function created
	// again under the name never reuses a number. It refuses a function that
	// is not marked, and succeeds when there is nothing left to remove.
	PurgeFunction(ctx context.Context, tenant, namespace, function string) error

	PutDraft(ctx context.Context, tenant, namespace, function string, draft api.DraftRecord, ttl time.Duration) error
	GetDraft(ctx context.Context, tenant, namespace, function, draftID string) (api.DraftRecord, error)
	MarkDraftConsumed(ctx context.Context, tenant, namespace, function, draftID string, ttl time.Duration) error

	// ReserveVersion gives a draft the version number it will be published
	// under. Repeating it returns the same number, so a publish that was
	// interrupted resumes instead of creating a second version.
	ReserveVersion(ctx context.Context, tenant, namespace, function, draftID string) (int64, error)
	// PublishVersion makes a version exist and then moves the alias. The
	// version appears with its bundle and SBOM complete, or not at all, and
	// never changes. Repeating the same publication succeeds.
	PublishVersion(ctx context.Context, p Publication) error
	GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (api.VersionRecord, error)
	// GetBundle returns the bundle with this SHA-256, as recorded in the
	// version.
	GetBundle(ctx context.Context, tenant, namespace, function, sha256 string) ([]byte, error)
	GetLatestVersion(ctx context.Context, tenant, namespace, function string) (api.VersionRecord, error)
	GetSBOM(ctx context.Context, tenant, namespace, function string, version int64) ([]byte, error)
	SetAlias(ctx context.Context, tenant, namespace, function, alias string, version int64) error
	GetAlias(ctx context.Context, tenant, namespace, function, alias string) (api.AliasRecord, error)
	ListAliases(ctx context.Context, tenant, namespace, function string) ([]api.AliasRecord, error)
	ResolveVersion(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error)

	// StartActivation records that an activation runs. It returns false when
	// the activation already reached its final state, which happens when the
	// queue delivers an invocation twice.
	StartActivation(ctx context.Context, rec api.ActivationRecord, ttl time.Duration) (bool, error)
	// CompleteActivation records the final state. It returns false when the
	// activation is not running, so only one execution can complete it.
	CompleteActivation(ctx context.Context, rec api.ActivationRecord, ttl time.Duration) (bool, error)
	// GetActivation fails with CS_ACTIVATION_TTL_EXPIRED for a while after a
	// finished activation expired, and as not found otherwise.
	GetActivation(ctx context.Context, tenant, activationID string) (api.ActivationRecord, error)
	IsActivationTerminal(ctx context.Context, tenant, activationID string) (bool, api.ActivationRecord, error)
	// RecordActivation stores, in one write, an activation that was not
	// recorded when it started: its final state and its log. It is for
	// invocations whose caller waits, which nothing delivers a second time.
	RecordActivation(ctx context.Context, rec api.ActivationRecord, logs []string, ttl time.Duration) error
	// SaveActivationLogs stores the log of an activation that
	// StartActivation and CompleteActivation recorded.
	SaveActivationLogs(ctx context.Context, tenant, activationID string, logs []string, ttl time.Duration) error
	ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (LogPage, error)
	// AppendActivationChild links an activation to the one that triggered
	// it. GetActivationChildren lists the children, oldest first.
	AppendActivationChild(ctx context.Context, tenant, parentID, childID string, ttl time.Duration) error
	GetActivationChildren(ctx context.Context, tenant, parentID string) ([]string, error)

	// The Delete methods of schedules and bindings fail with ErrNotFound
	// when there is no such record.
	PutSchedule(ctx context.Context, rec api.ScheduleRecord) error
	GetSchedule(ctx context.Context, tenant, namespace, name string) (api.ScheduleRecord, error)
	ListAllSchedules(ctx context.Context) ([]api.ScheduleRecord, error)
	DeleteSchedule(ctx context.Context, tenant, namespace, name string) error
	// BeginScheduleRun marks a schedule as running for holder, for at most
	// ttl. It returns false while the mark of another holder is there, and
	// renews the mark when asked again for the same holder.
	BeginScheduleRun(ctx context.Context, tenant, namespace, name, holder string, ttl time.Duration) (bool, error)
	// EndScheduleRun removes holder's mark, and no other.
	EndScheduleRun(ctx context.Context, tenant, namespace, name, holder string) error

	PutWorkerBinding(ctx context.Context, rec api.WorkerBinding) error
	ListAllWorkerBindings(ctx context.Context) ([]api.WorkerBinding, error)
	DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error

	// PutSubscriptionBinding fails with ErrExists while another
	// subscription of the tenant consumes the topic: codeQ would split the
	// messages between them. Of subscriptions put at once, one gets it.
	PutSubscriptionBinding(ctx context.Context, rec api.SubscriptionBinding) error
	GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (api.SubscriptionBinding, error)
	ListSubscriptionBindings(ctx context.Context, tenant, namespace string) ([]api.SubscriptionBinding, error)
	ListAllSubscriptionBindings(ctx context.Context) ([]api.SubscriptionBinding, error)
	DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error

	// The data of functions (cs.kv). Each tenant has its own key space. A
	// missing key reads as "".
	KVGet(ctx context.Context, tenant, key string) (string, error)
	KVSet(ctx context.Context, tenant, key, value string, ttl time.Duration) error
	KVDel(ctx context.Context, tenant, key string) error

	GetEgressPolicy(ctx context.Context, tenant string) (api.EgressPolicy, error)
	PutEgressPolicy(ctx context.Context, tenant string, policy api.EgressPolicy) error
	// GetSigningKey returns the active signing key of a tenant.
	// GetSigningKeyByKID returns the key with that id, active or replaced:
	// PutSigningKey makes a key the active one and keeps every key the
	// tenant had, so that the versions they signed still verify.
	GetSigningKey(ctx context.Context, tenant string) (api.TenantSigningKey, error)
	GetSigningKeyByKID(ctx context.Context, tenant, kid string) (api.TenantSigningKey, error)
	PutSigningKey(ctx context.Context, tenant string, key api.TenantSigningKey) error

	// AppendAuditEvent adds an event to a tenant's audit history.
	// ListAuditEvents returns the newest ones, newest first.
	AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error
	ListAuditEvents(ctx context.Context, tenant string, limit int) ([][]byte, error)

	// AcquireLease takes the named lease for holder, or renews it if holder
	// has it. It returns false while somebody else holds it.
	AcquireLease(ctx context.Context, name, holder string, ttl time.Duration) (bool, error)

	// Idempotency holds the answers to requests with an Idempotency-Key.
	Idempotency() idempotency.Store
}
