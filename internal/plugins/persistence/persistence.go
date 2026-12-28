// Package persistence defines the state Sous keeps: functions and their
// versions, activations, the data of functions, and the platform's own
// configuration and coordination records.
package persistence

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/idempotency"
)

// ErrNotFound and ErrExists are domain.ErrNotFound and domain.ErrExists: a
// store reports a missing or taken record with them, and the use cases test
// for them without depending on this package.
var (
	ErrNotFound = domain.ErrNotFound
	ErrExists   = domain.ErrExists
)

// NotFound is domain.NotFound.
func NotFound(what string) error { return domain.NotFound(what) }

// Exists is domain.Exists.
func Exists(what string) error { return domain.Exists(what) }

// FunctionReader reads function records. It is the part of Provider that
// RequireLiveFunction needs.
type FunctionReader interface {
	GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error)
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
	// Incarnation is that of the function the publish found live: nothing
	// of the publication is stored for another function of the name.
	Incarnation domain.Incarnation
	DraftID     string
	// Version carries the number that ReserveVersion gave the draft.
	Version domain.Version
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
	// End says that the log is complete and the page reaches its last
	// line. A log is stored whole once its activation finished; before that
	// it reads as the lines written while the function runs, if its log is
	// live, and as empty otherwise, without End. The lines of a run that is
	// over and stored no log end with End too.
	End bool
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
	CreateFunction(ctx context.Context, rec domain.Function) error
	// GetFunction also returns a function that is marked deleted and not
	// yet purged; see RequireLiveFunction.
	GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error)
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

	// The List methods read a page of records, at most limit of them, in a
	// fixed order. after is empty for the first page, and otherwise the
	// next of the page before; a value no List method returned fails with
	// CS_VALIDATION_FAILED. next is empty after the last page.
	//
	// ListFunctions lists the functions of a namespace that are not
	// deleted, by name. ListNamespaces lists, by name, the namespaces of a
	// tenant that hold such a function.
	ListFunctions(ctx context.Context, tenant, namespace, after string, limit int) (functions []domain.Function, next string, err error)
	ListNamespaces(ctx context.Context, tenant, after string, limit int) (namespaces []string, next string, err error)

	// PutDraft stores a draft of the function, as SetAlias sets an alias:
	// only while the function is the one of names, and is not deleted.
	PutDraft(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, draft domain.Draft, ttl time.Duration) error
	GetDraft(ctx context.Context, tenant, namespace, function, draftID string) (domain.Draft, error)
	MarkDraftConsumed(ctx context.Context, tenant, namespace, function, draftID string, ttl time.Duration) error

	// ReserveVersion gives a draft the version number it will be published
	// under. Repeating it returns the same number, so a publish that was
	// interrupted resumes instead of creating a second version.
	ReserveVersion(ctx context.Context, tenant, namespace, function, draftID string) (int64, error)
	// PublishVersion makes a version exist and then moves the alias. The
	// version appears with its bundle and SBOM complete, or not at all, and
	// never changes. Repeating the same publication succeeds. The version
	// appears, and the alias moves, only while the function is the one
	// p.Incarnation names, and is not deleted: a publication whose function
	// is deleted, or deleted and created again, by then fails with
	// ErrNotFound, and no read sees its version, nor the alias moved.
	PublishVersion(ctx context.Context, p Publication) error
	GetVersion(ctx context.Context, tenant, namespace, function string, version int64) (domain.Version, error)
	// ListVersions lists the versions of a function by number, as the List
	// methods above.
	ListVersions(ctx context.Context, tenant, namespace, function, after string, limit int) (versions []domain.Version, next string, err error)
	// GetBundle returns the bundle with this SHA-256, as recorded in the
	// version.
	GetBundle(ctx context.Context, tenant, namespace, function, sha256 string) ([]byte, error)
	GetLatestVersion(ctx context.Context, tenant, namespace, function string) (domain.Version, error)
	GetSBOM(ctx context.Context, tenant, namespace, function string, version int64) ([]byte, error)
	// SetAlias points an alias at a version, only while the function is the
	// one of names, and is not deleted: when the function is deleted, or
	// deleted and created again, by then, it fails with ErrNotFound and no
	// read sees the alias it set.
	SetAlias(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, alias string, version int64) error
	GetAlias(ctx context.Context, tenant, namespace, function, alias string) (domain.Alias, error)
	ListAliases(ctx context.Context, tenant, namespace, function string) ([]domain.Alias, error)
	// DeleteAlias fails with ErrNotFound when there is no such alias.
	DeleteAlias(ctx context.Context, tenant, namespace, function, alias string) error
	ResolveVersion(ctx context.Context, tenant, namespace, function, alias string, version int64) (int64, error)

	// StartActivation records that an activation runs, or with the status
	// queued that it waits on the queue; a queued record is written only
	// where there is no record. It returns false when it writes nothing, as
	// when the queue delivers an invocation twice and the activation already
	// reached its final state.
	StartActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error)
	// CompleteActivation records the final state. It returns false when the
	// activation is not running, so only one execution can complete it.
	CompleteActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error)
	// AbandonActivation records the final state of a queued activation that
	// will not run. It returns false, and writes nothing, when the
	// activation is not queued, as when another delivery started it.
	AbandonActivation(ctx context.Context, rec domain.Activation, ttl time.Duration) (bool, error)
	// GetActivation fails with CS_ACTIVATION_TTL_EXPIRED for a while after a
	// finished activation expired, and as not found otherwise. An activation
	// without a record reads as running while a run of StartLiveLog lasts.
	GetActivation(ctx context.Context, tenant, activationID string) (domain.Activation, error)
	IsActivationTerminal(ctx context.Context, tenant, activationID string) (bool, domain.Activation, error)
	// RecordActivation stores, in one write, an activation that was not
	// recorded when it started: its final state, its log and its entries in
	// the lists of activations. It is for invocations whose caller waits,
	// which nothing delivers a second time.
	RecordActivation(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error
	// RecordActivations stores activations as RecordActivation does, many
	// in one write as far as their rows fit one: an invoker that answered
	// their callers first makes them durable together. The rows of an
	// activation that fit one write are written together, so a write that
	// fails leaves each such activation whole or not there.
	RecordActivations(ctx context.Context, recs []domain.FinishedActivation) error
	// SaveActivationLogs stores, in one write, the log of the activation
	// rec that StartActivation and CompleteActivation recorded, and its
	// entries in the lists of activations.
	SaveActivationLogs(ctx context.Context, rec domain.Activation, logs []string, ttl time.Duration) error
	// ListActivations lists the finished activations of a tenant that
	// filter selects, newest first, as the List methods above. It looks at
	// no more than filter.Scan of them, or limit+1 when that is more, so a
	// page may hold fewer than limit and still have a next.
	ListActivations(ctx context.Context, tenant string, filter domain.ActivationFilter, after string, limit int) (activations []domain.Activation, next string, err error)
	// AppendLiveLog stores lines of the log of an activation that runs, in
	// one write: those of a function whose log is live (domain.LogsLive).
	// ListLogs reads them while the log is not stored whole.
	AppendLiveLog(ctx context.Context, part domain.LiveLogPart) error
	// StartLiveLog records that a run of an activation that is on record
	// only once it ended writes its log live. EndLiveLog says that such a
	// run is over without an end on record, unless another one started
	// since; without it, the run is over at run.Until.
	StartLiveLog(ctx context.Context, run domain.LiveLogRun) error
	EndLiveLog(ctx context.Context, run domain.LiveLogRun) error
	// DropLiveLog removes the lines a run wrote with AppendLiveLog. It is
	// called once the log of the activation is stored whole.
	DropLiveLog(ctx context.Context, tenant, activationID, run string) error
	// ListLogs reads a page of the log of an activation: the log stored
	// whole once the activation finished, or else the lines written while
	// it runs, if any. Those pages say End only at the end of the lines of
	// a run of StartLiveLog that is over: no more will come.
	ListLogs(ctx context.Context, tenant, activationID string, offset, limit int64) (LogPage, error)
	// AppendActivationChild links an activation to the one that triggered
	// it. GetActivationChildren lists the children, oldest first.
	AppendActivationChild(ctx context.Context, tenant, parentID, childID string, ttl time.Duration) error
	GetActivationChildren(ctx context.Context, tenant, parentID string) ([]string, error)

	// The Delete methods of schedules and bindings fail with ErrNotFound
	// when there is no such record. The Put methods store a record whatever
	// is stored under its name; the Create methods store a new one, and fail
	// with ErrExists while a record of the name is there, so that of creates
	// at once one stores. The Replace methods store next in place of read,
	// the record as its Get method returned it, under the same name. They
	// fail with ErrNotFound, and store nothing, when that record is no
	// longer the one stored, because it was deleted or written since: a
	// delete is never undone, and a new Get tells the two apart. The
	// DeleteAsRead methods delete read in the same way, and leave a record
	// that another request wrote since.
	PutSchedule(ctx context.Context, rec domain.Schedule) error
	CreateSchedule(ctx context.Context, rec domain.Schedule) error
	ReplaceSchedule(ctx context.Context, read, next domain.Schedule) error
	GetSchedule(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error)
	// ListSchedules lists the schedules of a namespace by name, as the List
	// methods above.
	ListSchedules(ctx context.Context, tenant, namespace, after string, limit int) (schedules []domain.Schedule, next string, err error)
	ListAllSchedules(ctx context.Context) ([]domain.Schedule, error)
	DeleteSchedule(ctx context.Context, tenant, namespace, name string) error
	DeleteScheduleAsRead(ctx context.Context, read domain.Schedule) error
	// BeginScheduleRun marks a schedule as running for holder, for at most
	// ttl. It returns false while the mark of another holder is there, and
	// renews the mark when asked again for the same holder.
	BeginScheduleRun(ctx context.Context, tenant, namespace, name, holder string, ttl time.Duration) (bool, error)
	// EndScheduleRun removes holder's mark, and no other.
	EndScheduleRun(ctx context.Context, tenant, namespace, name, holder string) error

	PutWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error
	CreateWorkerBinding(ctx context.Context, rec domain.WorkerBinding) error
	ReplaceWorkerBinding(ctx context.Context, read, next domain.WorkerBinding) error
	// GetWorkerBinding fails with ErrNotFound when there is no binding.
	GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error)
	// ListWorkerBindings lists the bindings of a namespace, by name.
	ListWorkerBindings(ctx context.Context, tenant, namespace string) ([]domain.WorkerBinding, error)
	ListAllWorkerBindings(ctx context.Context) ([]domain.WorkerBinding, error)
	DeleteWorkerBinding(ctx context.Context, tenant, namespace, name string) error
	DeleteWorkerBindingAsRead(ctx context.Context, read domain.WorkerBinding) error

	// PutSubscriptionBinding fails with ErrExists while another
	// subscription of the tenant consumes the topic: codeQ would split the
	// messages between them. Of subscriptions put at once, one gets it.
	// CreateSubscriptionBinding and ReplaceSubscriptionBinding claim the
	// topic alike, and free a topic they claimed for a write that did not
	// happen.
	PutSubscriptionBinding(ctx context.Context, rec domain.Subscription) error
	CreateSubscriptionBinding(ctx context.Context, rec domain.Subscription) error
	ReplaceSubscriptionBinding(ctx context.Context, read, next domain.Subscription) error
	GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (domain.Subscription, error)
	ListSubscriptionBindings(ctx context.Context, tenant, namespace string) ([]domain.Subscription, error)
	ListAllSubscriptionBindings(ctx context.Context) ([]domain.Subscription, error)
	DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error
	DeleteSubscriptionBindingAsRead(ctx context.Context, read domain.Subscription) error

	// The data of functions (cs.kv). Each tenant has its own key space. A
	// missing key reads as "".
	KVGet(ctx context.Context, tenant, key string) (string, error)
	KVSet(ctx context.Context, tenant, key, value string, ttl time.Duration) error
	KVDel(ctx context.Context, tenant, key string) error
	// KVIncr adds delta to the integer under key, 0 when it has none, and
	// returns the sum, atomically: of increments at once, each counts. ttl,
	// when positive, is how long a key it creates lives; a key that has a
	// value keeps its expiry. It fails as domain.KVIncrement does, and with
	// domain.KVConflict when it gave up while the key kept changing.
	KVIncr(ctx context.Context, tenant, key string, delta int64, ttl time.Duration) (int64, error)
	// KVSetIf stores value under key, for ttl when it is positive, only when
	// cond holds of the value of the key as it writes, and reports whether
	// it wrote.
	KVSetIf(ctx context.Context, tenant, key, value string, cond domain.KVCondition, ttl time.Duration) (bool, error)

	GetEgressPolicy(ctx context.Context, tenant string) (domain.EgressPolicy, error)
	PutEgressPolicy(ctx context.Context, tenant string, policy domain.EgressPolicy) error
	// GetSigningKey returns the active signing key of a tenant.
	// GetSigningKeyByKID returns the key with that id, active or replaced:
	// PutSigningKey makes a key the active one and keeps every key the
	// tenant had, so that the versions they signed still verify.
	GetSigningKey(ctx context.Context, tenant string) (domain.SigningKey, error)
	GetSigningKeyByKID(ctx context.Context, tenant, kid string) (domain.SigningKey, error)
	PutSigningKey(ctx context.Context, tenant string, key domain.SigningKey) error

	// AppendAuditEvent adds an event to a tenant's audit history.
	// ListAuditEvents lists the events that filter selects, newest first,
	// as ListActivations does.
	AppendAuditEvent(ctx context.Context, tenant, eventID string, at time.Time, event []byte, ttl time.Duration) error
	ListAuditEvents(ctx context.Context, tenant string, filter domain.AuditFilter, after string, limit int) (events []domain.AuditEvent, next string, err error)

	// AcquireLease takes the named lease for holder, or renews it if holder
	// has it. It returns false while somebody else holds it.
	AcquireLease(ctx context.Context, name, holder string, ttl time.Duration) (bool, error)

	// Idempotency holds the answers to requests with an Idempotency-Key.
	Idempotency() idempotency.Store
}
