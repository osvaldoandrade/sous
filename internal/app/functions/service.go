// Package functions holds the use cases of a function's lifecycle: create,
// read and delete it, and upload the drafts that a publish turns into
// versions. The invariants they keep are documented in
// wiki/Reference-Entity-State-Machines.md ("Lifecycle invariants"):
//
//   - Create is idempotent on identical (runtime, entry, handler). A
//     re-create with conflicting attributes returns CS_ALREADY_EXISTS
//     (HTTP 409).
//   - Draft uploads are independent. Concurrent uploads for the same
//     function return distinct draft IDs and each carries its own TTL
//     window (defaulting to limits.DefaultDraftTTLSeconds).
//   - Delete stops the function on every path and frees its name (see
//     Service.Delete). Drafts, publishes and aliases need a function that
//     exists and is not deleted: they take a Live, which only Service.Live
//     gives. A Live names the incarnation of the function it found, so that
//     a publish stores nothing for a function created again under the name
//     while it ran.
//
// Errors use the typed CS_* codes of internal/errors, so that the status a
// client receives is uniform.
package functions

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// ID names a function: its tenant, its namespace and its name.
type ID struct {
	Tenant    string
	Namespace string
	Name      string
}

// FunctionStore keeps the records of functions.
type FunctionStore interface {
	// CreateFunction fails with domain.ErrExists while a record of the
	// function is there, deleted or not.
	CreateFunction(ctx context.Context, rec domain.Function) error
	GetFunction(ctx context.Context, tenant, namespace, function string) (domain.Function, error)
	SoftDeleteFunction(ctx context.Context, tenant, namespace, function string, deletedAtMS int64) error
	PurgeFunction(ctx context.Context, tenant, namespace, function string) error
}

// DraftStore keeps the drafts of functions.
type DraftStore interface {
	// PutDraft takes effect only on the function of names, live: when it is
	// deleted, or deleted and created again, by then, PutDraft fails with
	// domain.ErrNotFound.
	PutDraft(ctx context.Context, tenant, namespace, function string, of domain.Incarnation, draft domain.Draft, ttl time.Duration) error
}

// PublishedReader reads what a function has published.
type PublishedReader interface {
	ListAliases(ctx context.Context, tenant, namespace, function string) ([]domain.Alias, error)
	// GetLatestVersion fails with domain.ErrNotFound when the function has
	// published no version.
	GetLatestVersion(ctx context.Context, tenant, namespace, function string) (domain.Version, error)
	GetSBOM(ctx context.Context, tenant, namespace, function string, version int64) ([]byte, error)
}

// TriggerStore keeps what runs a function: schedules, codeQ subscriptions
// and Cadence worker bindings. Its Get methods fail with domain.ErrNotFound
// when there is no such record. Its writes take the record as it was read,
// and take effect only while it is still the one stored: one that another
// request deleted or wrote since fails with domain.ErrNotFound and stays as
// that request left it.
type TriggerStore interface {
	ListAllSchedules(ctx context.Context) ([]domain.Schedule, error)
	GetSchedule(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error)
	DeleteScheduleAsRead(ctx context.Context, read domain.Schedule) error
	ListSubscriptionBindings(ctx context.Context, tenant, namespace string) ([]domain.Subscription, error)
	GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (domain.Subscription, error)
	DeleteSubscriptionBindingAsRead(ctx context.Context, read domain.Subscription) error
	ListAllWorkerBindings(ctx context.Context) ([]domain.WorkerBinding, error)
	GetWorkerBinding(ctx context.Context, tenant, namespace, name string) (domain.WorkerBinding, error)
	ReplaceWorkerBinding(ctx context.Context, read, next domain.WorkerBinding) error
	DeleteWorkerBindingAsRead(ctx context.Context, read domain.WorkerBinding) error
}

// Store is the storage the use cases of this package need.
type Store interface {
	FunctionStore
	DraftStore
	PublishedReader
	TriggerStore
}

// Unscheduler stops the ticks that the queue produces for a schedule. It is
// best effort: a rule the queue keeps finds no record at its next tick and
// is removed then.
type Unscheduler interface {
	Unschedule(ctx context.Context, tenant, namespace, schedule string)
}

// UnscheduleFunc is a function that is an Unscheduler.
type UnscheduleFunc func(ctx context.Context, tenant, namespace, schedule string)

// Unschedule calls f.
func (f UnscheduleFunc) Unschedule(ctx context.Context, tenant, namespace, schedule string) {
	f(ctx, tenant, namespace, schedule)
}

// Options are the limits and sources of the use cases.
type Options struct {
	// DraftTTL is how long an uploaded draft can be published.
	DraftTTL time.Duration
	// MaxBundleBytes is the largest bundle a draft may make.
	MaxBundleBytes int
	// Now tells the time; time.Now when nil.
	Now func() time.Time
	// NewID returns a new random token, for a draft ID or the generation
	// of a function; 32 random hex digits when nil.
	NewID func() string
}

// Service runs the use cases of a function's lifecycle.
type Service struct {
	store       Store
	unscheduler Unscheduler
	opts        Options
}

// New returns the use cases over store. unscheduler takes the deleted
// schedules of a deleted function off the queue.
func New(store Store, unscheduler Unscheduler, opts Options) *Service {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.NewID == nil {
		opts.NewID = randomHex
	}
	return &Service{store: store, unscheduler: unscheduler, opts: opts}
}

// Live is a function that was found to exist and not be deleted. The use
// cases that add to a function take one, so the function is checked before
// they read anything else of the request: a request for a function that is
// not there is answered as not found whatever else it carries.
type Live struct {
	id ID
	// runtime is the runtime the versions of the function run on.
	runtime string
	// incarnation tells the function found apart from the others of its
	// name.
	incarnation domain.Incarnation
}

// ID returns the name of the function.
func (l Live) ID() ID { return l.id }

// Incarnation returns what tells the function found apart from those that
// had its name before it, or have it after its delete.
func (l Live) Incarnation() domain.Incarnation { return l.incarnation }

// Runtime returns the runtime the versions of the function run on: cs-js
// for a function whose record names none, as one created before functions
// had a runtime.
func (l Live) Runtime() string { return domain.NormalizeRuntime(l.runtime) }

// Live returns the function id when it exists and is not deleted, and
// domain.NotFound("function") when it is deleted. It reads one record.
// Drafts, publishes and alias changes take what it returns, so a function
// whose delete has started gets none of them, whatever of its aliases and
// versions the delete has not removed yet.
func (s *Service) Live(ctx context.Context, id ID) (Live, error) {
	rec, err := s.store.GetFunction(ctx, id.Tenant, id.Namespace, id.Name)
	if err != nil {
		return Live{}, err
	}
	if rec.DeletedAtMS != nil {
		return Live{}, domain.NotFound("function")
	}
	return Live{id: id, runtime: rec.Runtime, incarnation: rec.Incarnation()}, nil
}

// randomHex returns 32 random hex digits.
func randomHex() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails.
	return hex.EncodeToString(b[:])
}
