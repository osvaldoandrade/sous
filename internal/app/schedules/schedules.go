// Package schedules holds the use cases of schedules: creating, updating and
// deleting them, and keeping the queue that produces their ticks in line
// with their records.
package schedules

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/scheduler"
)

// Store keeps the records of the schedules. persistence.Provider satisfies
// it.
type Store interface {
	// GetSchedule fails with domain.ErrNotFound when there is no record.
	GetSchedule(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error)
	// CreateSchedule stores a new schedule. It fails with domain.ErrExists
	// while a schedule of the name is there: of creates at once, one stores.
	CreateSchedule(ctx context.Context, rec domain.Schedule) error
	// ReplaceSchedule stores next in place of read, the schedule as
	// GetSchedule returned it. It fails with domain.ErrNotFound, storing
	// nothing, when the schedule is no longer the one that was read: it was
	// deleted, or written, since.
	ReplaceSchedule(ctx context.Context, read, next domain.Schedule) error
	// DeleteSchedule fails with domain.ErrNotFound when there is no record.
	DeleteSchedule(ctx context.Context, tenant, namespace, name string) error
	ListAllSchedules(ctx context.Context) ([]domain.Schedule, error)
}

// Queue is the queue that produces the ticks of the schedules (codeQ), by a
// rule of its own for each schedule, named scheduler.QueueName.
type Queue interface {
	// PutRule makes the queue produce the ticks of rec as its record
	// says, creating or changing its rule. A rule the queue does not
	// accept fails with CS_VALIDATION_FAILED.
	PutRule(ctx context.Context, rec domain.Schedule) error
	// DeleteRule removes the rule with the name. One that does not exist
	// is no error.
	DeleteRule(ctx context.Context, name string) error
	// Rules lists the rules on the queue, of Sous schedules and others.
	Rules(ctx context.Context) ([]scheduler.Rule, error)
}

// Logger is where the use cases tell what they could not do and what
// recovered. *observability.Logger satisfies it.
type Logger interface {
	Info(ctx context.Context, message string)
	Warn(ctx context.Context, message string)
}

// Service holds the use cases of schedules.
type Service struct {
	store  Store
	queue  Queue
	trail  audit.Trail
	logger Logger
	now    func() time.Time
}

// New returns the Service over its ports. now is the clock that stamps new
// schedules; nil means time.Now. A nil trail records nothing.
func New(store Store, queue Queue, trail audit.Trail, logger Logger, now func() time.Time) *Service {
	if trail == nil {
		trail = audit.Discard
	}
	if now == nil {
		now = time.Now
	}
	return &Service{store: store, queue: queue, trail: trail, logger: logger, now: now}
}

// Create validates req and creates the schedule in the namespace. A name
// that is taken is refused with domain.ErrExists, as for subscriptions and
// worker bindings, before the queue is asked: a second schedule under it
// would replace the rule and the ticks of the first. The queue is asked
// next: it is the judge of the rule, and what it refuses is not stored. The
// record is stored last, and only while the name is still free: of creates
// of one name at once, one stores, and the others are refused like any taken
// name, and give the queue the rule of the schedule that was stored back
// (alignOne).
//
// A create whose record the storage failed to answer for leaves its rule on
// the queue: the record may have been stored all the same. When it was not,
// the rule has no record: it removes itself at its first tick, and the
// reconciliation removes it.
func (s *Service) Create(ctx context.Context, tenant, namespace string, req Request) (domain.Schedule, error) {
	if err := Validate(&req); err != nil {
		return domain.Schedule{}, err
	}
	rec := record(tenant, namespace, req)
	rec.Enabled, rec.CreatedAtMS = true, s.now().UnixMilli()
	switch _, err := s.store.GetSchedule(ctx, tenant, namespace, rec.Name); {
	case err == nil:
		return domain.Schedule{}, taken(rec.Name)
	case !errors.Is(err, domain.ErrNotFound):
		return domain.Schedule{}, err
	}
	if err := s.queue.PutRule(ctx, rec); err != nil {
		return domain.Schedule{}, err
	}
	switch err := s.store.CreateSchedule(ctx, rec); {
	case errors.Is(err, domain.ErrExists):
		// Another create took the name after this one found it free, and
		// the queue took the rules of both.
		s.alignOne(ctx, tenant, namespace, rec.Name)
		return domain.Schedule{}, taken(rec.Name)
	case err != nil:
		return domain.Schedule{}, err
	}
	s.committed(ctx, "schedule.create", rec)
	return rec, nil
}

// updateAttempts bounds how often an update of a schedule starts again
// because another request wrote the schedule between its read and its write.
const updateAttempts = 8

// Update replaces what the schedule with the name does: its rule (the
// interval or the cron expression, with its time zone and its jitter), its
// overlap policy, its function and its payload, validated as on create,
// where a field left out takes its default. The name, the time of creation
// and whether the schedule is enabled stay. A schedule that does not exist
// is domain.ErrNotFound: an update creates nothing.
//
// The queue is asked first, as on create: it is the judge of the rule, and
// what it refuses is not stored. The record is then written on the condition
// that it is still the one that was read. A schedule that was deleted
// meanwhile stays deleted, and the update is domain.ErrNotFound; one that
// another request wrote meanwhile is read again, and the update is made on
// it. An update whose record the storage refused, after the queue took its
// rule, puts the queue back in line with what is stored (alignOne), so the
// rule of a schedule that is gone does not stay behind.
//
// An update whose record the storage failed to answer for leaves its rule
// on the queue: the record may have been stored all the same. When it was
// not, the reconciliation gives the queue the rule of the record back.
func (s *Service) Update(ctx context.Context, tenant, namespace, name string, req Request) (domain.Schedule, error) {
	req.Name = name
	if err := Validate(&req); err != nil {
		return domain.Schedule{}, err
	}
	rec, refused, err := s.replace(ctx, tenant, namespace, req)
	if err != nil {
		if refused {
			s.alignOne(ctx, tenant, namespace, req.Name)
		}
		return domain.Schedule{}, err
	}
	s.committed(ctx, "schedule.update", rec)
	return rec, nil
}

// replace reads the schedule that req names, gives the queue the rule req
// makes of it and stores the record in place of the one it read, again when
// another request wrote the schedule in between. With an error it reports
// whether the queue took a rule of the update that is known not to be
// stored: the storage refused every write of its record. A write that
// failed without an answer is not known.
func (s *Service) replace(ctx context.Context, tenant, namespace string, req Request) (domain.Schedule, bool, error) {
	refused := false
	for range updateAttempts {
		current, err := s.store.GetSchedule(ctx, tenant, namespace, req.Name)
		if err != nil {
			return domain.Schedule{}, refused, err
		}
		rec := record(tenant, namespace, req)
		rec.Enabled, rec.CreatedAtMS = current.Enabled, current.CreatedAtMS
		if err := s.queue.PutRule(ctx, rec); err != nil {
			return domain.Schedule{}, refused, err
		}
		switch err := s.store.ReplaceSchedule(ctx, current, rec); {
		case err == nil:
			return rec, false, nil
		case !errors.Is(err, domain.ErrNotFound):
			return domain.Schedule{}, false, err
		}
		// Deleted or written since it was read: the next read tells which.
		refused = true
	}
	return domain.Schedule{}, refused, cserrors.New(cserrors.CSStorageCASFailed, "the schedule kept changing while it was updated")
}

// record is the schedule that a valid request describes, without its state:
// whether it is enabled, and when it was created.
func record(tenant, namespace string, req Request) domain.Schedule {
	return domain.Schedule{
		Tenant:        tenant,
		Namespace:     namespace,
		Name:          req.Name,
		EverySeconds:  req.EverySeconds,
		OverlapPolicy: req.OverlapPolicy,
		Ref:           req.Ref,
		Payload:       req.Payload,
		Kind:          req.Kind,
		Cron:          req.Cron,
		TZ:            req.TZ,
		JitterMs:      req.JitterMs,
	}
}

// committed audits a schedule that was created or updated.
func (s *Service) committed(ctx context.Context, action string, rec domain.Schedule) {
	s.trail.Committed(ctx, audit.Change{
		Tenant:   rec.Tenant,
		Action:   action,
		Resource: resource(rec.Tenant, rec.Namespace, rec.Name),
		Detail:   map[string]any{"every_seconds": rec.EverySeconds, "overlap_policy": rec.OverlapPolicy},
	})
}

// taken is the refusal of a name that a schedule has.
func taken(name string) error {
	return domain.Exists(fmt.Sprintf("a schedule named %q exists: change it with PUT", name))
}

// Delete deletes the schedule and stops its ticks. It does not wait for the
// queue: if the queue cannot be told now, the next tick finds no record and
// removes the rule, and so does the reconciliation.
func (s *Service) Delete(ctx context.Context, tenant, namespace, name string) error {
	if err := domain.ValidateResourceName("schedule", name); err != nil {
		return err
	}
	if err := s.store.DeleteSchedule(ctx, tenant, namespace, name); err != nil {
		return err
	}
	if err := s.queue.DeleteRule(ctx, scheduler.QueueName(tenant, namespace, name)); err != nil {
		s.logger.Warn(ctx, "the queue still produces the ticks of a deleted schedule: "+err.Error())
	}
	s.trail.Committed(ctx, audit.Change{Tenant: tenant, Action: "schedule.delete", Resource: resource(tenant, namespace, name)})
	return nil
}

// resource names a schedule in the audit log.
func resource(tenant, namespace, name string) string {
	return fmt.Sprintf("schedule://%s/%s/%s", tenant, namespace, name)
}
