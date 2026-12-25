// Package schedules holds the use cases of schedules: creating and deleting
// them, and keeping the queue that produces their ticks in line with their
// records.
package schedules

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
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
// name. A create that asked the queue and did not store its record puts the
// queue back in line with what is stored (alignOne).
func (s *Service) Create(ctx context.Context, tenant, namespace string, req Request) (domain.Schedule, error) {
	if err := Validate(&req); err != nil {
		return domain.Schedule{}, err
	}
	rec := domain.Schedule{
		Tenant:        tenant,
		Namespace:     namespace,
		Name:          req.Name,
		EverySeconds:  req.EverySeconds,
		OverlapPolicy: req.OverlapPolicy,
		Ref:           req.Ref,
		Payload:       req.Payload,
		Enabled:       true,
		CreatedAtMS:   s.now().UnixMilli(),
		Kind:          req.Kind,
		Cron:          req.Cron,
		TZ:            req.TZ,
		JitterMs:      req.JitterMs,
	}
	switch _, err := s.store.GetSchedule(ctx, tenant, namespace, rec.Name); {
	case err == nil:
		return domain.Schedule{}, taken(rec.Name)
	case !errors.Is(err, domain.ErrNotFound):
		return domain.Schedule{}, err
	}
	if err := s.queue.PutRule(ctx, rec); err != nil {
		return domain.Schedule{}, err
	}
	if err := s.store.CreateSchedule(ctx, rec); err != nil {
		// The queue took the rule of a schedule that was not stored.
		s.alignOne(ctx, tenant, namespace, rec.Name)
		if errors.Is(err, domain.ErrExists) {
			return domain.Schedule{}, taken(rec.Name)
		}
		return domain.Schedule{}, err
	}
	s.trail.Committed(ctx, audit.Change{
		Tenant:   tenant,
		Action:   "schedule.create",
		Resource: resource(tenant, namespace, rec.Name),
		Detail:   map[string]any{"every_seconds": rec.EverySeconds, "overlap_policy": rec.OverlapPolicy},
	})
	return rec, nil
}

// taken is the refusal of a name that a schedule has.
func taken(name string) error {
	return domain.Exists(fmt.Sprintf("a schedule named %q exists: delete it first to change it", name))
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
