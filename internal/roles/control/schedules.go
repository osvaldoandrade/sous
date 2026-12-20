package control

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/schedules"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

// scheduleReconcileInterval is how often the schedules of the queue are
// compared with the records.
const scheduleReconcileInterval = time.Minute

// scheduleService is the use case of schedules, over the storage and the queue of
// the server.
func (s *server) scheduleService() *schedules.Service {
	return schedules.New(s.store, scheduleQueue{broker: s.broker}, s.trail(), s.logger, time.Now)
}

// reconcileSchedules keeps the queue producing ticks for exactly the
// schedules on record, until ctx ends (schedules.Service.Reconcile).
func (s *server) reconcileSchedules(ctx context.Context, every time.Duration) {
	s.scheduleService().Reconcile(ctx, every)
}

// scheduleQueue is the queue of the schedules use case on the broker: each
// schedule is a schedule of the broker, named cronpkg.QueueName, whose
// messages are its ticks.
type scheduleQueue struct {
	broker messaging.Provider
}

// PutRule creates or changes the schedule of the broker for rec.
func (q scheduleQueue) PutRule(ctx context.Context, rec domain.Schedule) error {
	return q.broker.PutSchedule(ctx, cronpkg.ForQueue(rec))
}

// DeleteRule removes the schedule of the broker with the name.
func (q scheduleQueue) DeleteRule(ctx context.Context, name string) error {
	return q.broker.DeleteSchedule(ctx, name)
}

// Rules lists the schedules of the broker.
func (q scheduleQueue) Rules(ctx context.Context) ([]cronpkg.Rule, error) {
	listed, err := q.broker.ListSchedules(ctx)
	if err != nil {
		return nil, err
	}
	rules := make([]cronpkg.Rule, 0, len(listed))
	for _, s := range listed {
		rules = append(rules, cronpkg.Listed(s))
	}
	return rules, nil
}
