package control

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

// scheduleReconcileInterval is how often the schedules of the queue are
// compared with the records.
const scheduleReconcileInterval = time.Minute

// reconcileSchedules keeps the queue producing ticks for exactly the
// schedules on record, until ctx ends. The records are the truth and the
// rules of the queue follow them. The handlers tell the queue at once when a
// schedule is created or deleted; this loop repairs what such a call missed,
// and gives the schedules of an installation that had its own scheduler
// their rules on the queue.
func (s *server) reconcileSchedules(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	failing := false
	for {
		err := s.reconcileSchedulesOnce(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil && !failing:
			s.logger.Warn(ctx, "cannot bring the schedules of the queue in line with the records, retrying: "+err.Error())
		case err == nil && failing:
			s.logger.Info(ctx, "the schedules of the queue are in line with the records again")
		}
		failing = err != nil
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *server) reconcileSchedulesOnce(ctx context.Context) error {
	records, err := s.store.ListAllSchedules(ctx)
	if err != nil {
		return err
	}
	queued, err := s.broker.ListSchedules(ctx)
	if err != nil {
		return err
	}
	have := make(map[string]messaging.Schedule, len(queued))
	for _, q := range queued {
		have[q.Name] = q
	}
	var failed error
	for _, rec := range records {
		want := cronpkg.ForQueue(rec)
		current, exists := have[want.Name]
		delete(have, want.Name)
		if exists && cronpkg.SameRule(current, want) {
			continue
		}
		if err := s.broker.PutSchedule(ctx, want); err != nil {
			failed = err
		}
	}
	// What is left has no record: the schedule was deleted.
	for name := range have {
		if !cronpkg.IsQueueName(name) {
			continue
		}
		if err := s.broker.DeleteSchedule(ctx, name); err != nil {
			failed = err
		}
	}
	return failed
}
