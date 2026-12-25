package schedules

import (
	"context"
	"errors"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/scheduler"
)

// Reconcile keeps the queue producing ticks for exactly the schedules on
// record, every interval until ctx ends. The records are the truth and the
// rules of the queue follow them. Create, Update and Delete tell the queue
// at once; this loop repairs what such a call missed, and gives the
// schedules of an installation that had its own scheduler their rules on
// the queue. It logs when the queue stops and starts following the records.
func (s *Service) Reconcile(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	failing := false
	for {
		err := s.ReconcileOnce(ctx)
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

// ReconcileOnce brings the rules of the queue in line with the records
// once: it puts the rule of every schedule the queue lacks or holds
// otherwise, and deletes the rules of Sous schedules that have no record.
// Rules that are not Sous's are left alone. It goes through every change
// and returns the last error.
//
// Requests change schedules while it works, so it reads the queue first and
// the records after, and reads a record again before it changes its rule:
// what it does to the queue, it does by the record as it is then. A rule it
// read too early costs a call that changes nothing; a record it read too
// early would undo the request.
func (s *Service) ReconcileOnce(ctx context.Context) error {
	queued, err := s.queue.Rules(ctx)
	if err != nil {
		return err
	}
	records, err := s.store.ListAllSchedules(ctx)
	if err != nil {
		return err
	}
	have := make(map[string]scheduler.Rule, len(queued))
	for _, q := range queued {
		have[q.Name] = q
	}
	var failed error
	for _, listed := range records {
		name := scheduler.QueueName(listed.Tenant, listed.Namespace, listed.Name)
		current, exists := have[name]
		if exists && scheduler.SameRule(current, scheduler.RuleOf(listed)) {
			delete(have, name)
			continue
		}
		rec, err := s.store.GetSchedule(ctx, listed.Tenant, listed.Namespace, listed.Name)
		if errors.Is(err, domain.ErrNotFound) {
			// Deleted since it was listed: its rule, if the queue has one,
			// goes below with those that have no record.
			continue
		}
		delete(have, name)
		switch {
		case err != nil:
			failed = err
		case exists && scheduler.SameRule(current, scheduler.RuleOf(rec)):
			// Changed since it was listed, and the queue was told.
		default:
			if err := s.queue.PutRule(ctx, rec); err != nil {
				failed = err
			}
		}
	}
	// What is left has no record: the schedule was deleted.
	for name := range have {
		if !scheduler.IsQueueName(name) {
			continue
		}
		if err := s.queue.DeleteRule(ctx, name); err != nil {
			failed = err
		}
	}
	return failed
}

// alignTimeout bounds the calls of alignOne, which do not end with the
// request that makes them.
const alignTimeout = 10 * time.Second

// alignOne brings the rule of one schedule in line with its record, as
// ReconcileOnce does for all of them: the queue gets the rule of the record
// as it is stored now, or loses the rule when there is no record. A create
// or an update calls it after the queue took its rule and the storage
// refused its record, so that the queue is not left ahead of the records
// until the next reconciliation. It does not end with the request: the rule
// of a request whose caller went away is on the queue all the same. It is
// best effort: what it cannot do, the reconciliation does.
func (s *Service) alignOne(ctx context.Context, tenant, namespace, name string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), alignTimeout)
	defer cancel()
	rec, err := s.store.GetSchedule(ctx, tenant, namespace, name)
	switch {
	case errors.Is(err, domain.ErrNotFound):
		err = s.queue.DeleteRule(ctx, scheduler.QueueName(tenant, namespace, name))
	case err == nil:
		err = s.queue.PutRule(ctx, rec)
	}
	if err != nil {
		s.logger.Warn(ctx, "the queue does not follow the record of a schedule yet: "+err.Error())
	}
}
