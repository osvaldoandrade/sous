package cefasdb

import (
	"context"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// PutSchedule stores a schedule, whatever is stored under its name.
func (s *Store) PutSchedule(ctx context.Context, rec domain.Schedule) error {
	return s.putJSON(ctx, "schedule", schedules.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0)
}

// CreateSchedule stores a new schedule. A name that is taken is
// persistence.ErrExists.
func (s *Store) CreateSchedule(ctx context.Context, rec domain.Schedule) error {
	return s.createJSON(ctx, "schedule", schedules.row(rec.Tenant, rec.Namespace, rec.Name), rec)
}

// ReplaceSchedule stores next in place of read, the schedule as GetSchedule
// returned it. A schedule that is no longer the one that was read, because
// it was deleted or written since, is persistence.ErrNotFound and stays as
// it is.
func (s *Store) ReplaceSchedule(ctx context.Context, read, next domain.Schedule) error {
	return replaceJSON(ctx, s, "schedule", schedules.row(read.Tenant, read.Namespace, read.Name), read, next)
}

// ListAllSchedules reads the schedules of every tenant.
func (s *Store) ListAllSchedules(ctx context.Context) ([]domain.Schedule, error) {
	return listJSON[domain.Schedule](ctx, s, "schedules", schedules)
}

// ListSchedules reads a page of the schedules of a namespace, in the order of
// their names.
func (s *Store) ListSchedules(ctx context.Context, tenant, namespace, after string, limit int) ([]domain.Schedule, string, error) {
	return scanJSON[domain.Schedule](ctx, s, "schedules", span(schedules, tenant, namespace), after, limit, 0, nil)
}

// DeleteSchedule also forgets where the schedule stood, so one created again
// under the same name starts over.
func (s *Store) DeleteSchedule(ctx context.Context, tenant, namespace, name string) error {
	return s.removeRecord(ctx, "schedule", schedules.row(tenant, namespace, name), scheduleInflight.row(tenant, namespace, name))
}

// DeleteScheduleAsRead deletes read, the schedule as GetSchedule returned it,
// and forgets where it stood, as DeleteSchedule does. A schedule that is no
// longer the one that was read, because it was deleted or written since, is
// persistence.ErrNotFound and stays as it is.
func (s *Store) DeleteScheduleAsRead(ctx context.Context, read domain.Schedule) error {
	if _, err := removeJSON(ctx, s, "schedule", schedules.row(read.Tenant, read.Namespace, read.Name), read); err != nil {
		return err
	}
	return writeFailure("schedule", s.db.remove(ctx, scheduleInflight.row(read.Tenant, read.Namespace, read.Name)))
}

// GetSchedule reads a schedule.
func (s *Store) GetSchedule(ctx context.Context, tenant, namespace, name string) (domain.Schedule, error) {
	var rec domain.Schedule
	_, err := s.getJSON(ctx, "schedule", schedules.row(tenant, namespace, name), &rec)
	return rec, err
}

// BeginScheduleRun marks the schedule as running for holder. It returns
// false while another holder's mark is there. Asking again for the same
// holder renews the mark, so a tick that is delivered a second time goes on.
func (s *Store) BeginScheduleRun(ctx context.Context, tenant, namespace, name, holder string, ttl time.Duration) (bool, error) {
	r := row{key: scheduleInflight.row(tenant, namespace, name), attrs: map[string]string{attrHolder: holder}, expires: s.db.expiry(ttl)}
	began, err := s.db.put(ctx, r, s.db.absentOr("holder = :holder", map[string]string{"holder": holder}))
	return began, writeFailure("running tick", err)
}

// EndScheduleRun takes holder's mark away. The mark of another holder, who
// took over after this one's expired, stays.
func (s *Store) EndScheduleRun(ctx context.Context, tenant, namespace, name, holder string) error {
	// A mark that has expired counts as none, and only a conditional write
	// can tell whose mark is there.
	r := row{key: scheduleInflight.row(tenant, namespace, name), attrs: map[string]string{attrHolder: holder}, expires: s.db.now()}
	_, err := s.db.put(ctx, r, condition{expression: "holder = :holder", values: map[string]string{"holder": holder}})
	return writeFailure("running tick", err)
}
