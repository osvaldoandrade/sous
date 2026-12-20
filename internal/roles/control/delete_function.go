package control

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	cronpkg "github.com/osvaldoandrade/sous/internal/scheduler"
)

// removedTriggers names what a function delete removed besides the function:
// the schedules and subscriptions that ran it, and the worker bindings that
// lost activities, or were deleted when none was left.
type removedTriggers struct {
	schedules, subscriptions, workerBindings []string
}

// detail is the audit detail of the delete.
func (r removedTriggers) detail() map[string]any {
	detail := map[string]any{}
	for key, names := range map[string][]string{"schedules": r.schedules, "subscriptions": r.subscriptions, "worker_bindings": r.workerBindings} {
		if len(names) > 0 {
			detail[key] = names
		}
	}
	if len(detail) == 0 {
		return nil
	}
	return detail
}

// removeFunction stops a function everywhere and frees its name, in three
// steps that a repeated delete resumes where an interrupted one stopped:
//
//  1. The function is marked deleted. From then on no path runs it: each
//     checks persistence.RequireLiveFunction before it resolves a version.
//  2. What triggers it goes: its schedules, with their rules on the queue,
//     its subscriptions, and its activities in worker bindings.
//  3. The function is purged: its aliases, versions and drafts, and its
//     record, which frees the name. Version numbers go on from where they
//     were when a function of the name is created again.
func (s *server) removeFunction(ctx context.Context, tenant, namespace, name string) (removedTriggers, error) {
	if err := s.store.SoftDeleteFunction(ctx, tenant, namespace, name, time.Now().UnixMilli()); err != nil {
		return removedTriggers{}, err
	}
	var (
		removed removedTriggers
		err     error
	)
	if removed.schedules, err = s.removeSchedulesOf(ctx, tenant, namespace, name); err != nil {
		return removed, err
	}
	if removed.subscriptions, err = s.removeSubscriptionsOf(ctx, tenant, namespace, name); err != nil {
		return removed, err
	}
	if removed.workerBindings, err = s.removeActivitiesOf(ctx, tenant, namespace, name); err != nil {
		return removed, err
	}
	return removed, s.store.PurgeFunction(ctx, tenant, namespace, name)
}

func (s *server) removeSchedulesOf(ctx context.Context, tenant, namespace, function string) ([]string, error) {
	all, err := s.store.ListAllSchedules(ctx)
	if err != nil {
		return nil, err
	}
	var removed []string
	for _, rec := range all {
		if rec.Tenant != tenant || rec.Namespace != namespace || rec.Ref.Function != function {
			continue
		}
		if err := ignoreNotFound(s.store.DeleteSchedule(ctx, tenant, namespace, rec.Name)); err != nil {
			return removed, err
		}
		s.unschedule(ctx, tenant, namespace, rec.Name)
		removed = append(removed, rec.Name)
	}
	return removed, nil
}

func (s *server) removeSubscriptionsOf(ctx context.Context, tenant, namespace, function string) ([]string, error) {
	all, err := s.store.ListSubscriptionBindings(ctx, tenant, namespace)
	if err != nil {
		return nil, err
	}
	var removed []string
	for _, rec := range all {
		if rec.FunctionRef.Function != function {
			continue
		}
		if err := ignoreNotFound(s.store.DeleteSubscriptionBinding(ctx, tenant, namespace, rec.Name)); err != nil {
			return removed, err
		}
		removed = append(removed, rec.Name)
	}
	return removed, nil
}

// removeActivitiesOf takes the activities that run the function out of the
// worker bindings of its namespace. A binding left without activities is
// deleted; the others keep serving their other activities.
func (s *server) removeActivitiesOf(ctx context.Context, tenant, namespace, function string) ([]string, error) {
	all, err := s.store.ListAllWorkerBindings(ctx)
	if err != nil {
		return nil, err
	}
	var changed []string
	for _, rec := range all {
		if rec.Tenant != tenant || rec.Namespace != namespace {
			continue
		}
		kept := maps.Clone(rec.ActivityMap)
		maps.DeleteFunc(kept, func(_ string, ref api.WorkerBindingRef) bool { return ref.Function == function })
		switch {
		case len(kept) == len(rec.ActivityMap):
			continue
		case len(kept) == 0:
			err = ignoreNotFound(s.store.DeleteWorkerBinding(ctx, tenant, namespace, rec.Name))
		default:
			rec.ActivityMap = kept
			err = s.store.PutWorkerBinding(ctx, rec)
		}
		if err != nil {
			return changed, err
		}
		changed = append(changed, rec.Name)
	}
	return changed, nil
}

// unschedule stops the ticks of a deleted schedule on the queue. If the queue
// cannot be told now, the next tick finds no record and removes the rule, and
// so does the reconciliation.
func (s *server) unschedule(ctx context.Context, tenant, namespace, name string) {
	if err := s.broker.DeleteSchedule(ctx, cronpkg.QueueName(tenant, namespace, name)); err != nil {
		s.logger.Warn(ctx, "the queue still produces the ticks of a deleted schedule: "+err.Error())
	}
}

// ignoreNotFound treats a record that is already gone as removed.
func ignoreNotFound(err error) error {
	if errors.Is(err, persistence.ErrNotFound) {
		return nil
	}
	return err
}
