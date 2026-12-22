package functions

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// Removed names what a function delete removed besides the function: the
// schedules and subscriptions that ran it, and the worker bindings that lost
// activities, or were deleted when none was left.
type Removed struct {
	Schedules      []string
	Subscriptions  []string
	WorkerBindings []string
}

// Delete stops a function everywhere and frees its name, in three steps that
// a repeated delete resumes where an interrupted one stopped:
//
//  1. The function is marked deleted. From then on no path runs it: each
//     checks that the function is live (Service.Live) before it resolves a
//     version.
//  2. What triggers it goes: its schedules, with their rules on the queue,
//     its subscriptions, and its activities in worker bindings.
//  3. The function is purged: its aliases, versions and drafts, and its
//     record, which frees the name. Version numbers go on from where they
//     were when a function of the name is created again.
func (s *Service) Delete(ctx context.Context, id ID) (Removed, error) {
	if err := s.store.SoftDeleteFunction(ctx, id.Tenant, id.Namespace, id.Name, s.opts.Now().UnixMilli()); err != nil {
		return Removed{}, fmt.Errorf("mark the function deleted: %w", err)
	}
	var (
		removed Removed
		err     error
	)
	if removed.Schedules, err = s.removeSchedulesOf(ctx, id); err != nil {
		return removed, err
	}
	if removed.Subscriptions, err = s.removeSubscriptionsOf(ctx, id); err != nil {
		return removed, err
	}
	if removed.WorkerBindings, err = s.removeActivitiesOf(ctx, id); err != nil {
		return removed, err
	}
	if err := s.store.PurgeFunction(ctx, id.Tenant, id.Namespace, id.Name); err != nil {
		return removed, fmt.Errorf("purge the function: %w", err)
	}
	return removed, nil
}

// removeSchedulesOf deletes the schedules that run the function, and their
// rules on the queue.
func (s *Service) removeSchedulesOf(ctx context.Context, id ID) ([]string, error) {
	all, err := s.store.ListAllSchedules(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the schedules: %w", err)
	}
	var removed []string
	for _, rec := range all {
		if rec.Tenant != id.Tenant || rec.Namespace != id.Namespace || rec.Ref.Function != id.Name {
			continue
		}
		if err := ignoreNotFound(s.store.DeleteSchedule(ctx, id.Tenant, id.Namespace, rec.Name)); err != nil {
			return removed, fmt.Errorf("delete the schedule %s: %w", rec.Name, err)
		}
		s.unscheduler.Unschedule(ctx, id.Tenant, id.Namespace, rec.Name)
		removed = append(removed, rec.Name)
	}
	return removed, nil
}

// removeSubscriptionsOf deletes the codeQ subscriptions that run the
// function.
func (s *Service) removeSubscriptionsOf(ctx context.Context, id ID) ([]string, error) {
	all, err := s.store.ListSubscriptionBindings(ctx, id.Tenant, id.Namespace)
	if err != nil {
		return nil, fmt.Errorf("list the subscriptions: %w", err)
	}
	var removed []string
	for _, rec := range all {
		if rec.Ref.Function != id.Name {
			continue
		}
		if err := ignoreNotFound(s.store.DeleteSubscriptionBinding(ctx, id.Tenant, id.Namespace, rec.Name)); err != nil {
			return removed, fmt.Errorf("delete the subscription %s: %w", rec.Name, err)
		}
		removed = append(removed, rec.Name)
	}
	return removed, nil
}

// removeActivitiesOf takes the activities that run the function out of the
// worker bindings of its namespace. A binding left without activities is
// deleted; the others keep serving their other activities.
func (s *Service) removeActivitiesOf(ctx context.Context, id ID) ([]string, error) {
	all, err := s.store.ListAllWorkerBindings(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the worker bindings: %w", err)
	}
	var changed []string
	for _, rec := range all {
		if rec.Tenant != id.Tenant || rec.Namespace != id.Namespace {
			continue
		}
		touched, err := s.dropActivitiesOf(ctx, rec, id.Name)
		if err != nil {
			return changed, fmt.Errorf("update the worker binding %s: %w", rec.Name, err)
		}
		if touched {
			changed = append(changed, rec.Name)
		}
	}
	return changed, nil
}

// dropActivitiesOf removes from a worker binding the activities that run
// function, deleting the binding when none is left, and reports whether it
// had any.
func (s *Service) dropActivitiesOf(ctx context.Context, rec domain.WorkerBinding, function string) (bool, error) {
	kept := maps.Clone(rec.ActivityMap)
	maps.DeleteFunc(kept, func(_ string, ref domain.Ref) bool { return ref.Function == function })
	switch {
	case len(kept) == len(rec.ActivityMap):
		return false, nil
	case len(kept) == 0:
		return true, ignoreNotFound(s.store.DeleteWorkerBinding(ctx, rec.Tenant, rec.Namespace, rec.Name))
	default:
		rec.ActivityMap = kept
		return true, s.store.PutWorkerBinding(ctx, rec)
	}
}

// ignoreNotFound treats a record that is already gone as removed.
func ignoreNotFound(err error) error {
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	return err
}
