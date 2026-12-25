package functions

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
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
//     were when a function of the name is created again, and a publish of
//     the function still under way stores no version for that one.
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

// writeAttempts bounds how often the delete of a function writes a trigger
// again because another request wrote it between the read and the write.
const writeAttempts = 8

// asRead runs write on rec, a trigger of the function as it was read, and
// reports whether the trigger no longer runs the function: write changed it,
// or it is gone. write writes only while the trigger is still the one it was
// given, and fails with domain.ErrNotFound when another request deleted or
// wrote it since. The trigger is then read again, and write runs on what is
// stored. So the delete of a function never undoes a change of a trigger,
// such as one that points it at another function, nor brings back one that
// was deleted.
func asRead[T any](ctx context.Context, rec T, read func(context.Context, T) (T, error), write func(T) (bool, error)) (bool, error) {
	for range writeAttempts {
		done, err := write(rec)
		if !errors.Is(err, domain.ErrNotFound) {
			return done, err
		}
		rec, err = read(ctx, rec)
		if errors.Is(err, domain.ErrNotFound) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
	return false, cserrors.New(cserrors.CSStorageCASFailed, "a trigger of the function kept changing while the function was deleted")
}

// removeSchedulesOf deletes the schedules that run the function, and their
// rules on the queue.
func (s *Service) removeSchedulesOf(ctx context.Context, id ID) ([]string, error) {
	all, err := s.store.ListAllSchedules(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the schedules: %w", err)
	}
	reread := func(ctx context.Context, rec domain.Schedule) (domain.Schedule, error) {
		return s.store.GetSchedule(ctx, rec.Tenant, rec.Namespace, rec.Name)
	}
	var removed []string
	for _, rec := range all {
		if rec.Tenant != id.Tenant || rec.Namespace != id.Namespace || rec.Ref.Function != id.Name {
			continue
		}
		gone, err := asRead(ctx, rec, reread, func(rec domain.Schedule) (bool, error) {
			if rec.Ref.Function != id.Name {
				return false, nil
			}
			return true, s.store.DeleteScheduleAsRead(ctx, rec)
		})
		if err != nil {
			return removed, fmt.Errorf("delete the schedule %s: %w", rec.Name, err)
		}
		if gone {
			s.unscheduler.Unschedule(ctx, id.Tenant, id.Namespace, rec.Name)
			removed = append(removed, rec.Name)
		}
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
	reread := func(ctx context.Context, rec domain.Subscription) (domain.Subscription, error) {
		return s.store.GetSubscriptionBinding(ctx, id.Tenant, id.Namespace, rec.Name)
	}
	var removed []string
	for _, rec := range all {
		if rec.Ref.Function != id.Name {
			continue
		}
		gone, err := asRead(ctx, rec, reread, func(rec domain.Subscription) (bool, error) {
			if rec.Ref.Function != id.Name {
				return false, nil
			}
			return true, s.store.DeleteSubscriptionBindingAsRead(ctx, rec)
		})
		if err != nil {
			return removed, fmt.Errorf("delete the subscription %s: %w", rec.Name, err)
		}
		if gone {
			removed = append(removed, rec.Name)
		}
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
	reread := func(ctx context.Context, rec domain.WorkerBinding) (domain.WorkerBinding, error) {
		return s.store.GetWorkerBinding(ctx, rec.Tenant, rec.Namespace, rec.Name)
	}
	var changed []string
	for _, rec := range all {
		if rec.Tenant != id.Tenant || rec.Namespace != id.Namespace || !runs(rec, id.Name) {
			continue
		}
		touched, err := asRead(ctx, rec, reread, func(rec domain.WorkerBinding) (bool, error) {
			return s.dropActivitiesOf(ctx, rec, id.Name)
		})
		if err != nil {
			return changed, fmt.Errorf("update the worker binding %s: %w", rec.Name, err)
		}
		if touched {
			changed = append(changed, rec.Name)
		}
	}
	return changed, nil
}

// runs reports whether an activity of the worker binding runs function.
func runs(rec domain.WorkerBinding, function string) bool {
	for _, ref := range rec.ActivityMap {
		if ref.Function == function {
			return true
		}
	}
	return false
}

// dropActivitiesOf removes from a worker binding, as it was read, the
// activities that run function, deleting the binding when none is left, and
// reports whether it had any.
func (s *Service) dropActivitiesOf(ctx context.Context, rec domain.WorkerBinding, function string) (bool, error) {
	kept := maps.Clone(rec.ActivityMap)
	maps.DeleteFunc(kept, func(_ string, ref domain.Ref) bool { return ref.Function == function })
	switch {
	case len(kept) == len(rec.ActivityMap):
		return false, nil
	case len(kept) == 0:
		return true, s.store.DeleteWorkerBindingAsRead(ctx, rec)
	default:
		next := rec
		next.ActivityMap = kept
		return true, s.store.ReplaceWorkerBinding(ctx, rec, next)
	}
}
