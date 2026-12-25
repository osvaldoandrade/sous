package subscriptions

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// changeAttempts bounds how often a change of a subscription starts again
// because another request wrote the subscription between its read and its
// write.
const changeAttempts = 8

// Update replaces what the subscription with the name consumes and runs:
// its topic, filter, mode, function and concurrency, validated as on create.
// Its name, time of creation and whether it is enabled stay. A subscription
// that does not exist is domain.ErrNotFound, and so is one that is deleted
// while it is updated: the delete wins. A new topic is claimed as on
// create, so one that another subscription consumes is domain.ErrExists,
// and the topic the subscription leaves is freed for others. The consumer
// of the subscription takes the new settings at its next refresh.
func (s *Service) Update(ctx context.Context, tenant, namespace, name string, req Request) (domain.Subscription, error) {
	req.Name = name
	rec, err := s.build(tenant, namespace, req)
	if err != nil {
		return domain.Subscription{}, err
	}
	var previous string
	rec, _, err = s.change(ctx, tenant, namespace, rec.Name, func(current domain.Subscription) (domain.Subscription, bool) {
		previous = current.Topic
		rec.CreatedAtMS, rec.DeletedAtMS, rec.Enabled = current.CreatedAtMS, current.DeletedAtMS, current.Enabled
		return rec, true
	})
	if err != nil {
		return domain.Subscription{}, err
	}
	change := detail(rec)
	if previous != rec.Topic {
		change["previous_topic"] = previous
	}
	s.trail.Committed(ctx, audit.Change{Tenant: tenant, Action: "subscription.update", Resource: resource(tenant, namespace, rec.Name), Detail: change})
	return rec, nil
}

// SetEnabled enables or disables the subscription with the name and returns
// it. A disabled subscription runs its function for no message: the
// consumer stops at its next refresh, and the messages wait on the topic.
// Enabled again, it claims its topic again, which is domain.ErrExists when
// another subscription took the topic meanwhile. A subscription already in
// the state asked for is returned as it is, with nothing written or
// audited. One that is deleted meanwhile is domain.ErrNotFound: the delete
// wins.
func (s *Service) SetEnabled(ctx context.Context, tenant, namespace, name string, enabled bool) (domain.Subscription, error) {
	if err := domain.ValidateResourceName("subscription", name); err != nil {
		return domain.Subscription{}, err
	}
	rec, written, err := s.change(ctx, tenant, namespace, name, func(current domain.Subscription) (domain.Subscription, bool) {
		if current.Enabled == enabled {
			return current, false
		}
		current.Enabled = enabled
		return current, true
	})
	if err != nil || !written {
		return rec, err
	}
	action := "subscription.disable"
	if enabled {
		action = "subscription.enable"
	}
	s.trail.Committed(ctx, audit.Change{Tenant: tenant, Action: action, Resource: resource(tenant, namespace, name), Detail: map[string]any{"topic": rec.Topic}})
	return rec, nil
}

// change reads the subscription with the name, stores in its place what
// next makes of it, and returns what it stored and true. When next reports
// false there is nothing to write: change returns the subscription as it is
// and false. The storage writes only while the subscription is the one that
// was read. One that was deleted meanwhile is domain.ErrNotFound and is not
// written back; one that another request wrote meanwhile is read again, and
// next is asked again.
func (s *Service) change(ctx context.Context, tenant, namespace, name string, next func(current domain.Subscription) (domain.Subscription, bool)) (domain.Subscription, bool, error) {
	for range changeAttempts {
		current, err := s.store.GetSubscriptionBinding(ctx, tenant, namespace, name)
		if err != nil {
			return domain.Subscription{}, false, err
		}
		rec, write := next(current)
		if !write {
			return rec, false, nil
		}
		switch err := s.store.ReplaceSubscriptionBinding(ctx, current, rec); {
		case err == nil:
			return rec, true, nil
		case !errors.Is(err, domain.ErrNotFound):
			return domain.Subscription{}, false, err
		}
		// Deleted or written since it was read: the next read tells which.
	}
	return domain.Subscription{}, false, cserrors.New(cserrors.CSStorageCASFailed, "the subscription kept changing while this change was written")
}
