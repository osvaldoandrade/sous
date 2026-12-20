package subscriptions

import (
	"context"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Update replaces what the subscription with the name consumes and runs:
// its topic, filter, mode, function and concurrency, validated as on create.
// Its name, time of creation and whether it is enabled stay. A subscription
// that does not exist is domain.ErrNotFound. A new topic is claimed as on
// create, so one that another subscription consumes is domain.ErrExists,
// and the topic the subscription leaves is freed for others. The consumer
// of the subscription takes the new settings at its next refresh.
func (s *Service) Update(ctx context.Context, tenant, namespace, name string, req Request) (domain.Subscription, error) {
	req.Name = name
	rec, err := s.build(tenant, namespace, req)
	if err != nil {
		return domain.Subscription{}, err
	}
	current, err := s.store.GetSubscriptionBinding(ctx, tenant, namespace, rec.Name)
	if err != nil {
		return domain.Subscription{}, err
	}
	rec.CreatedAtMS, rec.DeletedAtMS, rec.Enabled = current.CreatedAtMS, current.DeletedAtMS, current.Enabled
	if err := s.store.PutSubscriptionBinding(ctx, rec); err != nil {
		return domain.Subscription{}, err
	}
	change := detail(rec)
	if current.Topic != rec.Topic {
		change["previous_topic"] = current.Topic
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
// audited.
func (s *Service) SetEnabled(ctx context.Context, tenant, namespace, name string, enabled bool) (domain.Subscription, error) {
	if err := domain.ValidateResourceName("subscription", name); err != nil {
		return domain.Subscription{}, err
	}
	rec, err := s.store.GetSubscriptionBinding(ctx, tenant, namespace, name)
	if err != nil || rec.Enabled == enabled {
		return rec, err
	}
	rec.Enabled = enabled
	if err := s.store.PutSubscriptionBinding(ctx, rec); err != nil {
		return domain.Subscription{}, err
	}
	action := "subscription.disable"
	if enabled {
		action = "subscription.enable"
	}
	s.trail.Committed(ctx, audit.Change{Tenant: tenant, Action: action, Resource: resource(tenant, namespace, name), Detail: map[string]any{"topic": rec.Topic}})
	return rec, nil
}
