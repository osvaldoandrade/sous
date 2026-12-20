// Package subscriptions holds the use cases of subscriptions: bindings that
// run a function once per matching message of a codeQ topic of the tenant.
// The control plane owns the bindings; the invoker reads them and runs
// their consumers.
package subscriptions

import (
	"context"
	"fmt"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Store keeps the subscriptions. persistence.Provider satisfies it.
type Store interface {
	// PutSubscriptionBinding fails with domain.ErrExists while another
	// subscription of the tenant has the topic.
	PutSubscriptionBinding(ctx context.Context, rec domain.Subscription) error
	GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (domain.Subscription, error)
	ListSubscriptionBindings(ctx context.Context, tenant, namespace string) ([]domain.Subscription, error)
	// DeleteSubscriptionBinding fails with domain.ErrNotFound when there
	// is no subscription.
	DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error
}

// FilterCheck reports why a filter expression is not one the consumers can
// evaluate, or nil when it is.
type FilterCheck func(filter string) error

// Options are the settings of subscriptions.
type Options struct {
	// PoolDefault is the number of messages in flight of an unordered
	// subscription that asks for none; 0 or less means 4.
	PoolDefault int
	// Now is the clock that stamps new subscriptions: time.Now when nil.
	Now func() time.Time
}

// Service holds the use cases of subscriptions.
type Service struct {
	store       Store
	checkFilter FilterCheck
	trail       audit.Trail
	opts        Options
}

// New returns the Service over its ports. checkFilter, which must not be
// nil, is the grammar of the consumers' filters. A nil trail records
// nothing.
func New(store Store, checkFilter FilterCheck, trail audit.Trail, opts Options) *Service {
	if trail == nil {
		trail = audit.Discard
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.PoolDefault <= 0 {
		opts.PoolDefault = defaultPool
	}
	return &Service{store: store, checkFilter: checkFilter, trail: trail, opts: opts}
}

// Create validates req and creates the subscription in the namespace. The
// storage refuses a second subscription to a topic (409): codeQ gives each
// message to one consumer, so two subscriptions would split the messages
// and each would miss the other's share.
func (s *Service) Create(ctx context.Context, tenant, namespace string, req Request) (domain.Subscription, error) {
	rec, err := s.build(tenant, namespace, req)
	if err != nil {
		return domain.Subscription{}, err
	}
	if err := s.store.PutSubscriptionBinding(ctx, rec); err != nil {
		return domain.Subscription{}, err
	}
	s.trail.Committed(ctx, audit.Change{
		Tenant:   tenant,
		Action:   "subscription.create",
		Resource: resource(tenant, namespace, rec.Name),
		Detail:   map[string]any{"topic": rec.Topic, "function": rec.Ref.Function, "mode": rec.Mode},
	})
	return rec, nil
}

// Get returns the subscription with the name.
func (s *Service) Get(ctx context.Context, tenant, namespace, name string) (domain.Subscription, error) {
	if err := domain.ValidateResourceName("subscription", name); err != nil {
		return domain.Subscription{}, err
	}
	return s.store.GetSubscriptionBinding(ctx, tenant, namespace, name)
}

// List returns the subscriptions of the namespace; none is an empty list.
func (s *Service) List(ctx context.Context, tenant, namespace string) ([]domain.Subscription, error) {
	out, err := s.store.ListSubscriptionBindings(ctx, tenant, namespace)
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = []domain.Subscription{}
	}
	return out, nil
}

// Delete deletes the subscription with the name.
func (s *Service) Delete(ctx context.Context, tenant, namespace, name string) error {
	if err := domain.ValidateResourceName("subscription", name); err != nil {
		return err
	}
	if err := s.store.DeleteSubscriptionBinding(ctx, tenant, namespace, name); err != nil {
		return err
	}
	s.trail.Committed(ctx, audit.Change{Tenant: tenant, Action: "subscription.delete", Resource: resource(tenant, namespace, name)})
	return nil
}

// resource names a subscription in the audit log.
func resource(tenant, namespace, name string) string {
	return fmt.Sprintf("subscription://%s/%s/%s", tenant, namespace, name)
}
