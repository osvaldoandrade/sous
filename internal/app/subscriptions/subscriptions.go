// Package subscriptions holds the use cases of subscriptions: bindings that
// run a function once per matching message of a codeQ topic of the tenant.
// The control plane owns the bindings; the invoker reads them and runs
// their consumers.
package subscriptions

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/audit"
	"github.com/osvaldoandrade/sous/internal/app/paging"
	"github.com/osvaldoandrade/sous/internal/domain"
)

// Store keeps the subscriptions. persistence.Provider satisfies it.
type Store interface {
	// CreateSubscriptionBinding stores a new subscription. It fails with
	// domain.ErrExists while another subscription of the tenant has the
	// topic, and while a subscription of the name is there: of creates at
	// once, one stores.
	CreateSubscriptionBinding(ctx context.Context, rec domain.Subscription) error
	// ReplaceSubscriptionBinding stores next in place of read, the
	// subscription as GetSubscriptionBinding returned it, and frees the
	// topic of read when the topic moved. It fails with domain.ErrExists
	// while another subscription of the tenant has the topic of next, and
	// with domain.ErrNotFound, storing nothing, when the subscription is no
	// longer the one that was read: it was deleted, or written, since.
	ReplaceSubscriptionBinding(ctx context.Context, read, next domain.Subscription) error
	// GetSubscriptionBinding fails with domain.ErrNotFound when there is no
	// subscription.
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
// and each would miss the other's share. It refuses a second subscription
// of a name too, so that of creates of one name at once, one stores.
func (s *Service) Create(ctx context.Context, tenant, namespace string, req Request) (domain.Subscription, error) {
	rec, err := s.build(tenant, namespace, req)
	if err != nil {
		return domain.Subscription{}, err
	}
	switch _, err := s.store.GetSubscriptionBinding(ctx, tenant, namespace, rec.Name); {
	case err == nil:
		return domain.Subscription{}, domain.Exists(fmt.Sprintf("a subscription named %q exists: change it with PUT", rec.Name))
	case !errors.Is(err, domain.ErrNotFound):
		return domain.Subscription{}, err
	}
	if err := s.store.CreateSubscriptionBinding(ctx, rec); err != nil {
		return domain.Subscription{}, err
	}
	s.trail.Committed(ctx, audit.Change{
		Tenant:   tenant,
		Action:   "subscription.create",
		Resource: resource(tenant, namespace, rec.Name),
		Detail:   detail(rec),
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

// List returns the page of the subscriptions of the namespace that page
// asks for, in the order of their names, and the cursor of the next page,
// empty after the last. No subscription is an empty page. The store reads
// the namespace in one call, which a namespace's few subscriptions allow.
func (s *Service) List(ctx context.Context, tenant, namespace string, page paging.Request) ([]domain.Subscription, string, error) {
	all, err := s.store.ListSubscriptionBindings(ctx, tenant, namespace)
	if err != nil {
		return nil, "", err
	}
	slices.SortFunc(all, func(a, b domain.Subscription) int { return strings.Compare(a.Name, b.Name) })
	out, next := paging.Slice(all, func(rec domain.Subscription) string { return rec.Name }, page)
	if out == nil {
		out = []domain.Subscription{}
	}
	return out, next, nil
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

// detail is what the audit log tells of a subscription that was created or
// changed.
func detail(rec domain.Subscription) map[string]any {
	return map[string]any{"topic": rec.Topic, "function": rec.Ref.Function, "mode": rec.Mode}
}

// resource names a subscription in the audit log.
func resource(tenant, namespace, name string) string {
	return fmt.Sprintf("subscription://%s/%s/%s", tenant, namespace, name)
}
