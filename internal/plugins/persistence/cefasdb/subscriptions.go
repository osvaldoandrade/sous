package cefasdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

const (
	// attrBinding names the subscription that claimed a topic, and attrSince
	// when it did.
	attrBinding = "binding"
	attrSince   = "since"

	// topicClaimGrace is how long a new claim of a topic holds whether or not
	// its subscription is stored yet: the time between the claim and that
	// write, with plenty to spare. An older claim holds while its
	// subscription consumes the topic.
	topicClaimGrace = time.Minute
)

// PutSubscriptionBinding claims the topic of the binding for it, stores the
// binding whatever is stored under its name, and then frees the topic the
// binding consumed before, if it moved.
// codeQ gives each message of a topic to one consumer, so a topic of a tenant
// has one subscription at most: while another holds the topic, the put fails
// with persistence.ErrExists. The claim is one conditional write, so of
// subscriptions created at once, one gets the topic.
func (s *Store) PutSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	previous, err := s.GetSubscriptionBinding(ctx, rec.Tenant, rec.Namespace, rec.Name)
	if err != nil && !errors.Is(err, persistence.ErrNotFound) {
		return err
	}
	if err := s.claimTopic(ctx, rec); err != nil {
		return err
	}
	if err := s.putJSON(ctx, "subscription binding", subscriptions.row(rec.Tenant, rec.Namespace, rec.Name), rec, 0); err != nil {
		return err
	}
	if previous.Topic != "" && previous.Topic != rec.Topic {
		return s.releaseTopic(ctx, rec.Tenant, previous.Topic, topicHolder(rec))
	}
	return nil
}

// CreateSubscriptionBinding claims the topic of the binding for it and stores
// the binding as a new record. A name that is taken is persistence.ErrExists,
// and so is a topic that another subscription holds: of bindings of one name
// created at once, one is stored.
func (s *Store) CreateSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	created, err := s.writeBinding(ctx, rec, s.db.absent())
	if err != nil || created {
		return err
	}
	return persistence.Exists("subscription binding already exists")
}

// ReplaceSubscriptionBinding claims the topic of next for the binding, stores
// next in place of read, the binding as GetSubscriptionBinding returned it,
// and then frees the topic of read, if the binding moved. A binding that is
// no longer the one that was read, because it was deleted or written since,
// is persistence.ErrNotFound and stays as it is: a delete is never undone.
func (s *Store) ReplaceSubscriptionBinding(ctx context.Context, read, next domain.Subscription) error {
	const what = "subscription binding"
	stored, err := readAs(ctx, s, what, subscriptions.row(read.Tenant, read.Namespace, read.Name), read)
	if err != nil {
		return err
	}
	replaced, err := s.writeBinding(ctx, next, unchanged(stored))
	switch {
	case err != nil:
		return err
	case !replaced:
		return persistence.NotFound(what)
	case read.Topic != next.Topic:
		return s.releaseTopic(ctx, read.Tenant, read.Topic, topicHolder(read))
	}
	return nil
}

// writeBinding claims the topic of rec for it and stores rec where cond holds
// of the row stored under its name, and reports whether it stored it. When
// cond does not hold, the topic was claimed for a write that did not happen:
// it is freed again, unless the binding stored under the name consumes it,
// whose claim it then is. A write that fails leaves the claim, as the write
// may have happened; a claim without its binding stops holding by itself
// (topicHeld).
func (s *Store) writeBinding(ctx context.Context, rec domain.Subscription, cond condition) (bool, error) {
	if err := s.claimTopic(ctx, rec); err != nil {
		return false, err
	}
	written, err := s.putJSONIf(ctx, "subscription binding", subscriptions.row(rec.Tenant, rec.Namespace, rec.Name), rec, cond)
	if err != nil || written {
		return written, err
	}
	stored, err := s.GetSubscriptionBinding(ctx, rec.Tenant, rec.Namespace, rec.Name)
	switch {
	case errors.Is(err, persistence.ErrNotFound):
	case err != nil:
		return false, err
	case stored.Topic == rec.Topic:
		return false, nil
	}
	return false, s.releaseTopic(ctx, rec.Tenant, rec.Topic, topicHolder(rec))
}

// topicHolder names a subscription in the claim of its topic. Names never
// contain a slash.
func topicHolder(rec domain.Subscription) string { return rec.Namespace + "/" + rec.Name }

// claimTopic makes rec the holder of its topic. A claim of another
// subscription that no longer holds is taken over.
func (s *Store) claimTopic(ctx context.Context, rec domain.Subscription) error {
	key := subscriptionTopics.row(rec.Tenant, rec.Topic)
	mine := map[string]string{attrBinding: topicHolder(rec)}
	for {
		claim := row{key: key, attrs: map[string]string{attrBinding: mine[attrBinding], attrSince: millis(s.db.now())}}
		claimed, err := s.db.put(ctx, claim, s.db.absentOr("binding = :binding", mine))
		if err != nil || claimed {
			return writeFailure("subscription topic", err)
		}
		stored, found, err := s.db.get(ctx, key)
		if err != nil {
			return readFailure("subscription topic", err)
		}
		if !found {
			continue // freed in between
		}
		held, err := s.topicHeld(ctx, rec.Tenant, rec.Topic, stored)
		if err != nil {
			return err
		}
		if held {
			return persistence.Exists(fmt.Sprintf("topic %s is already consumed by subscription %s", rec.Topic, stored.attrs[attrBinding]))
		}
		taken, err := s.db.put(ctx, claim, unchanged(stored))
		if err != nil || taken {
			return writeFailure("subscription topic", err)
		}
		// The claim changed since it was read: look at it again.
	}
}

// topicHeld reports whether a claim of a topic still holds: it is recent, so
// its subscription may not be stored yet, or its subscription consumes the
// topic. A claim outlives its subscription only when a process stopped
// between the two writes that remove or move one.
func (s *Store) topicHeld(ctx context.Context, tenant, topic string, claim row) (bool, error) {
	if claim.attrs[attrSince] > millis(s.db.now().Add(-topicClaimGrace)) {
		return true, nil
	}
	namespace, name, _ := strings.Cut(claim.attrs[attrBinding], "/")
	holder, err := s.GetSubscriptionBinding(ctx, tenant, namespace, name)
	if errors.Is(err, persistence.ErrNotFound) {
		return false, nil
	}
	return err == nil && holder.Enabled && holder.Topic == topic, err
}

// releaseTopic frees a topic that holder claimed, and leaves the claim of any
// other subscription. Only a conditional write can tell whose claim is there.
func (s *Store) releaseTopic(ctx context.Context, tenant, topic, holder string) error {
	freed := row{key: subscriptionTopics.row(tenant, topic), attrs: map[string]string{attrBinding: holder}, expires: s.db.now()}
	_, err := s.db.put(ctx, freed, condition{expression: "binding = :binding", values: map[string]string{"binding": holder}})
	return writeFailure("subscription topic", err)
}

// GetSubscriptionBinding reads a subscription.
func (s *Store) GetSubscriptionBinding(ctx context.Context, tenant, namespace, name string) (domain.Subscription, error) {
	var rec domain.Subscription
	_, err := s.getJSON(ctx, "subscription binding", subscriptions.row(tenant, namespace, name), &rec)
	return rec, err
}

// ListSubscriptionBindings reads the subscriptions of a namespace.
func (s *Store) ListSubscriptionBindings(ctx context.Context, tenant, namespace string) ([]domain.Subscription, error) {
	return listJSON[domain.Subscription](ctx, s, "subscription bindings", subscriptions, tenant, namespace)
}

// ListAllSubscriptionBindings reads the subscriptions of every tenant.
func (s *Store) ListAllSubscriptionBindings(ctx context.Context) ([]domain.Subscription, error) {
	return listJSON[domain.Subscription](ctx, s, "subscription bindings", subscriptions)
}

// DeleteSubscriptionBinding removes the binding, then frees its topic.
func (s *Store) DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error {
	rec, err := s.GetSubscriptionBinding(ctx, tenant, namespace, name)
	if err != nil {
		return err
	}
	if err := writeFailure("subscription binding", s.db.remove(ctx, subscriptions.row(tenant, namespace, name))); err != nil {
		return err
	}
	return s.releaseTopic(ctx, tenant, rec.Topic, topicHolder(rec))
}
