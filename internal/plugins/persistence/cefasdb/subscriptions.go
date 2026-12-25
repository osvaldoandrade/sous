package cefasdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

const (
	// attrBinding names the subscription that claimed a topic, and attrSince
	// when it did.
	attrBinding = "binding"
	attrSince   = "since"
	// attrClaim tells the claims of one subscription apart: every write of
	// a claim gives it another value.
	attrClaim = "claim"

	// topicClaimGrace is how long a new claim of a topic holds whether or not
	// its subscription is stored yet: the time between the claim and that
	// write, with plenty to spare. An older claim holds while its
	// subscription consumes the topic.
	topicClaimGrace = time.Minute
)

// storedSubscription is a subscription as the store keeps it: the
// subscription, and the claim of its topic that the write that stored it
// made (attrClaim). A delete or a move frees the topic by that claim, so that
// it never frees the claim of a later write of the subscription, such as the
// create of a subscription of the same name and topic that crosses a delete.
// A subscription stored before the claims were kept with it has none, and
// frees its topic by its name, as it always did.
type storedSubscription struct {
	domain.Subscription
	TopicClaim string `json:"topic_claim,omitempty"`
}

// storedSubscriptionOf decodes the row of a subscription as the store keeps
// it.
func storedSubscriptionOf(r row) (storedSubscription, error) {
	var sub storedSubscription
	if err := json.Unmarshal(r.doc, &sub); err != nil {
		return storedSubscription{}, cserrors.Wrap(cserrors.CSStorageReadFailed, "failed to decode subscription binding", err)
	}
	return sub, nil
}

// PutSubscriptionBinding claims the topic of the binding for it, stores the
// binding whatever is stored under its name, and then frees the topic the
// binding consumed before, if it moved.
// codeQ gives each message of a topic to one consumer, so a topic of a tenant
// has one subscription at most: while another holds the topic, the put fails
// with persistence.ErrExists. The claim is one conditional write, so of
// subscriptions created at once, one gets the topic.
func (s *Store) PutSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	var previous storedSubscription
	_, err := s.getJSON(ctx, "subscription binding", subscriptions.row(rec.Tenant, rec.Namespace, rec.Name), &previous)
	if err != nil && !errors.Is(err, persistence.ErrNotFound) {
		return err
	}
	claim, err := s.claimTopic(ctx, rec)
	if err != nil {
		return err
	}
	stored := storedSubscription{Subscription: rec, TopicClaim: claim.id}
	if err := s.putJSON(ctx, "subscription binding", subscriptions.row(rec.Tenant, rec.Namespace, rec.Name), stored, 0); err != nil {
		return err
	}
	if previous.Topic != "" && previous.Topic != rec.Topic {
		return s.releaseTopic(ctx, previous)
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
	was, err := storedSubscriptionOf(stored)
	if err != nil {
		return err
	}
	replaced, err := s.writeBinding(ctx, next, unchanged(stored))
	switch {
	case err != nil:
		return err
	case !replaced:
		return persistence.NotFound(what)
	case was.Topic != next.Topic:
		return s.releaseTopic(ctx, was)
	}
	return nil
}

// writeBinding claims the topic of rec for it and stores rec, with the claim,
// where cond holds of the row stored under its name, and reports whether it
// stored it. When cond does not hold, the topic was claimed for a write that
// did not happen, and the claim is given up (giveUp). A write that fails
// leaves the claim, as the write may have happened; a claim without its
// binding stops holding by itself (topicHeld).
func (s *Store) writeBinding(ctx context.Context, rec domain.Subscription, cond condition) (bool, error) {
	claim, err := s.claimTopic(ctx, rec)
	if err != nil {
		return false, err
	}
	stored := storedSubscription{Subscription: rec, TopicClaim: claim.id}
	written, err := s.putJSONIf(ctx, "subscription binding", subscriptions.row(rec.Tenant, rec.Namespace, rec.Name), stored, cond)
	if err != nil || written {
		return written, err
	}
	return false, s.giveUp(ctx, claim)
}

// topicHolder names a subscription in the claim of its topic. Names never
// contain a slash.
func topicHolder(rec domain.Subscription) string { return rec.Namespace + "/" + rec.Name }

// topicClaim is a claim of a topic as one write made it.
type topicClaim struct {
	key    rowKey
	holder string
	// id is the value of attrClaim that the write gave the claim.
	id string
	// made says that the write made the subscription the holder of a topic
	// that was free, or held by a claim that no longer held. It is false
	// when the subscription held the topic already and the write renewed
	// its claim.
	made bool
}

// claimTopic makes rec the holder of its topic and returns the claim it
// wrote. A claim of another subscription that no longer holds is taken over,
// and a claim of rec that is there is renewed.
func (s *Store) claimTopic(ctx context.Context, rec domain.Subscription) (topicClaim, error) {
	c := topicClaim{key: subscriptionTopics.row(rec.Tenant, rec.Topic), holder: topicHolder(rec), id: uuid.NewString()}
	for {
		claim := row{key: c.key, attrs: map[string]string{attrBinding: c.holder, attrSince: millis(s.db.now()), attrClaim: c.id}}
		claimed, err := s.db.put(ctx, claim, s.db.absent())
		switch {
		case err != nil:
			return topicClaim{}, writeFailure("subscription topic", err)
		case claimed:
			c.made = true
			return c, nil
		}
		stored, found, err := s.db.get(ctx, c.key)
		if err != nil {
			return topicClaim{}, readFailure("subscription topic", err)
		}
		if !found {
			continue // freed in between
		}
		own := stored.attrs[attrBinding] == c.holder
		if !own {
			held, err := s.topicHeld(ctx, rec.Tenant, rec.Topic, stored)
			if err != nil {
				return topicClaim{}, err
			}
			if held {
				return topicClaim{}, persistence.Exists(fmt.Sprintf("topic %s is already consumed by subscription %s", rec.Topic, stored.attrs[attrBinding]))
			}
		}
		taken, err := s.db.put(ctx, claim, unchanged(stored))
		switch {
		case err != nil:
			return topicClaim{}, writeFailure("subscription topic", err)
		case taken:
			c.made = !own
			return c, nil
		}
		// The claim changed since it was read: look at it again.
	}
}

// giveUp frees the topic of a claim that a write made for a record it then
// did not store. It leaves a claim the write only renewed, which the
// subscription had before, and a claim that another write of the
// subscription wrote since: what is stored relies on those, or a write that
// is still to store. Only a conditional write can tell that the claim is
// still the one this write made.
func (s *Store) giveUp(ctx context.Context, c topicClaim) error {
	if !c.made {
		return nil
	}
	freed := row{key: c.key, attrs: map[string]string{attrBinding: c.holder, attrClaim: c.id}, expires: s.db.now()}
	_, err := s.db.put(ctx, freed, condition{expression: attrClaim + " = :claim", values: map[string]string{"claim": c.id}})
	return writeFailure("subscription topic", err)
}

// topicHeld reports whether a claim of a topic still holds: it is recent, so
// its subscription may not be stored yet, or its subscription consumes the
// topic. A claim is left without its subscription when a write of the
// subscription failed, when a write that was refused had only renewed it, or
// when a process stopped between the two writes that remove or move a
// subscription.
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

// releaseTopic frees the topic of sub, a subscription that was deleted or
// moved, by the claim the write that stored it made. It leaves any other
// claim: that of another subscription, and that of a later write of the same
// one, such as the create of a subscription of the same name and topic, or a
// move back to the topic, that crossed the delete or the move. Only a
// conditional write can tell which claim is there. A subscription stored
// without its claim frees the topic by its name.
func (s *Store) releaseTopic(ctx context.Context, sub storedSubscription) error {
	holder := topicHolder(sub.Subscription)
	freed := row{key: subscriptionTopics.row(sub.Tenant, sub.Topic), attrs: map[string]string{attrBinding: holder}, expires: s.db.now()}
	cond := condition{expression: "binding = :binding", values: map[string]string{"binding": holder}}
	if sub.TopicClaim != "" {
		freed.attrs[attrClaim] = sub.TopicClaim
		cond = condition{expression: attrClaim + " = :claim", values: map[string]string{"claim": sub.TopicClaim}}
	}
	_, err := s.db.put(ctx, freed, cond)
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

// DeleteSubscriptionBindingAsRead deletes read, the binding as
// GetSubscriptionBinding returned it, then frees its topic by the claim the
// binding holds it by (releaseTopic). A binding that is no longer the one
// that was read, because it was deleted or written since, is
// persistence.ErrNotFound and stays as it is, with its topic.
func (s *Store) DeleteSubscriptionBindingAsRead(ctx context.Context, read domain.Subscription) error {
	removed, err := removeJSON(ctx, s, "subscription binding", subscriptions.row(read.Tenant, read.Namespace, read.Name), read)
	if err != nil {
		return err
	}
	was, err := storedSubscriptionOf(removed)
	if err != nil {
		return err
	}
	return s.releaseTopic(ctx, was)
}

// DeleteSubscriptionBinding removes the binding, then frees its topic by the
// claim the binding holds it by (releaseTopic).
func (s *Store) DeleteSubscriptionBinding(ctx context.Context, tenant, namespace, name string) error {
	var rec storedSubscription
	if _, err := s.getJSON(ctx, "subscription binding", subscriptions.row(tenant, namespace, name), &rec); err != nil {
		return err
	}
	if err := writeFailure("subscription binding", s.db.remove(ctx, subscriptions.row(tenant, namespace, name))); err != nil {
		return err
	}
	return s.releaseTopic(ctx, rec)
}
