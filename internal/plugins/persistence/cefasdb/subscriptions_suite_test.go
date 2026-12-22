package cefasdb

import (
	"context"
	"errors"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
)

// A disabled subscription consumes nothing, so it keeps its topic only for
// the grace of its last claim: then another subscription may take the topic.
// Enabled again, a subscription claims its topic back while it is free, and
// is refused while another holds it. This is what :disable and :enable of a
// subscription write.
func testDisabledSubscriptionTopics(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	binding := func(name, topic string, enabled bool) domain.Subscription {
		return domain.Subscription{Tenant: tenant, Namespace: "default", Name: name, Topic: topic, Enabled: enabled}
	}
	check(t, a.PutSubscriptionBinding(ctx, binding("paused", "orders", true)))
	check(t, a.PutSubscriptionBinding(ctx, binding("paused", "orders", false)))
	if err := b.PutSubscriptionBinding(ctx, binding("other", "orders", true)); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("a subscription to the topic of one disabled a moment ago: err = %v, want the claim to hold", err)
	}
	check(t, later(b, 2*topicClaimGrace).PutSubscriptionBinding(ctx, binding("other", "orders", true)))
	if err := later(a, 2*topicClaimGrace).PutSubscriptionBinding(ctx, binding("paused", "orders", true)); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("enabling a subscription whose topic another took: err = %v", err)
	}
	if got := must(a.GetSubscriptionBinding(ctx, tenant, "default", "paused")); got.Enabled {
		t.Fatalf("a refused enable stored %+v", got)
	}

	check(t, a.PutSubscriptionBinding(ctx, binding("idle", "invoices", true)))
	check(t, a.PutSubscriptionBinding(ctx, binding("idle", "invoices", false)))
	check(t, later(a, 2*topicClaimGrace).PutSubscriptionBinding(ctx, binding("idle", "invoices", true)))
	if err := later(b, 4*topicClaimGrace).PutSubscriptionBinding(ctx, binding("late", "invoices", true)); !errors.Is(err, persistence.ErrExists) {
		t.Fatalf("a subscription to the topic of one enabled again: err = %v", err)
	}
}
