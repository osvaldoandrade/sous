package cefasdb

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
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

// taken reports whether err is the refusal of a name or a topic that is
// taken, and passes any other error on.
func taken(err error) (bool, error) {
	if errors.Is(err, persistence.ErrExists) && codeOf(err) == cserrors.CSAlreadyExists {
		return true, nil
	}
	return false, err
}

// A subscription is created where its name is free, and once: of creates of
// one name at once, one stores its subscription and keeps its topic. The
// others are told that the name is taken and leave nothing behind: the topic
// each claimed for a write that did not happen is free at once.
func testCreateSubscription(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	binding := func(name, topic string) domain.Subscription {
		return domain.Subscription{Tenant: tenant, Namespace: "default", Name: name, Topic: topic, Enabled: true}
	}
	var mu sync.Mutex
	won := -1
	created := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		refused, err := taken(s.CreateSubscriptionBinding(ctx, binding("same", fmt.Sprint("topic-", i))))
		if err == nil && !refused {
			mu.Lock()
			won = i
			mu.Unlock()
		}
		return err == nil && !refused, err
	})
	if created != 1 {
		t.Fatalf("%d of 16 concurrent creates of one name succeeded, want 1", created)
	}
	if got := must(b.GetSubscriptionBinding(ctx, tenant, "default", "same")); got.Topic != fmt.Sprint("topic-", won) {
		t.Fatalf("the subscription = %+v, want the one of the create that succeeded, to topic-%d", got, won)
	}
	for i := range 16 {
		refused := must(taken(b.CreateSubscriptionBinding(ctx, binding(fmt.Sprint("other-", i), fmt.Sprint("topic-", i)))))
		if refused != (i == won) {
			t.Fatalf("a subscription to topic-%d was refused = %v; the create of the name that succeeded was to topic-%d", i, refused, won)
		}
	}

	// Creates of one name to one topic: the one that is stored keeps the
	// claim that all of them made.
	created = race(t, 16, a, b, func(s *Store, _ int) (bool, error) {
		refused, err := taken(s.CreateSubscriptionBinding(ctx, binding("again", "shared")))
		return err == nil && !refused, err
	})
	if created != 1 {
		t.Fatalf("%d of 16 concurrent creates of one name and topic succeeded, want 1", created)
	}
	if refused := must(taken(a.CreateSubscriptionBinding(ctx, binding("late", "shared")))); !refused {
		t.Fatal("the topic of the subscription that was created is free for another")
	}
	// A name is taken in its own tenant and namespace only, and free again
	// once its subscription is deleted.
	check(t, a.CreateSubscriptionBinding(ctx, domain.Subscription{Tenant: tenant, Namespace: "other", Name: "again", Topic: "elsewhere", Enabled: true}))
	check(t, b.DeleteSubscriptionBinding(ctx, tenant, "default", "again"))
	check(t, a.CreateSubscriptionBinding(ctx, binding("again", "shared")))
}

// A subscription is replaced only while it is the one that was read. One
// that was written or deleted since stays as it is, and the topic claimed
// for the write that did not happen is free at once. A replace that moves
// the subscription frees the topic it leaves.
func testReplaceSubscription(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	binding := func(name, topic string) domain.Subscription {
		return domain.Subscription{Tenant: tenant, Namespace: "default", Name: name, Topic: topic, Enabled: true, CreatedAtMS: 7}
	}
	free := func(topic string) bool {
		t.Helper()
		probe := binding("probe-"+topic, topic)
		refused := must(taken(b.CreateSubscriptionBinding(ctx, probe)))
		if !refused {
			check(t, b.DeleteSubscriptionBinding(ctx, tenant, "default", probe.Name))
		}
		return !refused
	}
	wantNotFound(t, a.ReplaceSubscriptionBinding(ctx, binding("absent", "orders"), binding("absent", "invoices")))
	if !free("invoices") {
		t.Fatal("replacing a subscription that does not exist claimed its topic")
	}

	check(t, a.CreateSubscriptionBinding(ctx, binding("orders", "orders")))
	read := must(a.GetSubscriptionBinding(ctx, tenant, "default", "orders"))
	moved := binding("orders", "invoices")
	moved.Filter = `kind == "paid"`
	check(t, b.ReplaceSubscriptionBinding(ctx, read, moved))
	if got := must(a.GetSubscriptionBinding(ctx, tenant, "default", "orders")); got != moved {
		t.Fatalf("the subscription = %+v, want %+v", got, moved)
	}
	if !free("orders") || free("invoices") {
		t.Fatal("the replace did not move the claim from the topic it left to the one it took")
	}

	// What was read is no longer what is stored: nothing is written, and the
	// topic the replace asked for is not held.
	wantNotFound(t, a.ReplaceSubscriptionBinding(ctx, read, binding("orders", "refunds")))
	if got := must(b.GetSubscriptionBinding(ctx, tenant, "default", "orders")); got != moved {
		t.Fatalf("a replace of a stale read stored %+v", got)
	}
	if !free("refunds") || free("invoices") {
		t.Fatal("a replace of a stale read changed the claims")
	}

	// A topic another subscription holds is refused, and nothing changes.
	check(t, a.CreateSubscriptionBinding(ctx, binding("held", "held")))
	if refused := must(taken(a.ReplaceSubscriptionBinding(ctx, moved, binding("orders", "held")))); !refused {
		t.Fatal("a replace took the topic of another subscription")
	}
	if got := must(b.GetSubscriptionBinding(ctx, tenant, "default", "orders")); got != moved {
		t.Fatalf("a refused replace stored %+v", got)
	}

	// The write is refused after the claim, when the subscription changes
	// between the two: the claim goes, unless the subscription as it is
	// stored consumes the topic.
	stale, err := a.getJSON(ctx, "subscription binding", subscriptions.row(tenant, "default", "orders"), new(domain.Subscription))
	check(t, err)
	paused := moved
	paused.Enabled = false
	check(t, b.ReplaceSubscriptionBinding(ctx, moved, paused))
	for topic, kept := range map[string]bool{"payments": false, "invoices": true} {
		if written := must(a.writeBinding(ctx, binding("orders", topic), unchanged(stale))); written {
			t.Fatalf("a write on a row that changed stored the subscription to %s", topic)
		}
		if free(topic) == kept {
			t.Fatalf("after a write that did not happen, the topic %s is free = %v", topic, !kept)
		}
	}

	// The delete wins over a replace that read the subscription before it.
	check(t, a.CreateSubscriptionBinding(ctx, binding("crossed", "crossed")))
	read = must(a.GetSubscriptionBinding(ctx, tenant, "default", "crossed"))
	check(t, b.DeleteSubscriptionBinding(ctx, tenant, "default", "crossed"))
	wantNotFound(t, a.ReplaceSubscriptionBinding(ctx, read, binding("crossed", "elsewhere")))
	_, err = b.GetSubscriptionBinding(ctx, tenant, "default", "crossed")
	wantNotFound(t, err)
	if !free("crossed") || !free("elsewhere") {
		t.Fatal("a replace that a delete crossed left a topic claimed")
	}
	stale, err = a.getJSON(ctx, "subscription binding", subscriptions.row(tenant, "default", "held"), new(domain.Subscription))
	check(t, err)
	check(t, b.DeleteSubscriptionBinding(ctx, tenant, "default", "held"))
	if written := must(a.writeBinding(ctx, binding("held", "held"), unchanged(stale))); written {
		t.Fatal("a write on the row of a deleted subscription stored it")
	}
	if !free("held") {
		t.Fatal("a write that a delete crossed after its claim left the topic claimed")
	}

	// Of replaces of one read at once, one is stored, and the topics of the
	// others are free.
	check(t, a.CreateSubscriptionBinding(ctx, binding("raced", "raced")))
	read = must(a.GetSubscriptionBinding(ctx, tenant, "default", "raced"))
	var mu sync.Mutex
	won := -1
	replaced := race(t, 16, a, b, func(s *Store, i int) (bool, error) {
		err := s.ReplaceSubscriptionBinding(ctx, read, binding("raced", fmt.Sprint("raced-", i)))
		if errors.Is(err, persistence.ErrNotFound) {
			return false, nil
		}
		if err == nil {
			mu.Lock()
			won = i
			mu.Unlock()
		}
		return err == nil, err
	})
	if replaced != 1 {
		t.Fatalf("%d of 16 concurrent replaces of one read succeeded, want 1", replaced)
	}
	for i := range 16 {
		if topic := fmt.Sprint("raced-", i); free(topic) == (i == won) {
			t.Fatalf("after the replaces, %s is free = %v; the one that was stored is raced-%d", topic, i != won, won)
		}
	}
	if !free("raced") {
		t.Fatal("the topic the replaced subscription left is not free")
	}
}

// Disabling and enabling a subscription by a replace treats its topic as a
// put does: the claim holds for its grace, then another subscription may
// take the topic, and the enable is refused while another holds it.
func testReplaceDisabledSubscription(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	enabled := domain.Subscription{Tenant: tenant, Namespace: "default", Name: "paused", Topic: "orders", Enabled: true}
	disabled := enabled
	disabled.Enabled = false
	other := domain.Subscription{Tenant: tenant, Namespace: "default", Name: "other", Topic: "orders", Enabled: true}
	check(t, a.CreateSubscriptionBinding(ctx, enabled))
	check(t, a.ReplaceSubscriptionBinding(ctx, enabled, disabled))
	if refused := must(taken(b.CreateSubscriptionBinding(ctx, other))); !refused {
		t.Fatal("a subscription took the topic of one disabled a moment ago")
	}
	check(t, later(b, 2*topicClaimGrace).CreateSubscriptionBinding(ctx, other))
	if refused := must(taken(later(a, 2*topicClaimGrace).ReplaceSubscriptionBinding(ctx, disabled, enabled))); !refused {
		t.Fatal("a subscription was enabled on a topic another took")
	}
	if got := must(a.GetSubscriptionBinding(ctx, tenant, "default", "paused")); got != disabled {
		t.Fatalf("a refused enable stored %+v", got)
	}
}
