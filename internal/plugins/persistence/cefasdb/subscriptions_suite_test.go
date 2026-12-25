package cefasdb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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

// topicFree reports whether another subscription of the tenant gets the
// topic from s, and leaves the topic as it found it.
func topicFree(t *testing.T, s *Store, tenant, topic string) bool {
	t.Helper()
	ctx := context.Background()
	probe := domain.Subscription{Tenant: tenant, Namespace: "default", Name: "probe-" + topic, Topic: topic, Enabled: true}
	refused := must(taken(s.CreateSubscriptionBinding(ctx, probe)))
	if !refused {
		check(t, s.DeleteSubscriptionBinding(ctx, tenant, "default", probe.Name))
	}
	return !refused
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
		return topicFree(t, b, tenant, topic)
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
	// between the two: a claim the write made goes, and one it only renewed,
	// which the subscription had before, stays.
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

// A change that moves a subscription to another topic is refused, because
// another request wrote the subscription first. Before it gives up the topic
// it claimed, a third request moves the subscription to that topic. The claim
// is then what the stored subscription holds its topic by, and the refused
// change leaves it.
func testRefusedWriteAndALaterClaim(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	was := domain.Subscription{Tenant: tenant, Namespace: "default", Name: "orders", Topic: "old", Enabled: true}
	check(t, a.CreateSubscriptionBinding(ctx, was))
	edited := was
	edited.MaxConcurrency = 4
	moved, there := was, edited
	moved.Topic, there.Topic = "new", "new"

	refused := crossed(a,
		&crossing{key: subscriptions.row(tenant, "default", "orders"), do: func() {
			check(t, b.ReplaceSubscriptionBinding(ctx, was, edited))
		}},
		&crossing{key: subscriptionTopics.row(tenant, "new"), frees: true, do: func() {
			check(t, b.ReplaceSubscriptionBinding(ctx, edited, there))
		}},
	)
	if err := refused.ReplaceSubscriptionBinding(ctx, was, moved); !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("the change of a subscription that was written meanwhile: err = %v, want persistence.ErrNotFound", err)
	}
	if stored := must(a.GetSubscriptionBinding(ctx, tenant, "default", "orders")); stored != there {
		t.Fatalf("stored %+v, want what the third request wrote, %+v", stored, there)
	}
	if topicFree(t, b, tenant, "new") || topicFree(t, later(b, 2*topicClaimGrace), tenant, "new") {
		t.Fatal("the topic of the stored subscription is free for another: the refused change gave up a claim that was not its own")
	}
	if !topicFree(t, b, tenant, "old") {
		t.Fatal("the topic the subscription left is not free")
	}
}

// A write whose record the storage refuses gives up the claim it made, and
// no other. It leaves a claim the subscription had before, which what is
// stored relies on, and a claim that another write of the subscription wrote
// after it, which that write relies on for the record it is still to store.
func testGiveUpClaims(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	binding := func(name, topic string) domain.Subscription {
		return domain.Subscription{Tenant: tenant, Namespace: "default", Name: name, Topic: topic, Enabled: true}
	}
	own := must(a.claimTopic(ctx, binding("orders", "new")))
	if !own.made {
		t.Fatal("the claim of a free topic does not count as made")
	}
	if topicFree(t, b, tenant, "new") {
		t.Fatal("a claimed topic is free for another subscription")
	}
	check(t, a.giveUp(ctx, own))
	if !topicFree(t, b, tenant, "new") {
		t.Fatal("the claim a write made was not given up")
	}

	// Two writes of one subscription claim one topic, and the storage
	// refuses the record of the first, which then gives up.
	first := must(a.claimTopic(ctx, binding("orders", "moved")))
	second := must(b.claimTopic(ctx, binding("orders", "moved")))
	if !first.made || second.made {
		t.Fatalf("the first claim was made = %v, the second, which found it, = %v", first.made, second.made)
	}
	check(t, a.giveUp(ctx, first))
	if topicFree(t, b, tenant, "moved") {
		t.Fatal("a write gave up the claim that a later write of the subscription relies on")
	}
	// The second is refused too: it did not make the claim, and the claim
	// stops holding by itself.
	check(t, b.giveUp(ctx, second))
	if topicFree(t, b, tenant, "moved") {
		t.Fatal("a write gave up a claim it only renewed")
	}
	if !topicFree(t, later(b, 2*topicClaimGrace), tenant, "moved") {
		t.Fatal("a claim without its subscription holds beyond its grace")
	}

	// The claim of the subscription as it is stored.
	check(t, a.CreateSubscriptionBinding(ctx, binding("standing", "kept")))
	renewed := must(b.claimTopic(ctx, binding("standing", "kept")))
	if renewed.made {
		t.Fatal("renewing the claim a subscription has counts as making it")
	}
	check(t, b.giveUp(ctx, renewed))
	if topicFree(t, a, tenant, "kept") || topicFree(t, later(a, 2*topicClaimGrace), tenant, "kept") {
		t.Fatal("a refused write gave up the claim of the subscription that is stored")
	}

	// A claim that no longer holds is taken over, which makes it this
	// write's to give up. The topic is then free at once, not only when the
	// grace of the claim is over.
	check(t, a.CreateSubscriptionBinding(ctx, binding("crashed", "left")))
	check(t, a.db.remove(ctx, subscriptions.row(tenant, "default", "crashed")))
	after := later(b, 2*topicClaimGrace)
	heir := must(after.claimTopic(ctx, binding("heir", "left")))
	if !heir.made {
		t.Fatal("taking over a claim that no longer holds does not count as making it")
	}
	if topicFree(t, after, tenant, "left") {
		t.Fatal("a claim that was taken over a moment ago does not hold")
	}
	check(t, after.giveUp(ctx, heir))
	if !topicFree(t, after, tenant, "left") {
		t.Fatal("the claim a write took over was not given up")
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

// A delete frees the topic by the claim of the subscription it removed, and
// no other. Here a create of a subscription of the same name and topic
// crosses it: after the delete removed the record and before it frees the
// topic, the create renews the claim and stores its subscription. The new
// subscription then keeps its topic, and one of another name is refused it,
// also once the claim is no longer new.
func testDeleteCrossedByACreate(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	orders := domain.Subscription{Tenant: tenant, Namespace: "default", Name: "orders", Topic: "orders", Enabled: true}
	check(t, a.CreateSubscriptionBinding(ctx, orders))
	deleting := crossed(a, &crossing{key: subscriptionTopics.row(tenant, "orders"), frees: true, do: func() {
		check(t, b.CreateSubscriptionBinding(ctx, orders))
	}})
	check(t, deleting.DeleteSubscriptionBinding(ctx, tenant, "default", "orders"))
	if stored := must(b.GetSubscriptionBinding(ctx, tenant, "default", "orders")); stored != orders {
		t.Fatalf("stored %+v, want the subscription created again, %+v", stored, orders)
	}
	for _, s := range []*Store{b, later(b, 2*topicClaimGrace)} {
		if topicFree(t, s, tenant, "orders") {
			t.Fatal("another subscription took the topic of the subscription created again: the delete freed a claim that was not its own")
		}
	}
}

// A move of a subscription frees the topic it leaves by the claim it held
// there. Here a move back crosses it: after the move stored the subscription
// on its new topic and before it frees the old one, the move back renews the
// claim of the old topic and stores the subscription there. The subscription
// then keeps the topic it is on, and the one it left is free.
func testMoveCrossedByAMoveBack(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	there := domain.Subscription{Tenant: tenant, Namespace: "default", Name: "orders", Topic: "there", Enabled: true}
	elsewhere := there
	elsewhere.Topic = "elsewhere"
	check(t, a.CreateSubscriptionBinding(ctx, there))
	moving := crossed(a, &crossing{key: subscriptionTopics.row(tenant, "there"), frees: true, do: func() {
		check(t, b.ReplaceSubscriptionBinding(ctx, elsewhere, there))
	}})
	check(t, moving.ReplaceSubscriptionBinding(ctx, there, elsewhere))
	if stored := must(b.GetSubscriptionBinding(ctx, tenant, "default", "orders")); stored != there {
		t.Fatalf("stored %+v, want the subscription moved back, %+v", stored, there)
	}
	for _, s := range []*Store{b, later(b, 2*topicClaimGrace)} {
		if topicFree(t, s, tenant, "there") {
			t.Fatal("another subscription took the topic of the subscription moved back: the first move freed a claim that was not its own")
		}
	}
	if !topicFree(t, b, tenant, "elsewhere") {
		t.Fatal("the topic the subscription moved back from is not free")
	}
}

// A subscription stored before the store kept the claim of its topic with it
// frees its topic by its name when it is deleted or moved, as it always did.
func testSubscriptionStoredWithoutItsClaim(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()
	for name, change := range map[string]func(domain.Subscription) error{
		"deleted": func(sub domain.Subscription) error {
			return b.DeleteSubscriptionBinding(ctx, tenant, "default", sub.Name)
		},
		"moved": func(sub domain.Subscription) error {
			moved := sub
			moved.Topic = sub.Topic + "-moved"
			return b.ReplaceSubscriptionBinding(ctx, sub, moved)
		},
	} {
		sub := domain.Subscription{Tenant: tenant, Namespace: "default", Name: name, Topic: "topic-" + name, Enabled: true}
		must(a.claimTopic(ctx, sub))
		check(t, a.putJSON(ctx, "subscription binding", subscriptions.row(tenant, "default", name), sub, 0))
		check(t, change(sub))
		if !topicFree(t, b, tenant, sub.Topic) {
			t.Fatalf("the topic of a subscription stored without its claim is not free once it is %s", name)
		}
	}
}

// A schedule, a worker binding and a subscription are deleted as they were
// read: one that another request wrote since stays as that request wrote
// it, and one that is gone stays gone. One deleted so is gone for every read
// and every listing, its name is free for a create, and the topic of a
// subscription deleted so is free. This is how the delete of a function
// takes out the triggers that run it.
func testDeleteTriggersAsRead(t *testing.T, a, b *Store) {
	ctx, tenant := context.Background(), newTenant()

	nightly := domain.Schedule{Tenant: tenant, Namespace: "default", Name: "nightly", Kind: "cron", Cron: "0 3 * * *", OverlapPolicy: "skip", Ref: domain.Ref{Function: "pay"}, Enabled: true}
	check(t, a.CreateSchedule(ctx, nightly))
	read := must(a.GetSchedule(ctx, tenant, "default", "nightly"))
	repointed := read
	repointed.Ref.Function = "other"
	check(t, b.ReplaceSchedule(ctx, read, repointed))
	wantNotFound(t, a.DeleteScheduleAsRead(ctx, read))
	if got := must(b.GetSchedule(ctx, tenant, "default", "nightly")); !reflect.DeepEqual(got, repointed) {
		t.Fatalf("after the delete of a stale read the schedule is %+v, want %+v", got, repointed)
	}
	check(t, a.DeleteScheduleAsRead(ctx, repointed))
	_, err := b.GetSchedule(ctx, tenant, "default", "nightly")
	wantNotFound(t, err)
	wantNotFound(t, a.DeleteScheduleAsRead(ctx, repointed))
	for _, rec := range must(b.ListAllSchedules(ctx)) {
		if rec.Tenant == tenant {
			t.Fatalf("a schedule deleted as it was read is listed: %+v", rec)
		}
	}
	check(t, b.CreateSchedule(ctx, nightly))

	// Another request writes the schedule after the delete read it, and
	// before the delete writes: the write of the delete is refused, and the
	// schedule stays as that request wrote it.
	read = must(a.GetSchedule(ctx, tenant, "default", "nightly"))
	repointed = read
	repointed.Ref.Function = "third"
	deleting := crossed(a, &crossing{key: schedules.row(tenant, "default", "nightly"), frees: true, do: func() {
		check(t, b.ReplaceSchedule(ctx, read, repointed))
	}})
	wantNotFound(t, deleting.DeleteScheduleAsRead(ctx, read))
	if got := must(b.GetSchedule(ctx, tenant, "default", "nightly")); !reflect.DeepEqual(got, repointed) {
		t.Fatalf("after a delete that a write crossed the schedule is %+v, want %+v", got, repointed)
	}

	worker := domain.WorkerBinding{Tenant: tenant, Namespace: "default", Name: "payments", Domain: "d", Tasklist: "t", ActivityMap: map[string]domain.Ref{"A": {Function: "pay"}}, Enabled: true}
	check(t, a.CreateWorkerBinding(ctx, worker))
	readWorker := must(a.GetWorkerBinding(ctx, tenant, "default", "payments"))
	grown := readWorker
	grown.ActivityMap = map[string]domain.Ref{"A": {Function: "pay"}, "B": {Function: "other"}}
	check(t, b.ReplaceWorkerBinding(ctx, readWorker, grown))
	wantNotFound(t, a.DeleteWorkerBindingAsRead(ctx, readWorker))
	if got := must(b.GetWorkerBinding(ctx, tenant, "default", "payments")); !reflect.DeepEqual(got, grown) {
		t.Fatalf("after the delete of a stale read the binding is %+v, want %+v", got, grown)
	}
	check(t, a.DeleteWorkerBindingAsRead(ctx, grown))
	_, err = b.GetWorkerBinding(ctx, tenant, "default", "payments")
	wantNotFound(t, err)
	if listed := must(b.ListWorkerBindings(ctx, tenant, "default")); len(listed) != 0 {
		t.Fatalf("a binding deleted as it was read is listed: %+v", listed)
	}
	check(t, b.CreateWorkerBinding(ctx, worker))

	orders := domain.Subscription{Tenant: tenant, Namespace: "default", Name: "orders", Topic: "orders", Ref: domain.Ref{Function: "pay"}, Enabled: true}
	check(t, a.CreateSubscriptionBinding(ctx, orders))
	readOrders := must(a.GetSubscriptionBinding(ctx, tenant, "default", "orders"))
	repointedOrders := readOrders
	repointedOrders.Ref.Function = "other"
	check(t, b.ReplaceSubscriptionBinding(ctx, readOrders, repointedOrders))
	wantNotFound(t, a.DeleteSubscriptionBindingAsRead(ctx, readOrders))
	if got := must(b.GetSubscriptionBinding(ctx, tenant, "default", "orders")); got != repointedOrders {
		t.Fatalf("after the delete of a stale read the subscription is %+v, want %+v", got, repointedOrders)
	}
	if topicFree(t, b, tenant, "orders") {
		t.Fatal("the delete of a stale read freed the topic of the subscription that stays")
	}
	check(t, a.DeleteSubscriptionBindingAsRead(ctx, repointedOrders))
	_, err = b.GetSubscriptionBinding(ctx, tenant, "default", "orders")
	wantNotFound(t, err)
	if !topicFree(t, b, tenant, "orders") {
		t.Fatal("the topic of a subscription deleted as it was read is not free")
	}
	check(t, b.CreateSubscriptionBinding(ctx, orders))
}
