package control

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// meetingStore holds every write of a subscription until n of them arrived,
// so that n requests reach the write together, each after whatever it
// checked before.
type meetingStore struct {
	*cefasdb.Store
	arrived sync.WaitGroup
}

func (s *meetingStore) CreateSubscriptionBinding(ctx context.Context, rec domain.Subscription) error {
	s.arrived.Done()
	s.arrived.Wait()
	return s.Store.CreateSubscriptionBinding(ctx, rec)
}

// Two subscriptions to one topic created at once: one wins, the other is
// told the topic is taken. A check made before the write sees neither, so
// only the write itself can tell.
func TestConcurrentSubscriptionsToOneTopicAreRefused(t *testing.T) {
	store := &meetingStore{Store: newStorage(t)}
	store.arrived.Add(2)
	s := newControlServer(store, &testutil.FakeMessaging{})
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	router := s.router(oneToken{token: "t", principal: admin})

	statuses := make(chan int, 2)
	for _, name := range []string{"first", "second"} {
		go func() {
			req := httptest.NewRequest(http.MethodPost, nsPath+"subscriptions",
				strings.NewReader(fmt.Sprintf(`{"name":%q,"topic":"orders","ref":{"function":"fn1"}}`, name)))
			req.Header.Set("Authorization", "Bearer t")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			statuses <- rec.Code
		}()
	}
	got := map[int]int{}
	for range 2 {
		select {
		case status := <-statuses:
			got[status]++
		case <-time.After(10 * time.Second):
			t.Fatal("the creates did not finish")
		}
	}
	if got[http.StatusCreated] != 1 || got[http.StatusConflict] != 1 {
		t.Fatalf("answers to two subscriptions of one topic = %v, want one 201 and one 409", got)
	}
	bindings, err := store.ListSubscriptionBindings(context.Background(), "t_abc123", "ns1")
	if err != nil || len(bindings) != 1 {
		t.Fatalf("subscriptions stored = %+v, %v; want one", bindings, err)
	}
}

// Every change of a subscription is audited like the other changes:
// create, update, disable, enable and delete.
func TestSubscriptionChangesAreAudited(t *testing.T) {
	store := newStorage(t)
	s := newControlServer(store, &testutil.FakeMessaging{})
	sink := &captureSink{}
	s.recorder = audit.NewRecorder(sink, store, observability.NewLoggerWithWriter("test", io.Discard), time.Hour, 100)
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	router := s.router(oneToken{token: "t", principal: admin})
	for _, step := range []struct {
		method, path, body string
		status             int
	}{
		{http.MethodPost, nsPath + "subscriptions", `{"name":"orders","topic":"orders","ref":{"function":"fn1"}}`, http.StatusCreated},
		{http.MethodPut, nsPath + "subscriptions/orders", `{"topic":"invoices","ref":{"function":"fn2"}}`, http.StatusOK},
		{http.MethodPost, nsPath + "subscriptions/orders:disable", "", http.StatusOK},
		{http.MethodPost, nsPath + "subscriptions/orders:enable", "", http.StatusOK},
		{http.MethodDelete, nsPath + "subscriptions/orders", "", http.StatusNoContent},
	} {
		req := httptest.NewRequest(step.method, step.path, strings.NewReader(step.body))
		req.Header.Set("Authorization", "Bearer t")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != step.status {
			t.Fatalf("%s %s = %d %s", step.method, step.path, rec.Code, rec.Body)
		}
	}
	var actions []string
	for _, ev := range sink.snapshot() {
		if ev.Resource != "subscription://t_abc123/ns1/orders" || ev.Actor != "u1" {
			t.Fatalf("event %+v names another resource or actor", ev)
		}
		actions = append(actions, ev.Action)
	}
	if want := "subscription.create subscription.update subscription.disable subscription.enable subscription.delete"; strings.Join(actions, " ") != want {
		t.Fatalf("audited actions = %v, want %s", actions, want)
	}
}

// Two subscriptions of one name created at once, to two topics: one is
// stored, and the other is told that the name is taken and leaves nothing
// behind, so that its topic is free for another subscription at once.
func TestConcurrentCreatesOfOneSubscriptionNameStoreOne(t *testing.T) {
	store := &crossedStore{Store: newStorage(t), afterRead: meeting(2)}
	do := adminCalls(store)
	type answer struct {
		topic  string
		status int
		body   string
	}
	answers := make(chan answer, 2)
	for _, topic := range []string{"orders", "invoices"} {
		go func() {
			rec := do(http.MethodPost, "subscriptions", fmt.Sprintf(`{"name":"same","topic":%q,"ref":{"function":"fn1"}}`, topic))
			answers <- answer{topic: topic, status: rec.Code, body: rec.Body.String()}
		}()
	}
	var created, refused []answer
	for range 2 {
		select {
		case got := <-answers:
			switch got.status {
			case http.StatusCreated:
				created = append(created, got)
			case http.StatusConflict:
				refused = append(refused, got)
			default:
				t.Fatalf("a create answered %d %s", got.status, got.body)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the creates did not finish")
		}
	}
	if len(created) != 1 || len(refused) != 1 || !strings.Contains(refused[0].body, `"CS_ALREADY_EXISTS"`) {
		t.Fatalf("two creates of one name at once: created %+v, refused %+v; want one 201 and one 409 CS_ALREADY_EXISTS", created, refused)
	}
	stored, err := store.Store.GetSubscriptionBinding(context.Background(), "t_abc123", "ns1", "same")
	if err != nil || stored.Topic != created[0].topic {
		t.Fatalf("stored %+v, %v; want the subscription that was answered 201, to %s", stored, err, created[0].topic)
	}
	if rec := do(http.MethodPost, "subscriptions", fmt.Sprintf(`{"name":"other","topic":%q,"ref":{"function":"fn1"}}`, refused[0].topic)); rec.Code != http.StatusCreated {
		t.Fatalf("the topic of the create that was refused is not free: %d %s", rec.Code, rec.Body)
	}
}

// A PUT, an :enable or a :disable that a DELETE crosses, after it read the
// subscription and before it wrote, does not write the subscription back:
// the delete wins and the change answers 404. The topic the subscription
// had, and the one the PUT asked for, are free for others at once.
func TestADeleteWinsOverTheChangeOfASubscriptionItCrosses(t *testing.T) {
	for name, change := range map[string]struct {
		method, path, body string
		disabled           bool
	}{
		"PUT":      {method: http.MethodPut, path: "subscriptions/orders", body: `{"topic":"invoices","ref":{"function":"fn2"}}`},
		":disable": {method: http.MethodPost, path: "subscriptions/orders:disable"},
		":enable":  {method: http.MethodPost, path: "subscriptions/orders:enable", disabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			store := &crossedStore{Store: newStorage(t), afterRead: func() {}}
			do := adminCalls(store)
			if rec := do(http.MethodPost, "subscriptions", `{"name":"orders","topic":"orders","ref":{"function":"fn1"}}`); rec.Code != http.StatusCreated {
				t.Fatalf("create: %d %s", rec.Code, rec.Body)
			}
			if change.disabled {
				if rec := do(http.MethodPost, "subscriptions/orders:disable", ""); rec.Code != http.StatusOK {
					t.Fatalf("disable: %d %s", rec.Code, rec.Body)
				}
			}
			store.afterRead = afterTheFirst(func() {
				if rec := do(http.MethodDelete, "subscriptions/orders", ""); rec.Code != http.StatusNoContent {
					t.Errorf("the delete that crosses: %d %s", rec.Code, rec.Body)
				}
			})
			if rec := do(change.method, change.path, change.body); rec.Code != http.StatusNotFound || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSNotFound {
				t.Fatalf("%s crossed by a delete: %d %s, want 404 CS_NOT_FOUND", name, rec.Code, rec.Body)
			}
			if rec := do(http.MethodGet, "subscriptions/orders", ""); rec.Code != http.StatusNotFound {
				t.Fatalf("the deleted subscription reads %d %s: the change wrote it back", rec.Code, rec.Body)
			}
			for other, topic := range map[string]string{"first": "orders", "second": "invoices"} {
				if rec := do(http.MethodPost, "subscriptions", fmt.Sprintf(`{"name":%q,"topic":%q,"ref":{"function":"fn1"}}`, other, topic)); rec.Code != http.StatusCreated {
					t.Errorf("the topic %s is not free after the delete: %d %s", topic, rec.Code, rec.Body)
				}
			}
		})
	}
}
