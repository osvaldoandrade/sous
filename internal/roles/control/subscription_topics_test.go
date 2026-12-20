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

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/audit"
	"github.com/osvaldoandrade/sous/internal/authz"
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

func (s *meetingStore) PutSubscriptionBinding(ctx context.Context, rec api.SubscriptionBinding) error {
	s.arrived.Done()
	s.arrived.Wait()
	return s.Store.PutSubscriptionBinding(ctx, rec)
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
				strings.NewReader(fmt.Sprintf(`{"name":%q,"topic":"orders","function_ref":{"function":"fn1"}}`, name)))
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

// Creating and deleting a subscription are audited like the other changes.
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
		{http.MethodPost, nsPath + "subscriptions", `{"name":"orders","topic":"orders","function_ref":{"function":"fn1"}}`, http.StatusCreated},
		{http.MethodDelete, nsPath + "subscriptions/orders", "", http.StatusOK},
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
	if strings.Join(actions, " ") != "subscription.create subscription.delete" {
		t.Fatalf("audited actions = %v, want subscription.create and subscription.delete", actions)
	}
}
