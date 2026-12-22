package control

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The wire form of a subscription is the stored record, but for the name of
// the function it runs: ref on the wire, like a schedule, and function_ref
// in the record, which keeps its bytes.
func TestTheWireFormOfASubscriptionIsItsRecordWithRef(t *testing.T) {
	for _, rec := range []domain.Subscription{{}, filled[domain.Subscription]()} {
		stored := mustJSON(t, rec)
		if !bytes.Contains(stored, []byte(`"function_ref":`)) {
			t.Fatalf("the stored record no longer names function_ref: %s", stored)
		}
		want := bytes.Replace(stored, []byte(`"function_ref":`), []byte(`"ref":`), 1)
		if got := mustJSON(t, subscriptionOf(rec)); !bytes.Equal(got, want) {
			t.Errorf("got  %s\nwant %s", got, want)
		}
	}
}

// subscriptionGoldenStore holds the first golden subscription and takes
// every write of it.
func subscriptionGoldenStore() *testutil.FakePersistence {
	return &testutil.FakePersistence{
		GetSubscriptionBindingFn: func(context.Context, string, string, string) (domain.Subscription, error) {
			return goldenSubscriptions()[0], nil
		},
		ListSubscriptionBindingsFn: func(context.Context, string, string) ([]domain.Subscription, error) {
			return goldenSubscriptions(), nil
		},
	}
}

// The answers of the routes that came with the paging, the update and the
// actions of subscriptions, kept like the others in testdata/golden.
func TestTheSubscriptionAnswersKeepTheirWireFormat(t *testing.T) {
	for _, c := range []goldenCase{
		{name: "list-subscriptions-page", method: http.MethodGet, path: goldenNS + "/subscriptions?limit=1", store: subscriptionGoldenStore()},
		{name: "list-subscriptions-last-page", method: http.MethodGet, path: goldenNS + "/subscriptions?limit=1&cursor=djE6b3JkZXJz", store: subscriptionGoldenStore()},
		{
			name: "update-subscription", method: http.MethodPut, path: goldenNS + "/subscriptions/orders", store: subscriptionGoldenStore(),
			body: `{"topic":"invoices","filter":"body.kind == \"paid\"","ref":{"function":"fn3","alias":"prod"},"mode":"unordered","max_concurrency":2}`,
		},
		{name: "disable-subscription", method: http.MethodPost, path: goldenNS + "/subscriptions/orders:disable", store: subscriptionGoldenStore()},
		{name: "enable-subscription", method: http.MethodPost, path: goldenNS + "/subscriptions/orders:enable", store: subscriptionGoldenStore()},
		{name: "delete-subscription", method: http.MethodDelete, path: goldenNS + "/subscriptions/orders", store: subscriptionGoldenStore()},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := serveGolden(t, c)
			path := filepath.Join("testdata", "golden", c.name+".http")
			if *updateGolden {
				if err := os.WriteFile(path, got, 0o600); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(path) //nolint:gosec // G304: a file of testdata named by the test
			if err != nil {
				t.Fatalf("%v (run go test -run TestTheSubscriptionAnswersKeepTheirWireFormat -update-golden to write it)", err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("the answer changed:\n--- got\n%s\n--- want\n%s", got, want)
			}
		})
	}
}

func decodeSubscriptionPage(t *testing.T, rec *httptest.ResponseRecorder) api.List[api.Subscription] {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("list: %d %s", rec.Code, rec.Body)
	}
	var page api.List[api.Subscription]
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode the page: %v in %s", err, rec.Body)
	}
	return page
}

// The list walks every subscription once, by name, a page at a time; a
// limit or cursor it cannot read is refused naming the parameter.
func TestSubscriptionsAreListedInPages(t *testing.T) {
	a := newAdminRouter(t)
	for _, name := range []string{"echo", "alpha", "delta", "bravo", "charlie"} {
		if rec := a.do(http.MethodPost, nsPath+"subscriptions", `{"name":"`+name+`","topic":"t.`+name+`","ref":{"function":"fn1"}}`); rec.Code != http.StatusCreated {
			t.Fatalf("create %s: %d %s", name, rec.Code, rec.Body)
		}
	}
	var walked []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("the pages never end")
		}
		page := decodeSubscriptionPage(t, a.do(http.MethodGet, nsPath+"subscriptions?limit=2&cursor="+cursor, ""))
		if len(page.Items) > 2 {
			t.Fatalf("a page of 2 holds %d", len(page.Items))
		}
		for _, item := range page.Items {
			walked = append(walked, item.Name)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if want := []string{"alpha", "bravo", "charlie", "delta", "echo"}; !slices.Equal(walked, want) {
		t.Fatalf("walked %v, want %v", walked, want)
	}
	for _, query := range []string{"limit=0", "limit=501", "limit=ten", "cursor=bm90LWEtY3Vyc29y"} {
		rec := a.do(http.MethodGet, nsPath+"subscriptions?"+query, "")
		param, _, _ := strings.Cut(query, "=")
		if rec.Code != http.StatusBadRequest || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSValidationFailed || !strings.Contains(rec.Body.String(), param) {
			t.Errorf("?%s: %d %s, want 400 naming %s", query, rec.Code, rec.Body, param)
		}
	}
}

func decodeSubscription(t *testing.T, rec *httptest.ResponseRecorder, want int) api.Subscription {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status %d %s, want %d", rec.Code, rec.Body, want)
	}
	var out api.Subscription
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v in %s", err, rec.Body)
	}
	return out
}

// An update moves a subscription to another topic and function on the real
// storage: the new topic is claimed, so one another subscription holds is
// refused, and the old one is freed for others.
func TestAnUpdateMovesTheTopicAndFreesTheOldOne(t *testing.T) {
	a := newAdminRouter(t)
	for _, body := range []string{
		`{"name":"orders","topic":"orders","ref":{"function":"fn1"}}`,
		`{"name":"refunds","topic":"refunds","ref":{"function":"fn1"}}`,
	} {
		if rec := a.do(http.MethodPost, nsPath+"subscriptions", body); rec.Code != http.StatusCreated {
			t.Fatalf("create: %d %s", rec.Code, rec.Body)
		}
	}
	created := decodeSubscription(t, a.do(http.MethodGet, nsPath+"subscriptions/orders", ""), http.StatusOK)

	if rec := a.do(http.MethodPut, nsPath+"subscriptions/orders", `{"topic":"refunds","ref":{"function":"fn2"}}`); rec.Code != http.StatusConflict {
		t.Fatalf("moving onto a topic another subscription holds: %d %s, want 409", rec.Code, rec.Body)
	}
	got := decodeSubscription(t, a.do(http.MethodPut, nsPath+"subscriptions/orders",
		`{"topic":"invoices","ref":{"function":"fn2","alias":"prod"},"mode":"unordered","max_concurrency":3}`), http.StatusOK)
	want := api.Subscription{
		Tenant: "t_abc123", Namespace: "ns1", Name: "orders", Topic: "invoices", Ref: api.FunctionRef{Function: "fn2", Alias: "prod"},
		Mode: "unordered", MaxConcurrency: 3, CreatedAtMS: created.CreatedAtMS, Enabled: true,
	}
	if got != want {
		t.Fatalf("updated %+v, want %+v", got, want)
	}
	if read := decodeSubscription(t, a.do(http.MethodGet, nsPath+"subscriptions/orders", ""), http.StatusOK); read != want {
		t.Fatalf("read after the update %+v, want %+v", read, want)
	}
	if rec := a.do(http.MethodPost, nsPath+"subscriptions", `{"name":"other","topic":"orders","ref":{"function":"fn1"}}`); rec.Code != http.StatusCreated {
		t.Fatalf("the topic the update left is not free: %d %s", rec.Code, rec.Body)
	}
	for path, status := range map[string]int{
		"subscriptions/absent": http.StatusNotFound,
		"subscriptions/ab":     http.StatusBadRequest,
	} {
		if rec := a.do(http.MethodPut, nsPath+path, `{"topic":"x","ref":{"function":"fn1"}}`); rec.Code != status {
			t.Errorf("PUT %s: %d %s, want %d", path, rec.Code, rec.Body, status)
		}
	}
	if rec := a.do(http.MethodPut, nsPath+"subscriptions/orders", `{"topic":"x","function_ref":{"function":"fn1"}}`); rec.Code != http.StatusBadRequest {
		t.Errorf("the old field name function_ref: %d %s, want 400", rec.Code, rec.Body)
	}
}

// :disable and :enable flip the subscription on the real storage and answer
// it; a missing one is 404.
func TestASubscriptionIsDisabledAndEnabled(t *testing.T) {
	a := newAdminRouter(t)
	if rec := a.do(http.MethodPost, nsPath+"subscriptions", `{"name":"orders","topic":"orders","ref":{"function":"fn1"}}`); rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	for _, step := range []struct {
		action  string
		enabled bool
	}{{"disable", false}, {"disable", false}, {"enable", true}, {"enable", true}} {
		got := decodeSubscription(t, a.do(http.MethodPost, nsPath+"subscriptions/orders:"+step.action, ""), http.StatusOK)
		read := decodeSubscription(t, a.do(http.MethodGet, nsPath+"subscriptions/orders", ""), http.StatusOK)
		if got.Enabled != step.enabled || read.Enabled != step.enabled || read.Topic != "orders" {
			t.Fatalf(":%s answered %+v, stored %+v", step.action, got, read)
		}
	}
	if rec := a.do(http.MethodPost, nsPath+"subscriptions/absent:enable", ""); rec.Code != http.StatusNotFound {
		t.Fatalf(":enable of a missing subscription: %d %s", rec.Code, rec.Body)
	}
}

// Changing a subscription takes cs:subscription:update; creating one does
// not grant it.
func TestChangingASubscriptionTakesTheUpdateAction(t *testing.T) {
	store := newStorage(t)
	creator := authz.Principal{Sub: "u2", Tenant: "t_abc123", Roles: []string{"cs:subscription:create", "cs:subscription:read", "cs:subscription:delete"}}
	router := newControlServer(store, &testutil.FakeMessaging{}).router(oneToken{token: "t", principal: creator})
	do := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer t")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	if rec := do(http.MethodPost, nsPath+"subscriptions", `{"name":"orders","topic":"orders","ref":{"function":"fn1"}}`); rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	for _, c := range []struct{ method, path, body string }{
		{http.MethodPut, nsPath + "subscriptions/orders", `{"topic":"x","ref":{"function":"fn1"}}`},
		{http.MethodPost, nsPath + "subscriptions/orders:disable", ""},
		{http.MethodPost, nsPath + "subscriptions/orders:enable", ""},
	} {
		if rec := do(c.method, c.path, c.body); rec.Code != http.StatusForbidden {
			t.Errorf("%s %s without cs:subscription:update: %d %s", c.method, c.path, rec.Code, rec.Body)
		}
	}
	if rec := do(http.MethodDelete, nsPath+"subscriptions/orders", ""); rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("delete: %d %q, want 204 with no body", rec.Code, rec.Body)
	}
}
