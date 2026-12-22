package control

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/authz"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// adminRouter is the router of a control plane on the real storage, for an
// administrator of t_abc123.
type adminRouter struct {
	t      *testing.T
	store  *cefasdb.Store
	broker *testutil.FakeMessaging
	router http.Handler
}

func newAdminRouter(t *testing.T) *adminRouter {
	t.Helper()
	store := newStorage(t)
	broker := &testutil.FakeMessaging{}
	s := newControlServer(store, broker)
	admin := authz.Principal{Sub: "u1", Tenant: "t_abc123", Roles: []string{"role:admin"}}
	return &adminRouter{t: t, store: store, broker: broker, router: s.router(oneToken{token: "t", principal: admin})}
}

func (a *adminRouter) do(method, path, body string) *httptest.ResponseRecorder {
	a.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer t")
	rec := httptest.NewRecorder()
	a.router.ServeHTTP(rec, req)
	return rec
}

// The resources of a namespace that are created by name, with the body that
// creates one.
var namedResources = []struct {
	kind, collection string
	body             func(name string) string
}{
	{"schedule", "schedules", func(name string) string {
		return fmt.Sprintf(`{"name":%q,"every_seconds":60,"ref":{"function":"fn1","alias":"prod"}}`, name)
	}},
	{"worker binding", "cadence/workers", func(name string) string {
		return fmt.Sprintf(`{"name":%q,"domain":"d","tasklist":"tl","worker_id":"w1","activity_map":{"A":{"function":"fn1"}}}`, name)
	}},
	{"subscription", "subscriptions", func(name string) string {
		return fmt.Sprintf(`{"name":%q,"topic":"orders.%s","ref":{"function":"fn1"}}`, name, strings.ToLower(strings.TrimSpace(name)))
	}},
}

const nsPath = "/v1/tenants/t_abc123/namespaces/ns1/"

// deletedStatus is the status a delete of each kind of namedResources
// answers.
var deletedStatus = map[string]int{"schedule": http.StatusNoContent, "worker binding": http.StatusNoContent, "subscription": http.StatusNoContent}

// A name is one segment of the path that deletes the resource. One that is
// not, or that the router would decode differently, makes a resource that
// nothing can delete, so it is refused when the resource is created. The
// names follow the rule of function names.
func TestNamesFollowTheRuleOfFunctionNames(t *testing.T) {
	a := newAdminRouter(t)
	bad := []string{"a/b", "a%2Fb", "Nightly", "night ly", "ab", "9lives", "-lead", strings.Repeat("a", 65)}
	for _, res := range namedResources {
		for _, name := range bad {
			t.Run(res.kind+" "+name, func(t *testing.T) {
				rec := a.do(http.MethodPost, nsPath+res.collection, res.body(name))
				if rec.Code != http.StatusBadRequest || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSValidationName {
					t.Fatalf("creating a %s named %q: %d %s, want 400 %s", res.kind, name, rec.Code, rec.Body, cserrors.CSValidationName)
				}
			})
		}
		t.Run(res.kind+" with a good name", func(t *testing.T) {
			if rec := a.do(http.MethodPost, nsPath+res.collection, res.body("nightly_report-2")); rec.Code != http.StatusCreated {
				t.Fatalf("creating a %s: %d %s", res.kind, rec.Code, rec.Body)
			}
		})
	}
}

// Deleting what does not exist is 404, and so is deleting it a second time:
// a 200 would tell the caller that a schedule stopped which never existed
// under that name.
func TestDeletingWhatDoesNotExistIsNotFound(t *testing.T) {
	a := newAdminRouter(t)
	for _, res := range namedResources {
		t.Run(res.kind, func(t *testing.T) {
			path := nsPath + res.collection + "/report_one"
			if rec := a.do(http.MethodDelete, path, ""); rec.Code != http.StatusNotFound || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSNotFound {
				t.Fatalf("deleting a missing %s: %d %s, want 404", res.kind, rec.Code, rec.Body)
			}
			if rec := a.do(http.MethodPost, nsPath+res.collection, res.body("report_one")); rec.Code != http.StatusCreated {
				t.Fatalf("creating the %s: %d %s", res.kind, rec.Code, rec.Body)
			}
			if rec := a.do(http.MethodDelete, path, ""); rec.Code != deletedStatus[res.kind] {
				t.Fatalf("deleting the %s: %d %s, want %d", res.kind, rec.Code, rec.Body, deletedStatus[res.kind])
			}
			if rec := a.do(http.MethodDelete, path, ""); rec.Code != http.StatusNotFound {
				t.Fatalf("deleting the %s again: %d %s, want 404", res.kind, rec.Code, rec.Body)
			}
		})
	}
	t.Run("function", func(t *testing.T) {
		if rec := a.do(http.MethodDelete, nsPath+"functions/never_made", ""); rec.Code != http.StatusNotFound || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSNotFound {
			t.Fatalf("deleting a missing function: %d %s, want 404", rec.Code, rec.Body)
		}
	})
}

// A path whose name no resource can have is refused, not answered 200.
func TestDeletingByANameNoResourceCanHaveIsRefused(t *testing.T) {
	a := newAdminRouter(t)
	for _, res := range namedResources {
		rec := a.do(http.MethodDelete, nsPath+res.collection+"/a%2Fb", "")
		if rec.Code != http.StatusBadRequest || parseErrorCode(t, rec.Body.Bytes()) != cserrors.CSValidationName {
			t.Errorf("deleting the %s a%%2Fb: %d %s, want 400", res.kind, rec.Code, rec.Body)
		}
	}
}

// Deleting a schedule removes its record and its rule on the queue.
func TestDeletingAScheduleStopsItsTicks(t *testing.T) {
	a := newAdminRouter(t)
	var removed []string
	a.broker.DeleteScheduleFn = func(_ context.Context, name string) error {
		removed = append(removed, name)
		return nil
	}
	if rec := a.do(http.MethodPost, nsPath+"schedules", namedResources[0].body("nightly")); rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	if rec := a.do(http.MethodDelete, nsPath+"schedules/nightly", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body)
	}
	if _, err := a.store.GetSchedule(context.Background(), "t_abc123", "ns1", "nightly"); !errors.Is(err, persistence.ErrNotFound) {
		t.Fatalf("the schedule is still stored: %v", err)
	}
	if len(removed) != 1 {
		t.Fatalf("the rules removed from the queue: %v, want the schedule's", removed)
	}
}
