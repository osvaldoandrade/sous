package control

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// workerStore keeps worker bindings in memory, by tenant, namespace and name.
func workerStore() *testutil.FakePersistence {
	var mu sync.Mutex
	bindings := map[string]domain.WorkerBinding{}
	key := func(tenant, namespace, name string) string { return tenant + "/" + namespace + "/" + name }
	return &testutil.FakePersistence{
		PutWorkerBindingFn: func(_ context.Context, rec domain.WorkerBinding) error {
			mu.Lock()
			defer mu.Unlock()
			bindings[key(rec.Tenant, rec.Namespace, rec.Name)] = rec
			return nil
		},
		GetWorkerBindingFn: func(_ context.Context, tenant, namespace, name string) (domain.WorkerBinding, error) {
			mu.Lock()
			defer mu.Unlock()
			rec, ok := bindings[key(tenant, namespace, name)]
			if !ok {
				return domain.WorkerBinding{}, persistence.NotFound("worker binding")
			}
			return rec, nil
		},
		ListWorkerBindingsFn: func(_ context.Context, tenant, namespace string) ([]domain.WorkerBinding, error) {
			mu.Lock()
			defer mu.Unlock()
			var out []domain.WorkerBinding
			for _, k := range slices.Sorted(maps.Keys(bindings)) {
				if strings.HasPrefix(k, key(tenant, namespace, "")) {
					out = append(out, bindings[k])
				}
			}
			return out, nil
		},
		DeleteWorkerBindingFn: func(_ context.Context, tenant, namespace, name string) error {
			mu.Lock()
			defer mu.Unlock()
			if _, ok := bindings[key(tenant, namespace, name)]; !ok {
				return persistence.NotFound("worker binding")
			}
			delete(bindings, key(tenant, namespace, name))
			return nil
		},
	}
}

// workerAPI calls the worker routes through the router of the control plane,
// as a principal of the tenant acme with the given actions.
type workerAPI struct {
	t      *testing.T
	router http.Handler
}

func newWorkerAPI(t *testing.T, actions ...string) *workerAPI {
	return workerAPIOn(t, workerStore(), actions...)
}

// workerAPIOn is newWorkerAPI over store.
func workerAPIOn(t *testing.T, store persistence.Provider, actions ...string) *workerAPI {
	s := newControlServer(store, &testutil.FakeMessaging{})
	principal := authz.Principal{Sub: "u1", Tenant: "acme", Roles: actions}
	return &workerAPI{t: t, router: s.router(oneToken{token: "t", principal: principal})}
}

func (a *workerAPI) call(method, path, body string) (int, []byte) {
	a.t.Helper()
	req := httptest.NewRequest(method, "/v1/tenants/acme/namespaces/default/cadence/workers"+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer t")
	rec := httptest.NewRecorder()
	a.router.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

func (a *workerAPI) want(status int, method, path, body string, out any) {
	a.t.Helper()
	got, answer := a.call(method, path, body)
	if got != status {
		a.t.Fatalf("%s %s: %d %s, want %d", method, path, got, answer, status)
	}
	if out != nil {
		if err := json.Unmarshal(answer, out); err != nil {
			a.t.Fatalf("%s %s: %v in %s", method, path, err, answer)
		}
	}
}

const workflowBinding = `{"name":"flows","domain":"payments","tasklist":"flows","worker_id":"w1","kind":"workflow",
 "input_codec":"msgpack","output_codec":"raw","activity_map":{"OrderFlow":{"function":"order-flow","alias":"prod"}}}`

// A binding is created with its kind and codecs, listed, read, updated,
// paused and deleted; one that does not exist is 404 on every route that
// names it.
func TestTheWorkerBindingRoutes(t *testing.T) {
	api := newWorkerAPI(t, "cs:cadence:worker:create", "cs:cadence:worker:read", "cs:cadence:worker:update", "cs:cadence:worker:delete")
	var created domain.WorkerBinding
	api.want(http.StatusCreated, http.MethodPost, "", workflowBinding, &created)
	if created.Kind != "workflow" || created.InputCodec != "msgpack" || created.OutputCodec != "raw" || !created.Enabled || created.Limits.MaxInflightTasks != 7 {
		t.Fatalf("created %+v", created)
	}
	api.want(http.StatusCreated, http.MethodPost, "", `{"name":"acts","domain":"payments","tasklist":"acts","worker_id":"w1","activity_map":{"Charge":{"function":"charge"}}}`, nil)

	var list struct {
		Items      []domain.WorkerBinding `json:"items"`
		NextCursor string                 `json:"next_cursor"`
	}
	api.want(http.StatusOK, http.MethodGet, "", "", &list)
	if len(list.Items) != 2 || list.Items[0].Name != "acts" || list.Items[0].Kind != "activity" || list.Items[1].Name != "flows" || list.NextCursor != "" {
		t.Fatalf("listed %+v", list)
	}
	api.want(http.StatusOK, http.MethodGet, "?limit=1", "", &list)
	if len(list.Items) != 1 || list.Items[0].Name != "acts" || list.NextCursor == "" {
		t.Fatalf("the first page of one = %+v", list)
	}
	api.want(http.StatusOK, http.MethodGet, "?limit=1&cursor="+list.NextCursor, "", &list)
	if len(list.Items) != 1 || list.Items[0].Name != "flows" || list.NextCursor != "" {
		t.Fatalf("the second page of one = %+v", list)
	}
	api.want(http.StatusBadRequest, http.MethodGet, "?limit=0", "", nil)

	var read domain.WorkerBinding
	api.want(http.StatusOK, http.MethodGet, "/flows", "", &read)
	if read.Kind != "workflow" || read.InputCodec != "msgpack" {
		t.Fatalf("read %+v", read)
	}

	var updated domain.WorkerBinding
	api.want(http.StatusOK, http.MethodPut, "/flows", strings.Replace(workflowBinding, `"kind":"workflow"`, `"kind":"workflow","enabled":false`, 1), &updated)
	if updated.Enabled || updated.Name != "flows" {
		t.Fatalf("updated %+v", updated)
	}
	api.want(http.StatusOK, http.MethodGet, "/flows", "", &read)
	if read.Enabled {
		t.Fatal("the paused binding is still enabled")
	}

	api.want(http.StatusConflict, http.MethodPost, "", workflowBinding, nil)

	api.want(http.StatusNoContent, http.MethodDelete, "/flows", "", nil)
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		api.want(http.StatusNotFound, method, "/flows", "", nil)
	}
	api.want(http.StatusNotFound, http.MethodPut, "/flows", workflowBinding, nil)
}

func TestTheWorkerBindingRoutesRefuse(t *testing.T) {
	api := newWorkerAPI(t, "cs:cadence:worker:create")
	api.want(http.StatusBadRequest, http.MethodPost, "", strings.Replace(workflowBinding, `"kind":"workflow"`, `"kind":"child"`, 1), nil)
	var refusal struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	api.want(http.StatusBadRequest, http.MethodPost, "", strings.Replace(workflowBinding, `"raw"`, `"protobuf"`, 1), &refusal)
	if refusal.Error.Code != "CS_VALIDATION_UNSUPPORTED_CODEC" {
		t.Fatalf("a codec the poller does not have = %s", refusal.Error.Code)
	}
	// Reading, updating and deleting are actions of their own.
	api.want(http.StatusForbidden, http.MethodGet, "", "", nil)
	api.want(http.StatusForbidden, http.MethodGet, "/flows", "", nil)
	api.want(http.StatusForbidden, http.MethodPut, "/flows", workflowBinding, nil)
	api.want(http.StatusForbidden, http.MethodDelete, "/flows", "", nil)
}

// A worker binding names only a Cadence domain of its tenant: a create, or a
// PUT, which also enables a binding, that names another domain is 403
// CS_AUTHZ_DENIED and changes nothing. A binding stored with such a domain,
// as from before the operator gave each tenant its domains, may still be
// moved to a domain of its tenant, or deleted.
func TestTheWorkerBindingRoutesRefuseADomainTheTenantDoesNotOwn(t *testing.T) {
	store := workerStore()
	paused := domain.WorkerBinding{
		Tenant: "acme", Namespace: "default", Name: "orders", Domain: "orders", Tasklist: "orders", WorkerID: "w1",
		ActivityMap: map[string]domain.Ref{"Ship": {Function: "ship"}}, Kind: domain.CadenceBindingKindActivity,
	}
	if err := store.PutWorkerBinding(t.Context(), paused); err != nil {
		t.Fatal(err)
	}
	api := workerAPIOn(t, store, "cs:cadence:worker:create", "cs:cadence:worker:read", "cs:cadence:worker:update", "cs:cadence:worker:delete")
	body := func(cadenceDomain string, enabled bool) string {
		return fmt.Sprintf(`{"name":"orders","domain":%q,"tasklist":"orders","worker_id":"w1","enabled":%t,"activity_map":{"Ship":{"function":"ship"}}}`, cadenceDomain, enabled)
	}
	for _, c := range []struct {
		what, method, path, domain string
	}{
		{"a create of a domain no tenant owns", http.MethodPost, "", "orders"},
		{"a create of a domain of another tenant", http.MethodPost, "", "d"},
		{"an update that enables a binding of a domain no tenant owns", http.MethodPut, "/orders", "orders"},
		{"an update to a domain of another tenant", http.MethodPut, "/orders", "d"},
	} {
		status, answer := api.call(c.method, c.path, body(c.domain, true))
		refusal := decodeEnvelope(t, answer).Error
		if status != http.StatusForbidden || refusal.Code != cserrors.CSAuthzDenied ||
			!strings.Contains(refusal.Message, fmt.Sprintf("%q", c.domain)) || !strings.Contains(refusal.Message, "cs_cadence_poller.tenant_domains") {
			t.Fatalf("%s: %d %s, want 403 %s naming the domain and cs_cadence_poller.tenant_domains", c.what, status, answer, cserrors.CSAuthzDenied)
		}
	}
	var read domain.WorkerBinding
	api.want(http.StatusOK, http.MethodGet, "/orders", "", &read)
	if read.Domain != "orders" || read.Enabled {
		t.Fatalf("after the refusals the binding reads %+v, want it paused in its domain", read)
	}

	var moved domain.WorkerBinding
	api.want(http.StatusOK, http.MethodPut, "/orders", body("payments", true), &moved)
	if moved.Domain != "payments" || !moved.Enabled {
		t.Fatalf("the binding moved to a domain of its tenant = %+v", moved)
	}
	api.want(http.StatusNoContent, http.MethodDelete, "/orders", "", nil)
}

const paymentsBinding = `{"name":"payments","domain":"d","tasklist":%q,"worker_id":"w1","activity_map":{"Charge":{"function":"charge"}}}`

// Two bindings of one name created at once: one is stored and the other is
// told that the name is taken. A check made before the write sees neither.
func TestConcurrentCreatesOfOneWorkerBindingNameStoreOne(t *testing.T) {
	store := &crossedStore{Store: newStorage(t), afterRead: meeting(2)}
	do := adminCalls(store)
	type answer struct {
		tasklist string
		status   int
		body     string
	}
	answers := make(chan answer, 2)
	for _, tasklist := range []string{"first", "second"} {
		go func() {
			rec := do(http.MethodPost, "cadence/workers", fmt.Sprintf(paymentsBinding, tasklist))
			answers <- answer{tasklist: tasklist, status: rec.Code, body: rec.Body.String()}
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
	stored, err := store.Store.GetWorkerBinding(context.Background(), "t_abc123", "ns1", "payments")
	if err != nil || stored.Tasklist != created[0].tasklist {
		t.Fatalf("stored %+v, %v; want the binding that was answered 201, of the task list %s", stored, err, created[0].tasklist)
	}
}

// A PUT that a DELETE crosses, after it read the binding and before it
// wrote, does not write the binding back: the delete wins and the PUT
// answers 404.
func TestADeleteWinsOverTheUpdateOfAWorkerBindingItCrosses(t *testing.T) {
	store := &crossedStore{Store: newStorage(t), afterRead: func() {}}
	do := adminCalls(store)
	if rec := do(http.MethodPost, "cadence/workers", fmt.Sprintf(paymentsBinding, "first")); rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	store.afterRead = afterTheFirst(func() {
		if rec := do(http.MethodDelete, "cadence/workers/payments", ""); rec.Code != http.StatusNoContent {
			t.Errorf("the delete that crosses: %d %s", rec.Code, rec.Body)
		}
	})
	if rec := do(http.MethodPut, "cadence/workers/payments", fmt.Sprintf(paymentsBinding, "second")); rec.Code != http.StatusNotFound {
		t.Fatalf("a PUT crossed by a delete: %d %s, want 404", rec.Code, rec.Body)
	}
	if rec := do(http.MethodGet, "cadence/workers/payments", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("the deleted binding reads %d %s: the PUT wrote it back", rec.Code, rec.Body)
	}
}
