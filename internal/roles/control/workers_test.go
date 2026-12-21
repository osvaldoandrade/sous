package control

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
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
	s := newControlServer(workerStore(), &testutil.FakeMessaging{})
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
