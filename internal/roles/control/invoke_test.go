package control

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

type invokeAPI struct {
	t         *testing.T
	http      *httptest.Server
	store     persistence.Provider
	invoked   []domain.InvocationRequest
	published []domain.InvocationRequest
	answer    func(domain.InvocationRequest) (domain.InvocationResult, error)
}

// newInvokeAPI serves the :invoke route; configure changes the server
// before it starts.
func newInvokeAPI(t *testing.T, configure ...func(*http.Server)) *invokeAPI {
	t.Helper()
	a := &invokeAPI{t: t}
	store := newStorage(t)
	if err := store.CreateFunction(t.Context(), domain.Function{Tenant: "acme-dev", Namespace: "default", Name: "pay"}); err != nil {
		t.Fatal(err)
	}
	if err := store.PublishVersion(t.Context(), persistence.Publication{
		Tenant: "acme-dev", Namespace: "default", Function: "pay", DraftID: "d", Alias: "prod", Bundle: []byte("code"),
		Version: domain.Version{Version: 1, SHA256: "5694d08a2e53ffcae0c3103e5ad6f6076abd960eb1f8a56577040bc1028f702b", Config: domain.VersionConfig{TimeoutMS: 2000, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}},
	}); err != nil {
		t.Fatal(err)
	}
	s := &server{
		store:  store,
		logger: observability.NewLoggerWithWriter("test", io.Discard),
		broker: &testutil.FakeMessaging{PublishInvocationFn: func(_ context.Context, req domain.InvocationRequest) error {
			a.published = append(a.published, req)
			return nil
		}},
		invoker: invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
			a.invoked = append(a.invoked, req)
			return a.answer(req)
		}),
	}
	r := chi.NewRouter()
	// The measurements wrap the response writer, as in production.
	r.Use(observability.NewMetrics().Middleware("control"))
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			p := authz.Principal{Sub: "ana", Tenant: "acme-dev", Roles: []string{"cs:function:invoke:api", "payer"}}
			next.ServeHTTP(w, req.WithContext(authz.WithPrincipal(req.Context(), p)))
		})
	})
	r.Post("/v1/tenants/{tenant}/namespaces/{namespace}/functions/{name}:invoke", s.invokeAPI)
	a.store = store
	a.http = httptest.NewUnstartedServer(r)
	for _, change := range configure {
		change(a.http.Config)
	}
	a.http.Start()
	t.Cleanup(a.http.Close)
	return a
}

func (a *invokeAPI) call(body map[string]any) (int, http.Header, map[string]any) {
	a.t.Helper()
	raw, _ := json.Marshal(body)
	resp, err := http.Post(a.http.URL+"/v1/tenants/acme-dev/namespaces/default/functions/pay:invoke", "application/json", bytes.NewReader(raw))
	if err != nil {
		a.t.Fatal(err)
	}
	defer resp.Body.Close()
	var answer map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&answer)
	return resp.StatusCode, resp.Header, answer
}

// A call that waits runs the function now and puts nothing on the queue.
func TestASynchronousCallRunsWithoutTheQueue(t *testing.T) {
	a := newInvokeAPI(t)
	a.answer = func(req domain.InvocationRequest) (domain.InvocationResult, error) {
		return domain.InvocationResult{
			ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success", DurationMS: 3,
			Result: &domain.FunctionResponse{StatusCode: 200, Body: "paid"},
		}, nil
	}
	for _, mode := range []any{nil, "sync", "SYNC"} {
		a.invoked, a.published = nil, nil
		body := map[string]any{"ref": map[string]any{"alias": "prod"}, "event": map[string]any{"amount": 7}}
		if mode != nil {
			body["mode"] = mode
		}
		status, _, answer := a.call(body)
		if status != http.StatusOK || answer["status"] != "success" || answer["result"].(map[string]any)["body"] != "paid" || answer["duration_ms"] != float64(3) {
			t.Fatalf("mode %v: %d %v", mode, status, answer)
		}
		if len(a.invoked) != 1 || len(a.published) != 0 {
			t.Fatalf("mode %v: %d invocations, %d messages on the queue", mode, len(a.invoked), len(a.published))
		}
		req := a.invoked[0]
		if !req.CallerWaits() || req.Tenant != "acme-dev" || req.Namespace != "default" || req.Ref != (domain.Ref{Function: "pay", Alias: "prod", Version: 1}) ||
			req.Principal.Sub != "ana" || req.ActivationID != answer["activation_id"] || req.Event.(map[string]any)["amount"] != float64(7) || req.DeadlineMS == 0 {
			t.Fatalf("mode %v: the invocation = %+v", mode, req)
		}
	}
}

// A call that does not wait goes to the queue and is answered at once.
func TestAnAsynchronousCallGoesToTheQueue(t *testing.T) {
	a := newInvokeAPI(t)
	status, _, answer := a.call(map[string]any{"mode": "async", "ref": map[string]any{"alias": "prod"}, "event": map[string]any{}})
	if status != http.StatusAccepted || answer["status"] != "queued" {
		t.Fatalf("%d %v", status, answer)
	}
	if len(a.published) != 1 || len(a.invoked) != 0 {
		t.Fatalf("%d messages on the queue, %d direct invocations", len(a.published), len(a.invoked))
	}
	if req := a.published[0]; req.CallerWaits() || req.ActivationID != answer["activation_id"] || req.Ref.Version != 1 {
		t.Fatalf("the queued invocation = %+v", req)
	}
}

// An invoker without room answers 429 and says when to come back; other
// failures keep their own status.
func TestARefusedSynchronousCallSaysWhy(t *testing.T) {
	a := newInvokeAPI(t)
	for refusal, want := range map[cserrors.Code]struct {
		status     int
		retryAfter string
	}{
		cserrors.CSConcurrencyLimit:   {http.StatusTooManyRequests, "1"},
		cserrors.CSTenantInflightLim:  {http.StatusTooManyRequests, "1"},
		cserrors.CSInvokerUnavailable: {http.StatusServiceUnavailable, ""},
		cserrors.CSStorageUnavailable: {http.StatusServiceUnavailable, ""},
	} {
		a.answer = func(domain.InvocationRequest) (domain.InvocationResult, error) {
			return domain.InvocationResult{}, cserrors.New(refusal, "no")
		}
		status, header, answer := a.call(map[string]any{"ref": map[string]any{"alias": "prod"}})
		code, _ := answer["error"].(map[string]any)["code"].(string)
		if status != want.status || header.Get("Retry-After") != want.retryAfter || code != string(refusal) {
			t.Errorf("%s: %d, Retry-After %q, code %s", refusal, status, header.Get("Retry-After"), code)
		}
	}
}

// A function may run for longer than the server's write timeout. Its answer
// is not cut: the time the function may take, until its deadline, does not
// count against the write timeout.
func TestASlowSynchronousCallIsAnsweredPastTheWriteTimeout(t *testing.T) {
	a := newInvokeAPI(t, func(s *http.Server) { s.WriteTimeout = 200 * time.Millisecond }) // the function's timeout is 2 s
	a.answer = func(req domain.InvocationRequest) (domain.InvocationResult, error) {
		time.Sleep(600 * time.Millisecond)
		return domain.InvocationResult{
			ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success",
			Result: &domain.FunctionResponse{StatusCode: 200, Body: "paid"},
		}, nil
	}
	raw, _ := json.Marshal(map[string]any{"ref": map[string]any{"alias": "prod"}})
	resp, err := a.http.Client().Post(a.http.URL+"/v1/tenants/acme-dev/namespaces/default/functions/pay:invoke", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("the answer of a 600 ms function behind a 200 ms write timeout was cut: %v", err)
	}
	defer resp.Body.Close()
	var answer map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil || resp.StatusCode != http.StatusOK || answer["status"] != "success" {
		t.Fatalf("%d %v (%v)", resp.StatusCode, answer, err)
	}
}
