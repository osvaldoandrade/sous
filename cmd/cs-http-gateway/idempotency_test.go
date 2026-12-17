package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence/cefasdb"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

// bearer is an identity provider whose tokens read "tenant/user/roles".
type bearer struct{}

func (bearer) Name() string { return "test" }

func (bearer) Introspect(_ context.Context, token string) (authz.Principal, error) {
	parts := strings.Split(token, "/")
	if len(parts) != 3 {
		return authz.Principal{}, cserrors.New(cserrors.CSAuthnInvalidToken, "invalid token")
	}
	return authz.Principal{Tenant: parts[0], Sub: parts[1], Roles: strings.Split(parts[2], "+")}, nil
}

// gateways starts two replicas on one database. The functions pay and other
// exist in two namespaces of acme, and answer with the number of the run.
type gateways struct {
	t        *testing.T
	replicas [2]*httptest.Server
	runs     []api.InvocationRequest
}

func startGateways(t *testing.T, change func(*config.Config)) *gateways {
	t.Helper()
	g := &gateways{t: t}
	cfg := cefastest.Start(t).Config()
	cfg.CSHTTPGateway.Limits.MaxBodyBytes = 1024
	if change != nil {
		change(&cfg)
	}
	var first *cefasdb.Store
	for i := range g.replicas {
		store := openStorage(t, cfg)
		if first == nil {
			first = store
		}
		broker := &testutil.FakeMessaging{PublishInvocationFn: func(ctx context.Context, req api.InvocationRequest) error {
			g.runs = append(g.runs, req)
			return store.SaveInvocationOutput(ctx, persistence.InvocationOutput{Tenant: req.Tenant, Result: api.InvocationResult{
				ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success",
				Result: &api.FunctionResponse{StatusCode: 200, Body: fmt.Sprintf("run %d", len(g.runs))},
			}}, time.Hour)
		}}
		s := &server{cfg: cfg, store: store, broker: broker, idemStore: store.Idempotency()}
		g.replicas[i] = httptest.NewServer(s.router(bearer{}))
		t.Cleanup(g.replicas[i].Close)
	}
	for _, namespace := range []string{"shop", "billing"} {
		for _, name := range []string{"pay", "other"} {
			bundle := []byte(namespace + name)
			if err := first.PublishVersion(context.Background(), persistence.Publication{
				Tenant: "acme", Namespace: namespace, Function: name, DraftID: "d", Alias: "prod", Bundle: bundle,
				Version: api.VersionRecord{Version: 1, SHA256: sha(bundle), Config: api.VersionConfig{TimeoutMS: 2000, Authz: api.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}},
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	return g
}

type call struct {
	replica           int
	method, path      string
	caller, key, body string
}

const payer = "acme/ana/cs:function:invoke:http+payer"

// do returns the status, the body and whether the answer was a stored one.
func (g *gateways) do(c call) (int, string, bool) {
	g.t.Helper()
	if c.method == "" {
		c.method = http.MethodPost
	}
	if c.path == "" {
		c.path = "/v1/web/acme/shop/pay/prod"
	}
	if c.caller == "" {
		c.caller = payer
	}
	req := httptest.NewRequest(c.method, c.path, strings.NewReader(c.body))
	req.Header.Set("Authorization", "Bearer "+c.caller)
	if c.key != "" {
		req.Header.Set("Idempotency-Key", c.key)
	}
	w := httptest.NewRecorder()
	g.replicas[c.replica].Config.Handler.ServeHTTP(w, req)
	return w.Code, w.Body.String(), w.Header().Get(idempotencyReplayHeader) == "1"
}

func (g *gateways) want(what string, c call, status int, body string, replayed bool) {
	g.t.Helper()
	gotStatus, gotBody, gotReplayed := g.do(c)
	if gotStatus != status || !strings.Contains(gotBody, body) || gotReplayed != replayed {
		g.t.Errorf("%s: %d %q replayed=%v, want %d %q replayed=%v", what, gotStatus, gotBody, gotReplayed, status, body, replayed)
	}
}

func TestIdempotencyKeyIsSharedByGateways(t *testing.T) {
	g := startGateways(t, nil)
	g.want("first request", call{key: "order-0001", body: "a"}, 200, "run 1", false)
	g.want("retry at the other replica", call{replica: 1, key: "order-0001", body: "a"}, 200, "run 1", true)
	g.want("another body", call{replica: 1, key: "order-0001", body: "b"}, 409, "CS_IDEMPOTENCY_CONFLICT", false)
	g.want("another method", call{key: "order-0001", body: "a", method: http.MethodPut}, 409, "CS_IDEMPOTENCY_CONFLICT", false)
	g.want("another query", call{key: "order-0001", body: "a", path: "/v1/web/acme/shop/pay/prod?x=1"}, 409, "CS_IDEMPOTENCY_CONFLICT", false)
	g.want("another path", call{key: "order-0001", body: "a", path: "/v1/web/acme/shop/pay/prod/refund"}, 409, "CS_IDEMPOTENCY_CONFLICT", false)
	g.want("without a key", call{body: "a"}, 200, "run 2", false)
	g.want("another function", call{key: "order-0001", body: "a", path: "/v1/web/acme/shop/other/prod"}, 200, "run 3", false)
	g.want("the same function name in another namespace", call{key: "order-0001", body: "a", path: "/v1/web/acme/billing/pay/prod"}, 200, "run 4", false)
	g.want("another caller who chose the same key", call{key: "order-0001", body: "b", caller: "acme/bob/cs:function:invoke:http+payer"}, 200, "run 5", false)
	seen := map[string]bool{}
	for _, run := range g.runs {
		if seen[run.ActivationID] {
			t.Errorf("two different requests share the activation %s", run.ActivationID)
		}
		seen[run.ActivationID] = true
	}
}

// A stored answer is as confidential as the function, and the keys of a tenant
// are its own.
func TestStoredAnswerNeedsTheSameAuthorization(t *testing.T) {
	g := startGateways(t, nil)
	g.want("first request", call{key: "order-0001", body: "a"}, 200, "run 1", false)
	for what, caller := range map[string]string{
		"caller of another tenant":         "globex/ana/cs:function:invoke:http+payer",
		"caller without the action":        "acme/ana/payer",
		"caller without the function role": "acme/ana/cs:function:invoke:http",
	} {
		g.want(what, call{key: "order-0001", body: "a", caller: caller}, 403, "CS_AUTHZ", false)
		g.want(what+", reserving a key", call{key: "order-0002", body: "x", caller: caller}, 403, "CS_AUTHZ", false)
	}
	g.want("the owner's next key", call{key: "order-0002", body: "a"}, 200, "run 2", false)
	g.want("a request that is too large", call{key: "order-0003", body: strings.Repeat("a", 1025)}, 413, "CS_BODY_TOO_LARGE", false)
}

// A gateway can stop after it reserved the key or before it stored the answer.
// The retry then belongs to the same activation, so the invoker answers it
// with the first result instead of running the function again.
func TestRetryAfterALostAnswerKeepsTheActivation(t *testing.T) {
	g := startGateways(t, nil)
	s := g.replicas[0].Config.Handler
	canceled, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/web/acme/shop/pay/prod", strings.NewReader("a")).WithContext(canceled)
	req.Header.Set("Authorization", "Bearer "+payer)
	req.Header.Set("Idempotency-Key", "order-0001")
	// The caller hangs up as soon as the answer is written.
	s.ServeHTTP(&hangUp{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}, req)
	g.want("retry after hanging up", call{replica: 1, key: "order-0001", body: "a"}, 200, "run 1", true)
}

type hangUp struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (h *hangUp) Write(b []byte) (int, error) {
	defer h.cancel()
	return h.ResponseRecorder.Write(b)
}

// Nobody but its own callers can use up a tenant's request rate.
func TestRateIsSpentOnlyByTheTenantsOwnCallers(t *testing.T) {
	g := startGateways(t, func(cfg *config.Config) { cfg.CSHTTPGateway.RateLimits.TenantRPS = 1 })
	for i := 0; i < 5; i++ {
		g.want("caller of another tenant", call{caller: "globex/eve/cs:function:invoke:http+payer"}, 403, "CS_AUTHZ_RESOURCE_MISMATCH", false)
		g.want("caller without a valid token", call{caller: "eve"}, 401, "CS_AUTHN", false)
	}
	g.want("the tenant's first request", call{}, 200, "run 1", false)
	g.want("the tenant's second request", call{}, 429, "CS_RATE_LIMITED", false)
}
