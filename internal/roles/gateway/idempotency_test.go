package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/idempotency"
	"github.com/osvaldoandrade/sous/internal/invoke"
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
	servers  [2]*server
	replicas [2]*httptest.Server

	mu   sync.Mutex
	runs []domain.InvocationRequest
	// refuse, when set, decides whether the invoker refuses an invocation,
	// which then does not run.
	refuse func(domain.InvocationRequest) error
	// running, when set, is called by every run before it answers.
	running func(domain.InvocationRequest)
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
		invoker := invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
			g.mu.Lock()
			if g.refuse != nil {
				if err := g.refuse(req); err != nil {
					g.mu.Unlock()
					return domain.InvocationResult{}, err
				}
			}
			g.runs = append(g.runs, req)
			n, running := len(g.runs), g.running
			g.mu.Unlock()
			if running != nil {
				running(req)
			}
			return domain.InvocationResult{
				ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success",
				Result: &domain.FunctionResponse{StatusCode: 200, Body: fmt.Sprintf("run %d", n)},
			}, nil
		})
		g.servers[i] = &server{cfg: cfg, store: store, broker: &testutil.FakeMessaging{}, invoker: invoker, idemStore: store.Idempotency()}
		g.replicas[i] = httptest.NewServer(g.servers[i].router(bearer{}))
		t.Cleanup(g.replicas[i].Close)
	}
	for _, namespace := range []string{"shop", "billing"} {
		for _, name := range []string{"pay", "other"} {
			bundle := []byte(namespace + name)
			if err := first.CreateFunction(context.Background(), domain.Function{Tenant: "acme", Namespace: namespace, Name: name}); err != nil {
				t.Fatal(err)
			}
			if err := first.PublishVersion(context.Background(), persistence.Publication{
				Tenant: "acme", Namespace: namespace, Function: name, DraftID: "d", Alias: "prod", Bundle: bundle,
				Version: domain.Version{Version: 1, SHA256: sha(bundle), Config: domain.VersionConfig{TimeoutMS: 2000, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}},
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
	w := g.send(c)
	return w.Code, w.Body.String(), w.Header().Get(idempotencyReplayHeader) == "1"
}

// send returns the whole answer to a call.
func (g *gateways) send(c call) *httptest.ResponseRecorder {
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
	return w
}

func (g *gateways) runCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.runs)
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

// A retry that reaches another replica while the first request still runs
// does not run the function a second time. It is told to come back, and once
// the first run answered, it gets that answer.
func TestARequestInProgressRunsOnceAcrossReplicas(t *testing.T) {
	g := startGateways(t, nil)
	started, release := make(chan struct{}, 2), make(chan struct{})
	g.running = func(domain.InvocationRequest) {
		started <- struct{}{}
		<-release
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()

	first := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { first <- g.send(call{key: "order-0001", body: "a"}) })
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the first request did not run the function")
	}

	retry := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { retry <- g.send(call{replica: 1, key: "order-0001", body: "a"}) })
	select {
	case <-started:
		t.Fatal("the function started a second time while the first run of the request was in progress")
	case w := <-retry:
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), string(cserrors.CSIdempotencyConflict)) {
			t.Fatalf("the retry during the run = %d %s, want 409 %s", w.Code, w.Body, cserrors.CSIdempotencyConflict)
		}
		if seconds, err := strconv.Atoi(w.Header().Get("Retry-After")); err != nil || seconds < 1 {
			t.Fatalf("the retry during the run has Retry-After %q", w.Header().Get("Retry-After"))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the retry during the run got no answer")
	}

	releaseOnce()
	if w := <-first; w.Code != http.StatusOK || w.Body.String() != "run 1" {
		t.Fatalf("the first request = %d %q", w.Code, w.Body)
	}
	g.want("the retry after the run", call{replica: 1, key: "order-0001", body: "a"}, 200, "run 1", true)
	if n := g.runCount(); n != 1 {
		t.Fatalf("the function ran %d times for one request", n)
	}
}

// What a run that did not get an answer to store leaves of its key. A request
// refused before the function ran gives it up, so that the retry runs. One
// whose outcome is unknown, because the invoker did not answer, keeps it until
// the function's deadline plus a grace, as a gateway that stopped during the
// run does: the function may still run, and only after that time does the
// retry run, finding the outcome in the record of the activation if there
// is one.
func TestWhatARunWithoutAnAnswerLeavesOfItsKey(t *testing.T) {
	const timeout = 2 * time.Second // of the functions startGateways publishes
	for name, tc := range map[string]struct {
		refusal    cserrors.Code
		status     int
		heldUntil  time.Duration
		retryAfter string
	}{
		"refused for lack of room": {refusal: cserrors.CSTenantInflightLim, status: 429, retryAfter: "1"},
		"refused as invalid":       {refusal: cserrors.CSValidationFailed, status: 400},
		"no answer from the invoker": {
			refusal: cserrors.CSInvokerUnavailable, status: 503, heldUntil: timeout + idempotencyHoldGrace,
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := startGateways(t, nil)
			var clock atomic.Int64
			clock.Store(time.Now().UnixNano())
			keys := idempotency.NewMemoryStore(func() time.Time { return time.Unix(0, clock.Load()) })
			for _, s := range g.servers {
				s.idemStore = keys
			}
			g.refuse = func(domain.InvocationRequest) error { return cserrors.New(tc.refusal, "no") }
			w := g.send(call{key: "order-0001", body: "a"})
			if w.Code != tc.status || w.Header().Get("Retry-After") != tc.retryAfter {
				t.Fatalf("the first attempt = %d, Retry-After %q", w.Code, w.Header().Get("Retry-After"))
			}
			g.refuse = nil
			if tc.heldUntil > 0 {
				g.want("a retry while the key is held", call{replica: 1, key: "order-0001", body: "a"}, 409, "in progress", false)
				clock.Add(int64(tc.heldUntil - time.Second))
				g.want("a retry just before the hold ends", call{replica: 1, key: "order-0001", body: "a"}, 409, "in progress", false)
				clock.Add(int64(2 * time.Second))
			}
			g.want("the retry", call{replica: 1, key: "order-0001", body: "a"}, 200, "run 1", false)
			g.want("the retry after it", call{key: "order-0001", body: "a"}, 200, "run 1", true)
		})
	}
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
