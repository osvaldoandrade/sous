package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/invoke"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/testutil"
	"github.com/osvaldoandrade/sous/internal/testutil/cefastest"
)

// caller is an identity provider whose tokens read "tenant/user/roles".
type caller struct{}

func (caller) Name() string { return "test" }

func (caller) Introspect(_ context.Context, token string) (authz.Principal, error) {
	parts := strings.Split(token, "/")
	if len(parts) != 3 {
		return authz.Principal{}, cserrors.New(cserrors.CSAuthnInvalidToken, "invalid token")
	}
	return authz.Principal{Tenant: parts[0], Sub: parts[1], Roles: strings.Split(parts[2], "+")}, nil
}

// directGateway is a gateway over real HTTP, with the function shop/pay of
// tenant acme behind the alias prod.
func directGateway(t *testing.T, inv invoke.Invoker, change ...func(*config.Config)) (*httptest.Server, *int) {
	t.Helper()
	return directGatewayAt(t, inv, nil, change...)
}

// directGatewayAt is directGateway with the request rates counted on the
// clock now, for the tests that say how many requests a rate lets through:
// on the clock of the machine a slow run refills what it should find empty.
func directGatewayAt(t *testing.T, inv invoke.Invoker, now func() time.Time, change ...func(*config.Config)) (*httptest.Server, *int) {
	t.Helper()
	cfg := cefastest.Start(t).Config()
	for _, c := range change {
		c(&cfg)
	}
	store := openStorage(t, cfg)
	code := []byte("code")
	if err := store.CreateFunction(t.Context(), domain.Function{Tenant: "acme", Namespace: "shop", Name: "pay"}); err != nil {
		t.Fatal(err)
	}
	if err := store.PublishVersion(t.Context(), persistence.Publication{
		Tenant: "acme", Namespace: "shop", Function: "pay", DraftID: "d", Alias: "prod", Bundle: code,
		Version: domain.Version{Version: 1, SHA256: sha(code), Config: domain.VersionConfig{TimeoutMS: 2000, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}}},
	}); err != nil {
		t.Fatal(err)
	}
	published := 0
	broker := &testutil.FakeMessaging{PublishInvocationFn: func(context.Context, domain.InvocationRequest) error {
		published++
		return nil
	}}
	s := &server{cfg: cfg, store: store, broker: broker, invoker: inv, idemStore: store.Idempotency(), now: now}
	server := httptest.NewServer(s.router(caller{}))
	t.Cleanup(server.Close)
	return server, &published
}

func webCall(ctx context.Context, server *httptest.Server, body string) (*http.Response, string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/web/acme/shop/pay/prod?x=1", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer acme/ana/cs:function:invoke:http+payer")
	resp, err := server.Client().Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, string(raw), nil
}

// A web call runs the function now, through the invoker, and puts nothing on
// the queue.
func TestAWebCallRunsWithoutTheQueue(t *testing.T) {
	var got domain.InvocationRequest
	server, published := directGateway(t, invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		got = req
		return domain.InvocationResult{
			ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success",
			Result: &domain.FunctionResponse{StatusCode: 201, Headers: map[string]string{"x-shop": "open"}, Body: "paid"},
		}, nil
	}))
	resp, body, err := webCall(t.Context(), server, `{"amount":7}`)
	if err != nil || resp.StatusCode != http.StatusCreated || body != "paid" || resp.Header.Get("x-shop") != "open" {
		t.Fatalf("answer: %v %q, %v", resp, body, err)
	}
	if *published != 0 {
		t.Fatalf("%d invocations went to the queue", *published)
	}
	if !got.CallerWaits() || got.Trigger.Type != "http" || got.Tenant != "acme" || got.Namespace != "shop" ||
		got.Ref != (domain.Ref{Function: "pay", Alias: "prod", Version: 1}) || got.Principal.Sub != "ana" || got.ActivationID == "" || got.RequestID == "" {
		t.Fatalf("the invocation = %+v", got)
	}
	if until := time.Until(time.UnixMilli(got.DeadlineMS)); until < time.Second || until > 2*time.Second {
		t.Fatalf("the deadline is %v away, want the version's 2 s", until)
	}
	event := got.Event.(map[string]any)
	if event["rawQueryString"] != "x=1" || event["isBase64Encoded"] != true {
		t.Fatalf("the event = %v", event)
	}
	if _, leaked := event["headers"].(map[string]string)["authorization"]; leaked {
		t.Fatal("the caller's token is in the event")
	}
}

// An invoker without room answers 429 and says when to come back. Other
// failures keep their status.
func TestARefusedWebCallSaysWhy(t *testing.T) {
	for refusal, want := range map[cserrors.Code]struct {
		status     int
		retryAfter string
	}{
		cserrors.CSConcurrencyLimit:   {http.StatusTooManyRequests, "1"},
		cserrors.CSTenantInflightLim:  {http.StatusTooManyRequests, "1"},
		cserrors.CSInvokerUnavailable: {http.StatusServiceUnavailable, ""},
		cserrors.CSStorageUnavailable: {http.StatusServiceUnavailable, ""},
	} {
		server, _ := directGateway(t, invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
			return domain.InvocationResult{}, cserrors.New(refusal, "no")
		}))
		resp, body, err := webCall(t.Context(), server, `{}`)
		if err != nil || resp.StatusCode != want.status || resp.Header.Get("Retry-After") != want.retryAfter || !strings.Contains(body, string(refusal)) {
			t.Errorf("%s: %v, Retry-After %q, body %s (%v)", refusal, resp.StatusCode, resp.Header.Get("Retry-After"), body, err)
		}
	}
}

// When the client hangs up, the invocation is told, which is what stops the
// function.
func TestAClientThatHangsUpCancelsTheInvocation(t *testing.T) {
	started, ended := make(chan struct{}), make(chan error, 1)
	server, _ := directGateway(t, invoke.Func(func(ctx context.Context, _ domain.InvocationRequest) (domain.InvocationResult, error) {
		close(started)
		select {
		case <-ctx.Done():
			ended <- ctx.Err()
		case <-time.After(10 * time.Second):
			ended <- nil
		}
		return domain.InvocationResult{}, ctx.Err()
	}))
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()
	if _, _, err := webCall(ctx, server, `{}`); err == nil {
		t.Fatal("the call returned although its client hung up")
	}
	select {
	case err := <-ended:
		if err == nil {
			t.Fatal("the invocation ran to its own end")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the invocation went on after the client hung up")
	}
}

// A request that was refused before the function ran is to be repeated, with
// its Idempotency-Key, and must then run: the refusal is not what the key
// stands for.
func TestARefusalIsNotStoredUnderTheIdempotencyKey(t *testing.T) {
	calls := 0
	server, _ := directGateway(t, invoke.Func(func(_ context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		calls++
		if calls == 1 {
			return domain.InvocationResult{}, cserrors.New(cserrors.CSConcurrencyLimit, "no room")
		}
		// The function may answer 429 itself. That is its answer.
		return domain.InvocationResult{
			ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success",
			Result: &domain.FunctionResponse{StatusCode: 429, Body: "the shop is full"},
		}, nil
	}))
	call := func() (*http.Response, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, server.URL+"/v1/web/acme/shop/pay/prod", strings.NewReader(`{"amount":7}`))
		req.Header.Set("Authorization", "Bearer acme/ana/cs:function:invoke:http+payer")
		req.Header.Set("Idempotency-Key", "order-0001")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp, string(raw)
	}
	if resp, body := call(); resp.StatusCode != http.StatusTooManyRequests || !strings.Contains(body, "CS_CONCURRENCY_LIMIT") || resp.Header.Get(idempotencyReplayHeader) != "" {
		t.Fatalf("the refused request: %d %s", resp.StatusCode, body)
	}
	// The same request again runs the function.
	if resp, body := call(); resp.StatusCode != http.StatusTooManyRequests || body != "the shop is full" || resp.Header.Get(idempotencyReplayHeader) != "" || calls != 2 {
		t.Fatalf("the repeated request: %d %q after %d calls, replay %q", resp.StatusCode, body, calls, resp.Header.Get(idempotencyReplayHeader))
	}
	// Now the key stands for the function's answer, whatever its status.
	if resp, body := call(); body != "the shop is full" || resp.Header.Get(idempotencyReplayHeader) != "1" || calls != 2 {
		t.Fatalf("a third request: %d %q after %d calls, replay %q", resp.StatusCode, body, calls, resp.Header.Get(idempotencyReplayHeader))
	}
}

// A request with an Idempotency-Key runs to its end even when its client
// hangs up: the client means to ask again, and then gets the answer of that
// one run instead of a second run or the record of a canceled one.
func TestAKeyedRequestOutlivesItsClient(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var runs atomic.Int32
	server, _ := directGateway(t, invoke.Func(func(ctx context.Context, req domain.InvocationRequest) (domain.InvocationResult, error) {
		if runs.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return domain.InvocationResult{}, ctx.Err()
		}
		return domain.InvocationResult{
			ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "success",
			Result: &domain.FunctionResponse{StatusCode: 200, Body: "paid once"},
		}, nil
	}))
	call := func(ctx context.Context) (*http.Response, string, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/web/acme/shop/pay/prod", strings.NewReader(`{"amount":7}`))
		req.Header.Set("Authorization", "Bearer acme/ana/cs:function:invoke:http+payer")
		req.Header.Set("Idempotency-Key", "order-0002")
		resp, err := server.Client().Do(req)
		if err != nil {
			return nil, "", err
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp, string(raw), nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	hungUp := make(chan struct{})
	go func() {
		defer close(hungUp)
		_, _, _ = call(ctx)
	}()
	<-started
	cancel()
	<-hungUp
	// The run is still going. Let it finish and its answer be stored, then
	// ask again.
	time.Sleep(50 * time.Millisecond)
	close(release)
	time.Sleep(200 * time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, body, err := call(t.Context())
		if err == nil && resp.StatusCode == http.StatusOK && body == "paid once" && resp.Header.Get(idempotencyReplayHeader) == "1" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the repeated request: %v %q, %v", resp, body, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("the function ran %d times", n)
	}
}

// The request rate of a tenant is counted only for callers who are that
// tenant. Whoever has no token, or the token of another tenant, is turned
// away before, and cannot use up a rate that is not theirs.
func TestOnlyTheTenantItselfUsesItsRequestRate(t *testing.T) {
	runs := 0
	server, _ := directGateway(t, invoke.Func(func(context.Context, domain.InvocationRequest) (domain.InvocationResult, error) {
		runs++
		return domain.InvocationResult{Status: "success", Result: &domain.FunctionResponse{StatusCode: 200, Body: "ok"}}, nil
	}), func(cfg *config.Config) { cfg.CSHTTPGateway.RateLimits.TenantRPS = 2 })

	call := func(token string) int {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, server.URL+"/v1/web/acme/shop/pay/prod", strings.NewReader(`{}`))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	// Twenty requests each from nobody, from a bad token and from another
	// tenant: ten times the rate of acme.
	for range 20 {
		if status := call(""); status != http.StatusUnauthorized {
			t.Fatalf("a request without a token: %d", status)
		}
		if status := call("garbage"); status != http.StatusUnauthorized {
			t.Fatalf("a request with a token nobody issued: %d", status)
		}
		if status := call("globex/eve/cs:function:invoke:http+payer"); status != http.StatusForbidden {
			t.Fatalf("a request of another tenant: %d", status)
		}
	}
	// The rate of acme is whole.
	own := "acme/ana/cs:function:invoke:http+payer"
	if first, second := call(own), call(own); first != http.StatusOK || second != http.StatusOK {
		t.Fatalf("the tenant's own first two requests: %d and %d", first, second)
	}
	if status := call(own); status != http.StatusTooManyRequests {
		t.Fatalf("the tenant's third request in the same instant: %d", status)
	}
	if runs != 2 {
		t.Fatalf("the function ran %d times", runs)
	}
}
