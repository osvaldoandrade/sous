package codeq

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
)

// These tests script the failures a healthy stack does not produce. What
// codeQ and Tikti really do is covered by stack_test.go.

// peer plays Tikti and codeQ. Answers are scripted per "METHOD path"; the
// last answer of a script repeats.
type peer struct {
	t   *testing.T
	url string

	mu       sync.Mutex
	script   map[string][]answer
	requests []request
	issued   int
}

type answer struct {
	status int
	body   string
}

type request struct{ route, token, body string }

func (p *peer) on(route string, answers ...answer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.script[route] = answers
}

func (p *peer) seen(route string) []request {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []request
	for _, r := range p.requests {
		if r.route == route {
			out = append(out, r)
		}
	}
	return out
}

func (p *peer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	route := r.Method + " " + r.URL.Path
	p.mu.Lock()
	p.requests = append(p.requests, request{route, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), string(body)})
	answers := p.script[route]
	if len(answers) > 1 {
		p.script[route] = answers[1:]
	}
	if len(answers) == 0 && route == "POST /token" {
		// By default a credential "tk_<tenant>" buys a token of <tenant>.
		p.issued++
		form, _ := url.ParseQuery(string(body))
		credential := strings.TrimPrefix(form.Get("client_secret"), "tk_")
		answers = []answer{{200, `{"access_token":"` + fakeToken(credential, p.issued) + `","expires_in":600}`}}
	}
	p.mu.Unlock()
	if len(answers) == 0 {
		p.t.Errorf("unexpected request %s", route)
		w.WriteHeader(http.StatusTeapot)
		return
	}
	w.WriteHeader(answers[0].status)
	_, _ = io.WriteString(w, answers[0].body)
}

func fakeToken(tenant string, n int) string {
	claims, _ := json.Marshal(map[string]any{"tid": tenant, "n": n})
	return "h." + base64.RawURLEncoding.EncodeToString(claims) + ".s"
}

func newPeer(t *testing.T) (*peer, *Provider) {
	t.Helper()
	p := &peer{t: t, script: map[string][]answer{}}
	server := httptest.NewServer(p)
	t.Cleanup(server.Close)
	p.url = server.URL

	var cfg config.Config
	q := &cfg.Plugins.Messaging.CodeQ
	q.BaseURL, q.TokenURL, q.Credential = server.URL+"/", server.URL+"/token", "tk_sous-platform"
	q.Topics.Invoke, q.Topics.DLQInvoke = "cs.invoke", "cs.dlq.invoke"
	cfg.Plugins.Secrets.Driver = "memory"
	cfg.Plugins.Secrets.Memory.Seed = map[string]string{
		"acme/" + TenantCredentialPath:   "tk_acme",
		"thief/" + TenantCredentialPath:  "tk_acme",
		"hollow/" + TenantCredentialPath: "  ",
	}
	built, err := NewFromConfig(cfg)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	provider := built.(*Provider)
	provider.logger = observability.NewLoggerWithWriter("test", io.Discard)
	return p, provider
}

const (
	createRoute = "POST /v1/codeq/tasks"
	claimRoute  = "POST /v1/codeq/tasks/claim"
)

func wantErrorCode(t *testing.T, err error, code cserrors.Code) {
	t.Helper()
	var cserr *cserrors.CSError
	if !errors.As(err, &cserr) || cserr.Code != code {
		t.Fatalf("error = %v, want code %s", err, code)
	}
}

func TestNewFromConfigRequiresAWorkingSetup(t *testing.T) {
	file := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(file, []byte("tk_file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	valid := func() config.Config {
		var cfg config.Config
		q := &cfg.Plugins.Messaging.CodeQ
		q.BaseURL, q.TokenURL, q.CredentialFile, q.Topics.Invoke = "codeq:8080", "http://tikti/token", file, "cs.invoke"
		cfg.Plugins.Secrets.Driver = "memory"
		return cfg
	}
	built, err := NewFromConfig(valid())
	if err != nil {
		t.Fatal(err)
	}
	if p := built.(*Provider); p.client.baseURL != "http://codeq:8080" || p.client.tokens.platform != "tk_file" {
		t.Fatalf("base URL %q, credential %q", p.client.baseURL, p.client.tokens.platform)
	}
	for name, breakIt := range map[string]func(*config.Config){
		"base_url":        func(c *config.Config) { c.Plugins.Messaging.CodeQ.BaseURL = "" },
		"token_url":       func(c *config.Config) { c.Plugins.Messaging.CodeQ.TokenURL = "" },
		"credential":      func(c *config.Config) { c.Plugins.Messaging.CodeQ.CredentialFile = "" },
		"not both":        func(c *config.Config) { c.Plugins.Messaging.CodeQ.Credential = "tk_x" },
		"credential_file": func(c *config.Config) { c.Plugins.Messaging.CodeQ.CredentialFile = file + ".missing" },
		"topics.invoke":   func(c *config.Config) { c.Plugins.Messaging.CodeQ.Topics.Invoke = "" },
		"secrets":         func(c *config.Config) { c.Plugins.Secrets.Driver = "none" },
	} {
		cfg := valid()
		breakIt(&cfg)
		if _, err := NewFromConfig(cfg); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: error = %v", name, err)
		}
	}
}

// Each queue is reached with the token of its owner, and tokens are reused.
func TestCallsCarryTheOwnersToken(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(createRoute, answer{202, `{"id":"x"}`})
	ctx := context.Background()
	for range 2 {
		if err := p.Publish(ctx, "orders", "acme", "T", 1); err != nil {
			t.Fatal(err)
		}
		if err := p.PublishPlatform(ctx, "cs.audit.acme", "acme", "T", 1); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []string{"acme", "sous-platform", "acme", "sous-platform"} {
		if got, _ := tokenTenant(peer.seen(createRoute)[i].token); got != want {
			t.Errorf("call %d used a token of %q, want %q", i, got, want)
		}
	}
	if n := len(peer.seen("POST /token")); n != 2 {
		t.Errorf("%d tokens were requested, want one per owner", n)
	}
}

func TestTenantQueuesFailClosed(t *testing.T) {
	_, p := newPeer(t)
	ctx := context.Background()
	for tenant, why := range map[string]string{
		"nobody": "has no codeQ credential", "hollow": "is empty", "thief": "belongs to another tenant", "": "a tenant is required",
	} {
		err := p.Publish(ctx, "orders", tenant, "T", 1)
		wantErrorCode(t, err, cserrors.CSCodeQNotConnected)
		if !strings.Contains(err.Error(), why) {
			t.Errorf("tenant %q: %v", tenant, err)
		}
	}
	wantErrorCode(t, p.Publish(ctx, "cs.invoke", "acme", "T", 1), cserrors.CSCodeQPublishFailed)
	none := func(messaging.Envelope) error { return nil }
	wantErrorCode(t, p.ConsumeTopic(ctx, "acme", "cs.invoke", none), cserrors.CSCodeQSubFailed)
	wantErrorCode(t, p.ConsumeTopic(ctx, " ", "orders", none), cserrors.CSCodeQSubFailed)
}

func TestTokenLifecycle(t *testing.T) {
	peer, p := newPeer(t)
	now := time.Now()
	tokens := p.client.tokens
	tokens.now = func() time.Time { return now }
	ctx := context.Background()
	get := func() string {
		t.Helper()
		token, err := tokens.Token(ctx, platform)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	first := get()
	now = now.Add(7 * time.Minute)
	if get() != first {
		t.Fatal("a fresh token was replaced")
	}
	// Tikti is down when the token is due for renewal, then comes back.
	peer.on("POST /token", answer{503, ``})
	now = now.Add(2 * time.Minute)
	if get() != first {
		t.Fatal("a valid token was dropped because Tikti was down")
	}
	now = now.Add(2 * time.Minute)
	_, err := tokens.Token(ctx, platform)
	wantErrorCode(t, err, cserrors.CSIdentityUnavailable)
	peer.on("POST /token", answer{200, `{"access_token":"","expires_in":600}`})
	_, err = tokens.Token(ctx, platform)
	wantErrorCode(t, err, cserrors.CSIdentityUnavailable)
	peer.on("POST /token", answer{401, `{"error":"invalid_client"}`})
	_, err = tokens.Token(ctx, platform)
	wantErrorCode(t, err, cserrors.CSCodeQNotConnected)
	peer.on("POST /token")
	if get() == first {
		t.Fatal("an expired token was reused")
	}
	for _, malformed := range []string{"opaque", "a.%%%.c", "a." + base64.RawURLEncoding.EncodeToString([]byte("x")) + ".c"} {
		if _, err := tokenTenant(malformed); err == nil {
			t.Errorf("token %q was accepted", malformed)
		}
	}
}

func TestRefusedTokenIsReplacedOnce(t *testing.T) {
	peer, p := newPeer(t)
	now := time.Now()
	p.client.tokens.now = func() time.Time { return now }
	if _, err := p.client.tokens.Token(context.Background(), platform); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	peer.on(createRoute, answer{401, `{"error":"invalid token"}`}, answer{202, `{}`})
	if err := p.PublishPlatform(context.Background(), "cs.x", "acme", "T", 1); err != nil {
		t.Fatal(err)
	}
	calls := peer.seen(createRoute)
	if len(calls) != 2 || calls[0].token == calls[1].token {
		t.Fatalf("calls = %+v", calls)
	}
	peer.on(createRoute, answer{401, `{"error":"invalid token"}`})
	now = now.Add(time.Minute)
	wantErrorCode(t, p.PublishPlatform(context.Background(), "cs.x", "acme", "T", 1), cserrors.CSCodeQPublishFailed)
	if n := len(peer.seen(createRoute)); n != 4 {
		t.Fatalf("a call refused twice was tried %d times, want 2", n-2)
	}
	// codeQ refuses fresh tokens too: asking Tikti for more does not help.
	for range 5 {
		wantErrorCode(t, p.PublishPlatform(context.Background(), "cs.x", "acme", "T", 1), cserrors.CSCodeQPublishFailed)
	}
	if calls, tokens := len(peer.seen(createRoute)), len(peer.seen("POST /token")); calls != 9 || tokens != 3 {
		t.Fatalf("calls = %d, tokens = %d, want 9 and 3", calls, tokens)
	}
	if !p.client.tokens.Replace(platform, "a token another call already replaced") {
		t.Fatal("a call with a replaced token must be repeated with the new one")
	}
}

func TestPublishRepeatsOnlyWhatCanSucceed(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(createRoute, answer{503, `{"error":"leader_unavailable"}`}, answer{429, ``}, answer{202, `{}`})
	if err := p.PublishInvocation(context.Background(), api.InvocationRequest{RequestID: "req_1", Tenant: "acme"}); err != nil {
		t.Fatal(err)
	}
	for _, call := range peer.seen(createRoute) {
		if !strings.Contains(call.body, `"taskId":"req_1"`) {
			t.Fatalf("a repeated publish changed identity: %s", call.body)
		}
	}
	peer.on(createRoute, answer{503, ``})
	wantErrorCode(t, p.PublishInvocation(context.Background(), api.InvocationRequest{RequestID: "req_2"}), cserrors.CSCodeQUnavailable)
	before := len(peer.seen(createRoute))
	peer.on(createRoute, answer{400, `{"error":"invalid command"}`})
	wantErrorCode(t, p.PublishInvocation(context.Background(), api.InvocationRequest{RequestID: "req_3"}), cserrors.CSCodeQPublishFailed)
	if n := len(peer.seen(createRoute)) - before; n != 1 {
		t.Fatalf("a refused publish was tried %d times", n)
	}
	wantErrorCode(t, p.PublishInvocation(context.Background(), api.InvocationRequest{}), cserrors.CSCodeQPublishFailed)
	wantErrorCode(t, p.PublishPlatform(context.Background(), "cs.x", "acme", "T", func() {}), cserrors.CSCodeQPublishFailed)
	p.dlqInvokeTopic = ""
	if err := p.PublishDLQInvoke(context.Background(), "acme", api.InvocationRequest{}); err != nil {
		t.Fatal("publishing to a disabled DLQ must do nothing")
	}
}

// An outage of the storage fails every invocation in the queue again and
// again. It must not push them to the dead-letter queue within seconds.
func TestFailedInvocationsOutliveAShortOutage(t *testing.T) {
	var total time.Duration
	for delivery := 1; delivery < platformDeliveries; delivery++ {
		total += nackDelay(delivery)
	}
	if nackDelay(0) != time.Second || nackDelay(1) != time.Second || nackDelay(3) != 16*time.Second || nackDelay(1000) != maxNackDelay || total < 20*time.Minute {
		t.Fatalf("delays %s %s %s %s, total %s", nackDelay(0), nackDelay(1), nackDelay(3), nackDelay(1000), total)
	}
	if deliveryNumber(1) != 1 || deliveryNumber(3) != 2 || deliveryNumber(19) != platformDeliveries {
		t.Fatalf("deliveries %d %d %d", deliveryNumber(1), deliveryNumber(3), deliveryNumber(19))
	}
	peer, p := newPeer(t)
	peer.on(createRoute, answer{202, `{}`})
	if err := p.PublishInvocation(context.Background(), api.InvocationRequest{RequestID: "req_1", Tenant: "acme"}); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), "orders", "acme", "T", 1); err != nil {
		t.Fatal(err)
	}
	calls := peer.seen(createRoute)
	if !strings.Contains(calls[0].body, `"maxAttempts":20`) || strings.Contains(calls[1].body, "maxAttempts") {
		t.Fatalf("bodies: %s %s", calls[0].body, calls[1].body)
	}
}

func TestPingExplainsAWorkerRefusal(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(claimRoute, answer{204, ``})
	if err := p.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	peer.on(claimRoute, answer{401, `{"error":"missing eventTypes"}`})
	err := p.Ping(context.Background())
	wantErrorCode(t, err, cserrors.CSCodeQUnavailable)
	if !strings.Contains(err.Error(), "allowProducerAsWorker") {
		t.Fatalf("the error does not name the setting: %v", err)
	}
	peer.on(claimRoute, answer{503, ``})
	wantErrorCode(t, p.Ping(context.Background()), cserrors.CSCodeQUnavailable)
}

func claimed(id, schema, body string) answer { return claimedAgain(id, schema, body, 1) }

func claimedAgain(id, schema, body string, attempts int) answer {
	envelope, _ := json.Marshal(messaging.Envelope{Schema: schema, Type: "T", Tenant: "acme", Body: json.RawMessage(body)})
	raw, _ := json.Marshal(map[string]any{"id": id, "payload": string(envelope), "attempts": attempts})
	return answer{200, string(raw)}
}

// The consumer survives an outage of codeQ, a message it cannot read and a
// handler that fails, and settles each task the right way.
func TestConsumeSettlesEveryTask(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(claimRoute,
		answer{503, ``},
		claimed("garbage", "other/v1", `1`),
		claimed("not-an-invocation", messaging.EnvelopeSchema, `"text"`),
		claimedAgain("fails", messaging.EnvelopeSchema, `{"request_id":"fails"}`, 5),
		claimed("answered", messaging.EnvelopeSchema, `{"request_id":"answered"}`),
		claimed("silent", messaging.EnvelopeSchema, `{"request_id":"silent"}`),
		answer{204, ``},
	)
	settle := func(id, how string) string { return "POST /v1/codeq/tasks/" + id + "/" + how }
	for _, id := range []string{"garbage", "not-an-invocation"} {
		peer.on(settle(id, "nack"), answer{200, `{}`})
	}
	peer.on(settle("fails", "nack"), answer{500, ``})
	peer.on(settle("silent", "result"), answer{200, `{}`})
	peer.on(settle("answered", "result"), answer{200, `{}`})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := p.ConsumeInvocations(ctx, func(_ messaging.Envelope, req api.InvocationRequest) error {
		switch req.RequestID {
		case "fails":
			return errors.New("no")
		case "answered":
			return p.PublishResult(ctx, "acme", api.InvocationResult{RequestID: "answered", Status: "success"})
		}
		cancel() // the consumer is stopped while it handles "silent"
		return nil
	})
	if err != nil {
		t.Fatalf("ConsumeInvocations: %v", err)
	}
	for route, want := range map[string]int{
		settle("garbage", "nack"): 1, settle("not-an-invocation", "nack"): 1, settle("fails", "nack"): 1,
		settle("silent", "result"): 1, settle("answered", "result"): 1,
	} {
		if n := len(peer.seen(route)); n != want {
			t.Errorf("%s was called %d times, want %d", route, n, want)
		}
	}
	if body := peer.seen(settle("fails", "nack"))[0].body; !strings.Contains(body, `"delaySeconds":16`) {
		t.Errorf("the third delivery of a task went back with %s, want a delay of 16 s", body)
	}
	if len(p.answered) != 0 {
		t.Errorf("tasks still remembered: %v", p.answered)
	}
}

// Stopping the consumer does not stop the handler, so the lease must hold.
func TestLeaseIsRenewedWhileTheConsumerStops(t *testing.T) {
	peer, p := newPeer(t)
	p.lease = 30 * time.Millisecond
	peer.on(claimRoute, claimed("slow", messaging.EnvelopeSchema, `1`))
	heartbeat := "POST /v1/codeq/tasks/slow/heartbeat"
	peer.on(heartbeat, answer{500, ``}, answer{200, `{}`})
	peer.on("POST /v1/codeq/tasks/slow/result", answer{200, `{}`})
	ctx, cancel := context.WithCancel(context.Background())
	if err := p.ConsumePlatform(ctx, "cs.x", func(messaging.Envelope) error {
		cancel()
		time.Sleep(200 * time.Millisecond)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if n := len(peer.seen(heartbeat)); n < 3 {
		t.Fatalf("the lease was renewed %d times after the consumer was stopped", n)
	}
}

func TestOutageIsLoggedOncePerCause(t *testing.T) {
	_, p := newPeer(t)
	var out strings.Builder
	p.logger = observability.NewLoggerWithWriter("test", &out)
	ctx := context.Background()
	refused, unavailable := errors.New("connection refused"), errors.New("503")
	for _, err := range []error{nil, refused, refused, refused, unavailable, unavailable, nil, nil, refused} {
		p.reportConsumer(ctx, "topic a", err)
	}
	var got []string
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var entry struct{ Message string }
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		got = append(got, entry.Message)
	}
	want := []string{"cannot consume topic a, retrying: connection refused", "cannot consume topic a, retrying: 503", "consuming topic a again", "cannot consume topic a, retrying: connection refused"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("logged %q", got)
	}
}

func TestConsumePlatformHandsOverTheEnvelope(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(claimRoute, claimed("bad", "other/v1", `1`), claimed("hb-1", messaging.EnvelopeSchema, `{"n":1}`), answer{204, ``})
	peer.on("POST /v1/codeq/tasks/bad/nack", answer{200, `{}`})
	peer.on("POST /v1/codeq/tasks/hb-1/result", answer{200, `{}`})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got messaging.Envelope
	if err := p.ConsumePlatform(ctx, "cs.x", func(env messaging.Envelope) error { got = env; cancel(); return nil }); err != nil {
		t.Fatal(err)
	}
	if got.ID != "hb-1" || got.Tenant != "acme" || string(got.Body) != `{"n":1}` {
		t.Fatalf("envelope = %+v", got)
	}
}

func TestPublishResult(t *testing.T) {
	peer, p := newPeer(t)
	route := "POST /v1/codeq/tasks/req_1/result"
	result := api.InvocationResult{RequestID: "req_1", Status: "timeout"}
	peer.on(route, answer{200, `{}`})
	if err := p.PublishResult(context.Background(), "acme", result); err != nil {
		t.Fatal(err)
	}
	if body := peer.seen(route)[0].body; !strings.Contains(body, `"status":"FAILED"`) || !strings.Contains(body, "status timeout") {
		t.Fatalf("body = %s", body)
	}
	// The task already has a result, was queued again or is gone.
	for _, a := range []answer{{409, `{"error":"not-in-progress"}`}, {403, `{"error":"not-owner"}`}, {404, `{"error":"task not found"}`}} {
		peer.on(route, a)
		if err := p.PublishResult(context.Background(), "acme", result); err != nil {
			t.Errorf("%+v: %v", a, err)
		}
	}
	peer.on(route, answer{403, `{"error":"missing scope"}`})
	wantErrorCode(t, p.PublishResult(context.Background(), "acme", result), cserrors.CSCodeQPublishFailed)
	peer.on(route, answer{503, ``})
	wantErrorCode(t, p.PublishResult(context.Background(), "acme", result), cserrors.CSCodeQUnavailable)
}

func TestWaitForResult(t *testing.T) {
	peer, p := newPeer(t)
	route := "GET /v1/codeq/tasks/req_1/result"
	missing := answer{404, `{"error":"result not found"}`}
	wait := func() (api.InvocationResult, error) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return p.WaitForResult(ctx, "req_1")
	}
	peer.on(route, missing, answer{503, ``}, answer{200, `{"result":{"status":"COMPLETED","result":{"request_id":"req_1","status":"success","duration_ms":3}}}`})
	if res, err := wait(); err != nil || res.Status != "success" || res.DurationMS != 3 {
		t.Fatalf("result = %+v, %v", res, err)
	}
	// codeQ gave up on the task, so there is no result from an executor.
	peer.on(route, answer{200, `{"result":{"status":"FAILED","error":"MAX_ATTEMPTS"}}`}, answer{200, `{"result":{"status":"FAILED","result":null}}`})
	for _, want := range []string{"MAX_ATTEMPTS", "without a result"} {
		res, err := wait()
		if err != nil || res.Status != "error" || res.RequestID != "req_1" || res.Error == nil || res.Error.Type != "DeliveryFailed" || !strings.Contains(res.Error.Message, want) {
			t.Fatalf("result = %+v, %v", res, err)
		}
	}
	peer.on(route, missing)
	_, err := wait()
	wantErrorCode(t, err, cserrors.CSCodeQTimeout)
	peer.on(route, answer{401, ``})
	_, err = wait()
	wantErrorCode(t, err, cserrors.CSCodeQSubFailed)
	peer.on(route, answer{200, `not json`})
	_, err = wait()
	wantErrorCode(t, err, cserrors.CSCodeQSubFailed)
}

func TestCloseReleasesTheSecretProvider(t *testing.T) {
	_, p := newPeer(t)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.client.tokens.secrets.(*memory.Provider); !ok {
		t.Fatalf("secrets provider = %T", p.client.tokens.secrets)
	}
}
