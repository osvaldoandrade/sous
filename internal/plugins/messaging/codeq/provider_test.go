package codeq

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/plugins/secrets"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/observability"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/tikti"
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
	q.Topics.Invoke, q.Topics.DLQInvoke, q.Topics.Schedule = "cs.invoke", "cs.dlq.invoke", "cs.schedule"
	cfg.Plugins.Secrets.Driver = "memory"
	cfg.Plugins.Secrets.Memory.Seed = map[string]string{
		"acme/" + TenantCredentialPath:   "tk_acme",
		"thief/" + TenantCredentialPath:  "tk_acme",
		"hollow/" + TenantCredentialPath: "  ",
	}
	built, err := newFromTestConfig(cfg)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	provider := built.(*Provider)
	provider.logger = observability.NewLoggerWithWriter("test", io.Discard)
	return p, provider
}

const (
	createRoute    = "POST /v1/codeq/tasks"
	claimRoute     = "POST /v1/codeq/tasks/claim"
	schedulesRoute = "GET /v1/codeq/admin/schedules"
)

// settle is the route that answers a task ("result") or returns it to the
// queue ("nack").
func settle(id, how string) string { return "POST /v1/codeq/tasks/" + id + "/" + how }

// scheduleRoute is the route that sets ("PUT") or deletes one schedule.
func scheduleRoute(method, name string) string {
	return method + " /v1/codeq/admin/schedules/" + name
}

// wantJSON fails unless got and want are the same JSON value.
func wantJSON(t *testing.T, what, got, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal([]byte(got), &g); err != nil {
		t.Fatalf("%s is not JSON: %s", what, got)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("the JSON expected of %s is not valid: %s", what, want)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("%s = %s, want %s", what, got, want)
	}
}

func wantOwner(t *testing.T, call request, owner string) {
	t.Helper()
	if got, _ := tikti.TokenTenant(call.token); got != owner {
		t.Fatalf("%s used a token of %q, want %q", call.route, got, owner)
	}
}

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
	built, err := newFromTestConfig(valid())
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
		if _, err := newFromTestConfig(cfg); err == nil || !strings.Contains(err.Error(), name) {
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
		if got, _ := tikti.TokenTenant(peer.seen(createRoute)[i].token); got != want {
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
	none := func(context.Context, messaging.Delivery) (messaging.Outcome, error) { return messaging.Outcome{}, nil }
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
	// Tikti is down when the token expires, then comes back.
	peer.on("POST /token", answer{503, ``})
	now = now.Add(4 * time.Minute)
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
		if _, err := tikti.TokenTenant(malformed); err == nil {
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
	if err := p.PublishInvocation(context.Background(), domain.InvocationRequest{RequestID: "req_1", Tenant: "acme"}); err != nil {
		t.Fatal(err)
	}
	for _, call := range peer.seen(createRoute) {
		if !strings.Contains(call.body, `"taskId":"req_1"`) {
			t.Fatalf("a repeated publish changed identity: %s", call.body)
		}
	}
	peer.on(createRoute, answer{503, ``})
	wantErrorCode(t, p.PublishInvocation(context.Background(), domain.InvocationRequest{RequestID: "req_2"}), cserrors.CSCodeQUnavailable)
	// What codeQ refuses for what it is, it refuses again: it is tried once,
	// and the failure says in codeQ's words why, which is all that whoever
	// published learns of it.
	for what, refusal := range map[string]answer{
		"the request body is over the limit of 1048576 bytes": {413, `{"error":"payload_too_large","message":"the request body is over the limit of 1048576 bytes"}`},
		"invalid 'command' (1-200 characters)":                {400, `{"error":"invalid_request","message":"invalid 'command' (1-200 characters)"}`},
		"task_id_conflict":                                    {409, `{"error":"task_id_conflict"}`},
	} {
		before := len(peer.seen(createRoute))
		peer.on(createRoute, refusal)
		err := p.PublishInvocation(context.Background(), domain.InvocationRequest{RequestID: "req_3"})
		wantErrorCode(t, err, cserrors.CSCodeQPublishFailed)
		var cserr *cserrors.CSError
		_ = errors.As(err, &cserr)
		if want := "publish to topic cs.invoke: codeQ refused it: " + what; cserr.Message != want {
			t.Fatalf("the failure says %q, want %q", cserr.Message, want)
		}
		if n := len(peer.seen(createRoute)) - before; n != 1 {
			t.Fatalf("a refused publish was tried %d times", n)
		}
	}
	wantErrorCode(t, p.PublishInvocation(context.Background(), domain.InvocationRequest{}), cserrors.CSCodeQPublishFailed)
	wantErrorCode(t, p.PublishPlatform(context.Background(), "cs.x", "acme", "T", func() {}), cserrors.CSCodeQPublishFailed)
	p.dlqInvokeTopic = ""
	before := len(peer.seen(createRoute))
	if err := p.PublishDLQInvoke(context.Background(), "acme", "", "dlq_req_1", domain.InvocationRequest{}); err != nil || len(peer.seen(createRoute)) != before {
		t.Fatalf("publishing to a disabled DLQ must do nothing: %v", err)
	}
}

// What is known about work that failed for good is kept under a name, on the
// configured dead-letter topic or on the one the caller names.
func TestDeadLettersAreNamedAndPlaced(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(createRoute, answer{202, `{}`})
	ctx := context.Background()
	body := map[string]any{"request_id": "req_1", "reason": "the last attempt failed"}
	// Said twice, it is one message: codeQ keeps one task per ID.
	for range 2 {
		if err := p.PublishDLQInvoke(ctx, "acme", "", "dlq_req_1", body); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.PublishDLQInvoke(ctx, "acme", "cs.dlq.orders", "dlq_req_2", body); err != nil {
		t.Fatal(err)
	}
	// Without a configured topic, a named one still takes dead letters.
	p.dlqInvokeTopic = ""
	if err := p.PublishDLQInvoke(ctx, "acme", "cs.dlq.orders", "dlq_req_3", body); err != nil {
		t.Fatal(err)
	}
	calls := peer.seen(createRoute)
	want := [][2]string{{"dlq_req_1", "cs.dlq.invoke"}, {"dlq_req_1", "cs.dlq.invoke"}, {"dlq_req_2", "cs.dlq.orders"}, {"dlq_req_3", "cs.dlq.orders"}}
	if len(calls) != len(want) {
		t.Fatalf("%d dead letters were sent, want %d", len(calls), len(want))
	}
	for i, call := range calls {
		var sent struct {
			TaskID      string             `json:"taskId"`
			Command     string             `json:"command"`
			MaxAttempts int                `json:"maxAttempts"`
			Payload     messaging.Envelope `json:"payload"`
		}
		if err := json.Unmarshal([]byte(call.body), &sent); err != nil {
			t.Fatal(err)
		}
		if sent.TaskID != want[i][0] || sent.Command != want[i][1] || sent.MaxAttempts != platformDeliveries {
			t.Fatalf("dead letter %d = task %q on %q with %d attempts, want %v", i, sent.TaskID, sent.Command, sent.MaxAttempts, want[i])
		}
		if env := sent.Payload; env.Schema != messaging.EnvelopeSchema || env.ID != want[i][0] || env.Tenant != "acme" || env.Type != "DeadLetter" {
			t.Fatalf("envelope of dead letter %d = %+v", i, env)
		}
		wantJSON(t, "the body of a dead letter", string(sent.Payload.Body), `{"request_id":"req_1","reason":"the last attempt failed"}`)
		wantOwner(t, call, "sous-platform")
	}
}

// An outage of the storage fails every invocation in the queue again and
// again. It must not push them to the dead-letter queue within seconds.
func TestFailedInvocationsOutliveAShortOutage(t *testing.T) {
	// A retry policy takes at most ten of the deliveries. What is left of
	// them still spans half an hour.
	const policyDeliveries = 10
	var total, afterPolicy time.Duration
	for delivery := 1; delivery < platformDeliveries; delivery++ {
		total += nackDelay(delivery)
		if delivery > policyDeliveries {
			afterPolicy += nackDelay(delivery)
		}
	}
	if nackDelay(0) != time.Second || nackDelay(1) != time.Second || nackDelay(3) != 16*time.Second || nackDelay(1000) != maxNackDelay || afterPolicy < 30*time.Minute {
		t.Fatalf("delays %s %s %s %s, total %s, after a retry policy %s", nackDelay(0), nackDelay(1), nackDelay(3), nackDelay(1000), total, afterPolicy)
	}
	// Twenty deliveries, and no more: waiting for room does not use them
	// up, so nothing has to be added for it.
	if platformDeliveries != 20 {
		t.Fatalf("a platform task has %d deliveries, want 20", platformDeliveries)
	}
	peer, p := newPeer(t)
	peer.on(createRoute, answer{202, `{}`})
	if err := p.PublishInvocation(context.Background(), domain.InvocationRequest{RequestID: "req_1", Tenant: "acme"}); err != nil {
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
	// codeQ v0.6 answers 401 and later releases 403 to a token that is valid
	// and is no worker's. The error carries what codeQ says the token lacks.
	for status, body := range map[int]string{
		401: `{"error":"unauthorized","message":"the token has no eventTypes"}`,
		403: `{"error":"forbidden","message":"the token has no eventTypes"}`,
	} {
		peer.on(claimRoute, answer{status, body})
		err := p.Ping(context.Background())
		wantErrorCode(t, err, cserrors.CSCodeQUnavailable)
		// The message is what /readyz answers, without the cause.
		var cserr *cserrors.CSError
		_ = errors.As(err, &cserr)
		for _, word := range []string{"allowProducerAsWorker", "the token has no eventTypes"} {
			if !strings.Contains(cserr.Message, word) {
				t.Fatalf("the message after %d does not say %q: %v", status, word, err)
			}
		}
	}
	peer.on(claimRoute, answer{503, ``})
	wantErrorCode(t, p.Ping(context.Background()), cserrors.CSCodeQUnavailable)
}

func claimed(id, schema, body string) answer { return claimedAgain(id, schema, body, 1) }

func claimedAgain(id, schema, body string, attempts int) answer {
	return claimedBack(id, schema, body, attempts, 0)
}

// claimedBack is a claim of a task that came back to the queue deferrals
// times without its delivery being counted.
func claimedBack(id, schema, body string, attempts, deferrals int) answer {
	envelope, _ := json.Marshal(messaging.Envelope{Schema: schema, Type: "T", Tenant: "acme", Body: json.RawMessage(body)})
	raw, _ := json.Marshal(map[string]any{"id": id, "payload": string(envelope), "attempts": attempts, "deferrals": deferrals})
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
	for _, id := range []string{"garbage", "not-an-invocation"} {
		peer.on(settle(id, "nack"), answer{200, `{}`})
	}
	peer.on(settle("fails", "nack"), answer{500, ``})
	peer.on(settle("silent", "result"), answer{200, `{}`})
	peer.on(settle("answered", "result"), answer{200, `{}`})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := p.ConsumeInvocations(ctx, func(_ context.Context, _ messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
		switch req.RequestID {
		case "fails":
			return messaging.Outcome{}, errors.New("no")
		case "answered":
			return messaging.Outcome{Result: domain.InvocationResult{RequestID: "answered", Status: "success"}}, nil
		}
		cancel() // the consumer is stopped while it handles "silent"
		return messaging.Outcome{}, nil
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
	if body := peer.seen(settle("fails", "nack"))[0].body; !strings.Contains(body, `"delaySeconds":256`) {
		t.Errorf("the fifth delivery of a task went back with %s, want a delay of 256 s", body)
	}
	if body := peer.seen(settle("answered", "result"))[0].body; !strings.Contains(body, `"status":"COMPLETED"`) || !strings.Contains(body, `"request_id":"answered"`) {
		t.Errorf("the answered task was settled with %s, want its result", body)
	}
	wantJSON(t, "what settled the silent task", peer.seen(settle("silent", "result"))[0].body, `{"status":"COMPLETED","result":{"ok":true}}`)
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
	if err := p.ConsumePlatform(ctx, "cs.x", func(context.Context, messaging.Delivery) (messaging.Outcome, error) {
		cancel()
		time.Sleep(200 * time.Millisecond)
		return messaging.Outcome{}, nil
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
	var got messaging.Delivery
	if err := p.ConsumePlatform(ctx, "cs.x", func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		got = d
		cancel()
		return messaging.Outcome{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got.ID != "hb-1" || got.Tenant != "acme" || string(got.Body) != `{"n":1}` || got.Number != 1 {
		t.Fatalf("delivery = %+v", got)
	}
}

// consumer is one of the Consume methods, bound to its queue.
type consumer func(ctx context.Context, handler messaging.Handler) error

func consumers(p *Provider) map[string]consumer {
	return map[string]consumer{
		"a tenant's topic": func(ctx context.Context, h messaging.Handler) error { return p.ConsumeTopic(ctx, "acme", "orders", h) },
		"a platform topic": func(ctx context.Context, h messaging.Handler) error { return p.ConsumePlatform(ctx, "cs.x", h) },
		"the schedules":    p.ConsumeSchedules,
		"the invocations": func(ctx context.Context, h messaging.Handler) error {
			return p.ConsumeInvocations(ctx, func(ctx context.Context, d messaging.Delivery, _ domain.InvocationRequest) (messaging.Outcome, error) {
				return h(ctx, d)
			})
		},
	}
}

// drain hands the claimed tasks to handle, one after the other, and returns
// once the last of them is settled.
func drain(t *testing.T, peer *peer, consume consumer, handle messaging.Handler, tasks ...answer) {
	t.Helper()
	peer.on(claimRoute, append(tasks, answer{204, ``})...)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	left := len(tasks)
	err := consume(ctx, func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		outcome, err := handle(ctx, d)
		if left--; left == 0 {
			cancel() // the task in hand is settled all the same
		}
		return outcome, err
	})
	if err != nil || left != 0 {
		t.Fatalf("the consumer ended with %v and %d tasks not handled", err, left)
	}
}

// A consumer that is stopped takes no more tasks, but the one in hand runs to
// its end: its handler is not told to stop, and the task is settled.
func TestStoppingAConsumerLetsTheTaskInHandFinish(t *testing.T) {
	peer, p := newPeer(t)
	peer.on(claimRoute, claimed("t1", messaging.EnvelopeSchema, `1`), answer{204, ``})
	peer.on(settle("t1", "result"), answer{200, `{}`})
	ctx, stop := context.WithCancel(context.Background())
	var stoppedWhileRunning bool
	err := p.ConsumePlatform(ctx, "cs.x", func(handling context.Context, _ messaging.Delivery) (messaging.Outcome, error) {
		stop()
		// The work of the handler goes on after the consumer was stopped.
		select {
		case <-handling.Done():
			stoppedWhileRunning = true
		case <-time.After(50 * time.Millisecond):
		}
		return messaging.Outcome{Result: map[string]any{"done": true}}, handling.Err()
	})
	if err != nil || stoppedWhileRunning {
		t.Fatalf("the consumer ended with %v; the handler was told to stop: %v", err, stoppedWhileRunning)
	}
	calls := peer.seen(settle("t1", "result"))
	if len(calls) != 1 {
		t.Fatalf("the task in hand was settled %d times, want 1", len(calls))
	}
	wantJSON(t, "what settled the task", calls[0].body, `{"status":"COMPLETED","result":{"done":true}}`)
}

// What the handler decides about a delivery is what the driver tells codeQ.
func TestOutcomeDecidesWhatBecomesOfTheTask(t *testing.T) {
	result := domain.InvocationResult{
		ActivationID: "act_1", RequestID: "req_1", Status: "error", DurationMS: 7,
		Error: &domain.InvocationError{Type: "Boom", Message: "it broke"},
	}
	resultJSON, _ := json.Marshal(result)
	for name, tc := range map[string]struct {
		outcome messaging.Outcome
		how     string // what settles the task: "result", "nack" or "defer"
		body    string
	}{
		"an answer": {
			messaging.Outcome{Result: map[string]any{"activation_id": "act_1"}},
			"result",
			`{"status":"COMPLETED","result":{"activation_id":"act_1"}}`,
		},
		"nothing to say": {messaging.Outcome{}, "result", `{"status":"COMPLETED","result":{"ok":true}}`},
		"a failure for good": {
			messaging.Outcome{Failed: true, Result: result, Reason: "it broke"},
			"result",
			`{"status":"FAILED","error":"it broke","result":` + string(resultJSON) + `}`,
		},
		"a failure with nothing to show": {
			messaging.Outcome{Failed: true, Reason: "the tick names no schedule"},
			"result",
			`{"status":"FAILED","error":"the tick names no schedule","result":{"ok":false}}`,
		},
		// codeQ takes a failure only with its reason, and an answer only as
		// an object.
		"a failure without a reason": {
			messaging.Outcome{Failed: true, Result: result, Reason: "  "},
			"result",
			`{"status":"FAILED","error":"failed","result":` + string(resultJSON) + `}`,
		},
		"an answer that is a list": {
			messaging.Outcome{Result: []int{1, 2}}, "result", `{"status":"COMPLETED","result":{"value":[1,2]}}`,
		},
		"an answer that is a text": {
			messaging.Outcome{Result: "done"}, "result", `{"status":"COMPLETED","result":{"value":"done"}}`,
		},
		"an answer that cannot be encoded": {
			messaging.Outcome{Result: func() {}},
			"result",
			`{"status":"COMPLETED","result":{"ok":true,"unencodable":"json: unsupported type: func()"}}`,
		},
		"another delivery later": {messaging.Outcome{RetryAfter: 90 * time.Second}, "nack", `{"delaySeconds":90,"reason":"retry"}`},
		// codeQ counts in seconds: a shorter wait would be none.
		"another delivery at once": {messaging.Outcome{RetryAfter: time.Millisecond}, "nack", `{"delaySeconds":1,"reason":"retry"}`},
		// Asking for another delivery leaves the task without an answer,
		// whatever else the outcome says.
		"another delivery of a failure": {
			messaging.Outcome{RetryAfter: 2 * time.Second, Failed: true, Result: result, Reason: "it broke"},
			"nack",
			`{"delaySeconds":2,"reason":"retry"}`,
		},
		// Work that found no room goes back without using up a delivery.
		"back for want of room":         {messaging.Outcome{Defer: 90 * time.Second}, "defer", `{"delaySeconds":90,"reason":"no room"}`},
		"back for want of room at once": {messaging.Outcome{Defer: time.Millisecond}, "defer", `{"delaySeconds":1,"reason":"no room"}`},
		// Nothing ran, whatever else the outcome says.
		"back for want of room, with more": {
			messaging.Outcome{Defer: 2 * time.Second, RetryAfter: time.Minute, Failed: true, Result: result, Reason: "it broke"},
			"defer",
			`{"delaySeconds":2,"reason":"no room"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			peer, p := newPeer(t)
			// Only the expected call has an answer: any other fails the test.
			peer.on(settle("t1", tc.how), answer{200, `{}`})
			drain(t, peer, consumers(p)["a platform topic"], func(context.Context, messaging.Delivery) (messaging.Outcome, error) {
				return tc.outcome, nil
			}, claimed("t1", messaging.EnvelopeSchema, `1`))
			calls := peer.seen(settle("t1", tc.how))
			if len(calls) != 1 {
				t.Fatalf("the task was settled %d times, want 1", len(calls))
			}
			wantJSON(t, "what settled the task", calls[0].body, tc.body)
		})
	}
}

// A handler that cannot handle a message now gets it again, after waits that
// grow with every delivery. Its error decides, whatever outcome comes with it.
func TestHandlerErrorReturnsTheTaskWithAGrowingDelay(t *testing.T) {
	peer, p := newPeer(t)
	var tasks []answer
	want := map[string]int{}
	for delivery, seconds := range map[int]int{1: 1, 2: 4, 3: 16, 4: 64, 5: 256, 6: 300, platformDeliveries: 300} {
		id := fmt.Sprint("delivery-", delivery)
		tasks = append(tasks, claimedAgain(id, messaging.EnvelopeSchema, `1`, delivery))
		peer.on(settle(id, "nack"), answer{200, `{}`})
		want[id] = seconds
	}
	drain(t, peer, consumers(p)["a platform topic"], func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		return messaging.Outcome{Result: map[string]any{"n": d.Number}, RetryAfter: time.Hour}, errors.New("the storage does not answer")
	}, tasks...)
	for id, seconds := range want {
		calls := peer.seen(settle(id, "nack"))
		if len(calls) != 1 {
			t.Fatalf("%s went back %d times, want 1", id, len(calls))
		}
		wantJSON(t, "what returned "+id, calls[0].body, fmt.Sprintf(`{"delaySeconds":%d,"reason":"handler failed"}`, seconds))
	}
}

// Every consumer learns how often its queue handed the message out: codeQ
// counts an attempt for each delivery, so the second delivery of a task
// carries two. Each queue is read and settled as its owner.
func TestDeliveryNumberOnEveryQueue(t *testing.T) {
	for name, tc := range map[string]struct{ topic, owner string }{
		"a tenant's topic": {"orders", "acme"},
		"a platform topic": {"cs.x", "sous-platform"},
		"the schedules":    {"cs.schedule", "sous-platform"},
		"the invocations":  {"cs.invoke", "sous-platform"},
	} {
		t.Run(name, func(t *testing.T) {
			peer, p := newPeer(t)
			peer.on(settle("again", "nack"), answer{200, `{}`})
			peer.on(settle("again", "result"), answer{200, `{}`})
			const body = `{"request_id":"again"}`
			var got []messaging.Delivery
			drain(t, peer, consumers(p)[name], func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				got = append(got, d)
				if d.Number == 1 {
					return messaging.Outcome{RetryAfter: time.Second}, nil
				}
				return messaging.Outcome{}, nil
			}, claimed("again", messaging.EnvelopeSchema, body), claimedAgain("again", messaging.EnvelopeSchema, body, 2))
			if len(got) != 2 || got[0].Number != 1 || got[1].Number != 2 {
				t.Fatalf("deliveries = %+v, want the numbers 1 and 2", got)
			}
			for _, d := range got {
				if d.ID != "again" || d.Tenant != "acme" || string(d.Body) != body {
					t.Fatalf("delivery = %+v", d)
				}
			}
			claims, nacks, results := peer.seen(claimRoute), peer.seen(settle("again", "nack")), peer.seen(settle("again", "result"))
			if len(claims) != 2 || len(nacks) != 1 || len(results) != 1 {
				t.Fatalf("%d claims, %d returns and %d answers, want 2, 1 and 1", len(claims), len(nacks), len(results))
			}
			for _, call := range append(append(claims, nacks...), results...) {
				wantOwner(t, call, tc.owner)
			}
			if !strings.Contains(claims[0].body, `"commands":["`+tc.topic+`"]`) {
				t.Fatalf("claimed with %s, want the topic %s", claims[0].body, tc.topic)
			}
		})
	}
}

// A message that goes back for want of room comes again as the same delivery:
// codeQ did not count the one that was not used, and says how often the
// message came back. Each queue is read and settled as its owner.
func TestAMessageGivenBackUncountedKeepsItsNumber(t *testing.T) {
	for name, tc := range map[string]struct{ topic, owner string }{
		"a tenant's topic": {"orders", "acme"},
		"a platform topic": {"cs.x", "sous-platform"},
		"the schedules":    {"cs.schedule", "sous-platform"},
		"the invocations":  {"cs.invoke", "sous-platform"},
	} {
		t.Run(name, func(t *testing.T) {
			peer, p := newPeer(t)
			peer.on(settle("waits", "defer"), answer{200, `{"status":"deferred","delaySeconds":3,"deferrals":1}`})
			peer.on(settle("waits", "result"), answer{200, `{}`})
			const body = `{"request_id":"waits"}`
			var got []messaging.Delivery
			drain(t, peer, consumers(p)[name], func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				got = append(got, d)
				if d.Deferrals == 0 {
					return messaging.Outcome{Defer: 3 * time.Second}, nil
				}
				return messaging.Outcome{}, nil
			}, claimed("waits", messaging.EnvelopeSchema, body), claimedBack("waits", messaging.EnvelopeSchema, body, 1, 1))
			if len(got) != 2 || got[0].Number != 1 || got[0].Deferrals != 0 || got[1].Number != 1 || got[1].Deferrals != 1 {
				t.Fatalf("deliveries = %+v, want the first one twice, the second time after one return", got)
			}
			back, nacks, results := peer.seen(settle("waits", "defer")), peer.seen(settle("waits", "nack")), peer.seen(settle("waits", "result"))
			if len(back) != 1 || len(nacks) != 0 || len(results) != 1 {
				t.Fatalf("%d uncounted returns, %d counted ones and %d answers, want 1, 0 and 1", len(back), len(nacks), len(results))
			}
			wantJSON(t, "what gave the task back", back[0].body, `{"delaySeconds":3,"reason":"no room"}`)
			for _, call := range append(back, results...) {
				wantOwner(t, call, tc.owner)
			}
		})
	}
}

// codeQ lets a task come back uncounted as often as its maxDeferrals says.
// After that it counts the delivery, and may dead-letter the task: the log
// says so. A codeQ older than v0.6.0 has no route for an uncounted return,
// which is reported too, while a task that is gone needs nothing more.
func TestGivingATaskBackThatCodeQDoesNotTakeBackUncounted(t *testing.T) {
	for name, tc := range map[string]struct {
		answer answer
		logged string // empty when nothing is to be said
	}{
		"deferred":                       {answer{200, `{"status":"deferred","delaySeconds":1,"deferrals":7}`}, ""},
		"counted and queued again":       {answer{200, `{"status":"requeued","delaySeconds":1,"deferrals":1000}`}, "delivery 4 counted"},
		"counted and dead-lettered":      {answer{200, `{"status":"dlq","delaySeconds":0,"deferrals":1000}`}, "delivery 4 counted"},
		"the task is gone":               {answer{404, `{"error":"task_not_found","message":"no such task"}`}, ""},
		"nobody holds the task any more": {answer{409, `{"error":"task_not_in_progress","message":"this task is not in progress"}`}, ""},
		"a codeQ without the route":      {answer{404, `404 page not found`}, "cannot settle task t1 of topic cs.x: codeQ cannot take a task back uncounted, as it does from v0.6.0 on"},
		"a codeQ that names no task":     {answer{404, `{"error":"not_found","message":"no such route"}`}, "as it does from v0.6.0 on"},
		"the worker may not":             {answer{403, `{"error":"forbidden","message":"the token lacks the scope codeq:nack"}`}, "cannot settle task t1 of topic cs.x"},
	} {
		t.Run(name, func(t *testing.T) {
			peer, p := newPeer(t)
			var out strings.Builder
			p.logger = observability.NewLoggerWithWriter("test", &out)
			peer.on(settle("t1", "defer"), tc.answer)
			drain(t, peer, consumers(p)["a platform topic"], func(context.Context, messaging.Delivery) (messaging.Outcome, error) {
				return messaging.Outcome{Defer: time.Second}, nil
			}, claimedBack("t1", messaging.EnvelopeSchema, `1`, 4, 999))
			if n := len(peer.seen(settle("t1", "defer"))); n != 1 {
				t.Fatalf("the task was given back %d times, want 1", n)
			}
			if log := out.String(); (tc.logged == "") != (log == "") || !strings.Contains(log, tc.logged) {
				t.Fatalf("the log says %q, want %q", log, tc.logged)
			}
		})
	}
}

// A task that codeQ no longer lets this worker settle needs nothing more. An
// answer that did not arrive is repeated; one that codeQ refuses is reported,
// and the task comes back when its lease runs out.
func TestSettlingATaskThatCodeQRefuses(t *testing.T) {
	for name, tc := range map[string]struct {
		answers  []answer
		calls    int
		reported bool
	}{
		"nobody holds it":         {[]answer{{409, `{"error":"task_not_in_progress","message":"this task is not in progress"}`}}, 1, false},
		"another worker holds it": {[]answer{{403, `{"error":"not_lease_owner","message":"another worker holds the lease"}`}}, 1, false},
		"it is gone":              {[]answer{{404, `{"error":"task_not_found","message":"no such task"}`}}, 1, false},
		"the worker may not":      {[]answer{{403, `{"error":"forbidden","message":"the token lacks the scope codeq:result"}`}}, 1, true},
		"the answer is not valid": {[]answer{{400, `{"error":"invalid_request","message":"invalid body"}`}}, 1, true},
		"codeQ away, then back":   {[]answer{{503, ``}, {200, `{}`}}, 2, false},
		"codeQ away":              {[]answer{{503, ``}}, callAttempts, true},
	} {
		t.Run(name, func(t *testing.T) {
			peer, p := newPeer(t)
			var out strings.Builder
			p.logger = observability.NewLoggerWithWriter("test", &out)
			peer.on(settle("t1", "result"), tc.answers...)
			drain(t, peer, consumers(p)["a platform topic"], func(context.Context, messaging.Delivery) (messaging.Outcome, error) {
				return messaging.Outcome{}, nil
			}, claimed("t1", messaging.EnvelopeSchema, `1`))
			if n := len(peer.seen(settle("t1", "result"))); n != tc.calls {
				t.Fatalf("the answer was sent %d times, want %d", n, tc.calls)
			}
			if reported := strings.Contains(out.String(), "cannot settle task t1"); reported != tc.reported {
				t.Fatalf("reported = %v, want %v; log: %s", reported, tc.reported, out.String())
			}
		})
	}
}

// codeqSpec is a schedule as codeQ reads it. codeQ refuses a spec that has any
// other field.
type codeqSpec struct {
	Cron        string          `json:"cron"`
	Timezone    string          `json:"timezone"`
	Command     string          `json:"command"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"maxAttempts"`
	Webhook     string          `json:"webhook"`
	Paused      bool            `json:"paused"`
}

// A schedule makes codeQ produce, at every slot, a message that the consumer
// of the schedules reads like any other of the platform.
func TestPutScheduleSendsTheEnvelopeOfItsTicks(t *testing.T) {
	peer, p := newPeer(t)
	route := scheduleRoute("PUT", "t-acme-nightly")
	// codeQ answers 201 for a schedule it did not have and 200 for one it has.
	peer.on(route, answer{201, `{"scheduleId":"sous-platform.t-acme-nightly"}`}, answer{200, `{"scheduleId":"sous-platform.t-acme-nightly"}`})
	schedule := messaging.Schedule{
		Name: "t-acme-nightly", Rule: "0 3 * * *", Timezone: "America/Sao_Paulo", Paused: true,
		Tenant: "acme", Body: map[string]any{"namespace": "default", "name": "nightly"},
	}
	ctx := context.Background()
	for range 2 {
		if err := p.PutSchedule(ctx, schedule); err != nil {
			t.Fatal(err)
		}
	}
	calls := peer.seen(route)
	// The same schedule is the same spec, which codeQ then leaves as it is.
	if len(calls) != 2 || calls[0].body != calls[1].body {
		t.Fatalf("putting a schedule twice sent %+v", calls)
	}
	wantOwner(t, calls[0], "sous-platform")
	var spec codeqSpec
	decoder := json.NewDecoder(strings.NewReader(calls[0].body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&spec); err != nil {
		t.Fatalf("codeQ would refuse the spec %s: %v", calls[0].body, err)
	}
	if spec.Cron != "0 3 * * *" || spec.Timezone != "America/Sao_Paulo" || spec.Command != "cs.schedule" || !spec.Paused ||
		spec.MaxAttempts != platformDeliveries || spec.Priority != 0 || spec.Webhook != "" {
		t.Fatalf("spec = %+v", spec)
	}
	var env messaging.Envelope
	if err := json.Unmarshal(spec.Payload, &env); err != nil || env.Schema != messaging.EnvelopeSchema || env.Tenant != "acme" || env.Type != "ScheduleTick" {
		t.Fatalf("the payload %s is not the envelope of a tick: %+v, %v", spec.Payload, env, err)
	}
	wantJSON(t, "the body of the envelope", string(env.Body), `{"namespace":"default","name":"nightly"}`)

	// codeQ makes the payload the task of every slot.
	tick, _ := json.Marshal(map[string]any{"id": "slot-1", "payload": string(spec.Payload), "attempts": 1})
	peer.on(settle("slot-1", "result"), answer{200, `{}`})
	var got messaging.Delivery
	drain(t, peer, p.ConsumeSchedules, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
		got = d
		return messaging.Outcome{}, nil
	}, answer{200, string(tick)})
	if got.ID != "slot-1" || got.Number != 1 || got.Tenant != "acme" || got.Type != "ScheduleTick" {
		t.Fatalf("tick = %+v", got)
	}
	wantJSON(t, "the body of the tick", string(got.Body), `{"namespace":"default","name":"nightly"}`)

	// A schedule that is not paused does not say so, and UTC is not named.
	peer.on(route, answer{200, `{}`})
	if err := p.PutSchedule(ctx, messaging.Schedule{Name: "t-acme-nightly", Rule: "@every 30s", Tenant: "acme"}); err != nil {
		t.Fatal(err)
	}
	wantJSON(t, "the spec of a plain schedule", peer.seen(route)[2].body,
		`{"cron":"@every 30s","command":"cs.schedule","maxAttempts":20,"payload":{"schema":"cs.envelope.v1","id":"","ts_ms":0,"tenant":"acme","type":"ScheduleTick","body":null}}`)
}

func TestPutScheduleExplainsRefusals(t *testing.T) {
	schedule := messaging.Schedule{Name: "nightly", Rule: "0 3 * * *", Tenant: "acme", Body: 1}
	for name, tc := range map[string]struct {
		answers []answer
		code    cserrors.Code // empty when the schedule is set
		message string
		calls   int // 0 when the token decides how often codeQ is asked
	}{
		"created":               {[]answer{{201, `{}`}}, "", "", 1},
		"changed or as it was":  {[]answer{{200, `{}`}}, "", "", 1},
		"codeQ away, then back": {[]answer{{503, `{"error":"leader_unavailable"}`}, {201, `{}`}}, "", "", 2},
		// codeQ names a refusal with a code and says it in words in "message".
		"a rule codeQ cannot read":  {[]answer{{422, `{"error":"validation_failed","field":"cron","message":"invalid cron: expected exactly 5 fields"}`}}, cserrors.CSValidationFailed, "invalid cron: expected exactly 5 fields", 1},
		"a spec codeQ cannot read":  {[]answer{{400, `{"error":"invalid_request","message":"invalid body: unexpected EOF"}`}}, cserrors.CSValidationFailed, "invalid body: unexpected EOF", 1},
		"a refusal without words":   {[]answer{{422, `{"error":"validation_failed"}`}}, cserrors.CSValidationFailed, "validation_failed", 1},
		"a token codeQ refuses":     {[]answer{{401, `{"error":"unauthorized","message":"invalid issuer"}`}}, cserrors.CSCodeQUnavailable, "does not accept the installation's credential", 0},
		"a credential that may not": {[]answer{{403, `{"error":"forbidden","message":"the token lacks the scope codeq:schedules:manage"}`}}, cserrors.CSCodeQUnavailable, "its credential needs the scope codeq:schedules:manage", 1},
		"codeQ away":                {[]answer{{503, `{"error":"leader_unavailable","message":"no leader"}`}}, cserrors.CSCodeQUnavailable, "", callAttempts},
		"a failure of codeQ":        {[]answer{{409, `{"error":"conflict"}`}}, cserrors.CSCodeQPublishFailed, "set schedule nightly", 1},
	} {
		t.Run(name, func(t *testing.T) {
			peer, p := newPeer(t)
			route := scheduleRoute("PUT", "nightly")
			peer.on(route, tc.answers...)
			err := p.PutSchedule(context.Background(), schedule)
			if tc.code == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				wantErrorCode(t, err, tc.code)
				if !strings.Contains(err.Error(), tc.message) {
					t.Fatalf("the error does not say %q: %v", tc.message, err)
				}
			}
			if n := len(peer.seen(route)); tc.calls != 0 && n != tc.calls {
				t.Fatalf("codeQ was asked %d times, want %d", n, tc.calls)
			}
		})
	}
	// A message that cannot be encoded never reaches codeQ.
	peer, p := newPeer(t)
	schedule.Body = func() {}
	wantErrorCode(t, p.PutSchedule(context.Background(), schedule), cserrors.CSValidationFailed)
	if n := len(peer.seen(scheduleRoute("PUT", "nightly"))); n != 0 {
		t.Fatalf("codeQ was asked %d times for a schedule without a message", n)
	}
}

// Deleting a schedule that is not there is no error.
func TestDeleteSchedule(t *testing.T) {
	peer, p := newPeer(t)
	route := scheduleRoute("DELETE", "nightly")
	ctx := context.Background()
	peer.on(route, answer{204, ``}, answer{404, `{"error":"schedule \"nightly\" not found"}`}, answer{503, ``}, answer{204, ``})
	for _, what := range []string{"a schedule", "a schedule that is not there", "a schedule while codeQ was away"} {
		if err := p.DeleteSchedule(ctx, "nightly"); err != nil {
			t.Fatalf("deleting %s: %v", what, err)
		}
	}
	calls := peer.seen(route)
	if len(calls) != 4 || calls[0].body != "" {
		t.Fatalf("calls = %+v", calls)
	}
	wantOwner(t, calls[0], "sous-platform")

	peer.on(route, answer{403, `{"error":"forbidden","message":"the token lacks the scope codeq:schedules:manage"}`})
	err := p.DeleteSchedule(ctx, "nightly")
	wantErrorCode(t, err, cserrors.CSCodeQUnavailable)
	if !strings.Contains(err.Error(), "codeq:schedules:manage") {
		t.Fatalf("the error does not name the scope: %v", err)
	}
	peer.on(route, answer{422, `{"error":"invalid name: must be a DNS label with at most 63 characters","field":"name"}`})
	wantErrorCode(t, p.DeleteSchedule(ctx, "nightly"), cserrors.CSCodeQPublishFailed)
	peer.on(route, answer{503, ``})
	wantErrorCode(t, p.DeleteSchedule(ctx, "nightly"), cserrors.CSCodeQUnavailable)
}

// codeQ lists every schedule of the installation's own tenant. Those of Sous
// are the ones that produce messages on the schedules topic.
func TestListSchedulesKeepsThoseOfTheSchedulesTopic(t *testing.T) {
	peer, p := newPeer(t)
	ctx := context.Background()
	peer.on(schedulesRoute, answer{200, `{"schedules":[
		{"scheduleId":"sous-platform.a","tenantId":"sous-platform","name":"a","version":1,"nextRunAt":"2026-10-08T10:08:00Z",
		 "spec":{"cron":"@hourly","command":"cs.schedule","maxAttempts":20,
		         "payload":{"schema":"cs.envelope.v1","tenant":"acme","type":"ScheduleTick","body":{"name":"a"}}}},
		{"name":"reports","spec":{"cron":"* * * * *","command":"reports.daily","maxAttempts":100}},
		{"name":"b","spec":{"cron":"0 3 * * *","timezone":"America/Sao_Paulo","command":"cs.schedule","paused":true,"maxAttempts":20}},
		{"name":"near","spec":{"cron":"@daily","command":"cs.schedule.other"}},
		{"name":"old","spec":{"cron":"@hourly","command":"cs.schedule","maxAttempts":100}},
		{"name":"left-to-codeq","spec":{"cron":"@hourly","command":"cs.schedule"}}
	]}`})
	got, err := p.ListSchedules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// A list does not carry the tenant and the message of a schedule. It says
	// of a schedule whose ticks codeQ delivers otherwise than Sous asks for
	// now, as often as an older version asked for or as codeQ itself decides,
	// that it is outdated: putting it again gives it the deliveries of now.
	want := []messaging.Schedule{
		{Name: "a", Rule: "@hourly"},
		{Name: "b", Rule: "0 3 * * *", Timezone: "America/Sao_Paulo", Paused: true},
		{Name: "old", Rule: "@hourly", Outdated: true},
		{Name: "left-to-codeq", Rule: "@hourly", Outdated: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("schedules = %+v, want %+v", got, want)
	}
	calls := peer.seen(schedulesRoute)
	if len(calls) != 1 || calls[0].body != "" {
		t.Fatalf("calls = %+v", calls)
	}
	wantOwner(t, calls[0], "sous-platform")

	for _, none := range []string{`{"schedules":null}`, `{"schedules":[]}`, `{"schedules":[{"name":"reports","spec":{"cron":"@daily","command":"reports.daily"}}]}`} {
		peer.on(schedulesRoute, answer{200, none})
		if got, err := p.ListSchedules(ctx); err != nil || len(got) != 0 {
			t.Fatalf("from %s: schedules = %+v, err = %v", none, got, err)
		}
	}
	peer.on(schedulesRoute, answer{503, ``}, answer{200, `{"schedules":[{"name":"a","spec":{"cron":"@hourly","command":"cs.schedule"}}]}`})
	if got, err := p.ListSchedules(ctx); err != nil || len(got) != 1 {
		t.Fatalf("after codeQ came back: schedules = %+v, err = %v", got, err)
	}
	// A token without the scope is 403, and names the scope. One that codeQ
	// does not accept at all is 401, and no scope would help.
	for status, tc := range map[int]struct{ body, says string }{
		401: {`{"error":"unauthorized","message":"invalid audience"}`, "does not accept the installation's credential"},
		403: {`{"error":"forbidden","message":"the token lacks the scope codeq:schedules:manage"}`, "codeq:schedules:manage"},
	} {
		peer.on(schedulesRoute, answer{status, tc.body})
		_, err := p.ListSchedules(ctx)
		wantErrorCode(t, err, cserrors.CSCodeQUnavailable)
		if !strings.Contains(err.Error(), tc.says) || strings.Contains(err.Error(), "codeq:admin") {
			t.Fatalf("the error after %d does not say %q: %v", status, tc.says, err)
		}
	}
	peer.on(schedulesRoute, answer{200, `not json`})
	if got, err := p.ListSchedules(ctx); err == nil {
		t.Fatalf("an answer that is not a list gave %+v", got)
	}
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

// newFromTestConfig builds the provider with the secrets provider cfg names,
// as cs-server assembles it: memory, or none for any other driver.
func newFromTestConfig(cfg config.Config) (messaging.Provider, error) {
	var tenantSecrets secrets.Provider
	if cfg.Plugins.Secrets.Driver == "memory" {
		built, err := memory.NewFromConfig(cfg)
		if err != nil {
			return nil, err
		}
		tenantSecrets = built
	}
	return NewFromConfig(cfg, tenantSecrets)
}
