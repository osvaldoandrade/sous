//go:build stack

package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	_ "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
)

// These tests run against the codeQ and Tikti of `make stack-up`; run them
// with `make test-stack`.

func stackEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is not set: start the stack with `make stack-up` and run `make test-stack`", name)
	}
	return value
}

// stackProvider builds the provider as a service would, with the two tenants'
// credentials in their secrets.
func stackProvider(t *testing.T, change ...func(*config.Config)) *Provider {
	t.Helper()
	var cfg config.Config
	q := &cfg.Plugins.Messaging.CodeQ
	q.BaseURL = stackEnv(t, "SOUS_STACK_CODEQ_URL")
	q.TokenURL = stackEnv(t, "SOUS_STACK_TIKTI_URL") + "/v1/oauth2/token"
	q.Credential = stackEnv(t, "SOUS_STACK_PLATFORM_CREDENTIAL")
	// A topic per test keeps runs independent of each other's leftovers, and
	// of the Sous that the stack may be running.
	q.Topics.Invoke = "cs.invoke." + uuid.NewString()
	q.Topics.DLQInvoke = "cs.dlq.invoke"
	q.Topics.Schedule = "cs.schedule." + uuid.NewString()
	cfg.Plugins.Secrets.Driver = "memory"
	cfg.Plugins.Secrets.Memory.Seed = map[string]string{
		stackEnv(t, "SOUS_STACK_TENANT") + "/" + TenantCredentialPath:       stackEnv(t, "SOUS_STACK_TENANT_CREDENTIAL"),
		stackEnv(t, "SOUS_STACK_OTHER_TENANT") + "/" + TenantCredentialPath: stackEnv(t, "SOUS_STACK_OTHER_CREDENTIAL"),
	}
	for _, c := range change {
		c(&cfg)
	}
	built, err := newFromTestConfig(cfg)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = built.Close() })
	return built.(*Provider)
}

func stackInvocation(t *testing.T) domain.InvocationRequest {
	return domain.InvocationRequest{
		ActivationID: uuid.NewString(),
		RequestID:    "req_" + uuid.NewString(),
		Tenant:       stackEnv(t, "SOUS_STACK_TENANT"),
		Namespace:    "default",
		Ref:          domain.Ref{Function: "hello", Version: 1},
	}
}

// run starts a consumer and stops it when the test ends.
func run(t *testing.T, consume func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consume(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("consumer ended with %v", err)
		}
	})
}

func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	return receiveWithin(t, ch, what, 10*time.Second)
}

func receiveWithin[T any](t *testing.T, ch <-chan T, what string, wait time.Duration) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(wait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// stackResult reads what codeQ holds as the answer of a platform task, as
// anyone who can see the task may.
func stackResult(t *testing.T, p *Provider, id string) (status string, result json.RawMessage, message string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	token, err := p.client.tokens.Token(ctx, platform)
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.client.baseURL+apiPrefix+taskPath(id, "/result?waitSeconds=5"), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := p.client.http.Do(req)
		if err != nil {
			t.Fatalf("read the result of task %s: %v", id, err)
		}
		raw, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("read the result of task %s: %v", id, err)
		}
		// 404 means that the task has no result yet.
		if resp.StatusCode == http.StatusNotFound && ctx.Err() == nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("codeQ answered %d to the read of the result of task %s: %s", resp.StatusCode, id, raw)
		}
		var out struct {
			Result struct {
				Status string          `json:"status"`
				Result json.RawMessage `json:"result"`
				Error  string          `json:"error"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("the result of task %s is not JSON: %s", id, raw)
		}
		return out.Result.Status, out.Result.Result, out.Result.Error
	}
}

func wantCode(t *testing.T, err error, code cserrors.Code) {
	t.Helper()
	var cserr *cserrors.CSError
	if !errors.As(err, &cserr) || cserr.Code != code {
		t.Fatalf("error = %v, want code %s", err, code)
	}
}

func TestStackPing(t *testing.T) {
	if err := stackProvider(t).Ping(context.Background()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	refused := stackProvider(t, func(c *config.Config) {
		c.Plugins.Messaging.CodeQ.Credential = "tk_ak_aaaaaaaaaaaaaaaaaaaa.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	})
	if err := refused.Ping(context.Background()); err == nil {
		t.Fatal("Ping succeeded with a credential Tikti did not issue")
	}
}

// The process that publishes shares nothing with the one that executes. What
// the executor decides is the answer codeQ keeps for the task, the whole
// result with its error type included, and an answered invocation does not
// run again.
func TestStackInvocationRoundTrip(t *testing.T) {
	gateway := stackProvider(t)
	executor := stackProvider(t, func(c *config.Config) { c.Plugins.Messaging.CodeQ.Topics.Invoke = gateway.invokeTopic })
	var runs atomic.Int32
	delivered := make(chan messaging.Delivery, 4)
	run(t, func(ctx context.Context) error {
		return executor.ConsumeInvocations(ctx, func(_ context.Context, d messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
			runs.Add(1)
			delivered <- d
			return messaging.Outcome{Failed: true, Reason: "it broke", Result: domain.InvocationResult{
				ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "error", DurationMS: 7,
				Error: &domain.InvocationError{Type: "Boom", Message: "it broke"},
			}}, nil
		})
	})

	req := stackInvocation(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range 3 { // a producer that retries still asks for one invocation
		if err := gateway.PublishInvocation(ctx, req); err != nil {
			t.Fatalf("PublishInvocation: %v", err)
		}
	}
	if d := receive(t, delivered, "the invocation"); d.ID != req.RequestID || d.Tenant != req.Tenant || d.Number != 1 || d.Type != "InvocationRequest" {
		t.Fatalf("delivery = %+v", d)
	}
	status, raw, message := stackResult(t, gateway, req.RequestID)
	var res domain.InvocationResult
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("the answer %s is not a result: %v", raw, err)
	}
	if status != statusFailed || message != "it broke" {
		t.Fatalf("codeQ keeps the status %q and the error %q, want %s and the reason", status, message, statusFailed)
	}
	if res.ActivationID != req.ActivationID || res.RequestID != req.RequestID || res.Status != "error" || res.DurationMS != 7 || res.Error == nil || res.Error.Type != "Boom" {
		t.Fatalf("result = %+v", res)
	}
	if err := gateway.PublishInvocation(ctx, req); err != nil {
		t.Fatalf("publishing an answered invocation again: %v", err)
	}
	time.Sleep(600 * time.Millisecond)
	if n := runs.Load(); n != 1 {
		t.Fatalf("the invocation ran %d times, want 1", n)
	}
}

// A consumer that answers a message completes its task with that answer.
func TestStackAnswerIsKeptByCodeQ(t *testing.T) {
	p := stackProvider(t)
	topic := "cs.test." + uuid.NewString()
	ids := make(chan string, 4)
	run(t, func(ctx context.Context) error {
		return p.ConsumePlatform(ctx, topic, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
			ids <- d.ID
			if string(d.Body) == `"silent"` {
				return messaging.Outcome{}, nil
			}
			return messaging.Outcome{Result: map[string]any{"echo": d.Body, "delivery": d.Number}}, nil
		})
	})
	ctx := context.Background()
	for body, want := range map[string]string{"loud": `{"delivery":1,"echo":"loud"}`, "silent": `{"ok":true}`} {
		if err := p.PublishPlatform(ctx, topic, stackEnv(t, "SOUS_STACK_TENANT"), "x", body); err != nil {
			t.Fatalf("PublishPlatform: %v", err)
		}
		status, raw, message := stackResult(t, p, receive(t, ids, "the message "+body))
		var got, wanted any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("the answer %s is not JSON: %v", raw, err)
		}
		_ = json.Unmarshal([]byte(want), &wanted)
		if status != statusCompleted || message != "" || fmt.Sprint(got) != fmt.Sprint(wanted) {
			t.Fatalf("codeQ keeps the status %q, the error %q and the answer %s for %s, want %s", status, message, raw, body, want)
		}
	}
}

// Two tenants use a topic with the same name. codeQ keeps them apart, even
// when a producer writes another tenant's name into the message.
func TestStackTenantQueuesAreIsolated(t *testing.T) {
	p := stackProvider(t)
	tenant, other := stackEnv(t, "SOUS_STACK_TENANT"), stackEnv(t, "SOUS_STACK_OTHER_TENANT")
	topic := "orders-" + uuid.NewString()
	mine, theirs := make(chan messaging.Envelope, 4), make(chan messaging.Envelope, 4)
	consume := func(tenant string, into chan<- messaging.Envelope) {
		run(t, func(ctx context.Context) error {
			return p.ConsumeTopic(ctx, tenant, topic, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				into <- d.Envelope
				return messaging.Outcome{}, nil
			})
		})
	}
	consume(tenant, mine)
	consume(other, theirs)

	ctx := context.Background()
	if err := p.Publish(ctx, topic, tenant, "RuntimePublish", map[string]any{"order": 1}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if env := receive(t, mine, "the tenant's message"); env.Tenant != tenant || string(env.Body) != `{"order":1}` {
		t.Fatalf("envelope = %+v", env)
	}
	// Another producer of the tenant: a forged envelope, then a plain payload.
	forged := messaging.Envelope{Schema: messaging.EnvelopeSchema, ID: "chosen", Tenant: other, Type: "x", Body: json.RawMessage(`1`)}
	if err := p.client.create(ctx, tenantOwner(tenant), "ext-"+uuid.NewString(), topic, forged, 0); err != nil {
		t.Fatal(err)
	}
	if env := receive(t, mine, "the forged envelope"); env.Tenant != tenant || env.ID == "chosen" {
		t.Fatalf("identity was taken from the payload: %+v", env)
	}
	if err := p.client.create(ctx, tenantOwner(tenant), "ext-"+uuid.NewString(), topic, map[string]any{"plain": true}, 0); err != nil {
		t.Fatal(err)
	}
	if env := receive(t, mine, "the plain task"); env.Type != foreignTaskType || string(env.Body) != `{"plain":true}` {
		t.Fatalf("envelope = %+v", env)
	}
	time.Sleep(500 * time.Millisecond)
	if len(theirs) != 0 {
		t.Fatalf("a message reached another tenant: %+v", <-theirs)
	}
}

func TestStackTenantCredentialIsRequiredAndBound(t *testing.T) {
	tenant, other := stackEnv(t, "SOUS_STACK_TENANT"), stackEnv(t, "SOUS_STACK_OTHER_TENANT")
	p := stackProvider(t, func(c *config.Config) {
		// The tenant stored a credential that belongs to another one.
		c.Plugins.Secrets.Memory.Seed = map[string]string{tenant + "/" + TenantCredentialPath: stackEnv(t, "SOUS_STACK_OTHER_CREDENTIAL")}
	})
	ctx := context.Background()
	wantCode(t, p.Publish(ctx, "orders", tenant, "x", 1), cserrors.CSCodeQNotConnected)
	wantCode(t, p.Publish(ctx, "orders", other, "x", 1), cserrors.CSCodeQNotConnected)
	wantCode(t, p.Publish(ctx, "orders", "", "x", 1), cserrors.CSCodeQNotConnected)
}

// A handler that fails, or that asks for another delivery, gets its message
// again with the next delivery number, and does not stop the consumer.
func TestStackFailedMessageIsRedelivered(t *testing.T) {
	p := stackProvider(t)
	tenant, topic := stackEnv(t, "SOUS_STACK_TENANT"), "retry-"+uuid.NewString()
	type handled struct {
		body   string
		number int
	}
	done := make(chan handled, 4)
	run(t, func(ctx context.Context) error {
		return p.ConsumeTopic(ctx, tenant, topic, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
			if d.Number == 1 {
				switch string(d.Body) {
				case `"fails once"`:
					return messaging.Outcome{}, errors.New("not yet")
				case `"asks again"`:
					return messaging.Outcome{RetryAfter: time.Second}, nil
				}
			}
			done <- handled{string(d.Body), d.Number}
			return messaging.Outcome{}, nil
		})
	})
	for _, body := range []string{"fails once", "asks again", "works"} {
		if err := p.Publish(context.Background(), topic, tenant, "x", body); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]int{}
	for _, what := range []string{"the first message", "the second message", "the third message"} {
		h := receive(t, done, what)
		seen[h.body] = h.number
	}
	if len(seen) != 3 || seen[`"fails once"`] != 2 || seen[`"asks again"`] != 2 || seen[`"works"`] != 1 {
		t.Fatalf("handled, by delivery number: %v", seen)
	}
}

// A message that its consumer gives back for want of room comes again as the
// same delivery, with the count of how often it came back, and it does so
// more often than codeQ would deliver the message: codeQ counts none of
// these returns. A message of a tenant's queue has codeQ's own five
// deliveries.
func TestStackAMessageGivenBackForWantOfRoomUsesNoDelivery(t *testing.T) {
	p := stackProvider(t)
	tenant, topic := stackEnv(t, "SOUS_STACK_TENANT"), "room-"+uuid.NewString()
	const returns = 6
	seen := make(chan messaging.Delivery, 2*returns)
	run(t, func(ctx context.Context) error {
		return p.ConsumeTopic(ctx, tenant, topic, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
			seen <- d
			if d.Deferrals < returns {
				return messaging.Outcome{Defer: time.Second}, nil
			}
			return messaging.Outcome{Result: map[string]any{"ran": true}}, nil
		})
	})
	if err := p.Publish(context.Background(), topic, tenant, "x", "waits for room"); err != nil {
		t.Fatal(err)
	}
	var id string
	for came := 0; came <= returns; came++ {
		d := receive(t, seen, fmt.Sprintf("the message after %d returns", came))
		if d.Number != 1 || d.Deferrals != came {
			t.Fatalf("after %d returns the message came as delivery %d with %d returns", came, d.Number, d.Deferrals)
		}
		id = d.ID
	}
	// It ran at its first delivery, as far as codeQ counts.
	var task struct {
		Status    string `json:"status"`
		Attempts  int    `json:"attempts"`
		Deferrals int    `json:"deferrals"`
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		status, raw := stackCall(t, p, tenantOwner(tenant), http.MethodGet, taskPath(id, ""), nil)
		if err := json.Unmarshal(raw, &task); err != nil || status != http.StatusOK {
			t.Fatalf("codeQ answered the read of the task with %d %s", status, raw)
		}
		if task.Status == statusCompleted || time.Now().After(deadline) {
			break
		}
	}
	if task.Status != statusCompleted || task.Attempts != 1 || task.Deferrals != returns {
		t.Fatalf("codeQ holds the task as %+v, want it completed at delivery 1 after %d returns", task, returns)
	}
}

// While a function runs its lease is renewed, so a run longer than the lease
// is not handed to a second executor.
func TestStackLeaseIsRenewedWhileRunning(t *testing.T) {
	p := stackProvider(t)
	p.lease = 2 * time.Second
	var deliveries atomic.Int32
	finished := make(chan struct{}, 4)
	for range 2 {
		run(t, func(ctx context.Context) error {
			return p.ConsumeInvocations(ctx, func(context.Context, messaging.Delivery, domain.InvocationRequest) (messaging.Outcome, error) {
				deliveries.Add(1)
				time.Sleep(6 * time.Second)
				finished <- struct{}{}
				return messaging.Outcome{}, nil
			})
		})
	}
	if err := p.PublishInvocation(context.Background(), stackInvocation(t)); err != nil {
		t.Fatal(err)
	}
	receive(t, finished, "the long invocation")
	time.Sleep(time.Second)
	if n := deliveries.Load(); n != 1 {
		t.Fatalf("the invocation was delivered %d times, want 1", n)
	}
}

// An executor that dies leaves its lease to run out; another one takes over.
// codeQ makes a task whose lease ran out wait before it hands it out again,
// for a time it draws at random: up to ten seconds after a first delivery
// with its own settings, and twice as long after each later one.
func TestStackAbandonedLeaseIsTakenOver(t *testing.T) {
	p := stackProvider(t)
	p.lease = 2 * time.Second
	req := stackInvocation(t)
	if err := p.PublishInvocation(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := p.client.claim(context.Background(), platform, p.invokeTopic, p.lease, 5*time.Second); err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	taken := make(chan string, 1)
	run(t, func(ctx context.Context) error {
		return p.ConsumeInvocations(ctx, func(_ context.Context, _ messaging.Delivery, r domain.InvocationRequest) (messaging.Outcome, error) {
			taken <- r.RequestID
			return messaging.Outcome{}, nil
		})
	})
	if id := receiveWithin(t, taken, "the takeover", p.lease+20*time.Second); id != req.RequestID {
		t.Fatalf("took over %s, want %s", id, req.RequestID)
	}
}

// stackCall sends one request to codeQ with the token of the owner's key, and
// returns the status and the body of the answer.
func stackCall(t *testing.T, p *Provider, o owner, method, path string, body any) (int, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	token, err := p.client.tokens.Token(ctx, o)
	if err != nil {
		t.Fatalf("token: %v", err)
	}
	var sent io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		sent = strings.NewReader(string(raw))
	}
	req, err := http.NewRequestWithContext(ctx, method, p.client.baseURL+apiPrefix+path, sent)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.http.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return resp.StatusCode, raw
}

// codeQ counts an attempt for each delivery of a task, and no more: a task
// that may be attempted three times is delivered three times, each with its
// number, and then dead-lettered. The number of a delivery and the
// deliveries of the platform's tasks rely on it.
func TestStackAttemptsCountDeliveries(t *testing.T) {
	p := stackProvider(t)
	ctx := context.Background()
	const deliveries = 3
	id := "count-" + uuid.NewString()
	if err := p.client.create(ctx, platform, id, p.invokeTopic, 1, deliveries); err != nil {
		t.Fatal(err)
	}
	for want := 1; want <= deliveries; want++ {
		got, ok, err := p.client.claim(ctx, platform, p.invokeTopic, p.lease, 5*time.Second)
		if err != nil || !ok || got.Attempts != want {
			t.Fatalf("delivery %d: attempts=%d ok=%v err=%v", want, got.Attempts, ok, err)
		}
		if err := p.client.nack(ctx, platform, got.ID, 0, "test"); err != nil {
			t.Fatal(err)
		}
	}
	if got, ok, err := p.client.claim(ctx, platform, p.invokeTopic, p.lease, time.Second); ok || err != nil {
		t.Fatalf("the task was delivered once more: %+v err=%v", got, err)
	}
	// The task is among the dead letters of its topic.
	status, raw := stackCall(t, p, platform, http.MethodGet, taskPath(id, ""), nil)
	var dead struct {
		Status   string `json:"status"`
		Attempts int    `json:"attempts"`
	}
	if err := json.Unmarshal(raw, &dead); err != nil || status != http.StatusOK || dead.Status != statusFailed || dead.Attempts != deliveries {
		t.Fatalf("after its last delivery codeQ holds the task as %d %s", status, raw)
	}
}

// The installation's key manages the schedules of its tenant and nothing
// else of what codeQ leaves to administrators: it reads no queue, requeues
// no dead letter and deletes no task.
func TestStackTheInstallationsKeyIsNoAdministrator(t *testing.T) {
	p := stackProvider(t)
	if status, raw := stackCall(t, p, platform, http.MethodGet, "/admin/schedules", nil); status != http.StatusOK {
		t.Fatalf("the installation's key does not list its schedules: %d %s", status, raw)
	}
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/admin/queues"},
		{http.MethodGet, "/admin/queues/" + p.invokeTopic + "/tasks?state=dlq"},
		{http.MethodPost, "/admin/tasks/none-" + uuid.NewString() + "/requeue"},
		{http.MethodDelete, "/admin/tasks/none-" + uuid.NewString()},
		{http.MethodPost, "/admin/tasks/cleanup"},
	} {
		status, raw := stackCall(t, p, platform, route.method, route.path, nil)
		var refusal struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &refusal)
		if status != http.StatusForbidden || refusal.Error != "forbidden" {
			t.Errorf("%s %s with the installation's key: %d %s, want 403 forbidden", route.method, route.path, status, raw)
		}
	}
}

// An installation whose key was issued with codeq:admin, as Sous asked for
// before codeQ had a scope for schedules alone, keeps managing its schedules.
func TestStackAKeyWithTheAdminScopeStillManagesSchedules(t *testing.T) {
	p := stackProvider(t, func(c *config.Config) {
		c.Plugins.Messaging.CodeQ.Credential = stackEnv(t, "SOUS_STACK_PLATFORM_ADMIN_CREDENTIAL")
	})
	ctx := context.Background()
	schedule := messaging.Schedule{Name: "admin-" + uuid.NewString(), Rule: "@every 1h", Tenant: stackEnv(t, "SOUS_STACK_TENANT"), Body: 1}
	t.Cleanup(func() { _ = p.DeleteSchedule(context.Background(), schedule.Name) })
	if err := p.PutSchedule(ctx, schedule); err != nil {
		t.Fatalf("PutSchedule: %v", err)
	}
	if _, ok := scheduled(t, p, schedule.Name); !ok {
		t.Fatal("the schedule is not listed")
	}
	if err := p.DeleteSchedule(ctx, schedule.Name); err != nil {
		t.Fatalf("DeleteSchedule: %v", err)
	}
	if err := p.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

// scheduled reports whether the installation has a schedule of this name that
// produces messages for this provider.
func scheduled(t *testing.T, p *Provider, name string) (messaging.Schedule, bool) {
	t.Helper()
	list, err := p.ListSchedules(context.Background())
	if err != nil {
		t.Fatalf("ListSchedules: %v", err)
	}
	for _, s := range list {
		if s.Name == name {
			return s, true
		}
	}
	return messaging.Schedule{}, false
}

// codeQ itself produces the messages of a schedule: one per slot, in the
// envelope every platform consumer reads, until the schedule is deleted.
func TestStackScheduleTicks(t *testing.T) {
	p := stackProvider(t)
	ctx := context.Background()
	tenant := stackEnv(t, "SOUS_STACK_TENANT")
	schedule := messaging.Schedule{
		Name: "tick-" + uuid.NewString(), Rule: "@every 1s", Tenant: tenant,
		Body: map[string]any{"namespace": "default", "name": "every-second"},
	}
	t.Cleanup(func() { _ = p.DeleteSchedule(context.Background(), schedule.Name) })
	// Putting a schedule as it already is changes nothing.
	for range 2 {
		if err := p.PutSchedule(ctx, schedule); err != nil {
			t.Fatalf("PutSchedule: %v", err)
		}
	}
	// codeQ lists the schedule as it was put, deliveries included: a schedule
	// that is listed as outdated is put again at every reconciliation.
	if listed, ok := scheduled(t, p, schedule.Name); !ok || listed.Rule != "@every 1s" || listed.Paused || listed.Outdated {
		t.Fatalf("the schedule is listed as %+v (found %v)", listed, ok)
	}

	ticks := make(chan messaging.Delivery, 64)
	run(t, func(ctx context.Context) error {
		return p.ConsumeSchedules(ctx, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
			ticks <- d
			return messaging.Outcome{Result: map[string]any{"ticked": true}}, nil
		})
	})
	first, second := receive(t, ticks, "the first tick"), receive(t, ticks, "the second tick")
	for _, tick := range []messaging.Delivery{first, second} {
		if tick.Schema != messaging.EnvelopeSchema || tick.Tenant != tenant || tick.Type != "ScheduleTick" || tick.Number != 1 ||
			string(tick.Body) != `{"name":"every-second","namespace":"default"}` {
			t.Fatalf("tick = %+v with the body %s", tick, tick.Body)
		}
	}
	if first.ID == "" || first.ID == second.ID {
		t.Fatalf("two slots gave the messages %q and %q, want one of its own for each", first.ID, second.ID)
	}

	if err := p.DeleteSchedule(ctx, schedule.Name); err != nil {
		t.Fatalf("DeleteSchedule: %v", err)
	}
	if listed, ok := scheduled(t, p, schedule.Name); ok {
		t.Fatalf("the deleted schedule is still listed: %+v", listed)
	}
	// One that does not exist is no error.
	if err := p.DeleteSchedule(ctx, schedule.Name); err != nil {
		t.Fatalf("deleting the schedule again: %v", err)
	}
	// The slots that were due before the delete may still arrive. No new one
	// does.
	time.Sleep(2 * time.Second)
	for len(ticks) > 0 {
		<-ticks
	}
	time.Sleep(3 * time.Second)
	if n := len(ticks); n != 0 {
		t.Fatalf("%d messages were produced for a deleted schedule", n)
	}
}

// A rule that codeQ cannot read is the caller's mistake, and nothing is kept
// of the schedule.
func TestStackScheduleWithAnInvalidRuleIsRefused(t *testing.T) {
	p := stackProvider(t)
	ctx := context.Background()
	tenant := stackEnv(t, "SOUS_STACK_TENANT")
	for what, schedule := range map[string]messaging.Schedule{
		"a rule that is none":    {Name: "bad-" + uuid.NewString(), Rule: "every now and then", Tenant: tenant, Body: 1},
		"a rule with six fields": {Name: "bad-" + uuid.NewString(), Rule: "* * * * * *", Tenant: tenant, Body: 1},
	} {
		t.Cleanup(func() { _ = p.DeleteSchedule(context.Background(), schedule.Name) })
		err := p.PutSchedule(ctx, schedule)
		wantCode(t, err, cserrors.CSValidationFailed)
		if !strings.Contains(err.Error(), "invalid cron") {
			t.Fatalf("%s: the error does not carry what codeQ said: %v", what, err)
		}
		if listed, ok := scheduled(t, p, schedule.Name); ok {
			t.Fatalf("%s: the refused schedule is listed: %+v", what, listed)
		}
	}
}
