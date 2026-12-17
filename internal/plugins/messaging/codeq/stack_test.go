//go:build stack

package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/api"
	"github.com/osvaldoandrade/sous/internal/config"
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
	// A topic per test keeps runs independent of each other's leftovers.
	q.Topics.Invoke = "cs.invoke." + uuid.NewString()
	q.Topics.DLQInvoke = "cs.dlq.invoke"
	cfg.Plugins.Secrets.Driver = "memory"
	cfg.Plugins.Secrets.Memory.Seed = map[string]string{
		stackEnv(t, "SOUS_STACK_TENANT") + "/" + TenantCredentialPath:       stackEnv(t, "SOUS_STACK_TENANT_CREDENTIAL"),
		stackEnv(t, "SOUS_STACK_OTHER_TENANT") + "/" + TenantCredentialPath: stackEnv(t, "SOUS_STACK_OTHER_CREDENTIAL"),
	}
	for _, c := range change {
		c(&cfg)
	}
	built, err := NewFromConfig(cfg)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = built.Close() })
	return built.(*Provider)
}

func stackInvocation(t *testing.T) api.InvocationRequest {
	return api.InvocationRequest{
		ActivationID: uuid.NewString(),
		RequestID:    "req_" + uuid.NewString(),
		Tenant:       stackEnv(t, "SOUS_STACK_TENANT"),
		Namespace:    "default",
		Ref:          api.FunctionRef{Function: "hello", Version: 1},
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
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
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

// The process that publishes and waits shares nothing with the one that
// executes, and the whole result crosses the queue, error type included.
func TestStackInvocationRoundTrip(t *testing.T) {
	gateway := stackProvider(t)
	executor := stackProvider(t, func(c *config.Config) { c.Plugins.Messaging.CodeQ.Topics.Invoke = gateway.invokeTopic })
	var runs atomic.Int32
	run(t, func(ctx context.Context) error {
		return executor.ConsumeInvocations(ctx, func(env messaging.Envelope, req api.InvocationRequest) error {
			runs.Add(1)
			return executor.PublishResult(ctx, req.Tenant, api.InvocationResult{
				ActivationID: req.ActivationID, RequestID: req.RequestID, Status: "error", DurationMS: 7,
				Error: &api.InvocationError{Type: "Boom", Message: "it broke"},
			})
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
	res, err := gateway.WaitForResult(ctx, req.RequestID)
	if err != nil {
		t.Fatalf("WaitForResult: %v", err)
	}
	if res.ActivationID != req.ActivationID || res.Status != "error" || res.DurationMS != 7 || res.Error == nil || res.Error.Type != "Boom" {
		t.Fatalf("result = %+v", res)
	}
	if err := gateway.PublishInvocation(ctx, req); err != nil {
		t.Fatalf("publishing an answered invocation again: %v", err)
	}
	time.Sleep(600 * time.Millisecond)
	if n := runs.Load(); n != 1 {
		t.Fatalf("the invocation ran %d times, want 1", n)
	}

	short, stop := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer stop()
	_, err = gateway.WaitForResult(short, "req_"+uuid.NewString())
	wantCode(t, err, cserrors.CSCodeQTimeout)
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
			return p.ConsumeTopic(ctx, tenant, topic, func(env messaging.Envelope) error { into <- env; return nil })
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

// A handler that fails gets its message again and does not stop the consumer.
func TestStackFailedMessageIsRedelivered(t *testing.T) {
	p := stackProvider(t)
	tenant, topic := stackEnv(t, "SOUS_STACK_TENANT"), "retry-"+uuid.NewString()
	done := make(chan string, 4)
	var failures atomic.Int32
	run(t, func(ctx context.Context) error {
		return p.ConsumeTopic(ctx, tenant, topic, func(env messaging.Envelope) error {
			if string(env.Body) == `"fails once"` && failures.Add(1) == 1 {
				return errors.New("not yet")
			}
			done <- string(env.Body)
			return nil
		})
	})
	for _, body := range []string{"fails once", "works"} {
		if err := p.Publish(context.Background(), topic, tenant, "x", body); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{receive(t, done, "the first message"): true, receive(t, done, "the second message"): true}
	if !seen[`"fails once"`] || !seen[`"works"`] {
		t.Fatalf("handled %v", seen)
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
			return p.ConsumeInvocations(ctx, func(messaging.Envelope, api.InvocationRequest) error {
				deliveries.Add(1)
				time.Sleep(6 * time.Second)
				finished <- struct{}{}
				return nil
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
		return p.ConsumeInvocations(ctx, func(_ messaging.Envelope, r api.InvocationRequest) error { taken <- r.RequestID; return nil })
	})
	if id := receive(t, taken, "the takeover"); id != req.RequestID {
		t.Fatalf("took over %s, want %s", id, req.RequestID)
	}
}

// The retry schedule relies on how codeQ counts attempts. If a new codeQ
// release counts differently, attemptsPerDelivery has to follow.
func TestStackAttemptsPerDelivery(t *testing.T) {
	p := stackProvider(t)
	ctx := context.Background()
	const deliveries = 3
	if err := p.client.create(ctx, platform, "count-"+uuid.NewString(), p.invokeTopic, 1, deliveries*attemptsPerDelivery); err != nil {
		t.Fatal(err)
	}
	for want := 1; want <= deliveries; want++ {
		got, ok, err := p.client.claim(ctx, platform, p.invokeTopic, p.lease, 5*time.Second)
		if err != nil || !ok || deliveryNumber(got.Attempts) != want {
			t.Fatalf("delivery %d: attempts=%d ok=%v err=%v", want, got.Attempts, ok, err)
		}
		if err := p.client.nack(ctx, platform, got.ID, 0, "test"); err != nil {
			t.Fatal(err)
		}
	}
	if got, ok, err := p.client.claim(ctx, platform, p.invokeTopic, p.lease, time.Second); ok || err != nil {
		t.Fatalf("the task was delivered once more: %+v err=%v", got, err)
	}
}
