//go:build stack

package codeq

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
)

// This test runs against the Tikti and the codeQ of `make stack-up`; run it
// with `make test-stack`. It is one test with one provider, because Tikti
// allows few sign-ins in a minute and every provider signs in the accounts
// of its consumers.

func stackEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is not set: start the stack with `make stack-up` and run `make test-stack`", name)
	}
	return value
}

// stackProvider builds the provider as a server of the stack does, from the
// configuration the stack writes, with topics of its own: the runs stay
// independent of each other's leftovers and of a Sous that runs on the stack.
func stackProvider(t *testing.T, change ...func(*config.Config)) *Provider {
	t.Helper()
	cfg, err := config.Load(stackEnv(t, "SOUS_STACK_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Plugins.Messaging.CodeQ.Topics.Invoke = "cs.invoke." + uuid.NewString()
	cfg.Plugins.Messaging.CodeQ.Topics.Schedule = "cs.schedule." + uuid.NewString()
	for _, c := range change {
		c(&cfg)
	}
	tenantSecrets, err := memory.NewFromConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	built, err := NewFromConfig(cfg, tenantSecrets)
	if err != nil {
		t.Fatal(err)
	}
	p := built.(*Provider)
	p.drain = 5 * time.Second
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// The tokens of the real Tikti open the real codeQ: the token of the
// installation's API key creates tasks and keeps schedules, and the token
// that Tikti exchanges for the sign-in of the installation's account, which
// lists the commands it claims, works on them. codeQ counts the deliveries
// as the handler meant them, and a tenant's credentials reach the queues of
// that tenant alone.
func TestTheTokensOfTiktiOpenCodeQ(t *testing.T) {
	p := stackProvider(t)
	tenant, other := stackEnv(t, "SOUS_STACK_TENANT"), stackEnv(t, "SOUS_STACK_OTHER_TENANT")
	ctx := within(t, 3*time.Minute)
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	// An invocation, given back once for want of room and then run.
	req := domain.InvocationRequest{ActivationID: uuid.NewString(), RequestID: "req_" + uuid.NewString(), Tenant: tenant, Namespace: "default"}
	if err := p.PublishInvocation(ctx, req); err != nil {
		t.Fatal(err)
	}
	type seen struct{ number, deferrals int }
	deliveries := make(chan seen, 4)
	consuming(t, func(ctx context.Context) error {
		return p.ConsumeInvocations(ctx, 2, func(_ context.Context, d messaging.Delivery, got domain.InvocationRequest) (messaging.Outcome, error) {
			if got.RequestID != req.RequestID || d.ID != req.RequestID {
				t.Errorf("the invocation = %+v in the task %s", got, d.ID)
			}
			deliveries <- seen{d.Number, d.Deferrals}
			if d.Deferrals == 0 {
				return messaging.Outcome{Defer: time.Second}, nil
			}
			return messaging.Outcome{Result: map[string]any{"ok": true}}, nil
		})
	})
	// The first sign-in of a minute may have to wait out those of the stack.
	for i, want := range []seen{{1, 0}, {1, 1}} {
		select {
		case got := <-deliveries:
			if got != want {
				t.Fatalf("delivery %d was number %d after %d returns, want %+v", i+1, got.number, got.deferrals, want)
			}
		case <-time.After(150 * time.Second):
			t.Fatal("the consumer of the installation got no task: see the log for what Tikti or codeQ refused")
		}
	}

	// A schedule ticks on the installation's schedules topic.
	name := "stack-" + uuid.NewString()
	if err := p.PutSchedule(ctx, messaging.Schedule{Name: name, Rule: "@every 1s", Tenant: tenant, Body: map[string]any{"n": 1}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.DeleteSchedule(context.Background(), name) })
	ticks := make(chan messaging.Delivery, 4)
	consuming(t, func(ctx context.Context) error {
		return p.ConsumeSchedules(ctx, 1, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
			ticks <- d
			return messaging.Outcome{}, nil
		})
	})
	if tick := await(t, ticks, "tick of the schedule"); tick.Tenant != tenant || tick.Type != "ScheduleTick" {
		t.Fatalf("the tick = %+v", tick)
	}
	if listed, err := p.ListSchedules(ctx); err != nil || len(listed) != 1 || listed[0].Name != name || listed[0].Outdated {
		t.Fatalf("the schedules = %+v, %v", listed, err)
	}

	// A message of a tenant reaches the consumer of that tenant alone.
	topic := "stack.orders." + uuid.NewString()
	if err := p.Publish(ctx, topic, tenant, "OrderCreated", map[string]any{"id": 7}); err != nil {
		t.Fatal(err)
	}
	type from struct {
		consumer string
		d        messaging.Delivery
	}
	messages := make(chan from, 4)
	for _, consumer := range []string{other, tenant} {
		consuming(t, func(ctx context.Context) error {
			return p.ConsumeTopic(ctx, consumer, topic, 1, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				messages <- from{consumer, d}
				return messaging.Outcome{}, nil
			})
		})
	}
	select {
	case got := <-messages:
		if got.consumer != tenant || got.d.Tenant != tenant || got.d.Type != "OrderCreated" {
			t.Fatalf("the message of %s reached the consumer of %s as %+v", tenant, got.consumer, got.d)
		}
	case <-time.After(150 * time.Second):
		t.Fatal("the consumer of the tenant got no message")
	}
	select {
	case again := <-messages:
		t.Fatalf("another message: %+v", again)
	case <-time.After(2 * time.Second):
	}

	// The account of another tenant in a tenant's secret gives no token:
	// Tikti does not exchange its sign-in for a token of this tenant.
	swapped := stackProvider(t, func(cfg *config.Config) {
		seed := cfg.Plugins.Secrets.Memory.Seed
		seed[tenant+"/"+TenantWorkerPath] = seed[other+"/"+TenantWorkerPath]
	})
	tokens, done := swapped.tokens.consumer(tenantOwner(tenant), topic)
	defer done()
	if _, err := tokens(ctx, ""); codeOf(err) != cserrors.CSCodeQNotConnected || strings.Contains(err.Error(), "@") {
		t.Fatalf("the token of another tenant's account = %v", err)
	}
}
