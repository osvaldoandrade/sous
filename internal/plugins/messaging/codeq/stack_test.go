//go:build stack

package codeq

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/osvaldoandrade/codeq/pkg/adminclient"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/tikti"
)

// These tests run against the Tikti and the codeQ of `make stack-up`; run
// them with `make test-stack`.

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
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// operatorOfTheStack returns a client of codeQ with the token of the key of
// the installation's tenant that has codeq:admin: what the test looks at
// codeQ with, beside the provider.
func operatorOfTheStack(t *testing.T) *adminclient.Client {
	t.Helper()
	key := tikti.NewAPIKey(stackEnv(t, "SOUS_STACK_TIKTI_URL")+tikti.TokenPath, stackEnv(t, "SOUS_STACK_PLATFORM_ADMIN_CREDENTIAL"))
	admin, err := adminclient.New(adminclient.Config{
		HTTPBaseURL: stackEnv(t, "SOUS_STACK_CODEQ_URL"), Insecure: true,
		TokenSource: func(ctx context.Context, _ string) (string, error) { return key.Token(ctx) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	return admin
}

// The tokens that the real Tikti gives the API keys of the stack open the
// real codeQ for what a producer does: codeQ says whose the installation's
// token is, takes the tasks that Sous creates on the installation's queues
// and on a tenant's, and keeps the schedules of the installation. A tenant's
// key reaches the queues of that tenant alone.
func TestTheTokensOfTheAPIKeysOpenCodeQForAProducer(t *testing.T) {
	p := stackProvider(t)
	admin := operatorOfTheStack(t)
	tenant, other := stackEnv(t, "SOUS_STACK_TENANT"), stackEnv(t, "SOUS_STACK_OTHER_TENANT")
	ctx := within(t, time.Minute)
	if err := p.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	req := domain.InvocationRequest{ActivationID: uuid.NewString(), RequestID: "req_" + uuid.NewString(), Tenant: tenant, Namespace: "default"}
	for range 2 {
		if err := p.PublishInvocation(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if stats, err := admin.QueueStats(ctx, p.invokeTopic); err != nil || stats.Ready != 1 {
		t.Fatalf("the queue of the invocation = %+v, %v; want the invocation once", stats, err)
	}

	name := "stack-" + uuid.NewString()
	if err := p.PutSchedule(ctx, messaging.Schedule{Name: name, Rule: "0 3 * * *", Tenant: tenant, Body: map[string]any{"n": 1}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.DeleteSchedule(context.Background(), name) })
	if listed, err := p.ListSchedules(ctx); err != nil || len(listed) != 1 || listed[0].Name != name || listed[0].Outdated {
		t.Fatalf("the schedules = %+v, %v", listed, err)
	}
	if err := p.PutSchedule(ctx, messaging.Schedule{Name: name + "-bad", Rule: "now and then", Tenant: tenant}); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("a rule that is none = %v", err)
	}

	topic := "stack.orders." + uuid.NewString()
	if err := p.Publish(ctx, topic, tenant, "OrderCreated", map[string]any{"id": 7}); err != nil {
		t.Fatal(err)
	}
	// The key of another tenant in a tenant's secret is not used.
	swapped := stackProvider(t, func(cfg *config.Config) {
		seed := cfg.Plugins.Secrets.Memory.Seed
		seed[tenant+"/"+TenantCredentialPath] = seed[other+"/"+TenantCredentialPath]
	})
	if err := swapped.Publish(ctx, topic, tenant, "OrderCreated", 1); codeOf(err) != cserrors.CSCodeQNotConnected {
		t.Fatalf("publishing with the key of another tenant = %v", err)
	}
}
