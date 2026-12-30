package codeq

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/codeq/pkg/adminclient"
	codeq "github.com/osvaldoandrade/codeq/pkg/domain"
	"github.com/osvaldoandrade/codeq/pkg/producerclient"

	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
)

func codeOf(err error) cserrors.Code {
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return cserr.Code
	}
	return ""
}

// consuming runs a consumer of the provider in the background until the test
// ends, and waits for it to return then.
func consuming(t *testing.T, consume func(ctx context.Context) error) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consume(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("the consumer returned %v", err)
				}
			case <-time.After(20 * time.Second):
				t.Error("the consumer did not return when it was stopped")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func TestNewFromConfigRequiresAWorkingSetup(t *testing.T) {
	for name, tc := range map[string]struct {
		change setup
		want   string
	}{
		"no address":    {func(c *config.Config) { c.Plugins.Messaging.CodeQ.BaseURL = " " }, "base_url is required"},
		"no token URL":  {func(c *config.Config) { c.Plugins.Messaging.CodeQ.TokenURL = "" }, "token_url is required"},
		"no credential": {func(c *config.Config) { c.Plugins.Messaging.CodeQ.Credential = "" }, "credential"},
		"no topic":      {func(c *config.Config) { c.Plugins.Messaging.CodeQ.Topics.Invoke = "" }, "topics.invoke is required"},
	} {
		cfg := config.Config{}
		cfg.Plugins.Messaging.CodeQ.BaseURL, cfg.Plugins.Messaging.CodeQ.TokenURL = world.queue, world.identity.url+"/v1/oauth2/token"
		cfg.Plugins.Messaging.CodeQ.Credential, cfg.Plugins.Messaging.CodeQ.Topics.Invoke = "tk_x", "cs.invoke"
		tc.change(&cfg)
		if _, err := NewFromConfig(cfg, staticSecrets{}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want one about %q", name, err, tc.want)
		}
	}
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.BaseURL, cfg.Plugins.Messaging.CodeQ.TokenURL = "127.0.0.1:1", "http://127.0.0.1:1/token"
	cfg.Plugins.Messaging.CodeQ.Credential, cfg.Plugins.Messaging.CodeQ.Topics.Invoke = "tk_x", "cs.invoke"
	if _, err := NewFromConfig(cfg, nil); err == nil || !strings.Contains(err.Error(), "secrets provider") {
		t.Errorf("without a secrets provider: %v", err)
	}
	// A process that consumes nothing starts without the account of the
	// consumers, and an address without a scheme is taken as plaintext.
	built, err := NewFromConfig(cfg, staticSecrets{})
	if err != nil {
		t.Fatal(err)
	}
	if p := built.(*Provider); p.baseURL != "http://127.0.0.1:1" || p.secure() {
		t.Fatalf("base URL = %q", p.baseURL)
	}
	_ = built.Close()
}

// A message published to a queue of the installation reaches its consumer in
// the envelope Sous wrote, as its first delivery, and what the consumer
// answers is the result of the task. It does so over the streams of codeQ
// and over its HTTP API alone.
func TestAMessageIsPublishedConsumedAndAnswered(t *testing.T) {
	for name, changes := range map[string][]setup{"streams": nil, "HTTP": {overHTTP}} {
		t.Run(name, func(t *testing.T) {
			tenant := tenantOf(t, "platform")
			p := newProvider(t, tenant, nil, changes...)
			producer, _ := operator(t, tenant)
			ctx := within(t, 30*time.Second)
			if err := p.PublishPlatform(ctx, "cs.audit", "acme", "AuditEvent", map[string]any{"n": 1}); err != nil {
				t.Fatal(err)
			}
			got := make(chan messaging.Delivery, 4)
			consuming(t, func(ctx context.Context) error {
				return p.ConsumePlatform(ctx, "cs.audit", 2, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
					got <- d
					return messaging.Outcome{Result: map[string]any{"seen": true}}, nil
				})
			})
			d := await(t, got, "delivery")
			if d.Schema != messaging.EnvelopeSchema || d.Tenant != "acme" || d.Type != "AuditEvent" || string(d.Body) != `{"n":1}` || d.Number != 1 || d.Deferrals != 0 || !strings.HasPrefix(d.ID, "msg_") {
				t.Fatalf("delivery = %+v", d)
			}
			record, err := producer.WaitResult(ctx, d.ID)
			if err != nil || record.Status != codeq.StatusCompleted || record.Result["seen"] != true {
				t.Fatalf("the result of the task = %+v, %v", record, err)
			}
			task, err := producer.Get(ctx, d.ID)
			if err != nil || task.MaxAttempts != platformDeliveries {
				t.Fatalf("the task = %+v, %v; want %d deliveries at most", task, err, platformDeliveries)
			}
		})
	}
}

// What the handler decides about a delivery is what codeQ is told, and codeQ
// counts the deliveries as the handler meant them: a message that goes back
// for want of room comes again with the same number, and one whose work is
// to run again, or whose handler failed, with the next.
func TestOutcomeDecidesWhatBecomesOfTheTask(t *testing.T) {
	tenant := tenantOf(t, "platform")
	p := newProvider(t, tenant, nil)
	producer, _ := operator(t, tenant)
	ctx := within(t, 60*time.Second)
	if err := p.PublishInvocation(ctx, domain.InvocationRequest{RequestID: "req_1", Tenant: "acme", ActivationID: "a1"}); err != nil {
		t.Fatal(err)
	}
	// Publishing the invocation again queues nothing more.
	if err := p.PublishInvocation(ctx, domain.InvocationRequest{RequestID: "req_1", Tenant: "acme", ActivationID: "a1"}); err != nil {
		t.Fatal(err)
	}
	type seen struct{ number, deferrals int }
	got := make(chan seen, 16)
	consuming(t, func(ctx context.Context) error {
		return p.ConsumeInvocations(ctx, 1, func(_ context.Context, d messaging.Delivery, req domain.InvocationRequest) (messaging.Outcome, error) {
			if req.RequestID != "req_1" || req.ActivationID != "a1" || d.Tenant != "acme" {
				t.Errorf("invocation = %+v in %+v", req, d)
			}
			// The request ID names the task on the queue.
			if d.ID != "req_1" {
				t.Errorf("the task of the invocation is %q", d.ID)
			}
			got <- seen{d.Number, d.Deferrals}
			switch {
			case d.Deferrals < 2:
				return messaging.Outcome{Defer: time.Millisecond}, nil
			case d.Number == 1:
				return messaging.Outcome{RetryAfter: time.Millisecond}, nil
			case d.Number == 2:
				return messaging.Outcome{}, errors.New("the storage does not answer")
			default:
				return messaging.Outcome{Failed: true, Reason: "the function failed", Result: []int{1, 2}}, nil
			}
		})
	})
	want := []seen{{1, 0}, {1, 1}, {1, 2}, {2, 2}, {3, 2}}
	for i, w := range want {
		if g := await(t, got, "delivery"); g != w {
			t.Fatalf("delivery %d was number %d after %d returns, want %+v", i+1, g.number, g.deferrals, w)
		}
	}
	record, err := producer.WaitResult(ctx, "req_1")
	if !errors.Is(err, producerclient.ErrNotCompleted) || record.Status != codeq.StatusFailed || record.Error != "the function failed" {
		t.Fatalf("the result of a failed task = %+v, %v", record, err)
	}
	// A result that is no object is carried under "value".
	if value, _ := json.Marshal(record.Result["value"]); string(value) != "[1,2]" {
		t.Fatalf("the result = %v", record.Result)
	}
	select {
	case again := <-got:
		t.Fatalf("the invocation was queued twice: another delivery %+v", again)
	case <-time.After(300 * time.Millisecond):
	}
}

// A task of the installation's queues that is no message of Sous fails for
// good at once: no delivery can make sense of it.
func TestATaskThatIsNoMessageFailsForGood(t *testing.T) {
	tenant := tenantOf(t, "platform")
	p := newProvider(t, tenant, nil)
	producer, _ := operator(t, tenant)
	ctx := within(t, 30*time.Second)
	id, err := producer.Produce(ctx, producerclient.CreateRequest{Command: "cs.invoke", Payload: []byte(`{"schema":"other"}`)})
	if err != nil {
		t.Fatal(err)
	}
	consuming(t, func(ctx context.Context) error {
		return p.ConsumeInvocations(ctx, 1, func(context.Context, messaging.Delivery, domain.InvocationRequest) (messaging.Outcome, error) {
			t.Error("the handler got a task that is no message")
			return messaging.Outcome{}, nil
		})
	})
	record, err := producer.WaitResult(ctx, id)
	if !errors.Is(err, producerclient.ErrNotCompleted) || record.Status != codeq.StatusFailed {
		t.Fatalf("the task = %+v, %v", record, err)
	}
}

// A tenant's queues are reached with the tenant's own credentials: its API
// key to publish and its account to consume. A message of one tenant never
// reaches the consumer of another, and a consumer of a tenant's topic takes
// what any producer of the tenant put there.
func TestTenantsStayApart(t *testing.T) {
	platformTenant, acme, globex := tenantOf(t, "platform"), tenantOf(t, "acme"), tenantOf(t, "globex")
	p := newProvider(t, platformTenant, []string{acme, globex})
	producer, _ := operator(t, acme)
	ctx := within(t, 30*time.Second)
	if err := p.Publish(ctx, "orders", acme, "OrderCreated", map[string]any{"id": 7}); err != nil {
		t.Fatal(err)
	}
	// Another producer of the tenant, which knows nothing of Sous.
	if _, err := producer.Produce(ctx, producerclient.CreateRequest{Command: "orders", Payload: []byte(`{"id":8}`)}); err != nil {
		t.Fatal(err)
	}
	type from struct {
		consumer string
		d        messaging.Delivery
	}
	got := make(chan from, 8)
	for _, tenant := range []string{acme, globex} {
		consuming(t, func(ctx context.Context) error {
			return p.ConsumeTopic(ctx, tenant, "orders", 1, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
				got <- from{tenant, d}
				return messaging.Outcome{}, nil
			})
		})
	}
	types := []string{}
	for range 2 {
		g := await(t, got, "message of the tenant")
		if g.consumer != acme || g.d.Tenant != acme {
			t.Fatalf("a message of %s reached the consumer of %s as %+v", acme, g.consumer, g.d)
		}
		types = append(types, g.d.Type+" "+string(g.d.Body))
	}
	slices.Sort(types)
	if want := []string{`OrderCreated {"id":7}`, foreignTaskType + ` {"id":8}`}; !slices.Equal(types, want) {
		t.Fatalf("the consumer got %q, want %q", types, want)
	}
	select {
	case g := <-got:
		t.Fatalf("another message: %+v", g)
	case <-time.After(300 * time.Millisecond):
	}
	// The tokens of the consumers are of their own tenants and list the
	// command each of them claims, with what a consumer does.
	for _, tenant := range []string{acme, globex} {
		exchanged := world.identity.exchanged(tenant)
		if len(exchanged) != 1 || exchanged[0].audience != workerAudience || !slices.Equal(exchanged[0].events, []string{"orders"}) || !slices.Equal(exchanged[0].scopes, workerScopes) {
			t.Fatalf("the token exchanges of %s = %+v", tenant, exchanged)
		}
	}
}

// A tenant can store any credential in its secrets. One of another tenant is
// refused before it is used, and so are a missing tenant, a tenant without
// credentials and the topics of the platform.
func TestTenantQueuesFailClosed(t *testing.T) {
	platformTenant, acme, globex := tenantOf(t, "platform"), tenantOf(t, "acme"), tenantOf(t, "globex")
	p := newProvider(t, platformTenant, []string{acme}, func(c *config.Config) {
		c.Plugins.Secrets.Memory.Seed[globex+"/"+TenantCredentialPath] = "tk_" + acme
		c.Plugins.Secrets.Memory.Seed[globex+"/"+TenantWorkerPath] = "worker@roaming:pw"
	})
	ctx := within(t, 30*time.Second)
	for name, tenant := range map[string]string{"another tenant's key": globex, "no credential": "nobody", "no tenant": " "} {
		if err := p.Publish(ctx, "orders", tenant, "T", 1); codeOf(err) != cserrors.CSCodeQNotConnected {
			t.Errorf("%s: publishing = %v, want %s", name, err, cserrors.CSCodeQNotConnected)
		}
	}
	if err := p.Publish(ctx, "cs.invoke", acme, "T", 1); codeOf(err) != cserrors.CSCodeQPublishFailed {
		t.Errorf("publishing to a topic of the platform = %v", err)
	}
	if err := p.ConsumeTopic(ctx, acme, "cs.invoke", 1, nil); codeOf(err) != cserrors.CSCodeQSubFailed {
		t.Errorf("consuming a topic of the platform = %v", err)
	}
	if err := p.ConsumeTopic(ctx, " ", "orders", 1, nil); codeOf(err) != cserrors.CSCodeQSubFailed {
		t.Errorf("consuming without a tenant = %v", err)
	}
	// The account in the secret of globex is of another tenant: its consumer
	// gets no token and no task, and says why.
	tokens, done := p.tokens.consumer(tenantOwner(globex), "orders")
	defer done()
	if _, err := tokens(ctx, ""); codeOf(err) != cserrors.CSCodeQNotConnected || !strings.Contains(err.Error(), "belongs to another tenant") {
		t.Fatalf("the token of an account of another tenant = %v", err)
	}
	tokens, done = p.tokens.consumer(tenantOwner("nobody"), "orders")
	defer done()
	if _, err := tokens(ctx, ""); codeOf(err) != cserrors.CSCodeQNotConnected || !strings.Contains(err.Error(), TenantWorkerPath) {
		t.Fatalf("the token of a tenant without an account = %v", err)
	}
}

// The consumers of an owner share its account: one sign-in serves them, and
// their token lists the commands of all of them. A consumer that ends takes
// its command out of the next token.
func TestConsumersOfAnOwnerShareItsSignIn(t *testing.T) {
	tenant := tenantOf(t, "platform")
	p := newProvider(t, tenant, nil)
	ctx := within(t, 30*time.Second)
	first, doneFirst := p.tokens.consumer(platform, "cs.invoke")
	one, err := first(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	second, doneSecond := p.tokens.consumer(platform, "cs.schedule")
	defer doneSecond()
	two, err := second(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if again, err := first(ctx, ""); err != nil || again != two || one == two {
		t.Fatalf("the consumers do not share the token that lists both commands: %v", err)
	}
	exchanged := world.identity.exchanged(tenant)
	if len(exchanged) != 2 || !slices.Equal(exchanged[0].events, []string{"cs.invoke"}) || !slices.Equal(exchanged[1].events, []string{"cs.invoke", "cs.schedule"}) {
		t.Fatalf("the token exchanges = %+v", exchanged)
	}
	if n := world.identity.signedIn(tenant); n != 1 {
		t.Fatalf("%d sign-ins, want 1", n)
	}
	doneFirst()
	p.tokens.account(platform).Replace("")
	third, doneThird := p.tokens.consumer(platform, "cs.other")
	defer doneThird()
	if _, err := third(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if last := world.identity.exchanged(tenant); len(last) != 3 || !slices.Equal(last[2].events, []string{"cs.other", "cs.schedule"}) {
		t.Fatalf("the token exchanges after a consumer ended = %+v", last)
	}
}

// Tikti allows an account a few sign-ins in a minute. A consumer that meets
// the limit leaves Tikti alone for as long as it asks, and says so.
func TestAConsumerWaitsOutTheLimitOfSignIns(t *testing.T) {
	tenant := tenantOf(t, "platform")
	p := newProvider(t, tenant, nil)
	ctx := within(t, 30*time.Second)
	world.identity.mu.Lock()
	world.identity.limited = 1
	world.identity.mu.Unlock()
	if err := p.Consumers(); err == nil {
		t.Fatal("the consumers count as signed in before they asked for a token")
	}
	tokens, done := p.tokens.consumer(platform, "cs.invoke")
	defer done()
	for range 3 {
		if _, err := tokens(ctx, ""); err == nil || !strings.Contains(err.Error(), "no more sign-ins") {
			t.Fatalf("the token under the limit = %v", err)
		}
	}
	// The readiness of the invoker says so meanwhile.
	if err := p.Consumers(); err == nil || !strings.Contains(err.Error(), "no more sign-ins") {
		t.Fatalf("the consumers under the limit = %v", err)
	}
	signed := newProvider(t, tenant+"-b", nil)
	other, doneOther := signed.tokens.consumer(platform, "cs.invoke")
	defer doneOther()
	if _, err := other(ctx, ""); err != nil || signed.Consumers() != nil {
		t.Fatalf("consumers that got their token = %v, %v", err, signed.Consumers())
	}
	world.identity.mu.Lock()
	limited := world.identity.limited
	world.identity.mu.Unlock()
	if limited != 0 || world.identity.signedIn(tenant) != 0 {
		t.Fatalf("Tikti was asked again while it limited the sign-ins")
	}
	// A process without the account, or without the key of the Tikti
	// installation, says what it lacks.
	for name, change := range map[string]setup{
		"plugins.messaging.codeq.worker.account": func(c *config.Config) { c.Plugins.Messaging.CodeQ.Worker.Account = "" },
		"plugins.authn.tikti.api_key":            func(c *config.Config) { c.Plugins.AuthN.Tikti.APIKey = "" },
	} {
		without := newProvider(t, tenant, nil, change)
		tokens, done := without.tokens.consumer(platform, "cs.invoke")
		if _, err := tokens(ctx, ""); codeOf(err) != cserrors.CSCodeQNotConnected || !strings.Contains(err.Error(), name) {
			t.Errorf("without %s: %v", name, err)
		}
		done()
	}
}

// A consumer that is stopped takes no more tasks, and the one in hand runs
// to its end and is answered: ending it half-way would count as its failure.
func TestStoppingAConsumerLetsTheTaskInHandFinish(t *testing.T) {
	tenant := tenantOf(t, "platform")
	p := newProvider(t, tenant, nil)
	producer, _ := operator(t, tenant)
	ctx := within(t, 30*time.Second)
	for range 2 {
		if err := p.PublishPlatform(ctx, "cs.slow", "acme", "T", 1); err != nil {
			t.Fatal(err)
		}
	}
	began, release := make(chan string, 2), make(chan struct{})
	stop := consuming(t, func(ctx context.Context) error {
		return p.ConsumePlatform(ctx, "cs.slow", 1, func(ctx context.Context, d messaging.Delivery) (messaging.Outcome, error) {
			began <- d.ID
			<-release
			if ctx.Err() != nil {
				t.Error("the handler was ended with its consumer")
			}
			return messaging.Outcome{}, nil
		})
	})
	id := await(t, began, "task in hand")
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("the consumer returned while its handler ran")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	await(t, stopped, "end of the consumer")
	if record, err := producer.WaitResult(ctx, id); err != nil || record.Status != codeq.StatusCompleted {
		t.Fatalf("the task in hand = %+v, %v", record, err)
	}
	select {
	case other := <-began:
		t.Fatalf("a stopped consumer took the task %s", other)
	default:
	}
}

// A schedule makes codeQ produce, at every slot, a message that the consumer
// of the schedules topic reads, and it is listed, changed and deleted as the
// installation's.
func TestSchedules(t *testing.T) {
	tenant := tenantOf(t, "platform")
	p := newProvider(t, tenant, nil)
	_, admin := operator(t, tenant)
	ctx := within(t, 60*time.Second)
	if err := p.PutSchedule(ctx, messaging.Schedule{Name: "acme-nightly", Rule: "@every 1s", Tenant: "acme", Body: map[string]any{"name": "nightly"}}); err != nil {
		t.Fatal(err)
	}
	if err := p.PutSchedule(ctx, messaging.Schedule{Name: "acme-paused", Rule: "0 3 * * *", Timezone: "Europe/Lisbon", Paused: true, Tenant: "acme"}); err != nil {
		t.Fatal(err)
	}
	// A schedule of the tenant that is not the installation's, and one that
	// an older version put with other deliveries.
	if _, err := admin.PutSchedule(ctx, "other", adminclient.ScheduleSpec{Cron: "@hourly", Command: "elsewhere"}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.PutSchedule(ctx, "acme-old", adminclient.ScheduleSpec{Cron: "@hourly", Command: "cs.schedule", MaxAttempts: 100}); err != nil {
		t.Fatal(err)
	}
	listed, err := p.ListSchedules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []messaging.Schedule{
		{Name: "acme-nightly", Rule: "@every 1s"},
		{Name: "acme-old", Rule: "@hourly", Outdated: true},
		{Name: "acme-paused", Rule: "0 3 * * *", Timezone: "Europe/Lisbon", Paused: true},
	}
	if !slices.EqualFunc(listed, want, func(a, b messaging.Schedule) bool {
		return a.Name == b.Name && a.Rule == b.Rule && a.Timezone == b.Timezone && a.Paused == b.Paused && a.Outdated == b.Outdated
	}) {
		t.Fatalf("the schedules = %+v, want %+v", listed, want)
	}
	stored, err := admin.GetSchedule(ctx, "acme-nightly")
	if err != nil || stored.Spec.MaxAttempts != platformDeliveries || stored.Spec.Command != "cs.schedule" {
		t.Fatalf("the schedule in codeQ = %+v, %v", stored, err)
	}

	ticks := make(chan messaging.Delivery, 4)
	consuming(t, func(ctx context.Context) error {
		return p.ConsumeSchedules(ctx, 1, func(_ context.Context, d messaging.Delivery) (messaging.Outcome, error) {
			ticks <- d
			return messaging.Outcome{}, nil
		})
	})
	if tick := await(t, ticks, "tick"); tick.Tenant != "acme" || tick.Type != "ScheduleTick" || string(tick.Body) != `{"name":"nightly"}` || tick.ID == "" {
		t.Fatalf("the tick = %+v", tick)
	}

	if err := p.PutSchedule(ctx, messaging.Schedule{Name: "acme-bad", Rule: "every now and then", Tenant: "acme"}); codeOf(err) != cserrors.CSValidationFailed {
		t.Fatalf("a rule that is none = %v", err)
	}
	for _, name := range []string{"acme-nightly", "acme-nightly", "acme-paused", "acme-old"} {
		if err := p.DeleteSchedule(ctx, name); err != nil {
			t.Fatalf("delete %s: %v", name, err)
		}
	}
	if listed, err := p.ListSchedules(ctx); err != nil || len(listed) != 0 {
		t.Fatalf("after the deletes: %+v, %v", listed, err)
	}
}

// Ping takes a codeQ that answers and accepts the installation's credential.
// The failures that are a matter of setup say what to look at.
func TestPingAndTheRefusalsOfSetup(t *testing.T) {
	tenant := tenantOf(t, "platform")
	ctx := within(t, 30*time.Second)
	if err := newProvider(t, tenant, nil).Ping(ctx); err != nil {
		t.Fatal(err)
	}
	// The key lacks the scope of the schedules.
	unscoped := newProvider(t, tenant, nil, func(c *config.Config) { c.Plugins.Messaging.CodeQ.Credential = "tk_" + tenant })
	if err := unscoped.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if err := unscoped.PutSchedule(ctx, messaging.Schedule{Name: "s", Rule: "@hourly"}); codeOf(err) != cserrors.CSCodeQUnavailable || !strings.Contains(err.Error(), "codeq:schedules:manage") {
		t.Fatalf("a schedule without the scope = %v", err)
	}
	// Tikti refuses the key.
	refused := newProvider(t, tenant, nil, func(c *config.Config) { c.Plugins.Messaging.CodeQ.Credential = "no-key" })
	if err := refused.Ping(ctx); codeOf(err) != cserrors.CSCodeQNotConnected {
		t.Fatalf("with a key Tikti refuses = %v", err)
	}
	// Nothing answers at the address.
	nowhere := newProvider(t, tenant, nil, func(c *config.Config) { c.Plugins.Messaging.CodeQ.BaseURL = "http://127.0.0.1:1" }, overHTTP)
	if err := nowhere.Ping(ctx); codeOf(err) != cserrors.CSCodeQUnavailable {
		t.Fatalf("without codeQ = %v", err)
	}
	quick, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if err := nowhere.PublishPlatform(quick, "cs.audit", "acme", "T", 1); codeOf(err) != cserrors.CSCodeQUnavailable {
		t.Fatalf("publishing without codeQ = %v", err)
	}
	// What codeQ refuses for what it is, it says in its words.
	p := newProvider(t, tenant, nil)
	if err := p.PublishPlatform(ctx, "no topic/at all", "acme", "T", 1); codeOf(err) != cserrors.CSCodeQPublishFailed || !strings.Contains(err.Error(), "codeQ refused it") {
		t.Fatalf("a topic codeQ has no name for = %v", err)
	}
	if err := p.PublishInvocation(ctx, domain.InvocationRequest{}); codeOf(err) != cserrors.CSCodeQPublishFailed {
		t.Fatalf("an invocation without a request ID = %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Ping(ctx); codeOf(err) != cserrors.CSCodeQUnavailable {
		t.Fatalf("a closed provider = %v", err)
	}
}

// What is known about work that failed for good is kept under a name, on the
// topic the retry policy names or on the installation's, and nowhere when
// there is neither.
func TestDeadLettersAreNamedAndPlaced(t *testing.T) {
	tenant := tenantOf(t, "platform")
	p := newProvider(t, tenant, nil)
	_, admin := operator(t, tenant)
	ctx := within(t, 30*time.Second)
	// The letter of an invocation is published once, however often.
	for name, topic := range map[string]string{"dlq_req_1": "", "dlq_req_2": "acme.dlq"} {
		for range 2 {
			if err := p.PublishDLQInvoke(ctx, "acme", topic, name, map[string]any{"schema": "x"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for topic, want := range map[string]int{"cs.dlq.invoke": 1, "acme.dlq": 1} {
		stats, err := admin.QueueStats(ctx, topic)
		if err != nil || stats.Ready != int64(want) {
			t.Fatalf("the queue %s = %+v, %v; want %d waiting", topic, stats, err, want)
		}
	}
	none := newProvider(t, tenant, nil, func(c *config.Config) { c.Plugins.Messaging.CodeQ.Topics.DLQInvoke = "" })
	if err := none.PublishDLQInvoke(ctx, "acme", "", "dlq_req_3", 1); err != nil {
		t.Fatal(err)
	}
}

// staticSecrets is a secrets provider without secrets.
type staticSecrets struct{}

func (staticSecrets) Get(context.Context, string, secrets.SecretRef) (string, error) {
	return "", cserrors.New(cserrors.CSSecretNotFound, "no such secret")
}
func (staticSecrets) Close() error { return nil }
