package invoker

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/cache"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/messaging"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/signing"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// RevokeSigningKey revokes a key with the storage the bench counts the calls
// of, which can.
func (s *countingStore) RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error) {
	return s.Provider.(interface {
		RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error)
	}).RevokeSigningKey(ctx, tenant, kid, atMS)
}

// manualClock is a time that tests move by hand.
type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// cacheTTL is how long the caches of a bench trust what can change.
const cacheTTL = time.Second

// cached gives the bench's executor the caches of a process, as cs-server
// builds them, on the bench's clock, and returns the storage that the
// process changes through. A change made through b.store instead is one that
// another process made.
func (b *bench) cached() (persistence.Provider, *manualClock) {
	clock := &manualClock{now: time.Now()}
	caches := cache.NewInvocations(64, cacheTTL, clock.Now)
	store := caches.Store(b.store)
	b.exec.store = store
	b.exec.reading = invocation.Reading{Caches: caches.Caches()}
	b.exec.egressPolicies = caches.EgressPolicies()
	return store, clock
}

// answer invokes a function of the bench for a caller that waits, and
// returns its answer.
func (b *bench) answer(function string) (string, error) {
	b.t.Helper()
	result, err := b.exec.Invoke(context.Background(), waiting(function, 5*time.Second))
	if err != nil {
		return "", err
	}
	if result.Result == nil {
		return "", cserrors.New(cserrors.CSRuntimeException, result.Status)
	}
	return result.Result.Body, nil
}

func answering(body string) string {
	return `export default function(){ return { statusCode: 200, body: "` + body + `" } }`
}

// A function deleted through this process runs nowhere from the moment the
// delete was answered, whatever the caches held of it a moment before.
func TestADeletedFunctionRunsNowhereWithCaches(t *testing.T) {
	ctx := context.Background()
	b := newBench(t, nil)
	store, _ := b.cached()
	b.publish("gone", counting("ctr:gone", 0), 1, 5000)
	tick := b.schedule("nightly", "gone", func(rec *domain.Schedule) { rec.OverlapPolicy = "parallel" })
	if _, err := b.answer("gone"); err != nil {
		t.Fatal(err)
	}
	if outcome := b.tick(tick("tick-0", 1)); outcome.Failed {
		t.Fatalf("a tick of the live function: %+v", outcome)
	}
	if err := store.SoftDeleteFunction(ctx, testTenant, "default", "gone", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.answer("gone"); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("a caller that waits: %v, want %s", err, cserrors.CSNotFound)
	}
	for name, handle := range map[string]func() (messaging.Outcome, error){
		"the queue": func() (messaging.Outcome, error) {
			return b.exec.handleQueued(ctx, messaging.Delivery{Number: 1}, queued("gone"))
		},
		"a schedule": func() (messaging.Outcome, error) { return b.exec.handleScheduleTick(ctx, tick("tick-1", 1)) },
		"a subscription": func() (messaging.Outcome, error) {
			binding := domain.Subscription{
				Tenant: testTenant, Namespace: "default", Name: "orders", Topic: "orders",
				Ref: domain.Ref{Function: "gone", Alias: "prod"},
			}
			return b.exec.subscriptionHandler(binding)(ctx, message("task-1", `{}`, 1))
		},
	} {
		outcome, err := handle()
		if err != nil || !outcome.Failed || outcome.RetryAfter != 0 {
			t.Fatalf("%s: outcome = %+v, %v; want it failed for good", name, outcome, err)
		}
	}
	if n := b.runs("ctr:gone"); n != 2 {
		t.Fatalf("the function ran %d times, want the 2 runs before its delete", n)
	}
}

// An alias moved through this process is followed at once; one moved by
// another process, once the caches no longer trust where it pointed.
func TestAnAliasMovedIsFollowed(t *testing.T) {
	ctx := context.Background()
	b := newBench(t, nil)
	store, clock := b.cached()
	b.publish("pay", answering("v1"), 1, 5000)
	b.publishVersion("pay", 2, answering("v2"))
	b.publishVersion("pay", 3, answering("v3"))
	if body, err := b.answer("pay"); err != nil || body != "v1" {
		t.Fatalf("before the alias moved: %q, %v", body, err)
	}
	if err := store.SetAlias(ctx, testTenant, "default", "pay", domain.Incarnation{}, "prod", 2); err != nil {
		t.Fatal(err)
	}
	if body, err := b.answer("pay"); err != nil || body != "v2" {
		t.Fatalf("once this process moved the alias: %q, %v", body, err)
	}
	if err := b.store.SetAlias(ctx, testTenant, "default", "pay", domain.Incarnation{}, "prod", 3); err != nil {
		t.Fatal(err)
	}
	if body, err := b.answer("pay"); err != nil || body != "v2" {
		t.Fatalf("within the TTL of a move by another process: %q, %v", body, err)
	}
	clock.advance(cacheTTL)
	if body, err := b.answer("pay"); err != nil || body != "v3" {
		t.Fatalf("after the TTL of a move by another process: %q, %v", body, err)
	}
}

// A function deleted by another process runs here for no longer than the
// TTL of the caches.
func TestAFunctionDeletedElsewhereStopsWithinTheTTL(t *testing.T) {
	b := newBench(t, nil)
	_, clock := b.cached()
	b.publish("gone", answering("ok"), 1, 5000)
	if _, err := b.answer("gone"); err != nil {
		t.Fatal(err)
	}
	if err := b.store.SoftDeleteFunction(context.Background(), testTenant, "default", "gone", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	clock.advance(cacheTTL - time.Millisecond)
	if _, err := b.answer("gone"); err != nil {
		t.Fatalf("within the TTL: %v", err)
	}
	clock.advance(time.Millisecond)
	if _, err := b.answer("gone"); codeOf(err) != cserrors.CSNotFound {
		t.Fatalf("after the TTL: %v, want %s", err, cserrors.CSNotFound)
	}
}

// The egress policy of a tenant is read once and kept; one put through this
// process applies at once, one put by another process within the TTL.
func TestTheEgressPolicyOfATenantIsKept(t *testing.T) {
	ctx := context.Background()
	b := newBench(t, nil)
	store, clock := b.cached()
	allow := func(host string) domain.EgressPolicy {
		return domain.EgressPolicy{AllowedHosts: []string{host}, DefaultDeny: true}
	}
	applied := func() string {
		t.Helper()
		policy := b.exec.loadEgressPolicy(ctx, testTenant)
		if policy == nil || len(policy.AllowedHosts) != 1 {
			t.Fatalf("the policy applied is %+v", policy)
		}
		return policy.AllowedHosts[0]
	}
	if err := store.PutEgressPolicy(ctx, testTenant, allow("a.example.com")); err != nil {
		t.Fatal(err)
	}
	if host := applied(); host != "a.example.com" {
		t.Fatalf("applied %s", host)
	}
	if err := store.PutEgressPolicy(ctx, testTenant, allow("b.example.com")); err != nil {
		t.Fatal(err)
	}
	if host := applied(); host != "b.example.com" {
		t.Fatalf("once this process put another policy, applied %s", host)
	}
	if err := b.store.PutEgressPolicy(ctx, testTenant, allow("c.example.com")); err != nil {
		t.Fatal(err)
	}
	if host := applied(); host != "b.example.com" {
		t.Fatalf("within the TTL of a policy put by another process, applied %s", host)
	}
	clock.advance(cacheTTL)
	if host := applied(); host != "c.example.com" {
		t.Fatalf("after the TTL of a policy put by another process, applied %s", host)
	}
}

// A signature that verified is not verified again while the caches trust
// it. A key revoked through this process stops verifying at once; one
// revoked by another process, within the TTL.
func TestARevokedKeyStopsVerifying(t *testing.T) {
	for name, revokedHere := range map[string]bool{"here": true, "elsewhere": false} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t, nil)
			store, clock := b.cached()
			b.publishSigned("pay", answering("signed"))
			for range 2 {
				if body, err := b.answer("pay"); err != nil || body != "signed" {
					t.Fatalf("a signed version: %q, %v", body, err)
				}
			}
			revoker := b.store.Provider.(interface {
				RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error)
			})
			if revokedHere {
				revoker = store.(interface {
					RevokeSigningKey(ctx context.Context, tenant, kid string, atMS int64) (domain.SigningKey, error)
				})
			}
			if _, err := revoker.RevokeSigningKey(t.Context(), testTenant, "kid_bench", time.Now().UnixMilli()); err != nil {
				t.Fatal(err)
			}
			if !revokedHere {
				if _, err := b.answer("pay"); err != nil {
					t.Fatalf("within the TTL of a revocation elsewhere: %v", err)
				}
				clock.advance(cacheTTL)
			}
			if _, err := b.answer("pay"); codeOf(err) != cserrors.CSSignatureInvalid {
				t.Fatalf("once the key was revoked: %v, want %s", err, cserrors.CSSignatureInvalid)
			}
		})
	}
}

// publishVersion stores another version of a function, behind no alias.
func (b *bench) publishVersion(name string, version int64, script string) {
	b.t.Helper()
	raw, sha := buildInvokerBundleWithManifest(b.t, defaultInvokerManifest(), script)
	err := b.store.PublishVersion(context.Background(), persistence.Publication{
		Tenant: testTenant, Namespace: "default", Function: name, DraftID: "d-" + name + "-" + sha[:8], Bundle: raw,
		Version: domain.Version{Version: version, SHA256: sha, Config: domain.VersionConfig{TimeoutMS: 5000, MaxConcurrency: 1}},
	})
	if err != nil {
		b.t.Fatal(err)
	}
}

// publishSigned stores a function as version 1 behind the alias "prod",
// signed with the key kid_bench of the tenant.
func (b *bench) publishSigned(name, script string) {
	b.t.Helper()
	ctx := context.Background()
	pair := signing.Generate()
	key := domain.SigningKey{KID: "kid_bench", Algorithm: signing.Algorithm, PublicKey: pair.Public, CreatedAtMS: time.Now().UnixMilli()}
	if err := b.store.PutSigningKey(ctx, testTenant, key); err != nil {
		b.t.Fatal(err)
	}
	raw, sha := buildInvokerBundleWithManifest(b.t, defaultInvokerManifest(), script)
	cfg := domain.VersionConfig{TimeoutMS: 5000, MaxConcurrency: 1}
	payload, err := signing.VersionPayload(key.KID, sha, testTenant, "default", name, cfg)
	if err != nil {
		b.t.Fatal(err)
	}
	b.createFunction(testTenant, name)
	err = b.store.PublishVersion(ctx, persistence.Publication{
		Tenant: testTenant, Namespace: "default", Function: name, DraftID: "d-" + name, Alias: "prod", Bundle: raw,
		Version: domain.Version{Version: 1, SHA256: sha, Config: cfg, Signature: &domain.BundleSignature{
			KID: key.KID, Algorithm: signing.Algorithm, Sig: signing.Sign(payload, pair.Private),
		}},
	})
	if err != nil {
		b.t.Fatal(err)
	}
}

// The reads of an invocation keep to the budget of the process: a storage
// that stalls fails a caller that waits within it, and an egress policy that
// cannot be read in time denies all egress.
func TestTheReadsOfAnInvocationKeepToTheirBudget(t *testing.T) {
	stall := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	store := &testutil.FakePersistence{
		IsActivationTerminalFn: func(ctx context.Context, _, _ string) (bool, domain.Activation, error) {
			return false, domain.Activation{}, stall(ctx)
		},
		GetEgressPolicyFn: func(ctx context.Context, _ string) (domain.EgressPolicy, error) {
			return domain.EgressPolicy{}, stall(ctx)
		},
	}
	e := newTestInvoker(store, &testutil.FakeMessaging{})
	e.reading = invocation.Reading{Budget: invocation.ReadBudget{Attempt: 20 * time.Millisecond, Attempts: 2}}
	started := time.Now()
	if _, err := e.Invoke(context.Background(), waiting("pay", 5*time.Second)); codeOf(err) != cserrors.CSStorageUnavailable || time.Since(started) > time.Second {
		t.Fatalf("an invocation whose activation cannot be looked for: %v after %v", err, time.Since(started))
	}
	started = time.Now()
	if policy := e.loadEgressPolicy(context.Background(), testTenant); policy == nil || !policy.DefaultDeny || len(policy.AllowedHosts) != 0 || time.Since(started) > time.Second {
		t.Fatalf("an egress policy that cannot be read: %+v after %v", policy, time.Since(started))
	}
}
