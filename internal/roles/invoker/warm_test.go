package invoker

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/cache"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/signing"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// warmCall is a synchronous call as one cs-server process makes it: its
// gateway resolves the alias prod of acme/shop/pay, and its invoker runs the
// version, which is signed, for a tenant with an egress policy of its own.
// The store counts every call made to it, and each takes roundTrip.
type warmCall struct {
	calls    *invocation.Calls
	store    *testutil.CountingPersistence
	executor *Executor
}

func newWarmCall(tb testing.TB, roundTrip time.Duration) *warmCall {
	tb.Helper()
	return newWarmCallOf(tb, roundTrip, `export default function(){ return { statusCode: 200, body: "ok" } }`, domain.VersionConfig{})
}

// newWarmCallOf is newWarmCall of a function of another source, whose
// version's configuration has the logs of cfg.
func newWarmCallOf(tb testing.TB, roundTrip time.Duration, source string, given domain.VersionConfig) *warmCall {
	tb.Helper()
	const tenant, namespace, function = "acme", "shop", "pay"
	manifest, err := json.Marshal(defaultInvokerManifest())
	if err != nil {
		tb.Fatal(err)
	}
	raw, sha, _, err := bundle.BuildCanonical(map[string][]byte{
		"function.js":   []byte(source),
		"manifest.json": manifest,
	})
	if err != nil {
		tb.Fatal(err)
	}
	created := time.Now().Add(-time.Hour).UnixMilli()
	pair := signing.Generate()
	key := domain.SigningKey{KID: "kid_warm", Algorithm: signing.Algorithm, PublicKey: pair.Public, CreatedAtMS: created}
	cfg := domain.VersionConfig{TimeoutMS: 1000, MaxConcurrency: 8, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}}, Logs: given.Logs}
	payload, err := signing.VersionPayload(key.KID, sha, tenant, namespace, function, cfg)
	if err != nil {
		tb.Fatal(err)
	}
	version := domain.Version{
		Version: 1, SHA256: sha, Config: cfg, PublishedAtMS: created + 1,
		Signature: &domain.BundleSignature{KID: key.KID, Algorithm: signing.Algorithm, Sig: signing.Sign(payload, pair.Private), SignedAt: created + 1},
	}
	pause := func() {
		if roundTrip > 0 {
			time.Sleep(roundTrip)
		}
	}
	fake := &testutil.FakePersistence{
		GetFunctionFn: func(_ context.Context, t, ns, fn string) (domain.Function, error) {
			pause()
			return domain.Function{Tenant: t, Namespace: ns, Name: fn, Runtime: "cs-js", CreatedAtMS: created}, nil
		},
		ResolveVersionFn: func(_ context.Context, _, _, _, _ string, number int64) (int64, error) {
			pause()
			return max(number, 1), nil
		},
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			pause()
			return version, nil
		},
		GetBundleFn: func(context.Context, string, string, string, string) ([]byte, error) {
			pause()
			return raw, nil
		},
		GetSigningKeyByKIDFn: func(context.Context, string, string) (domain.SigningKey, error) {
			pause()
			return key, nil
		},
		IsActivationTerminalFn: func(context.Context, string, string) (bool, domain.Activation, error) {
			pause()
			return false, domain.Activation{}, nil
		},
		GetEgressPolicyFn: func(context.Context, string) (domain.EgressPolicy, error) {
			pause()
			return domain.EgressPolicy{AllowedHosts: []string{"example.com"}, DefaultDeny: true}, nil
		},
		RecordActivationFn: func(context.Context, domain.Activation, []string, time.Duration) error {
			pause()
			return nil
		},
	}
	store := testutil.NewCountingPersistence(fake)
	// The caches and the read budget of a process, as cs-server builds them
	// from a configuration that does not change their defaults.
	settings := config.Config{}.InvocationReading()
	caches := cache.NewInvocations(settings.CacheEntries, settings.CacheTTL, nil)
	reading := invocation.Reading{Caches: caches.Caches(), Budget: invocation.ReadBudget{Attempt: settings.Attempt, Attempts: settings.Attempts}}
	process := caches.Store(store)
	e := newTestInvoker(fake, &testutil.FakeMessaging{})
	e.store = process
	e.bundles = newBundleCache(4, 1<<20)
	e.reading = reading
	e.egressPolicies = caches.EgressPolicies()
	calls := invocation.NewCalls(process, e, &testutil.FakeMessaging{}, uuid.NewString, invocation.WithReading(reading))
	return &warmCall{calls: calls, store: store, executor: e}
}

// call makes the call once.
func (w *warmCall) call(ctx context.Context) error {
	target, err := w.calls.Resolve(ctx, "acme", "shop", invocation.RefOf("pay", "prod"))
	if err != nil {
		return err
	}
	req := w.calls.Request(invocation.Call{
		Target: target, Principal: domain.Principal{Sub: "ana", Roles: []string{"payer"}},
		Trigger: domain.Trigger{Type: "http", Source: map[string]any{}}, Deadline: target.Deadline(time.Now()),
	})
	result, err := w.calls.Run(ctx, target, req)
	if err != nil {
		return err
	}
	if result.Status != "success" {
		return fmt.Errorf("the call answered %+v", result)
	}
	return nil
}

// warmBudget is what a warm synchronous call may ask of the storage, by
// method: the one write that records its activation.
var warmBudget = map[string]int{"RecordActivation": 1}

// A synchronous call to a function that was called a moment ago goes to the
// storage no more often than warmBudget allows.
func TestAWarmSynchronousCallStaysWithinItsStorageBudget(t *testing.T) {
	w := newWarmCall(t, 0)
	if err := w.call(t.Context()); err != nil {
		t.Fatal(err)
	}
	w.store.Reset()
	if err := w.call(t.Context()); err != nil {
		t.Fatal(err)
	}
	calls := w.store.Calls()
	for method, n := range calls {
		if n > warmBudget[method] {
			t.Errorf("a warm call went to the storage %v; the budget is %v", calls, warmBudget)
			break
		}
	}
}

// BenchmarkWarmSynchronousCall measures a warm synchronous call, with a store
// that answers at once and with one whose every call takes a millisecond,
// and reports how often a call goes to the storage.
func BenchmarkWarmSynchronousCall(b *testing.B) {
	for _, roundTrip := range []time.Duration{0, time.Millisecond} {
		b.Run("roundtrip="+roundTrip.String(), func(b *testing.B) {
			w := newWarmCall(b, roundTrip)
			ctx := context.Background()
			if err := w.call(ctx); err != nil {
				b.Fatal(err)
			}
			w.store.Reset()
			b.ReportAllocs()
			n := 0
			for b.Loop() {
				if err := w.call(ctx); err != nil {
					b.Fatal(err)
				}
				n++
			}
			total := 0
			for _, calls := range w.store.Calls() {
				total += calls
			}
			b.ReportMetric(float64(total)/float64(n), "storecalls/op")
		})
	}
}
