package invoker

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// roundTrips is an executor on a fake store whose calls are counted. The
// function pay of acme/shop is version 1 behind the alias prod.
func roundTrips(t *testing.T) (*Executor, *testutil.CountingPersistence) {
	t.Helper()
	raw, sha := buildInvokerBundle(t)
	fake := &testutil.FakePersistence{
		ResolveVersionFn: func(_ context.Context, _, _, _, _ string, version int64) (int64, error) {
			return max(version, 1), nil
		},
		GetVersionFn: func(context.Context, string, string, string, int64) (domain.Version, error) {
			return domain.Version{Version: 1, SHA256: sha, Config: domain.VersionConfig{
				TimeoutMS: 1000, MaxConcurrency: 1, Authz: domain.VersionAuthz{InvokeHTTPRoles: []string{"payer"}},
			}}, nil
		},
		GetBundleFn: func(context.Context, string, string, string, string) ([]byte, error) { return raw, nil },
	}
	store := testutil.NewCountingPersistence(fake)
	e := newTestInvoker(fake, &testutil.FakeMessaging{})
	e.store = store
	e.bundles = newBundleCache(4, 1<<20)
	return e, store
}

// An invocation whose caller waits, as the gateway asks for it of an invoker
// in its process: the gateway resolves the alias and reads the version; the
// invoker checks that the function is live, reads the tenant's egress
// policy, and records the outcome in one write. The version the gateway read
// travels with the request and is not read again, the bundle is read at the
// first call only, and the activation, which the gateway made for the call,
// is not looked for.
func TestTheStorageRoundTripsOfASynchronousInvocation(t *testing.T) {
	e, store := roundTrips(t)
	calls := invocation.NewCalls(store, e, &testutil.FakeMessaging{}, uuid.NewString)
	invokeOnce := func() map[string]int {
		t.Helper()
		store.Reset()
		target, err := calls.Resolve(t.Context(), "acme", "shop", invocation.RefOf("pay", "prod"))
		if err != nil {
			t.Fatal(err)
		}
		req := calls.Request(invocation.Call{
			Target: target, Principal: domain.Principal{Sub: "ana", Roles: []string{"payer"}},
			Trigger: domain.Trigger{Type: "http", Source: map[string]any{}}, Deadline: target.Deadline(time.Now()),
		})
		result, err := calls.Run(t.Context(), target, req)
		if err != nil || result.Status != "success" {
			t.Fatalf("Run = %+v, %v", result, err)
		}
		return store.Calls()
	}
	warm := map[string]int{
		"ResolveVersion": 1, "GetVersion": 1,
		"GetFunction": 1, "GetEgressPolicy": 1, "RecordActivation": 1,
	}
	cold := maps.Clone(warm)
	cold["GetBundle"] = 1
	if got := invokeOnce(); !maps.Equal(got, cold) {
		t.Fatalf("the first call went to the storage %v, want %v", got, cold)
	}
	if got := invokeOnce(); !maps.Equal(got, warm) {
		t.Fatalf("a later call went to the storage %v, want %v", got, warm)
	}
}

// An invocation that names its version and arrives without it, as one from
// another process does, reads the version once: the alias is not read.
func TestTheStorageRoundTripsOfAnInvocationFromAnotherProcess(t *testing.T) {
	e, store := roundTrips(t)
	req := waiting("pay", time.Second)
	req.Tenant, req.Namespace, req.Ref = "acme", "shop", domain.Ref{Function: "pay", Alias: "prod", Version: 1}
	if _, err := e.Invoke(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	want := map[string]int{
		"IsActivationTerminal": 1, "GetFunction": 1, "ResolveVersion": 1, "GetVersion": 1,
		"GetBundle": 1, "GetEgressPolicy": 1, "RecordActivation": 1,
	}
	if got := store.Calls(); !maps.Equal(got, want) {
		t.Fatalf("the invocation went to the storage %v, want %v", got, want)
	}
}

// An activation that may be on record already is looked for before the
// function runs: one that a caller named by an Idempotency-Key or that came
// from another process, a Cadence activity, and work from a queue, even if
// its request said that its activation is new.
func TestAnActivationThatMayBeOnRecordIsLookedFor(t *testing.T) {
	cadence := waiting("pay", time.Second)
	cadence.Trigger = domain.Trigger{Type: "cadence", Source: map[string]any{}}
	marked := queued("pay")
	marked.NewActivation = true
	for name, req := range map[string]domain.InvocationRequest{
		"a call that waits with its activation": waiting("pay", time.Second),
		"a Cadence activity":                    cadence,
		"work from a queue":                     queued("pay"),
		"work from a queue marked new":          marked,
	} {
		t.Run(name, func(t *testing.T) {
			e, store := roundTrips(t)
			req.Tenant, req.Namespace = "acme", "shop"
			if _, err := e.Invoke(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			if n := store.Calls()["IsActivationTerminal"]; n != 1 {
				t.Fatalf("the activation was looked for %d times, want 1", n)
			}
		})
	}
}
