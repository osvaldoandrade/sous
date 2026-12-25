package invoker

import (
	"testing"

	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/invoke"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/roles"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// The invoker gives its runtimes one memo of the bundles they read, as it
// gives them one cache of the code they compile: one that keeps bundles open
// when its bundle cache keeps bundles, which alone come to every invocation
// in the same bytes, and one that keeps none when the cache is off.
func TestTheInvokerGivesItsRuntimesOneMemoOfTheirBundles(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		bundlesMax, bytesMax int
		// kept is how many bundles stay open, hits how often two invocations
		// found the bundle open, and reads how often the runtimes read it.
		kept        int
		hits, reads uint64
	}{
		// The cs-js runner reads the manifest and the cs-wasm one the module.
		{"with a bundle cache", 16, 1 << 20, 1, 3, 2},
		{"with a cache of no bundles", 0, 1 << 20, 0, 0, 4},
		{"with a cache of no bytes", 16, 0, 0, 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Config{}
			cfg.CSInvokerPool.Cache.BundlesMax, cfg.CSInvokerPool.Cache.BytesMax = tc.bundlesMax, tc.bytesMax
			cfg.Plugins.Messaging.CodeQ.Credential = "key"
			cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
			installation, err := invoke.NewInstallation(cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			var wirings []runtime.Wiring
			e, err := New(roles.Deps{
				Config: cfg, Store: &testutil.FakePersistence{}, Broker: &testutil.FakeMessaging{}, Secrets: secretsmemory.New(nil), Installation: installation,
				Runtimes: func(w runtime.Wiring) *runtime.Registry {
					wirings = append(wirings, w)
					return testRuntimes(w)
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			if len(wirings) != 1 || wirings[0].Bundles == nil {
				t.Fatalf("the invoker assembled its runtimes %d times, without a memo of their bundles", len(wirings))
			}
			// A function that runs inside the invoker is read into that
			// memo, by the cs-js runner and by the runtime it goes to.
			raw := wasmFunction(t)
			for i := range 2 {
				if out := e.safeExecute(t.Context(), raw, isolationRequest("t_aaaaaa")); out.Status != "success" {
					t.Fatalf("run %d of a cs-wasm function in the invoker = %s (%+v)", i, out.Status, out.Error)
				}
			}
			if stats := wirings[0].Bundles.Stats(); stats.Bundles != tc.kept || stats.Hits != tc.hits || stats.Reads != tc.reads {
				t.Fatalf("after two invocations the open bundles of the invoker are %+v, want %d kept, found open %d times and read %d times", stats, tc.kept, tc.hits, tc.reads)
			}
		})
	}
}

// Inside the invoker, the invocations of a version run on the bytes its
// bundle cache keeps, the same every time, which the invoker never changes:
// the runtime reads them once. A bundle the cache does not keep is read from
// the store for every invocation, in bytes of its own, and the runtime reads
// each of those as it always did.
func TestInsideTheInvokerABundleIsReadOnceWhileTheCacheKeepsIt(t *testing.T) {
	for _, tc := range []struct {
		name       string
		bundlesMax int
		// reads are how often the store and the runtime read the bundle for
		// three invocations.
		reads uint64
	}{
		{"a cache that keeps the bundle", 16, 1},
		{"a cache that keeps nothing", 0, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBench(t, func(cfg *config.Config) { cfg.CSInvokerPool.Cache.BundlesMax = tc.bundlesMax })
			opened := runtime.NewOpenBundles(runtime.DefaultOpenBundles, runtime.DefaultOpenBundleBytes)
			wiring := runtime.Wiring{Bundles: opened}
			b.exec.runner = runtime.New(wiring, testRuntimes(wiring))
			b.publish("hello", answering("hi"), 4, 1000)
			for i := range 3 {
				if body, err := b.answer("hello"); err != nil || body != "hi" {
					t.Fatalf("invocation %d answered %q, %v", i, body, err)
				}
			}
			if got := uint64(b.store.bundleReads.Load()); got != tc.reads {
				t.Fatalf("the store read the bundle %d times, want %d", got, tc.reads)
			}
			stats := opened.Stats()
			if stats.Opens != tc.reads || stats.Reads != tc.reads || stats.Digests != tc.reads || stats.Hits != 3-tc.reads {
				t.Fatalf("after three invocations the open bundles are %+v, want %d read", stats, tc.reads)
			}
			// What the cache keeps is still what its digest names.
			target, err := b.exec.resolver().Version(t.Context(), testTenant, "default", waiting("hello", 0).Ref)
			if err != nil {
				t.Fatal(err)
			}
			if kept, ok := b.exec.bundles.Get(target.Version.SHA256); ok != (tc.bundlesMax > 0) || (ok && !bundle.VerifySHA256(kept, target.Version.SHA256)) {
				t.Fatalf("the cache keeps the bundle: %t, and it has the digest of its version: %t", ok, ok && bundle.VerifySHA256(kept, target.Version.SHA256))
			}
		})
	}
}
