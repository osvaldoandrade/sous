package invoker

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/bundle"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	"github.com/osvaldoandrade/sous/internal/hostservices"
	secretsmemory "github.com/osvaldoandrade/sous/internal/plugins/secrets/memory"
	"github.com/osvaldoandrade/sous/internal/runtime"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

func buildInvokerBundle(t *testing.T) ([]byte, string) {
	t.Helper()
	return buildInvokerBundleWithScript(t, `export default function(){ return { statusCode: 200, body: "ok" } }`)
}

func defaultInvokerManifest() domain.Manifest {
	return domain.Manifest{
		Schema:  "cs.function.script.v1",
		Runtime: "cs-js",
		Entry:   "function.js",
		Handler: "default",
		Limits: domain.ManifestLimits{
			TimeoutMS:      300,
			MemoryMB:       64,
			MaxConcurrency: 1,
		},
		Capabilities: domain.ManifestCapabilities{
			KV:    domain.ManifestKVCaps{Prefixes: []string{"ctr:"}, Ops: []string{"get", "set", "del"}},
			CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
			HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"example.com"}, TimeoutMS: 100},
		},
	}
}

func buildInvokerBundleWithManifest(t *testing.T, manifest domain.Manifest, script string) ([]byte, string) {
	t.Helper()
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	b, sha, _, err := bundle.BuildCanonical(map[string][]byte{
		"function.js":   []byte(script),
		"manifest.json": rawManifest,
	})
	if err != nil {
		t.Fatalf("build bundle: %v", err)
	}
	return b, sha
}

func buildInvokerBundleWithScript(t *testing.T, script string) ([]byte, string) {
	t.Helper()
	return buildInvokerBundleWithManifest(t, defaultInvokerManifest(), script)
}

func newTestInvoker(store *testutil.FakePersistence, broker *testutil.FakeMessaging) *invoker {
	cfg := config.Config{}
	cfg.CSControl.Limits.ActTTLSeconds = 60
	i := &invoker{
		cfg:             cfg,
		store:           store,
		broker:          broker,
		secretsProvider: secretsmemory.New(nil),
		gate:            invocation.NewGate(8, nil),
		clock:           time.Now,
		bundles:         newBundleCache(0, 0),
		retryMetrics:    &retryMetrics{},
	}
	i.runner = runtime.NewRunner(hostservices.NewKV(store), hostservices.NewPublisher(broker, config.Config{}), 256*1024, 64*1024, 1024*1024)
	return i
}
