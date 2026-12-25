package signing

import (
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// manifestOfGolden is the manifest whose capabilities are those of
// goldenConfig, with the Cadence domains given.
func manifestOfGolden(domains []string) domain.Manifest {
	m := domain.Manifest{Capabilities: domain.ManifestCapabilities{
		KV:    domain.ManifestKVCaps{Prefixes: []string{"ctr:"}, Ops: []string{"get", "set"}},
		CodeQ: domain.ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
		HTTP:  domain.ManifestHTTPCaps{AllowHosts: []string{"api.example.com"}, TimeoutMS: 2500},
	}}
	if domains != nil {
		m.Capabilities.Cadence = &domain.ManifestCadenceCaps{Domains: domains}
	}
	return m
}

// The Cadence domains of a manifest are part of the configuration a
// signature covers, as capabilities.cadence in its place, so that a version
// signed for some domains does not verify with others. A manifest that lists
// none signs the form a configuration had before functions could reach
// Cadence: the signatures made then still verify.
func TestConfigDigestCoversTheCadenceDomains(t *testing.T) {
	base := goldenConfig()
	base.Capabilities = nil
	golden := mustDigest(t, goldenConfig())
	for _, domains := range [][]string{nil, {}} {
		if got := mustDigest(t, base.WithManifestDefaults(manifestOfGolden(domains))); got != golden {
			t.Errorf("a manifest with the domains %v changes the digest of the golden configuration", domains)
		}
	}

	cfg := base.WithManifestDefaults(manifestOfGolden([]string{"orders", "billing"}))
	canonical, err := CanonicalConfigJSON(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const wantJSON = `{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":["cs:function:invoke:http"],"invoke_schedule_roles":[]},` +
		`"capabilities":{"cadence":{"domains":["orders","billing"]},"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["api.example.com"],"timeout_ms":2500},"kv":{"ops":["get","set"],"prefixes":["ctr:"]}},` +
		`"env":{"GREETING":"olá <world>","MODE":"prod"},"max_concurrency":4,"memory_mb":128,"secrets":["DB_URL=vault/payments#url"],"timeout_ms":5000}`
	if string(canonical) != wantJSON {
		t.Fatalf("canonical form\n got %s\nwant %s", canonical, wantJSON)
	}
	const wantDigest = "444235bab0374459bd7b9138897ac5c4fece109d1f34b59cb4d01c2a15d58992"
	digest := mustDigest(t, cfg)
	if got := hex.EncodeToString(digest[:]); got != wantDigest {
		t.Fatalf("digest %s, want %s", got, wantDigest)
	}
	// The configuration the invoker reads back from storage has the digest
	// of the one that was published.
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var stored domain.VersionConfig
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatal(err)
	}
	if mustDigest(t, stored) != digest {
		t.Fatal("the stored configuration has another digest")
	}
	for name, domains := range map[string][]string{"another domain": {"orders", "shipping"}, "another order": {"billing", "orders"}, "one domain less": {"orders"}} {
		if mustDigest(t, base.WithManifestDefaults(manifestOfGolden(domains))) == digest {
			t.Errorf("%s: the digest does not change", name)
		}
	}
}
