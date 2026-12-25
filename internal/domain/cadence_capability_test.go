package domain

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// capabilities.cadence is optional; when present it lists at most 64
// domains, none of them blank.
func TestManifestValidatesTheCadenceDomains(t *testing.T) {
	base := `{"schema":"cs.function.script.v1","runtime":"cs-js","entry":"function.js","handler":"default",
		"limits":{"timeoutMs":1000,"memoryMb":64,"maxConcurrency":1},
		"capabilities":{"kv":{"prefixes":[],"ops":[]},"codeq":{"publishTopics":[]},"http":{"allowHosts":[],"timeoutMs":1000}%s}}`
	many := make([]string, MaxCadenceDomains+1)
	for i := range many {
		many[i] = `"d` + strings.Repeat("x", i) + `"`
	}
	tests := []struct {
		name, cadence string
		ok            bool
	}{
		{"absent", ``, true},
		{"domains", `,"cadence":{"domains":["orders","billing"]}`, true},
		{"empty list", `,"cadence":{"domains":[]}`, true},
		{"64 domains", `,"cadence":{"domains":[` + strings.Join(many[:MaxCadenceDomains], ",") + `]}`, true},
		{"no domains", `,"cadence":{}`, false},
		{"null domains", `,"cadence":{"domains":null}`, false},
		{"an empty domain", `,"cadence":{"domains":[""]}`, false},
		{"a blank domain", `,"cadence":{"domains":["  "]}`, false},
		{"a long domain", `,"cadence":{"domains":["` + strings.Repeat("d", 257) + `"]}`, false},
		{"too many", `,"cadence":{"domains":[` + strings.Join(many, ",") + `]}`, false},
		{"a domain that is no string", `,"cadence":{"domains":[1]}`, false},
	}
	for _, tt := range tests {
		_, err := ParseManifest([]byte(strings.Replace(base, "%s", tt.cadence, 1)))
		if (err == nil) != tt.ok {
			t.Errorf("%s: %v", tt.name, err)
		}
	}
	// A manifest without the section reads back without it.
	m, err := ParseManifest([]byte(strings.Replace(base, "%s", "", 1)))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(m.Capabilities)
	if strings.Contains(string(raw), "cadence") {
		t.Errorf("the capabilities of a manifest without cadence encode as %s", raw)
	}
}

func TestTheCadenceCapabilityAllowsTheDomainsItLists(t *testing.T) {
	caps := &ManifestCadenceCaps{Domains: []string{"orders", "billing"}}
	for _, tc := range []struct {
		domain string
		want   bool
	}{{"orders", true}, {"billing", true}, {"shipping", false}, {"", false}, {"Orders", false}} {
		if got := caps.Allows(tc.domain); got != tc.want {
			t.Errorf("Allows(%q) = %v, want %v", tc.domain, got, tc.want)
		}
	}
	var none *ManifestCadenceCaps
	if none.Allows("orders") || (&ManifestCadenceCaps{}).Allows("orders") {
		t.Error("a manifest without domains allows one")
	}
}

// The configuration of a version names capabilities.cadence when the
// manifest lists domains under it, and only then, so that the
// configurations of manifests without it keep the form, and the signatures,
// they had.
func TestWithManifestDefaultsNamesTheCadenceDomainsWhenListed(t *testing.T) {
	m := Manifest{Capabilities: ManifestCapabilities{
		KV: ManifestKVCaps{Prefixes: []string{}, Ops: []string{}}, CodeQ: ManifestCodeQCaps{PublishTopics: []string{}},
		HTTP: ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
	}}
	for _, cadence := range []*ManifestCadenceCaps{nil, {Domains: []string{}}} {
		m.Capabilities.Cadence = cadence
		if _, ok := (VersionConfig{}).WithManifestDefaults(m).Capabilities["cadence"]; ok {
			t.Errorf("a manifest with cadence %+v names it in the configuration", cadence)
		}
	}
	m.Capabilities.Cadence = &ManifestCadenceCaps{Domains: []string{"orders", "billing"}}
	got := (VersionConfig{}).WithManifestDefaults(m).Capabilities["cadence"]
	if want := map[string]any{"domains": []string{"orders", "billing"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("capabilities.cadence = %#v, want %#v", got, want)
	}
}
