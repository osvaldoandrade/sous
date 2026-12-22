package domain

import (
	"encoding/json"
	"testing"
)

// A function says when the record of a call whose caller waits is written:
// sync before the caller is answered, async after. Nothing else is a
// durability, and a manifest that names none keeps the default.
func TestTheManifestNamesADurability(t *testing.T) {
	for _, tt := range []struct {
		durability string
		ok         bool
	}{
		{"", true},
		{DurabilitySync, true},
		{DurabilityAsync, true},
		{"Async", false},
		{"eventual", false},
	} {
		m := Manifest{
			Schema: "cs.function.script.v1", Runtime: "cs-js", Entry: "function.js", Handler: "default",
			Limits: ManifestLimits{TimeoutMS: 1000, MemoryMB: 64, MaxConcurrency: 1},
			Capabilities: ManifestCapabilities{
				KV: ManifestKVCaps{Prefixes: []string{}, Ops: []string{}}, CodeQ: ManifestCodeQCaps{PublishTopics: []string{}},
				HTTP: ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
			},
			Durability: tt.durability,
		}
		if err := m.Validate(); (err == nil) != tt.ok {
			t.Errorf("durability %q: err = %v, want accepted = %v", tt.durability, err, tt.ok)
		}
		if IsDurability(tt.durability) != tt.ok {
			t.Errorf("IsDurability(%q) = %v", tt.durability, !tt.ok)
		}
	}
}

// A manifest without a durability encodes as one written before the field
// existed.
func TestAManifestWithoutDurabilityEncodesAsBefore(t *testing.T) {
	raw, err := json.Marshal(Manifest{})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["durability"]; ok {
		t.Fatalf("an empty durability is written: %s", raw)
	}
}

// A publish that names no durability takes the manifest's, and one that
// names one keeps it.
func TestTheVersionTakesTheDurabilityOfTheManifest(t *testing.T) {
	m := Manifest{Durability: DurabilityAsync}
	if got := (VersionConfig{}).WithManifestDefaults(m).Durability; got != DurabilityAsync {
		t.Errorf("left out: %q, want %q", got, DurabilityAsync)
	}
	if got := (VersionConfig{Durability: DurabilitySync}).WithManifestDefaults(m).Durability; got != DurabilitySync {
		t.Errorf("given: %q, want %q", got, DurabilitySync)
	}
	if got := (VersionConfig{}).WithManifestDefaults(Manifest{}).Durability; got != "" {
		t.Errorf("named nowhere: %q, want the default, empty", got)
	}
}
