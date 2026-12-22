package domain

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func samplingManifest(s *ManifestSampling) Manifest {
	return Manifest{
		Schema: "cs.function.script.v1", Runtime: "cs-js", Entry: "function.js", Handler: "default",
		Limits: ManifestLimits{TimeoutMS: 1000, MemoryMB: 64, MaxConcurrency: 1},
		Capabilities: ManifestCapabilities{
			KV: ManifestKVCaps{Prefixes: []string{}, Ops: []string{}}, CodeQ: ManifestCodeQCaps{PublishTopics: []string{}},
			HTTP: ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
		},
		Sampling: s,
	}
}

// A manifest may say which activations of its function are kept in full, as
// a sampling policy that Normalize accepts; a manifest without one keeps
// every activation.
func TestTheManifestNamesASamplingPolicy(t *testing.T) {
	for _, tt := range []struct {
		name     string
		sampling *ManifestSampling
		refusal  string
	}{
		{"none", nil, ""},
		{"always", &ManifestSampling{Mode: SamplingModeAlways}, ""},
		{"empty, which is always", &ManifestSampling{}, ""},
		{"head", &ManifestSampling{Mode: SamplingModeHead, HeadPerMinute: 50}, ""},
		{"tail on errors", &ManifestSampling{Mode: SamplingModeTail, TailOnError: true}, ""},
		{"tail on slow calls", &ManifestSampling{Mode: SamplingModeTail, TailOnSlowMs: 250}, ""},
		{"probabilistic", &ManifestSampling{Mode: SamplingModeProbabilistic, Probability: 0.05}, ""},
		{"head without a rate", &ManifestSampling{Mode: SamplingModeHead}, "head_per_minute"},
		{"tail without a rule", &ManifestSampling{Mode: SamplingModeTail}, "tail requires"},
		{"probability over one", &ManifestSampling{Mode: SamplingModeProbabilistic, Probability: 1.5}, "probability"},
		{"unknown mode", &ManifestSampling{Mode: "sometimes"}, "not supported"},
		{"a mode in capitals", &ManifestSampling{Mode: "TAIL", TailOnError: true}, "not supported"},
		{"a mode with spaces", &ManifestSampling{Mode: " head", HeadPerMinute: 1}, "not supported"},
	} {
		err := samplingManifest(tt.sampling).Validate()
		if tt.refusal == "" && err != nil {
			t.Errorf("%s: refused with %v", tt.name, err)
		}
		if tt.refusal != "" && (err == nil || !strings.Contains(err.Error(), tt.refusal) || !strings.HasPrefix(err.Error(), "sampling")) {
			t.Errorf("%s: err = %v, want a refusal of the sampling about %q", tt.name, err, tt.refusal)
		}
	}
}

// The sampling of a manifest is written as the rest of the manifest is, in
// camelCase, and a manifest without one encodes as one written before the
// field existed.
func TestTheSamplingOfAManifestIsCamelCase(t *testing.T) {
	var m Manifest
	raw := `{"sampling":{"mode":"tail","headPerMinute":3,"tailOnError":true,"tailOnSlowMs":250,"probability":0.5}}`
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	want := &ManifestSampling{Mode: "tail", HeadPerMinute: 3, TailOnError: true, TailOnSlowMs: 250, Probability: 0.5}
	if !reflect.DeepEqual(m.Sampling, want) {
		t.Fatalf("decoded %+v, want %+v", m.Sampling, want)
	}
	encoded, err := json.Marshal(Manifest{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "sampling") {
		t.Fatalf("a manifest without sampling encodes it: %s", encoded)
	}
}

// A publish that names no sampling takes the manifest's, as a policy of the
// configuration, and one that names one keeps it.
func TestTheVersionTakesTheSamplingOfTheManifest(t *testing.T) {
	m := samplingManifest(&ManifestSampling{Mode: SamplingModeTail, TailOnError: true, TailOnSlowMs: 250})
	want := &SamplingPolicy{Mode: SamplingModeTail, TailOnError: true, TailOnSlowMs: 250}
	if got := (VersionConfig{}).WithManifestDefaults(m).Sampling; !reflect.DeepEqual(got, want) {
		t.Errorf("left out: %+v, want %+v", got, want)
	}
	given := &SamplingPolicy{Mode: SamplingModeHead, HeadPerMinute: 5}
	if got := (VersionConfig{Sampling: given}).WithManifestDefaults(m).Sampling; got != given {
		t.Errorf("given: %+v, want %+v", got, given)
	}
	if got := (VersionConfig{}).WithManifestDefaults(samplingManifest(nil)).Sampling; got != nil {
		t.Errorf("named nowhere: %+v, want none", got)
	}
	var none *ManifestSampling
	if none.Policy() != nil {
		t.Error("no sampling in the manifest is a policy")
	}
}
