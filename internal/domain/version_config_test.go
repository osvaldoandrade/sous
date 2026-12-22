package domain

import (
	"reflect"
	"testing"
)

// A publish takes the limits and the capabilities it leaves out from the
// manifest, and keeps those it gives.
func TestWithManifestDefaults(t *testing.T) {
	m := Manifest{
		Limits: ManifestLimits{TimeoutMS: 3000, MemoryMB: 64, MaxConcurrency: 2},
		Capabilities: ManifestCapabilities{
			KV:    ManifestKVCaps{Prefixes: []string{"k:"}, Ops: []string{"get"}},
			CodeQ: ManifestCodeQCaps{PublishTopics: []string{"jobs.*"}},
			HTTP:  ManifestHTTPCaps{AllowHosts: []string{"api.example.com"}, TimeoutMS: 1000},
		},
	}
	fromManifest := map[string]any{
		"kv":    map[string]any{"prefixes": []string{"k:"}, "ops": []string{"get"}},
		"codeq": map[string]any{"publish_topics": []string{"jobs.*"}},
		"http":  map[string]any{"allow_hosts": []string{"api.example.com"}, "timeout_ms": 1000},
	}
	tests := []struct {
		name string
		in   VersionConfig
		want VersionConfig
	}{
		{"nothing given", VersionConfig{}, VersionConfig{TimeoutMS: 3000, MemoryMB: 64, MaxConcurrency: 2, Capabilities: fromManifest}},
		{
			"limits and capabilities given",
			VersionConfig{TimeoutMS: 10, MemoryMB: 128, MaxConcurrency: 5, Capabilities: map[string]any{}},
			VersionConfig{TimeoutMS: 10, MemoryMB: 128, MaxConcurrency: 5, Capabilities: map[string]any{}},
		},
		{"one limit given", VersionConfig{MemoryMB: 256}, VersionConfig{TimeoutMS: 3000, MemoryMB: 256, MaxConcurrency: 2, Capabilities: fromManifest}},
	}
	for _, tt := range tests {
		if got := tt.in.WithManifestDefaults(m); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: got %+v, want %+v", tt.name, got, tt.want)
		}
	}
}
