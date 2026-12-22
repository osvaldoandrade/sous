package domain

import (
	"encoding/json"
	"testing"
)

// A function says when the lines of its log are written: at the end of the
// activation, the default, or live, while the function runs. Nothing else
// names a way, and a manifest that names none keeps the default.
func TestTheManifestNamesHowItsLogIsWritten(t *testing.T) {
	for _, tt := range []struct {
		logs string
		ok   bool
	}{
		{"", true},
		{LogsEnd, true},
		{LogsLive, true},
		{"Live", false},
		{"stream", false},
	} {
		m := Manifest{
			Schema: "cs.function.script.v1", Runtime: "cs-js", Entry: "function.js", Handler: "default",
			Limits: ManifestLimits{TimeoutMS: 1000, MemoryMB: 64, MaxConcurrency: 1},
			Capabilities: ManifestCapabilities{
				KV: ManifestKVCaps{Prefixes: []string{}, Ops: []string{}}, CodeQ: ManifestCodeQCaps{PublishTopics: []string{}},
				HTTP: ManifestHTTPCaps{AllowHosts: []string{}, TimeoutMS: 1000},
			},
			Logs: tt.logs,
		}
		if err := m.Validate(); (err == nil) != tt.ok {
			t.Errorf("logs %q: err = %v, want accepted = %v", tt.logs, err, tt.ok)
		}
		if IsLogsMode(tt.logs) != tt.ok {
			t.Errorf("IsLogsMode(%q) = %v", tt.logs, !tt.ok)
		}
	}
}

// A manifest without logs encodes as one written before the field existed.
func TestAManifestWithoutLogsEncodesAsBefore(t *testing.T) {
	raw, err := json.Marshal(Manifest{})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["logs"]; ok {
		t.Fatalf("empty logs are written: %s", raw)
	}
}

// A publish that names no way takes the manifest's, and one that names one
// keeps it. A version writes its log live only when it says live.
func TestTheVersionTakesTheLogsOfTheManifest(t *testing.T) {
	m := Manifest{Logs: LogsLive}
	if got := (VersionConfig{}).WithManifestDefaults(m); got.Logs != LogsLive || !got.LiveLogs() {
		t.Errorf("left out: %q, live = %v", got.Logs, got.LiveLogs())
	}
	if got := (VersionConfig{Logs: LogsEnd}).WithManifestDefaults(m); got.Logs != LogsEnd || got.LiveLogs() {
		t.Errorf("given: %q, live = %v", got.Logs, got.LiveLogs())
	}
	if got := (VersionConfig{}).WithManifestDefaults(Manifest{}); got.Logs != "" || got.LiveLogs() {
		t.Errorf("named nowhere: %q, want the default, empty", got.Logs)
	}
}
