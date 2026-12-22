package signing

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// checkDirect checks that the canonical form made without JSON, when it is
// made, is the one made through JSON, and that CanonicalConfigJSON returns
// what the JSON path returns.
func checkDirect(t *testing.T, cfg domain.VersionConfig) (direct bool) {
	t.Helper()
	viaJSON, jsonErr := canonicalConfigOfJSON(cfg)
	got, ok := appendConfigDirect(nil, cfg)
	if ok && (jsonErr != nil || !bytes.Equal(got, viaJSON)) {
		t.Fatalf("without JSON:\n%s\nthrough JSON (%v):\n%s", got, jsonErr, viaJSON)
	}
	canonical, err := CanonicalConfigJSON(cfg)
	if (err == nil) != (jsonErr == nil) || !bytes.Equal(canonical, viaJSON) {
		t.Fatalf("CanonicalConfigJSON = %s, %v; through JSON %s, %v", canonical, err, viaJSON, jsonErr)
	}
	return ok
}

// The canonical form of a configuration of JSON values is made without
// JSON, the same to the byte; any other configuration goes through JSON.
func TestTheCanonicalFormIsTheSameWithoutJSON(t *testing.T) {
	stored := goldenConfig()
	raw, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	var fromStorage domain.VersionConfig
	if err := json.Unmarshal(raw, &fromStorage); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		cfg    domain.VersionConfig
		direct bool
	}{
		{"the golden configuration", goldenConfig(), true},
		{"a configuration read back from storage", fromStorage, true},
		{"nothing", domain.VersionConfig{}, true},
		{"async", domain.VersionConfig{Durability: domain.DurabilityAsync, TimeoutMS: 1}, true},
		{"sync", domain.VersionConfig{Durability: domain.DurabilitySync}, true},
		{"another durability", domain.VersionConfig{Durability: "eventually"}, true},
		{"nulls within", domain.VersionConfig{Capabilities: map[string]any{"a": nil, "b": map[string]any(nil), "c": []any(nil), "d": []any{nil}}}, true},
		{"empty within", domain.VersionConfig{Capabilities: map[string]any{"b": map[string]any{}, "c": []any{}}}, true},
		{"numbers", domain.VersionConfig{
			TimeoutMS: math.MaxInt64, MemoryMB: -1, MaxConcurrency: 1 << 53,
			Capabilities: map[string]any{"z": math.Copysign(0, -1), "big": 1e21, "small": 5e-324, "int": 7, "int64": int64(math.MinInt64), "frac": 333333333.33333325, "huge": 1.7976931348623157e308},
		}, true},
		{"strings", domain.VersionConfig{
			Env: map[string]string{
				"€": "<&>", "\r": "  ", "דּ": "\x00\x1f\x7f", "1": `"\`,
				"\U0001f600": "é", "\u0080": "\t\n\b\f", "": "private", "￿": "last",
			},
			Secrets: []string{"A=vault/x#y", "\U0001f600"},
			Authz:   domain.VersionAuthz{InvokeCadenceRoles: []string{"r"}, InvokeScheduleRoles: []string{"", "s"}},
		}, true},
		{"names past U+E000", domain.VersionConfig{Capabilities: map[string]any{"\U0001f600": 1, "！": 2, "": 3, "z": 4}}, true},
		{"live logs", domain.VersionConfig{Logs: domain.LogsLive}, true},
		{"logs at the end", domain.VersionConfig{Logs: domain.LogsEnd}, true},
		{"other logs", domain.VersionConfig{Logs: "stream"}, true},
		{"a sampling", domain.VersionConfig{Sampling: &domain.SamplingPolicy{Mode: domain.SamplingModeTail, TailOnError: true, TailOnSlowMs: 250}}, true},
		{"an empty sampling", domain.VersionConfig{Sampling: &domain.SamplingPolicy{}}, true},
		{"a sampling by probability", domain.VersionConfig{Sampling: &domain.SamplingPolicy{Mode: domain.SamplingModeProbabilistic, Probability: 0.05, HeadPerMinute: -3}}, true},
		{"a sampling of invalid UTF-8", domain.VersionConfig{Sampling: &domain.SamplingPolicy{Mode: "h\xffad"}}, false},
		{"a sampling of no number", domain.VersionConfig{Sampling: &domain.SamplingPolicy{Probability: math.Inf(1)}}, false},
		{"invalid UTF-8 in a value", domain.VersionConfig{Env: map[string]string{"K": "a\xffb"}}, false},
		{"invalid UTF-8 in a name", domain.VersionConfig{Env: map[string]string{"a\xff": "1", "a\xfe": "2"}}, false},
		{"invalid UTF-8 in a capability", domain.VersionConfig{Capabilities: map[string]any{"k": []any{"\xc3"}}}, false},
		{"a number JSON writes", domain.VersionConfig{Capabilities: map[string]any{"n": json.Number("12.50")}}, false},
		{"a number a double cannot hold", domain.VersionConfig{Capabilities: map[string]any{"n": json.Number("1e400")}}, false},
		{"a float32", domain.VersionConfig{Capabilities: map[string]any{"f": float32(0.1)}}, false},
		{"a list of strings", domain.VersionConfig{Capabilities: map[string]any{"l": []string{"a"}}}, false},
		{"not a number", domain.VersionConfig{Capabilities: map[string]any{"n": math.NaN()}}, false},
		{"an unsigned number", domain.VersionConfig{Capabilities: map[string]any{"u": uint64(math.MaxUint64)}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if direct := checkDirect(t, tc.cfg); direct != tc.direct {
				t.Fatalf("made without JSON: %t, want %t", direct, tc.direct)
			}
		})
	}
}

// Whatever a configuration holds, its canonical form made without JSON is
// the one made through JSON.
func FuzzTheCanonicalFormIsTheSameWithoutJSON(f *testing.F) {
	f.Add("MODE", "prod", "ops", "get", "€<&>", 2500.0, int64(5000), true, "async")
	f.Add("\U0001f600", "דּ", "\r", "\x00", "\xff", math.Copysign(0, -1), int64(-1), false, "")
	f.Add("", "", "", "", "", 1e21, int64(math.MaxInt64), true, "sync")
	f.Fuzz(func(t *testing.T, name, value, key, element, role string, number float64, integer int64, flag bool, mode string) {
		cfg := domain.VersionConfig{
			TimeoutMS: int(integer), MemoryMB: int(integer >> 3), MaxConcurrency: int(integer % 1000),
			Env: map[string]string{name: value, value: name},
			Capabilities: map[string]any{
				key:  map[string]any{name: []any{element, number, flag, nil, integer}, element: map[string]any{}},
				name: []any{map[string]any{key: value}, []any{}, float64(integer)},
			},
			Authz:      domain.VersionAuthz{InvokeHTTPRoles: []string{role, element}},
			Secrets:    []string{value},
			Durability: mode,
			Logs:       mode,
		}
		// No sampling, or one of what the fuzzer gives.
		if integer%3 != 0 {
			cfg.Sampling = &domain.SamplingPolicy{Mode: mode, HeadPerMinute: int(integer), TailOnError: flag, TailOnSlowMs: int(-integer), Probability: number}
		}
		checkDirect(t, cfg)
	})
}

// The canonical form made without JSON has every member of a configuration
// that has every field, as the one made through JSON does. A field added to
// domain.VersionConfig fails this test until it is set here, so that
// appendConfigDirect learns it too.
func TestTheCanonicalFormWithoutJSONKnowsEveryField(t *testing.T) {
	cfg := goldenConfig()
	cfg.Durability = domain.DurabilityAsync
	cfg.Logs = domain.LogsLive
	cfg.Sampling = &domain.SamplingPolicy{Mode: domain.SamplingModeHead, HeadPerMinute: 10, TailOnError: true, TailOnSlowMs: 5, Probability: 0.5}
	cfg.Authz.InvokeCadenceRoles = []string{"c"}
	cfg.Authz.InvokeScheduleRoles = []string{"s"}
	fields := reflect.ValueOf(cfg)
	for i := range fields.NumField() {
		if fields.Field(i).IsZero() {
			t.Fatalf("the configuration leaves %s out: set it here, and in appendConfigDirect", fields.Type().Field(i).Name)
		}
	}
	if !checkDirect(t, cfg) {
		t.Fatal("a configuration of JSON values went through JSON")
	}
}

// BenchmarkConfigDigest measures the digest of the configuration of a
// version, which an invocation of a signed version computes every time.
func BenchmarkConfigDigest(b *testing.B) {
	cfg := goldenConfig()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ConfigDigest(cfg); err != nil {
			b.Fatal(err)
		}
	}
}
