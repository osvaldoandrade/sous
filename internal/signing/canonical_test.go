package signing

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/internal/domain"
)

// goldenConfig is the example of wiki/Managing-Functions-Signing-and-SBOM.md.
func goldenConfig() domain.VersionConfig {
	return domain.VersionConfig{
		TimeoutMS:      5000,
		MemoryMB:       128,
		MaxConcurrency: 4,
		Env:            map[string]string{"MODE": "prod", "GREETING": "olá <world>"},
		Capabilities: map[string]any{
			"kv":    map[string]any{"prefixes": []any{"ctr:"}, "ops": []any{"get", "set"}},
			"codeq": map[string]any{"publish_topics": []any{"jobs.*"}},
			"http":  map[string]any{"allow_hosts": []any{"api.example.com"}, "timeout_ms": 2500},
		},
		Authz:   domain.VersionAuthz{InvokeHTTPRoles: []string{"cs:function:invoke:http"}},
		Secrets: []string{"DB_URL=vault/payments#url"},
	}
}

// The canonical form and the digest of a configuration are part of the
// signature format: a change to either invalidates every signature made.
func TestConfigDigestGolden(t *testing.T) {
	const wantJSON = `{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":["cs:function:invoke:http"],"invoke_schedule_roles":[]},` +
		`"capabilities":{"codeq":{"publish_topics":["jobs.*"]},"http":{"allow_hosts":["api.example.com"],"timeout_ms":2500},"kv":{"ops":["get","set"],"prefixes":["ctr:"]}},` +
		`"env":{"GREETING":"olá <world>","MODE":"prod"},"max_concurrency":4,"memory_mb":128,"secrets":["DB_URL=vault/payments#url"],"timeout_ms":5000}`
	const wantDigest = "acc0fc6d9ecef5dd35e87077da1185a0d4cff66cd895150431c922c96fdb8177"
	canonical, err := CanonicalConfigJSON(goldenConfig())
	if err != nil {
		t.Fatal(err)
	}
	if string(canonical) != wantJSON {
		t.Fatalf("canonical form\n got %s\nwant %s", canonical, wantJSON)
	}
	digest, err := ConfigDigest(goldenConfig())
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(digest[:]); got != wantDigest {
		t.Fatalf("digest %s, want %s", got, wantDigest)
	}
}

// A list or an object the configuration leaves out is empty in the canonical
// form, so null and [] or {} have the same digest.
func TestConfigDigestTreatsAbsentListsAsEmpty(t *testing.T) {
	absent := domain.VersionConfig{TimeoutMS: 1000}
	empty := domain.VersionConfig{
		TimeoutMS:    1000,
		Env:          map[string]string{},
		Capabilities: map[string]any{},
		Authz:        domain.VersionAuthz{InvokeHTTPRoles: []string{}, InvokeScheduleRoles: []string{}, InvokeCadenceRoles: []string{}},
		Secrets:      []string{},
	}
	if a, b := mustDigest(t, absent), mustDigest(t, empty); a != b {
		t.Fatalf("absent %x, empty %x", a, b)
	}
	canonical, err := CanonicalConfigJSON(absent)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"authz":{"invoke_cadence_roles":[],"invoke_http_roles":[],"invoke_schedule_roles":[]},"capabilities":{},"env":{},"max_concurrency":0,"memory_mb":0,"secrets":[],"timeout_ms":1000}`
	if string(canonical) != want {
		t.Fatalf("got %s, want %s", canonical, want)
	}
}

// The durability is in the canonical form when it is async, the one that is
// not the default. A configuration with the default, named or not, has the
// form it had before versions had a durability, so that the signatures made
// then still verify.
func TestConfigDigestNamesTheDurabilityOnlyWhenItIsNotTheDefault(t *testing.T) {
	base := mustDigest(t, goldenConfig())
	named := goldenConfig()
	named.Durability = domain.DurabilitySync
	if mustDigest(t, named) != base {
		t.Fatal("the default durability, named, changes the digest")
	}
	async := goldenConfig()
	async.Durability = domain.DurabilityAsync
	canonical, err := CanonicalConfigJSON(async)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(canonical), `,"durability":"async","env":`) {
		t.Fatalf("canonical form %s has no durability in its place", canonical)
	}
	// The SDKs pin the same digest.
	const wantDigest = "e10af0b9b9e23cce1629a17bda3c1af587b5bf055a4655d7b71ab43238075b95"
	if got := mustDigest(t, async); hex.EncodeToString(got[:]) != wantDigest {
		t.Fatalf("digest %x, want %s", got, wantDigest)
	}
}

// The logs are in the canonical form when they are live, the way that is
// not the default. A configuration with the default, named or not, has the
// form it had before versions said how their log is written, so that the
// signatures made then still verify.
func TestConfigDigestNamesTheLogsOnlyWhenTheyAreLive(t *testing.T) {
	base := mustDigest(t, goldenConfig())
	named := goldenConfig()
	named.Logs = domain.LogsEnd
	if mustDigest(t, named) != base {
		t.Fatal("the default logs, named, change the digest")
	}
	live := goldenConfig()
	live.Logs = domain.LogsLive
	canonical, err := CanonicalConfigJSON(live)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(canonical), `,"env":{"GREETING":"olá <world>","MODE":"prod"},"logs":"live","max_concurrency":`) {
		t.Fatalf("canonical form %s has no logs in their place", canonical)
	}
	// The SDKs pin the same digest.
	const wantDigest = "830a13812e7a651fbf312ac254b51dc358a1af7610fb17e030430d6ea0ebe761"
	if got := mustDigest(t, live); hex.EncodeToString(got[:]) != wantDigest {
		t.Fatalf("digest %x, want %s", got, wantDigest)
	}
}

// The configuration the invoker reads back from storage has float64 numbers
// and []any lists where the published one may have int and []string; both
// have one digest.
func TestConfigDigestOfAStoredConfiguration(t *testing.T) {
	published := goldenConfig()
	published.Capabilities["kv"] = map[string]any{"prefixes": []string{"ctr:"}, "ops": []string{"get", "set"}}
	raw, err := json.Marshal(published)
	if err != nil {
		t.Fatal(err)
	}
	var stored domain.VersionConfig
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatal(err)
	}
	if a, b := mustDigest(t, published), mustDigest(t, stored); a != b {
		t.Fatalf("published %x, stored %x", a, b)
	}
	if a, b := mustDigest(t, goldenConfig()), mustDigest(t, stored); a != b {
		t.Fatalf("golden %x, stored %x", a, b)
	}
}

func TestConfigDigestChangesWithEveryField(t *testing.T) {
	base := mustDigest(t, goldenConfig())
	tests := []struct {
		name   string
		change func(*domain.VersionConfig)
	}{
		{"timeout", func(c *domain.VersionConfig) { c.TimeoutMS++ }},
		{"memory", func(c *domain.VersionConfig) { c.MemoryMB++ }},
		{"max concurrency", func(c *domain.VersionConfig) { c.MaxConcurrency++ }},
		{"env value", func(c *domain.VersionConfig) { c.Env["MODE"] = "debug" }},
		{"env name", func(c *domain.VersionConfig) { c.Env["MODE2"] = "prod" }},
		{"capability", func(c *domain.VersionConfig) { c.Capabilities["http"].(map[string]any)["timeout_ms"] = 2501 }},
		{"capability null", func(c *domain.VersionConfig) { c.Capabilities["extra"] = nil }},
		{"http roles", func(c *domain.VersionConfig) { c.Authz.InvokeHTTPRoles = nil }},
		{"schedule roles", func(c *domain.VersionConfig) { c.Authz.InvokeScheduleRoles = []string{"role:worker"} }},
		{"cadence roles", func(c *domain.VersionConfig) { c.Authz.InvokeCadenceRoles = []string{"role:cadence"} }},
		{"secrets", func(c *domain.VersionConfig) { c.Secrets = nil }},
		{"durability", func(c *domain.VersionConfig) { c.Durability = domain.DurabilityAsync }},
		{"logs", func(c *domain.VersionConfig) { c.Logs = domain.LogsLive }},
		{"order of a list", func(c *domain.VersionConfig) {
			c.Capabilities["kv"].(map[string]any)["ops"] = []any{"set", "get"}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := goldenConfig()
			tt.change(&cfg)
			if mustDigest(t, cfg) == base {
				t.Fatalf("the digest does not change with the %s", tt.name)
			}
		})
	}
}

// Every field of api.VersionConfig is in the canonical form. A new field has
// to be added to canonicalConfig, which changes the format of the signature.
func TestConfigDigestCoversEveryField(t *testing.T) {
	jsonNames := func(t reflect.Type) []string {
		var names []string
		for f := range t.Fields() {
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			names = append(names, name)
		}
		slices.Sort(names)
		return names
	}
	if got, want := jsonNames(reflect.TypeFor[canonicalConfig]()), jsonNames(reflect.TypeFor[domain.VersionConfig]()); !slices.Equal(got, want) {
		t.Errorf("the canonical configuration has %v, api.VersionConfig has %v", got, want)
	}
	if got, want := jsonNames(reflect.TypeFor[canonicalAuthz]()), jsonNames(reflect.TypeFor[domain.VersionAuthz]()); !slices.Equal(got, want) {
		t.Errorf("the canonical authz has %v, api.VersionAuthz has %v", got, want)
	}
}

func TestConfigDigestRefusesNumbersADoubleCannotHold(t *testing.T) {
	cfg := domain.VersionConfig{Capabilities: map[string]any{"n": json.Number("1e400")}}
	if _, err := ConfigDigest(cfg); !errors.Is(err, ErrNotCanonicalizable) {
		t.Fatalf("err = %v, want %v", err, ErrNotCanonicalizable)
	}
}

func mustDigest(t *testing.T, cfg domain.VersionConfig) [32]byte {
	t.Helper()
	digest, err := ConfigDigest(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

// The numbers of RFC 8785, appendix B, written as ECMAScript writes them.
func TestCanonicalNumbers(t *testing.T) {
	tests := []struct {
		bits string
		want string
	}{
		{"0000000000000000", "0"},
		{"8000000000000000", "0"},
		{"0000000000000001", "5e-324"},
		{"8000000000000001", "-5e-324"},
		{"7fefffffffffffff", "1.7976931348623157e+308"},
		{"ffefffffffffffff", "-1.7976931348623157e+308"},
		{"4340000000000000", "9007199254740992"},
		{"c340000000000000", "-9007199254740992"},
		{"4430000000000000", "295147905179352830000"},
		{"44b52d02c7e14af5", "9.999999999999997e+22"},
		{"44b52d02c7e14af6", "1e+23"},
		{"44b52d02c7e14af7", "1.0000000000000001e+23"},
		{"444b1ae4d6e2ef4e", "999999999999999700000"},
		{"444b1ae4d6e2ef4f", "999999999999999900000"},
		{"444b1ae4d6e2ef50", "1e+21"},
		{"3eb0c6f7a0b5ed8c", "9.999999999999997e-7"},
		{"3eb0c6f7a0b5ed8d", "0.000001"},
		{"41b3de4355555553", "333333333.3333332"},
		{"41b3de4355555554", "333333333.33333325"},
		{"41b3de4355555555", "333333333.3333333"},
		{"41b3de4355555556", "333333333.3333334"},
		{"41b3de4355555557", "333333333.33333343"},
		{"becbf647612f3696", "-0.0000033333333333333333"},
		{"43143ff3c1cb0959", "1424953923781206.2"},
	}
	for _, tt := range tests {
		bits, err := strconv.ParseUint(tt.bits, 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(appendCanonicalNumber(nil, math.Float64frombits(bits))); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.bits, got, tt.want)
		}
	}
}

// Strings are escaped as ECMAScript's JSON.stringify escapes them, and the
// members of an object are sorted by their UTF-16 code units (RFC 8785,
// section 3.2.3).
func TestCanonicalStringsAndOrder(t *testing.T) {
	got, err := appendCanonicalJSON(nil, map[string]any{
		"\u20ac":     "Euro Sign",
		"\r":         "Carriage Return",
		"\ufb33":     "Hebrew Letter Dalet With Dagesh",
		"1":          "One",
		"\U0001f600": "Emoji: Grinning Face",
		"\u0080":     "Control",
		"\u00f6":     "Latin Small Letter O With Diaeresis",
		"s":          "\u2028/\u007f\"\\\b\f\n\r\t\u0001\u001f é",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"\r":"Carriage Return","1":"One","s":"` + "\u2028/\u007f" + `\"\\\b\f\n\r\t\u0001\u001f é",` +
		"\"\u0080\":\"Control\",\"\u00f6\":\"Latin Small Letter O With Diaeresis\",\"\u20ac\":\"Euro Sign\"," +
		"\"\U0001f600\":\"Emoji: Grinning Face\",\"\ufb33\":\"Hebrew Letter Dalet With Dagesh\"}"
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if _, err := appendCanonicalJSON(nil, "\xff"); !errors.Is(err, ErrNotCanonicalizable) {
		t.Fatalf("invalid UTF-8: %v", err)
	}
}
