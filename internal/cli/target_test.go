package cli

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// Each field of the target comes from the first of a flag, the environment
// and the profile, else its default.
func TestTarget(t *testing.T) {
	ctx := context.Background()
	saved := map[string]profile.Profile{
		"default": {APIURL: "http://default", Tenant: "dev", TokenURL: "http://tikti/token"},
		"prod":    {APIURL: "https://prod", GatewayURL: "https://web.prod", Tenant: "acme", Namespace: "payments"},
	}
	tests := []struct {
		name        string
		profileFlag string
		namespace   string
		env         map[string]string
		want        target
	}{
		{"the default profile", "", "", nil, target{Name: "default", Saved: true, Profile: profile.Profile{
			APIURL: "http://default", Tenant: "dev", Namespace: "default", TokenURL: "http://tikti/token",
		}}},
		{"a profile by flag", "prod", "", nil, target{Name: "prod", Saved: true, Profile: saved["prod"]}},
		{"a profile by the environment", "", "", map[string]string{EnvProfile: "prod"}, target{Name: "prod", Saved: true, Profile: saved["prod"]}},
		{"the flag wins over the environment", "default", "", map[string]string{EnvProfile: "prod"}, target{Name: "default", Saved: true, Profile: profile.Profile{
			APIURL: "http://default", Tenant: "dev", Namespace: "default", TokenURL: "http://tikti/token",
		}}},
		{
			"the environment wins over the profile", "prod", "",
			map[string]string{EnvAPIURL: "http://env", EnvGatewayURL: "http://env-web", EnvTenant: "other", EnvNamespace: "envns"},
			target{Name: "prod", Saved: true, Profile: profile.Profile{APIURL: "http://env", GatewayURL: "http://env-web", Tenant: "other", Namespace: "envns"}},
		},
		{"the namespace flag wins over all", "prod", "flagns", map[string]string{EnvNamespace: "envns"}, target{Name: "prod", Saved: true, Profile: profile.Profile{
			APIURL: "https://prod", GatewayURL: "https://web.prod", Tenant: "acme", Namespace: "flagns",
		}}},
		{"a profile that is not saved", "staging", "", map[string]string{EnvAPIURL: "http://s", EnvTenant: "s"}, target{Name: "staging", Profile: profile.Profile{
			APIURL: "http://s", Tenant: "s", Namespace: "default",
		}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			for k, v := range tt.env {
				h.env[k] = v
			}
			c := &cli{app: h.app(nil, nil).withDefaults(), profileFlag: tt.profileFlag, namespace: tt.namespace}
			for name, p := range saved {
				if err := c.profiles().Save(ctx, name, p, profile.Credential{Token: "tok-" + name}); err != nil {
					t.Fatal(err)
				}
			}
			// The credential of the profile is for loggedIn to read.
			got, err := c.target()
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("got  %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

func TestLoggedIn(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name    string
		profile string
		saved   *profile.Profile
		cred    profile.Credential
		env     map[string]string
		want    string
	}{
		{"nothing saved", "", nil, profile.Credential{}, nil, "not logged in"},
		{"logged out", "", &profile.Profile{APIURL: "http://x", Tenant: "t"}, profile.Credential{}, nil, "not logged in"},
		{"another profile", "prod", nil, profile.Credential{}, nil, "not logged in with profile prod"},
		{"URLs from the environment, no credential", "", nil, profile.Credential{}, map[string]string{EnvAPIURL: "http://x", EnvTenant: "t"}, "not logged in"},
		{"logged in", "", &profile.Profile{APIURL: "http://x", Tenant: "t"}, profile.Credential{Token: "tok"}, nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			for k, v := range tt.env {
				h.env[k] = v
			}
			c := &cli{app: h.app(nil, nil).withDefaults(), profileFlag: tt.profile}
			if tt.saved != nil {
				if err := c.profiles().Save(ctx, c.profileName(), *tt.saved, tt.cred); err != nil {
					t.Fatal(err)
				}
			}
			_, err := c.loggedIn(ctx)
			if tt.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || err.Error() != tt.want || failure.ExitCode(err) != failure.ExitUsage || failure.Of(err).Hint != loginHint {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
		})
	}
}

func TestParseRef(t *testing.T) {
	tests := []struct {
		in      string
		want    api.FunctionRef
		wantErr string
	}{
		{"hello@prod", api.FunctionRef{Function: "hello", Alias: "prod"}, ""},
		{"hello@3", api.FunctionRef{Function: "hello", Version: 3}, ""},
		{"hello", api.FunctionRef{}, "names no version of a function"},
		{"@prod", api.FunctionRef{}, "names no version of a function"},
		{"hello@", api.FunctionRef{}, "names no version of a function"},
		{"a@b@c", api.FunctionRef{}, "names no version of a function"},
		{"hello@0", api.FunctionRef{}, "a version is a number from 1"},
		{"hello@-1", api.FunctionRef{}, "a version is a number from 1"},
	}
	for _, tt := range tests {
		got, err := parseRef(tt.in)
		if tt.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("parseRef(%q) = %+v, %v; want %q", tt.in, got, err, tt.wantErr)
			}
			continue
		}
		if err != nil || got != tt.want {
			t.Errorf("parseRef(%q) = %+v, %v", tt.in, got, err)
		}
	}
}

func TestParseVersionAndEnv(t *testing.T) {
	if v, err := parseVersion("12"); err != nil || v != 12 {
		t.Errorf("12: %d %v", v, err)
	}
	for _, bad := range []string{"0", "-2", "x", ""} {
		if _, err := parseVersion(bad); err == nil {
			t.Errorf("%q is a version", bad)
		}
	}
	got, err := parseEnv([]string{"A=1", "B=x=y", "C="})
	if err != nil || len(got) != 3 || got["B"] != "x=y" || got["C"] != "" {
		t.Errorf("got %v %v", got, err)
	}
	if got, err := parseEnv(nil); got != nil || err != nil {
		t.Errorf("no pairs: %v %v", got, err)
	}
	if _, err := parseEnv([]string{"=1"}); err == nil {
		t.Error("a pair without a name")
	}
}

func TestRuntimeName(t *testing.T) {
	for in, want := range map[string]string{"js": "cs-js", "javascript": "cs-js", "cs-js": "cs-js", "python": "cs-python", "cs-python": "cs-python", "wasm": "cs-wasm", "cs-wasm": "cs-wasm"} {
		if got, err := runtimeName(in); err != nil || got != want {
			t.Errorf("%s: %s %v", in, got, err)
		}
	}
	if _, err := runtimeName("ruby"); err == nil {
		t.Error("ruby is a runtime")
	}
}

func TestSecondsValue(t *testing.T) {
	tests := map[string]int{"30": 30, "0": 0, "30s": 30, "5m": 300, "1h30m": 5400}
	for in, want := range tests {
		var n int
		if err := (secondsValue{n: &n}).Set(in); err != nil || n != want {
			t.Errorf("%s: %d %v", in, n, err)
		}
	}
	for _, bad := range []string{"-1", "1.5s", "soon", "-5m"} {
		var n int
		if err := (secondsValue{n: &n}).Set(bad); err == nil {
			t.Errorf("%q is a number of seconds", bad)
		}
	}
	n := 90
	if got := (secondsValue{n: &n}).String(); got != "90s" {
		t.Errorf("String() = %q", got)
	}
}

func TestTimeValue(t *testing.T) {
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	var ms int64
	v := timeValue{ms: &ms, now: func() time.Time { return now }}
	if err := v.Set("1h"); err != nil || ms != now.Add(-time.Hour).UnixMilli() {
		t.Errorf("1h: %d %v", ms, err)
	}
	if err := v.Set("2026-12-20T08:00:00Z"); err != nil || ms != time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC).UnixMilli() {
		t.Errorf("a time: %d %v", ms, err)
	}
	if v.String() != "2026-12-20T08:00:00Z" {
		t.Errorf("String() = %q", v.String())
	}
	if err := v.Set("yesterday"); err == nil {
		t.Error("yesterday is a time")
	}
}

// The credential of a login comes from CS_CREDENTIAL, then CS_TOKEN, then
// the profile; the profile from --profile, CS_PROFILE, the one in use, then
// default.
func TestTargetCredentialAndProfileInUse(t *testing.T) {
	ctx := context.Background()
	jwtToken := jwt("u", time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	tests := []struct {
		name     string
		env      map[string]string
		flag     string
		wantName string
		wantCred profile.Credential
		wantFrom string
	}{
		{"the profile in use", nil, "", "prod", profile.Credential{Token: "prod-token"}, ""},
		{"the flag wins over the profile in use", nil, profile.DefaultName, profile.DefaultName, profile.Credential{Token: "dev-token"}, ""},
		{"CS_PROFILE wins over the profile in use", map[string]string{EnvProfile: profile.DefaultName}, "", profile.DefaultName, profile.Credential{Token: "dev-token"}, ""},
		{"CS_TOKEN", map[string]string{EnvToken: jwtToken}, "", "prod", profile.Credential{Token: jwtToken, TokenExpiresAt: 1798761600}, EnvToken},
		{"CS_CREDENTIAL wins over CS_TOKEN", map[string]string{EnvToken: "t", EnvCredential: " tk_1 "}, "", "prod", profile.Credential{APIKey: "tk_1"}, EnvCredential},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			for k, v := range tt.env {
				h.env[k] = v
			}
			c := &cli{app: h.app(nil, nil).withDefaults(), profileFlag: tt.flag}
			store := c.profiles()
			_ = store.Save(ctx, profile.DefaultName, profile.Profile{APIURL: "http://dev", Tenant: "acme"}, profile.Credential{Token: "dev-token"})
			_ = store.Save(ctx, "prod", profile.Profile{APIURL: "http://prod", Tenant: "acme"}, profile.Credential{Token: "prod-token"})
			if err := store.Use("prod"); err != nil {
				t.Fatal(err)
			}
			got, err := c.loggedIn(ctx)
			if err != nil || got.Name != tt.wantName || got.Credential != tt.wantCred || got.CredentialFrom != tt.wantFrom {
				t.Fatalf("got %+v %v", got, err)
			}
		})
	}
}
