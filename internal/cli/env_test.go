package cli

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// files lists the files under dir.
func files(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			out = append(out, path)
		}
		return nil
	})
	return out
}

// In CI, cs runs on variables alone: the URL of the control plane and an
// API key, which it exchanges in memory. It learns the tenant from the
// token, and writes nothing.
func TestCIRunsOnTheEnvironmentAlone(t *testing.T) {
	for _, configDir := range []string{"empty", "none"} {
		t.Run(configDir, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			if configDir == "none" {
				h.config = ""
			}
			token := jwt("apikey:ci", h.now.Add(10*time.Minute))
			fake.tikti(token)
			fake.whoami(token)
			fake.on("GET", nsPath+"/functions", 200, `{"items":[],"next_cursor":""}`)
			h.env[EnvAPIURL] = fake.srv.URL
			h.env[EnvCredential] = "tk_good"
			h.ok("fn", "list")
			if got := fake.only("GET", nsPath+"/functions").bearer(); got != token {
				t.Fatalf("the call carried %q", got)
			}
			if body := fake.only("POST", "/v1/oauth2/token").Body; !strings.Contains(body, "client_secret=tk_good") {
				t.Fatalf("exchange %q", body)
			}
			if got := h.ok("auth", "token"); got != token+"\n" {
				t.Fatalf("cs auth token printed %q", got)
			}
			if who := h.ok("auth", "whoami"); !strings.Contains(who, "from "+EnvCredential+", not stored") || !strings.Contains(who, "tenant:    acme") {
				t.Fatalf("whoami %q", who)
			}
			if h.config != "" {
				if written := files(t, h.config); len(written) != 0 {
					t.Fatalf("cs wrote %v", written)
				}
			}
			// With CS_TENANT, the tenant is not asked for.
			h.env[EnvTenant] = "acme"
			before := len(fake.requests("GET", "/v1/auth/whoami"))
			h.ok("fn", "list")
			if after := len(fake.requests("GET", "/v1/auth/whoami")); after != before {
				t.Fatalf("whoami was asked %d times more", after-before)
			}
		})
	}
}

// A credential of the environment wins over the one of the profile, which
// stays as it was: CS_CREDENTIAL first, then CS_TOKEN.
func TestTheCredentialOfTheEnvironmentWinsOverTheProfile(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	stored := h.login(fake)
	credentials := filepath.Join(h.config, "sous", "credentials.json")
	before, _ := os.ReadFile(credentials)
	fake.on("GET", nsPath+"/functions", 200, `{"items":[],"next_cursor":""}`)

	h.env[EnvToken] = "env-token"
	h.ok("fn", "list")
	h.env[EnvCredential] = "tk_good"
	exchanged := jwt("apikey:ci", h.now.Add(10*time.Minute))
	fake.tikti(exchanged)
	h.ok("fn", "list")
	delete(h.env, EnvCredential)
	delete(h.env, EnvToken)
	h.ok("fn", "list")

	calls := fake.requests("GET", nsPath+"/functions")
	if len(calls) != 3 || calls[0].bearer() != "env-token" || calls[1].bearer() != exchanged || calls[2].bearer() != stored {
		t.Fatalf("the calls carried %q, %q, %q", calls[0].bearer(), calls[1].bearer(), calls[2].bearer())
	}
	// The key of the environment was exchanged at the token URL of the
	// profile, and nothing of either variable was stored.
	if len(fake.requests("POST", "/v1/oauth2/token")) != 1 {
		t.Fatal("the key of the environment was not exchanged at the token URL of the profile")
	}
	if after, _ := os.ReadFile(credentials); string(after) != string(before) {
		t.Fatalf("credentials.json changed:\n%s", after)
	}
}

func TestARefusedCredentialOfTheEnvironment(t *testing.T) {
	tests := []struct {
		name, variable, value, want string
	}{
		{"a token", EnvToken, "refused-token", "error: Sous refused the token of " + EnvToken},
		{"a key", EnvCredential, "tk_bad", "error: Tikti refused the API key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			fake.tikti(jwt("apikey:ci", h.now.Add(10*time.Minute)))
			fake.on("GET", nsPath+"/functions", 401, `{"error":{"code":"CS_AUTHN_INVALID_TOKEN","message":"invalid token"}}`)
			h.env[EnvAPIURL], h.env[EnvTenant], h.env[tt.variable] = fake.srv.URL, "acme", tt.value
			r := h.run("fn", "list")
			if r.code != failure.ExitUsage || !strings.Contains(r.stderr, tt.want) {
				t.Fatalf("exit %d: %q", r.code, r.stderr)
			}
		})
	}
}

// Without the URL of a control plane, a credential of the environment is
// not a login.
func TestACredentialWithoutAControlPlane(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.env[EnvToken] = "t"
	r := h.run("fn", "list")
	if r.code != failure.ExitUsage || !strings.Contains(r.stderr, "error: not logged in\nnext step: "+loginHint) {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	if _, _, ok, _ := profile.NewStore(h.config).Get(ctx, profile.DefaultName); ok {
		t.Fatal("a profile was stored")
	}
}
