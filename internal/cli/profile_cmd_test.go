package cli

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// profilesOf stores the profiles default and prod of h, each at an API of
// its own.
func profilesOf(t *testing.T, h *harness) (dev, prod *fakeAPI) {
	t.Helper()
	ctx := context.Background()
	dev, prod = newFakeAPI(t), newFakeAPI(t)
	store := profile.NewStore(h.config)
	if err := store.Save(ctx, profile.DefaultName, profile.Profile{APIURL: dev.srv.URL, Tenant: "acme"}, profile.Credential{Token: "dev-token"}); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(ctx, "prod", profile.Profile{APIURL: prod.srv.URL, Tenant: "acme", Namespace: "pay", TokenURL: prod.srv.URL + "/token"},
		profile.Credential{APIKey: "tk_secret", Token: "prod-token", TokenExpiresAt: h.now.Add(time.Hour).Unix()}); err != nil {
		t.Fatal(err)
	}
	return dev, prod
}

func TestProfileListAndShow(t *testing.T) {
	h := newHarness(t)
	dev, prod := profilesOf(t, h)
	var entries []profileEntry
	if err := json.Unmarshal([]byte(h.ok("profile", "list", "-o", "json")), &entries); err != nil || len(entries) != 2 {
		t.Fatalf("got %+v %v", entries, err)
	}
	want := []profileEntry{
		{Name: "default", Current: true, APIURL: dev.srv.URL, Tenant: "acme", Namespace: "default", Credential: "access token", CredentialStore: "file"},
		{Name: "prod", APIURL: prod.srv.URL, Tenant: "acme", Namespace: "pay", TokenURL: prod.srv.URL + "/token", Credential: "api key", CredentialStore: "file", TokenExpiresAt: h.now.Add(time.Hour).Unix()},
	}
	for i := range want {
		if entries[i] != want[i] {
			t.Errorf("entry %d: %+v, want %+v", i, entries[i], want[i])
		}
	}
	if out := h.ok("profile", "list"); !strings.Contains(out, "default *") || strings.Contains(out, "prod *") {
		t.Fatalf("text: %q", out)
	}
	// A profile is shown without its credential.
	out := h.ok("profile", "show", "prod", "-o", "json")
	for _, secret := range []string{"tk_secret", "prod-token"} {
		if strings.Contains(out, secret) {
			t.Fatalf("cs profile show printed the credential: %s", out)
		}
	}
	var shown profileEntry
	if err := json.Unmarshal([]byte(out), &shown); err != nil || shown.Name != "prod" || shown.ConfigFile != filepath.Join(h.config, "sous", "config.json") {
		t.Fatalf("got %+v %v", shown, err)
	}
	// Without a name, the profile in use.
	h.env[EnvProfile] = "prod"
	if out := h.ok("profile", "show"); !strings.Contains(out, "prod *") {
		t.Fatalf("show of the profile in use: %q", out)
	}
	if r := h.run("profile", "show", "staging"); r.code != failure.ExitUsage || !strings.Contains(r.stderr, `no profile "staging"`) {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}

// cs profile use chooses the profile of the commands that name none, and
// --profile and CS_PROFILE still win over it.
func TestProfileUse(t *testing.T) {
	h := newHarness(t)
	dev, prod := profilesOf(t, h)
	for _, f := range []*fakeAPI{dev, prod} {
		f.on("GET", tenantPath+"/namespaces", 200, `{"items":[],"next_cursor":""}`)
	}
	h.ok("namespace", "list")
	if len(dev.requests("GET", tenantPath+"/namespaces")) != 1 {
		t.Fatal("the default profile is not used")
	}
	h.ok("profile", "use", "prod")
	h.ok("namespace", "list")
	if req := prod.only("GET", tenantPath+"/namespaces"); req.bearer() != "prod-token" {
		t.Fatalf("the profile in use sent %q", req.bearer())
	}
	h.ok("namespace", "list", "--profile", "default")
	h.env[EnvProfile] = "default"
	h.ok("namespace", "list")
	if n := len(dev.requests("GET", tenantPath+"/namespaces")); n != 3 {
		t.Fatalf("--profile and %s did not win over the profile in use: %d", EnvProfile, n)
	}
	if r := h.run("profile", "use", "staging"); r.code != failure.ExitUsage || !strings.Contains(r.stderr, `no profile "staging"`) {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}

func TestProfileDelete(t *testing.T) {
	h := newHarness(t)
	profilesOf(t, h)
	h.ok("profile", "use", "prod")
	h.ok("profile", "delete", "prod")
	raw, _ := os.ReadFile(filepath.Join(h.config, "sous", "credentials.json"))
	if strings.Contains(string(raw), "tk_secret") {
		t.Fatalf("the credential of the deleted profile is still there: %s", raw)
	}
	var entries []profileEntry
	if err := json.Unmarshal([]byte(h.ok("profile", "list", "-o", "json")), &entries); err != nil || len(entries) != 1 || !entries[0].Current {
		t.Fatalf("after the delete: %+v %v", entries, err)
	}
	if r := h.run("profile", "delete", "prod"); r.code != failure.ExitUsage || !strings.Contains(r.stderr, `no profile "prod"`) {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}
