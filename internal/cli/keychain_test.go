package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// memKeychain is the keychain of a test: secrets in memory, and the errors
// the test gives it.
type memKeychain struct {
	secrets             map[string]string
	failSet, failDelete error
}

func newMemKeychain() *memKeychain { return &memKeychain{secrets: map[string]string{}} }

func (k *memKeychain) Get(_ context.Context, account string) (string, bool, error) {
	s, ok := k.secrets[account]
	return s, ok, nil
}

func (k *memKeychain) Set(_ context.Context, account, secret string) error {
	if k.failSet != nil {
		return k.failSet
	}
	k.secrets[account] = secret
	return nil
}

func (k *memKeychain) Delete(_ context.Context, account string) (bool, error) {
	if k.failDelete != nil {
		return false, k.failDelete
	}
	_, ok := k.secrets[account]
	delete(k.secrets, account)
	return ok, nil
}

func (k *memKeychain) Name() string { return "the test keychain" }

func (k *memKeychain) Where(account string) string {
	return "the test keychain (account " + account + ")"
}

// keychainLogin prepares fake to accept the key tk_good of a login, and
// returns the file of the key and the token of the login.
func keychainLogin(t *testing.T, h *harness, fake *fakeAPI) (keyFile, token string) {
	t.Helper()
	token = jwt("apikey:1", h.now.Add(10*time.Minute))
	fake.tikti(token)
	fake.whoami(token)
	keyFile = filepath.Join(t.TempDir(), "key")
	writeFile(t, keyFile, "tk_good\n")
	return keyFile, token
}

func credentialsFile(h *harness) string { return filepath.Join(h.config, "sous", "credentials.json") }

func TestLoginKeepsTheCredentialInTheKeychain(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	k := newMemKeychain()
	h.keychain = k
	keyFile, token := keychainLogin(t, h, fake)
	out := h.ok("auth", "login", "--api-url", fake.srv.URL, "--credential-file", keyFile, "--credential-store", "keychain")
	if !strings.Contains(out, "and its credential to the test keychain (account default)") {
		t.Fatalf("printed %q", out)
	}
	if !strings.Contains(k.secrets["default"], `"api_key":"tk_good"`) || !strings.Contains(k.secrets["default"], token) {
		t.Fatalf("the keychain holds %q", k.secrets["default"])
	}
	if _, err := os.Stat(credentialsFile(h)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("credentials.json was written: %v", err)
	}
	if raw, _ := os.ReadFile(filepath.Join(h.config, "sous", "config.json")); !strings.Contains(string(raw), `"credential_store": "keychain"`) || strings.Contains(string(raw), "tk_good") {
		t.Fatalf("config.json: %s", raw)
	}

	// whoami, profile show and doctor say where the credential is.
	if who := h.ok("auth", "whoami"); !strings.Contains(who, "API key, the token is renewed when it expires, kept in the test keychain (account default)") {
		t.Fatalf("whoami %q", who)
	}
	var who identity
	if err := json.Unmarshal([]byte(h.ok("auth", "whoami", "-o", "json")), &who); err != nil || who.CredentialStore != "keychain" {
		t.Fatalf("whoami -o json: %+v %v", who, err)
	}
	var shown profileEntry
	if err := json.Unmarshal([]byte(h.ok("profile", "show", "-o", "json")), &shown); err != nil ||
		shown.CredentialStore != "keychain" || shown.CredentialFile != "" || shown.Keychain != "the test keychain (account default)" || shown.Credential != "api key" {
		t.Fatalf("profile show: %+v %v", shown, err)
	}
	if list := h.ok("profile", "list"); !strings.Contains(list, "keychain") {
		t.Fatalf("profile list %q", list)
	}
	var checks []check
	_ = json.Unmarshal([]byte(h.run("doctor", "-o", "json").stdout), &checks)
	if len(checks) == 0 || checks[0].Name != "profile" || !strings.Contains(checks[0].Detail, "kept in the test keychain (account default)") {
		t.Fatalf("doctor %+v", checks)
	}

	// A renewed token goes to the keychain.
	h.now = h.now.Add(10 * time.Minute)
	fresh := jwt("apikey:1", h.now.Add(10*time.Minute))
	fake.tikti(fresh)
	fake.on("GET", nsPath+"/functions", 200, `{"items":[],"next_cursor":""}`)
	h.ok("fn", "list")
	if got := fake.only("GET", nsPath+"/functions").bearer(); got != fresh || !strings.Contains(k.secrets["default"], fresh) {
		t.Fatalf("the call carried %q; the keychain holds %q", got, k.secrets["default"])
	}
	if _, err := os.Stat(credentialsFile(h)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the renewal wrote credentials.json: %v", err)
	}

	// Logout removes it from the keychain.
	var gone loggedOut
	if err := json.Unmarshal([]byte(h.ok("auth", "logout", "-o", "json")), &gone); err != nil || !gone.Removed || gone.CredentialStore != "keychain" || gone.File != "" {
		t.Fatalf("logout: %+v %v", gone, err)
	}
	if len(k.secrets) != 0 {
		t.Fatalf("the keychain holds %v", k.secrets)
	}
	// The profile keeps its store for the next login.
	fake.whoami(fresh)
	h.ok("auth", "login", "--api-url", fake.srv.URL, "--credential-file", keyFile)
	if out := h.ok("auth", "logout"); !strings.Contains(out, "the credential, from the test keychain (account default)") {
		t.Fatalf("logout printed %q", out)
	}
}

// A profile moves from credentials.json to the keychain and back with
// --credential-store, and stays where it is without it.
func TestLoginMovesAProfileBetweenStores(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	k := newMemKeychain()
	h.keychain = k
	keyFile, _ := keychainLogin(t, h, fake)
	login := func(args ...string) result {
		t.Helper()
		r := h.run(append([]string{"auth", "login", "--api-url", fake.srv.URL, "--credential-file", keyFile}, args...)...)
		if r.code != 0 {
			t.Fatalf("exit %d: %s", r.code, r.stderr)
		}
		return r
	}
	login()
	if raw, _ := os.ReadFile(credentialsFile(h)); !strings.Contains(string(raw), "tk_good") || len(k.secrets) != 0 {
		t.Fatalf("the first login: %s %v", raw, k.secrets)
	}
	login("--credential-store", "keychain")
	if _, err := os.Stat(credentialsFile(h)); !errors.Is(err, fs.ErrNotExist) || !strings.Contains(k.secrets["default"], "tk_good") {
		t.Fatalf("after the move to the keychain: %v %v", err, k.secrets)
	}
	login()
	if _, err := os.Stat(credentialsFile(h)); !errors.Is(err, fs.ErrNotExist) || !strings.Contains(k.secrets["default"], "tk_good") {
		t.Fatalf("a login without --credential-store left the keychain: %v %v", err, k.secrets)
	}
	login("--credential-store", "file")
	if raw, _ := os.ReadFile(credentialsFile(h)); !strings.Contains(string(raw), "tk_good") || len(k.secrets) != 0 {
		t.Fatalf("after the move back: %s %v", raw, k.secrets)
	}
}

// Without a keychain that keeps the credential, the login fails, says to
// use the file, and stores nothing: cs never writes a secret where the user
// did not ask.
func TestALoginToAKeychainThatCannotKeepTheCredentialFails(t *testing.T) {
	tests := []struct {
		name     string
		keychain *memKeychain
		existing bool
		want     string
	}{
		{"no keychain", nil, false, "no keychain"},
		{
			"a keychain that fails", &memKeychain{secrets: map[string]string{}, failSet: errors.New("secret-tool is not installed")}, false,
			"error: could not keep the credential of profile default in the test keychain (account default)\ncause: secret-tool is not installed",
		},
		{"a profile of the file store", &memKeychain{secrets: map[string]string{}, failSet: errors.New("locked")}, true, "locked"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			if tt.keychain != nil {
				h.keychain = tt.keychain
			}
			keyFile, _ := keychainLogin(t, h, fake)
			if tt.existing {
				_ = profile.NewStore(h.config).Save(context.Background(), profile.DefaultName, profile.Profile{APIURL: fake.srv.URL, Tenant: "acme"}, profile.Credential{Token: "kept"})
			}
			r := h.run("auth", "login", "--api-url", fake.srv.URL, "--credential-file", keyFile, "--credential-store", "keychain")
			if r.code != failure.ExitUsage || !strings.Contains(r.stderr, tt.want) || !strings.Contains(r.stderr, "--credential-store file") {
				t.Fatalf("exit %d: %q", r.code, r.stderr)
			}
			p, c, ok, err := profile.NewStore(h.config).Get(context.Background(), profile.DefaultName)
			switch {
			case tt.existing && (err != nil || !ok || p.KeptIn() != profile.FileStore || c.Token != "kept"):
				t.Fatalf("the profile changed: %+v %+v %v %v", p, c, ok, err)
			case !tt.existing && ok:
				t.Fatal("a profile was stored")
			}
		})
	}
}

func TestAnUnknownCredentialStoreIsRefusedBeforeAnyRequest(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	r := h.run("auth", "login", "--api-url", fake.srv.URL, "--token", "t", "--credential-store", "vault")
	if r.code != failure.ExitUsage || !strings.Contains(r.stderr, `--credential-store must be file or keychain, got "vault"`) {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	if len(fake.seen) != 0 {
		t.Fatalf("cs sent %d requests", len(fake.seen))
	}
}

// A credential that stays in the store a profile left is a warning: the
// login itself succeeded.
func TestALeftoverCredentialIsAWarning(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	k := newMemKeychain()
	h.keychain = k
	keyFile, _ := keychainLogin(t, h, fake)
	h.ok("auth", "login", "--api-url", fake.srv.URL, "--credential-file", keyFile, "--credential-store", "keychain")
	k.failDelete = errors.New("locked")
	r := h.run("auth", "login", "--api-url", fake.srv.URL, "--credential-file", keyFile, "--credential-store", "file")
	if r.code != 0 || !strings.Contains(r.stderr, "warning: the earlier credential of profile default is still in the test keychain (account default): locked") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
	if raw, _ := os.ReadFile(credentialsFile(h)); !strings.Contains(string(raw), "tk_good") {
		t.Fatalf("credentials.json: %s", raw)
	}
}
