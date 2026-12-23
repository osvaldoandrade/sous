package profile

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"
)

// fakeKeychain keeps secrets in memory, and fails as it is told.
type fakeKeychain struct {
	secrets map[string]string
	// failSet, failGet and failDelete are the errors of the operations.
	failSet, failGet, failDelete error
	calls                        int
}

func newFakeKeychain() *fakeKeychain { return &fakeKeychain{secrets: map[string]string{}} }

func (k *fakeKeychain) Get(_ context.Context, account string) (string, bool, error) {
	k.calls++
	if k.failGet != nil {
		return "", false, k.failGet
	}
	s, ok := k.secrets[account]
	return s, ok, nil
}

func (k *fakeKeychain) Set(_ context.Context, account, secret string) error {
	k.calls++
	if k.failSet != nil {
		return k.failSet
	}
	k.secrets[account] = secret
	return nil
}

func (k *fakeKeychain) Delete(_ context.Context, account string) (bool, error) {
	k.calls++
	if k.failDelete != nil {
		return false, k.failDelete
	}
	_, ok := k.secrets[account]
	delete(k.secrets, account)
	return ok, nil
}

func (k *fakeKeychain) Name() string { return "the fake keychain" }

func (k *fakeKeychain) Where(account string) string { return "the fake keychain, account " + account }

var errLocked = errors.New("the keychain is locked")

func keychainStore(t *testing.T) (*Store, *fakeKeychain) {
	t.Helper()
	k := newFakeKeychain()
	return NewStore(t.TempDir(), WithKeychain(k)), k
}

var (
	prod     = Profile{APIURL: "https://sous.example.com", Tenant: "acme", TokenURL: "https://tikti.example.com/v1/oauth2/token"}
	prodCred = Credential{APIKey: "tk_prod", Token: "t_prod", TokenExpiresAt: 100}
)

func inKeychain(p Profile) Profile {
	p.CredentialStore = KeychainStore
	return p
}

func TestAKeychainProfileKeepsNoSecretOnDisk(t *testing.T) {
	ctx := context.Background()
	s, k := keychainStore(t)
	if err := s.Save(ctx, "prod", inKeychain(prod), prodCred); err != nil {
		t.Fatal(err)
	}
	var kept Credential
	if err := json.Unmarshal([]byte(k.secrets["prod"]), &kept); err != nil || kept != prodCred {
		t.Fatalf("the keychain holds %q", k.secrets["prod"])
	}
	if _, err := os.Stat(s.CredentialsPath()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("credentials.json was written: %v", err)
	}
	config := readJSON(t, s.ConfigPath())
	if got := config["profiles"].(map[string]any)["prod"].(map[string]any)["credential_store"]; got != "keychain" {
		t.Fatalf("config.json: %v", config)
	}
	raw, _ := os.ReadFile(s.ConfigPath())
	if strings.Contains(string(raw), "tk_prod") || strings.Contains(string(raw), "t_prod") {
		t.Fatalf("config.json holds a secret: %s", raw)
	}
	p, c, ok, err := s.Get(ctx, "prod")
	if err != nil || !ok || p != inKeychain(prod) || c != prodCred {
		t.Fatalf("got %+v %+v %v %v", p, c, ok, err)
	}
	if _, creds, names, err := s.Load(ctx); err != nil || len(names) != 1 || creds.Profiles["prod"] != prodCred {
		t.Fatalf("load: %+v %v %v", creds, names, err)
	}
	if got := s.Location("prod", p); got != "the fake keychain, account prod" {
		t.Fatalf("location %q", got)
	}
	if got := s.Location("dev", Profile{}); got != s.CredentialsPath() {
		t.Fatalf("location of a file profile %q", got)
	}
}

// A profile that moves to the keychain leaves nothing in credentials.json,
// once the keychain holds its credential, and the file goes when it keeps
// nothing more; a profile that moves back leaves nothing in the keychain.
func TestSwitchingTheStoreOfAProfile(t *testing.T) {
	ctx := context.Background()
	s, k := keychainStore(t)
	if err := s.Save(ctx, "prod", prod, prodCred); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, "dev", Profile{APIURL: "http://d", Tenant: "d"}, Credential{Token: "t_dev"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, "prod", inKeychain(prod), prodCred); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(s.CredentialsPath())
	if strings.Contains(string(raw), "tk_prod") || !strings.Contains(string(raw), "t_dev") {
		t.Fatalf("credentials.json after prod moved: %s", raw)
	}
	if err := s.Save(ctx, "dev", inKeychain(Profile{APIURL: "http://d", Tenant: "d"}), Credential{Token: "t_dev"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.CredentialsPath()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("credentials.json is still there with no credential: %v", err)
	}
	if len(k.secrets) != 2 {
		t.Fatalf("the keychain holds %v", k.secrets)
	}
	// Back to the file; the empty store is written as before.
	file := prod
	file.CredentialStore = FileStore
	if err := s.Save(ctx, "prod", file, prodCred); err != nil {
		t.Fatal(err)
	}
	if _, ok := k.secrets["prod"]; ok {
		t.Fatal("the keychain still holds the credential of prod")
	}
	p, c, _, err := s.Get(ctx, "prod")
	if err != nil || p != prod || c != prodCred {
		t.Fatalf("got %+v %+v %v", p, c, err)
	}
	if _, ok := readJSON(t, s.ConfigPath())["profiles"].(map[string]any)["prod"].(map[string]any)["credential_store"]; ok {
		t.Fatal("a profile of the file store names it in config.json")
	}
}

// When the keychain cannot keep the credential, nothing changes: the
// profile stays where it was, with the credential it had.
func TestAKeychainThatFailsChangesNothing(t *testing.T) {
	ctx := context.Background()
	s, k := keychainStore(t)
	if err := s.Save(ctx, "prod", prod, prodCred); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(s.ConfigPath())
	k.failSet = errLocked
	if err := s.Save(ctx, "prod", inKeychain(prod), Credential{APIKey: "tk_new"}); !errors.Is(err, errLocked) {
		t.Fatalf("got %v", err)
	}
	after, _ := os.ReadFile(s.ConfigPath())
	p, c, _, err := s.Get(ctx, "prod")
	if string(before) != string(after) || err != nil || p != prod || c != prodCred {
		t.Fatalf("the failed save changed the profile: %+v %+v %v", p, c, err)
	}
}

// A credential that cannot be removed from the store the profile left is
// reported, after the profile is saved where it now is.
func TestALeftoverCredentialIsReported(t *testing.T) {
	ctx := context.Background()
	s, k := keychainStore(t)
	if err := s.Save(ctx, "prod", inKeychain(prod), prodCred); err != nil {
		t.Fatal(err)
	}
	k.failDelete = errLocked
	err := s.Save(ctx, "prod", prod, prodCred)
	var leftover *LeftoverError
	if !errors.As(err, &leftover) || leftover.Profile != "prod" || leftover.Where != "the fake keychain, account prod" || !errors.Is(err, errLocked) {
		t.Fatalf("got %v", err)
	}
	if p, c, _, err := s.Get(ctx, "prod"); err != nil || p != prod || c != prodCred {
		t.Fatalf("the profile was not saved to the file: %+v %+v %v", p, c, err)
	}
}

func TestRenewedTokensOfAKeychainProfileGoToTheKeychain(t *testing.T) {
	ctx := context.Background()
	s, k := keychainStore(t)
	cred := Credential{APIKey: "tk_prod", Token: "old", TokenExpiresAt: 1}
	if err := s.Save(ctx, "prod", inKeychain(prod), cred); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_000_000, 0)
	ex := &exchanger{now: now}
	tokens := s.Tokens("prod", inKeychain(prod), cred, Renewal{Exchange: ex.exchange, Now: func() time.Time { return now }})
	token, err := tokens.Token(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, c, _, _ := s.Get(ctx, "prod"); c.Token != token || c.APIKey != "tk_prod" {
		t.Fatalf("stored %+v", c)
	}
	if !strings.Contains(k.secrets["prod"], token) {
		t.Fatalf("the keychain holds %q", k.secrets["prod"])
	}
	if _, err := os.Stat(s.CredentialsPath()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the renewal wrote credentials.json: %v", err)
	}
}

func TestLogoutAndDeleteOfAKeychainProfile(t *testing.T) {
	ctx := context.Background()
	s, k := keychainStore(t)
	_ = s.Save(ctx, "prod", inKeychain(prod), prodCred)
	_ = s.Save(ctx, "dev", inKeychain(Profile{APIURL: "http://d", Tenant: "d"}), Credential{Token: "t_dev"})
	if removed, err := s.Logout(ctx, "prod"); !removed || err != nil {
		t.Fatalf("logout: %v %v", removed, err)
	}
	if _, ok := k.secrets["prod"]; ok {
		t.Fatal("the keychain still holds the credential")
	}
	if p, c, ok, err := s.Get(ctx, "prod"); !ok || err != nil || p != inKeychain(prod) || !c.Empty() {
		t.Fatalf("after logout: %+v %+v %v %v", p, c, ok, err)
	}
	if removed, err := s.Logout(ctx, "prod"); removed || err != nil {
		t.Fatalf("a second logout: %v %v", removed, err)
	}
	if err := s.Delete(ctx, "dev"); err != nil {
		t.Fatal(err)
	}
	if len(k.secrets) != 0 {
		t.Fatalf("the keychain holds %v", k.secrets)
	}
	// A keychain that cannot delete keeps the profile, so that no secret
	// outlives it.
	_ = s.Save(ctx, "prod", inKeychain(prod), prodCred)
	k.failDelete = errLocked
	if err := s.Delete(ctx, "prod"); !errors.Is(err, errLocked) {
		t.Fatalf("got %v", err)
	}
	if _, _, ok, _ := s.Get(ctx, "prod"); !ok {
		t.Fatal("the profile went, and its credential stayed in the keychain")
	}
}

func TestKeychainProfilesThatCannotBeUsed(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name string
		do   func(t *testing.T) error
		want error
	}{
		{"no keychain to save to", func(t *testing.T) error {
			return NewStore(t.TempDir()).Save(ctx, "prod", inKeychain(prod), prodCred)
		}, ErrNoKeychain},
		{"no keychain to read from", func(t *testing.T) error {
			root := t.TempDir()
			_ = NewStore(root, WithKeychain(newFakeKeychain())).Save(ctx, "prod", inKeychain(prod), prodCred)
			_, _, _, err := NewStore(root).Get(ctx, "prod")
			return err
		}, ErrNoKeychain},
		{"a store cs does not know", func(t *testing.T) error {
			s, _ := keychainStore(t)
			return s.Save(ctx, "prod", Profile{APIURL: "http://p", Tenant: "p", CredentialStore: "vault"}, prodCred)
		}, ErrUnknownStore},
		{"a keychain that cannot be read", func(t *testing.T) error {
			s, k := keychainStore(t)
			_ = s.Save(ctx, "prod", inKeychain(prod), prodCred)
			k.failGet = errLocked
			_, _, _, err := s.Get(ctx, "prod")
			return err
		}, errLocked},
		{"an item that is not a credential", func(t *testing.T) error {
			s, k := keychainStore(t)
			_ = s.Save(ctx, "prod", inKeychain(prod), prodCred)
			k.secrets["prod"] = "{not json"
			_, _, _, err := s.Get(ctx, "prod")
			return err
		}, ErrInvalidKeychainItem},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.do(t); !errors.Is(err, tt.want) {
				t.Fatalf("got %v, want %v", err, tt.want)
			}
		})
	}
}

func TestParseCredentialStore(t *testing.T) {
	tests := []struct {
		in   string
		want CredentialStore
		err  bool
	}{
		{"", "", false},
		{"file", FileStore, false},
		{"keychain", KeychainStore, false},
		{"Keychain", "", true},
		{"vault", "", true},
	}
	for _, tt := range tests {
		got, err := ParseCredentialStore(tt.in)
		if got != tt.want || (err != nil) != tt.err {
			t.Errorf("%q: %q %v", tt.in, got, err)
		}
		if err != nil && (!errors.Is(err, ErrUnknownStore) || !strings.Contains(err.Error(), "file or keychain")) {
			t.Errorf("%q: %v", tt.in, err)
		}
	}
	if (Profile{}).KeptIn() != FileStore || inKeychain(prod).KeptIn() != KeychainStore {
		t.Fatal("KeptIn")
	}
}

// The session of the cs without profiles becomes a profile of the file
// store, as before, with a keychain or without.
func TestMigrateKeepsTheFileStore(t *testing.T) {
	s, k := keychainStore(t)
	writeLegacy(t, s, `{"api_url":"http://localhost:8080","tenant":"acme","token":"tok","credential":"tk_abc"}`)
	if m, err := s.Migrate(); err != nil || m.Profile != DefaultName {
		t.Fatalf("got %+v %v", m, err)
	}
	p, c, ok, err := s.Get(context.Background(), DefaultName)
	if err != nil || !ok || p.KeptIn() != FileStore || c.APIKey != "tk_abc" || k.calls != 0 {
		t.Fatalf("got %+v %+v %v %v, %d keychain calls", p, c, ok, err, k.calls)
	}
}
