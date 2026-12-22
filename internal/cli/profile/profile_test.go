package profile

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	return NewStore(t.TempDir())
}

func mode(t *testing.T, path string) fs.FileMode {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode().Perm()
}

func readJSON(t *testing.T, path string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestSaveAndGet(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	if _, _, ok, err := s.Get(ctx, DefaultName); ok || err != nil {
		t.Fatalf("a profile before any login: %v %v", ok, err)
	}
	p := Profile{APIURL: "https://sous.example.com", GatewayURL: "https://web.example.com", Tenant: "acme", Namespace: "pay", TokenURL: "https://tikti.example.com/v1/oauth2/token"}
	c := Credential{APIKey: "tk_1", Token: "t1", TokenExpiresAt: 100}
	if err := s.Save(ctx, "prod", p, c); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, DefaultName, Profile{APIURL: "http://localhost:8080", Tenant: "dev"}, Credential{Token: "t0"}); err != nil {
		t.Fatal(err)
	}
	gotP, gotC, ok, err := s.Get(ctx, "prod")
	if err != nil || !ok || gotP != p || gotC != c {
		t.Fatalf("got %+v %+v %v %v", gotP, gotC, ok, err)
	}
	if _, creds, names, err := s.Load(ctx); err != nil || !reflect.DeepEqual(names, []string{DefaultName, "prod"}) || creds.Profiles["prod"] != c {
		t.Fatalf("names %v %v", names, err)
	}

	// The credential is in its own file, which only the user can read, and
	// the configuration holds no secret.
	for _, path := range []string{s.ConfigPath(), s.CredentialsPath()} {
		if m := mode(t, path); m != 0o600 {
			t.Errorf("%s has mode %v", path, m)
		}
	}
	if m := mode(t, s.Dir()); m != 0o700 {
		t.Errorf("%s has mode %v", s.Dir(), m)
	}
	config, _ := os.ReadFile(s.ConfigPath())
	if strings.Contains(string(config), "tk_1") || strings.Contains(string(config), `"t1"`) {
		t.Fatalf("config.json holds a secret:\n%s", config)
	}
	creds := readJSON(t, s.CredentialsPath())
	if creds["profiles"].(map[string]any)["prod"].(map[string]any)["api_key"] != "tk_1" {
		t.Fatalf("credentials.json: %v", creds)
	}
	// Nothing is left of the files written on the way.
	entries, _ := os.ReadDir(s.Dir())
	if len(entries) != 2 {
		t.Fatalf("the directory holds %d files", len(entries))
	}
}

func TestSaveCredentialKeepsTheOtherProfiles(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	_ = s.Save(ctx, "a", Profile{APIURL: "http://a", Tenant: "a"}, Credential{Token: "ta"})
	_ = s.Save(ctx, "b", Profile{APIURL: "http://b", Tenant: "b"}, Credential{Token: "tb"})
	if err := s.SaveCredential(ctx, "a", Credential{Token: "ta2", TokenExpiresAt: 5}); err != nil {
		t.Fatal(err)
	}
	_, a, _, _ := s.Get(ctx, "a")
	_, b, _, _ := s.Get(ctx, "b")
	if a.Token != "ta2" || a.TokenExpiresAt != 5 || b.Token != "tb" {
		t.Fatalf("a %+v b %+v", a, b)
	}
}

func TestLogoutKeepsWhereTheProfileGoes(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	p := Profile{APIURL: "http://a", Tenant: "a"}
	_ = s.Save(ctx, "a", p, Credential{APIKey: "k", Token: "t"})
	if removed, err := s.Logout(ctx, "a"); !removed || err != nil {
		t.Fatalf("logout: %v %v", removed, err)
	}
	gotP, gotC, ok, err := s.Get(ctx, "a")
	if !ok || err != nil || gotP != p || !gotC.Empty() {
		t.Fatalf("after logout: %+v %+v %v %v", gotP, gotC, ok, err)
	}
	if removed, err := s.Logout(ctx, "a"); removed || err != nil {
		t.Fatalf("a second logout: %v %v", removed, err)
	}
	if removed, err := s.Logout(ctx, "nobody"); removed || err != nil {
		t.Fatalf("the logout of an unknown profile: %v %v", removed, err)
	}
}

func TestFilesThatCannotBeRead(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	if err := os.MkdirAll(s.Dir(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.ConfigPath(), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, _, err := s.Get(ctx, DefaultName)
	var invalid *InvalidFileError
	if !errors.As(err, &invalid) || invalid.Path != s.ConfigPath() || !strings.Contains(err.Error(), "config.json is not valid JSON") {
		t.Fatalf("got %v", err)
	}

	none := NewStore("")
	if _, _, _, err := none.Get(ctx, DefaultName); !errors.Is(err, ErrNoConfigDir) {
		t.Fatalf("a store without a directory: %v", err)
	}
	if err := none.Save(ctx, DefaultName, Profile{}, Credential{}); !errors.Is(err, ErrNoConfigDir) {
		t.Fatalf("a store without a directory: %v", err)
	}
}

func writeLegacy(t *testing.T, s *Store, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(s.LegacyPath()), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.LegacyPath(), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateTurnsTheOldSessionIntoTheDefaultProfile(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	writeLegacy(t, s, `{"api_url":"http://localhost:8080","tenant":"acme-dev","token":"tok","token_expires_at":1797559819,
		"token_url":"http://127.0.0.1:18081/v1/oauth2/token","credential":"tk_abc"}`)
	m, err := s.Migrate()
	if err != nil || m.From != s.LegacyPath() || m.Profile != DefaultName {
		t.Fatalf("got %+v %v", m, err)
	}
	p, c, ok, err := s.Get(ctx, DefaultName)
	wantP := Profile{APIURL: "http://localhost:8080", Tenant: "acme-dev", TokenURL: "http://127.0.0.1:18081/v1/oauth2/token"}
	wantC := Credential{APIKey: "tk_abc", Token: "tok", TokenExpiresAt: 1797559819}
	if err != nil || !ok || p != wantP || c != wantC {
		t.Fatalf("got %+v %+v %v %v", p, c, ok, err)
	}
	// The credential is kept in one place only.
	if _, err := os.Stat(s.LegacyPath()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the old session is still there: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(s.LegacyPath())); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the empty old directory is still there: %v", err)
	}
	if m, err := s.Migrate(); m.From != "" || err != nil {
		t.Fatalf("a second migration: %+v %v", m, err)
	}
}

func TestMigrateLeavesWhatItCannotUse(t *testing.T) {
	tests := []struct {
		name, legacy, want string
	}{
		{"not JSON", "{", "is not valid JSON"},
		{"no tenant", `{"api_url":"http://x","token":"t"}`, "names no api_url or no tenant"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newStore(t)
			writeLegacy(t, s, tt.legacy)
			if _, err := s.Migrate(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v", err)
			}
			if _, err := os.Stat(s.LegacyPath()); err != nil {
				t.Fatalf("the old session is gone: %v", err)
			}
			if _, err := os.Stat(s.ConfigPath()); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("a profile was written: %v", err)
			}
		})
	}
}

func TestMigrateDoesNothingOnceThereAreProfiles(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	_ = s.Save(ctx, "prod", Profile{APIURL: "http://p", Tenant: "p"}, Credential{Token: "t"})
	writeLegacy(t, s, `{"api_url":"http://old","tenant":"old","token":"t"}`)
	if m, err := s.Migrate(); m.From != "" || err != nil {
		t.Fatalf("got %+v %v", m, err)
	}
	if _, _, ok, _ := s.Get(ctx, DefaultName); ok {
		t.Fatal("the old session overwrote the profiles")
	}
	if _, err := os.Stat(s.LegacyPath()); err != nil {
		t.Fatalf("the old session was removed: %v", err)
	}
	if m, err := NewStore("").Migrate(); m.From != "" || err != nil {
		t.Fatalf("a store without a directory: %+v %v", m, err)
	}
	if m, err := newStore(t).Migrate(); m.From != "" || err != nil {
		t.Fatalf("nothing to migrate: %+v %v", m, err)
	}
}

func TestUseAndCurrent(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	if got, err := s.Current(); got != DefaultName || err != nil {
		t.Fatalf("before any profile: %q %v", got, err)
	}
	_ = s.Save(ctx, "prod", Profile{APIURL: "http://p", Tenant: "p"}, Credential{Token: "t"})
	if err := s.Use("staging"); !errors.Is(err, ErrNoProfile) {
		t.Fatalf("a profile that does not exist: %v", err)
	}
	if err := s.Use("prod"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Current(); got != "prod" {
		t.Fatalf("current %q", got)
	}
	config := readJSON(t, s.ConfigPath())
	if config["current_profile"] != "prod" {
		t.Fatalf("config.json: %v", config)
	}
	_ = s.Save(ctx, DefaultName, Profile{APIURL: "http://d", Tenant: "d"}, Credential{Token: "t"})
	if err := s.Use(DefaultName); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Current(); got != DefaultName {
		t.Fatalf("current %q", got)
	}
	if _, ok := readJSON(t, s.ConfigPath())["current_profile"]; ok {
		t.Fatal("the default profile is written as current")
	}
}

func TestDelete(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	_ = s.Save(ctx, "prod", Profile{APIURL: "http://p", Tenant: "p"}, Credential{APIKey: "k", Token: "t"})
	_ = s.Save(ctx, "dev", Profile{APIURL: "http://d", Tenant: "d"}, Credential{Token: "t2"})
	_ = s.Use("prod")
	if err := s.Delete(ctx, "prod"); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, _ := s.Get(ctx, "prod"); ok {
		t.Fatal("the profile is still there")
	}
	raw, _ := os.ReadFile(s.CredentialsPath())
	if strings.Contains(string(raw), `"k"`) {
		t.Fatalf("its key is still there: %s", raw)
	}
	if got, _ := s.Current(); got != DefaultName {
		t.Fatalf("current %q after the delete of the current profile", got)
	}
	if _, c, ok, _ := s.Get(ctx, "dev"); !ok || c.Token != "t2" {
		t.Fatal("the delete took another profile")
	}
	if err := s.Delete(ctx, "prod"); !errors.Is(err, ErrNoProfile) {
		t.Fatalf("a second delete: %v", err)
	}
}
