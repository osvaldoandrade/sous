package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/api"
)

const testAPIKey = "tk_live_key"

// fakeInstallation stands for the two services a login talks to: Tikti, which
// exchanges the API key for tokens, and the control plane, which says where
// Tikti is and whether it accepts a token.
type fakeInstallation struct {
	*httptest.Server
	mu        sync.Mutex
	exchanges int
	issued    map[string]bool
	seen      []string // Authorization headers of the other requests
	tenant    string
	lifetime  int
}

func newFakeInstallation(t *testing.T) *fakeInstallation {
	t.Helper()
	f := &fakeInstallation{issued: map[string]bool{}, tenant: "acme-dev", lifetime: 600}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/auth/provider":
			_ = json.NewEncoder(w).Encode(api.LoginInfo{Provider: "tikti", Issuer: f.URL, TokenURL: f.URL + "/v1/oauth2/token", Audience: "sous"})
		case "/v1/oauth2/token":
			if r.Method != http.MethodPost || r.PostFormValue("grant_type") != "client_credentials" || r.PostFormValue("client_secret") != testAPIKey {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
				return
			}
			f.exchanges++
			token := fmt.Sprintf("token-%d", f.exchanges)
			f.issued[token] = true
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": token, "expires_in": f.lifetime, "token_type": "Bearer"})
		case "/v1/auth/whoami":
			token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !f.issued[token] {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":{"code":"CS_AUTHN_INVALID_TOKEN","message":"token was not issued for this audience"}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(api.Whoami{Sub: "apikey:ak_1", Tenant: f.tenant, Roles: []string{"cs:function:read", "cs:function:create"}, ExpiresAt: 4102444800})
		default:
			f.seen = append(f.seen, r.Header.Get("Authorization"))
			_, _ = w.Write([]byte(`{"chunks":[],"cursor":"0"}`))
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeInstallation) exchanged() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.exchanges
}

// session is a test's view of the CLI: its own configuration directory, a
// clock it can move, and what the commands printed.
type session struct {
	t      *testing.T
	now    time.Time
	out    bytes.Buffer
	errOut bytes.Buffer
}

func newSession(t *testing.T) *session {
	t.Helper()
	setupConfigHome(t)
	t.Setenv("CS_TOKEN", "")
	t.Setenv("CS_CREDENTIAL", "")
	s := &session{t: t, now: time.Unix(1_800_000_000, 0)}
	prevNow, prevOut, prevErr, prevIn, prevPrompt := authNow, authStdout, authStderr, authStdin, authPrompt
	authNow = func() time.Time { return s.now }
	authStdout, authStderr, authStdin = &s.out, &s.errOut, strings.NewReader("")
	authPrompt = func(string) ([]byte, bool, error) { return nil, false, nil }
	t.Cleanup(func() {
		authNow, authStdout, authStderr, authStdin, authPrompt = prevNow, prevOut, prevErr, prevIn, prevPrompt
	})
	return s
}

func (s *session) keyFile(key string) string {
	s.t.Helper()
	path := filepath.Join(s.t.TempDir(), "key")
	if err := os.WriteFile(path, []byte(key+"\n"), 0o600); err != nil {
		s.t.Fatal(err)
	}
	return path
}

func (s *session) stored() authConfig {
	s.t.Helper()
	cfg, err := readAuthConfig()
	if err != nil {
		s.t.Fatalf("no session stored: %v", err)
	}
	return cfg
}

func (s *session) wantNoSession() {
	s.t.Helper()
	if cfg, err := readAuthConfig(); err == nil {
		s.t.Fatalf("a session was stored: %+v", cfg)
	}
}

// jwt builds an unsigned token with the given expiry; the CLI only reads it.
func jwt(exp int64) string {
	segment := func(v any) string {
		raw, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	return segment(map[string]any{"alg": "RS256"}) + "." + segment(map[string]any{"exp": exp, "tid": "acme-dev"}) + ".sig"
}

func TestLoginWithAnAPIKeyStoresAVerifiedSession(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	if err := handleAuth([]string{"login", "--api-url", f.URL + "/", "--credential-file", s.keyFile(testAPIKey)}); err != nil {
		t.Fatalf("login: %v", err)
	}
	cfg := s.stored()
	want := authConfig{
		APIURL: f.URL, Tenant: "acme-dev", Token: "token-1", TokenExpiresAt: s.now.Unix() + 600,
		TokenURL: f.URL + "/v1/oauth2/token", Credential: testAPIKey,
	}
	if cfg != want {
		t.Fatalf("stored session = %+v, want %+v", cfg, want)
	}
	path, _ := authPath()
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the session file has mode %v (%v), want 0600", info.Mode().Perm(), err)
	}
	if leftovers, _ := filepath.Glob(filepath.Join(filepath.Dir(path), "auth-*.json")); len(leftovers) != 0 {
		t.Fatalf("temporary files were left behind: %v", leftovers)
	}
	if out := s.out.String(); !strings.Contains(out, "as apikey:ak_1 (tenant acme-dev)") || strings.Contains(out, testAPIKey) || strings.Contains(out, "token-1") {
		t.Fatalf("login printed %q", out)
	}
}

func TestLoginStoresNothingThatWasNotAccepted(t *testing.T) {
	cases := map[string]struct {
		args  func(f *fakeInstallation, s *session) []string
		setup func(f *fakeInstallation)
		want  string
		code  int
	}{
		"a key that Tikti refuses": {
			args: func(f *fakeInstallation, s *session) []string {
				return []string{"--api-url", f.URL, "--credential-file", s.keyFile("tk_revoked")}
			},
			want: "Tikti refused the API key", code: 1,
		},
		"a token that Sous refuses": {
			args: func(f *fakeInstallation, s *session) []string {
				return []string{"--api-url", f.URL, "--token", "token-of-another-audience"}
			},
			want: "refused the token: CS_AUTHN_INVALID_TOKEN token was not issued for this audience", code: 1,
		},
		"a key of another tenant than the one asked for": {
			args: func(f *fakeInstallation, s *session) []string {
				return []string{"--api-url", f.URL, "--tenant", "globex-dev", "--credential-file", s.keyFile(testAPIKey)}
			},
			want: `the login is for tenant "acme-dev", not "globex-dev"`, code: 1,
		},
		"no key at all": {
			args: func(f *fakeInstallation, s *session) []string { return []string{"--api-url", f.URL} },
			want: "no API key given", code: 1,
		},
		"an unreachable control plane": {
			args: func(f *fakeInstallation, s *session) []string {
				return []string{"--api-url", "http://127.0.0.1:1", "--credential-file", s.keyFile(testAPIKey)}
			},
			want: "could not reach the control plane at http://127.0.0.1:1", code: 2,
		},
		"both ways to log in at once": {
			args: func(f *fakeInstallation, s *session) []string {
				return []string{"--api-url", f.URL, "--token", "x", "--credential-file", s.keyFile(testAPIKey)}
			},
			want: "pass one", code: 1,
		},
		"an address that is not a URL": {
			args: func(f *fakeInstallation, s *session) []string {
				return []string{"--api-url", "localhost:8080", "--credential-file", s.keyFile(testAPIKey)}
			},
			want: "--api-url must be an http or https URL", code: 1,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f, s := newFakeInstallation(t), newSession(t)
			err := handleAuth(append([]string{"login"}, tc.args(f, s)...))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("login = %v, want an error with %q", err, tc.want)
			}
			if got := exitCodeFor(err); got != tc.code {
				t.Fatalf("exit code %d, want %d (%v)", got, tc.code, err)
			}
			s.wantNoSession()
		})
	}
}

func TestLoginKeepsTheSessionOfAFailedSecondLogin(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--credential-file", s.keyFile(testAPIKey)}); err != nil {
		t.Fatal(err)
	}
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--credential-file", s.keyFile("tk_wrong")}); err == nil {
		t.Fatal("a login with a wrong key succeeded")
	}
	if cfg := s.stored(); cfg.Credential != testAPIKey {
		t.Fatalf("the failed login replaced the session: %+v", cfg)
	}
}

func TestLoginReadsTheKeyFromWhereItIsGiven(t *testing.T) {
	t.Run("environment", func(t *testing.T) {
		f, s := newFakeInstallation(t), newSession(t)
		t.Setenv("CS_CREDENTIAL", testAPIKey)
		// The key keeps the session alive, so it wins over a token.
		t.Setenv("CS_TOKEN", "token-from-env")
		if err := handleAuth([]string{"login", "--api-url", f.URL}); err != nil {
			t.Fatal(err)
		}
		if cfg := s.stored(); cfg.Credential != testAPIKey || cfg.Token != "token-1" {
			t.Fatalf("stored session = %+v", cfg)
		}
	})
	t.Run("standard input", func(t *testing.T) {
		f, s := newFakeInstallation(t), newSession(t)
		authStdin = strings.NewReader("  " + testAPIKey + "\n")
		if err := handleAuth([]string{"login", "--api-url", f.URL}); err != nil {
			t.Fatal(err)
		}
		if cfg := s.stored(); cfg.Credential != testAPIKey {
			t.Fatalf("stored session = %+v", cfg)
		}
	})
	t.Run("terminal", func(t *testing.T) {
		f, s := newFakeInstallation(t), newSession(t)
		var asked string
		authPrompt = func(prompt string) ([]byte, bool, error) {
			asked = prompt
			return []byte(testAPIKey), true, nil
		}
		if err := handleAuth([]string{"login", "--api-url", f.URL}); err != nil {
			t.Fatal(err)
		}
		// The prompt names where the key goes.
		if host := strings.TrimPrefix(f.URL, "http://"); !strings.Contains(asked, host) {
			t.Fatalf("the prompt %q does not name %s", asked, host)
		}
		if cfg := s.stored(); cfg.Credential != testAPIKey {
			t.Fatalf("stored session = %+v", cfg)
		}
	})
	t.Run("the Tikti the user names", func(t *testing.T) {
		f, s := newFakeInstallation(t), newSession(t)
		control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/auth/provider" {
				t.Error("the control plane was asked where Tikti is")
			}
			r2 := r.Clone(r.Context())
			f.Config.Handler.ServeHTTP(w, r2)
		}))
		defer control.Close()
		if err := handleAuth([]string{"login", "--api-url", control.URL, "--tikti-url", f.URL + "/", "--credential-file", s.keyFile(testAPIKey)}); err != nil {
			t.Fatal(err)
		}
		if cfg := s.stored(); cfg.TokenURL != f.URL+"/v1/oauth2/token" || cfg.APIURL != control.URL {
			t.Fatalf("stored session = %+v", cfg)
		}
	})
}

func TestLoginWithATokenFromTheEnvironment(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	token := jwt(s.now.Unix() + 3600)
	f.issued[token] = true
	t.Setenv("CS_TOKEN", token)
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--tenant", "acme-dev"}); err != nil {
		t.Fatal(err)
	}
	cfg := s.stored()
	if cfg.Token != token || cfg.TokenExpiresAt != s.now.Unix()+3600 || cfg.Credential != "" || cfg.TokenURL != "" {
		t.Fatalf("stored session = %+v", cfg)
	}
	if !strings.Contains(s.out.String(), "the token expires at") {
		t.Fatalf("login did not say when the token expires: %q", s.out.String())
	}
	if f.exchanged() != 0 {
		t.Fatal("a login with a token asked Tikti for another")
	}
}

func TestTheKeyIsNotSentToWhereTiktiRedirects(t *testing.T) {
	s := newSession(t)
	var got []string
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		got = append(got, r.PostFormValue("client_secret"))
	}))
	defer elsewhere.Close()
	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer redirecting.Close()
	err := handleAuth([]string{"login", "--api-url", "http://127.0.0.1:1", "--tikti-url", redirecting.URL, "--credential-file", s.keyFile(testAPIKey)})
	if err == nil || len(got) != 0 {
		t.Fatalf("login = %v, the other server received %q", err, got)
	}
}

func TestASessionWithAKeyRenewsItsToken(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--credential-file", s.keyFile(testAPIKey)}); err != nil {
		t.Fatal(err)
	}
	load := func() authConfig {
		t.Helper()
		cfg, err := loadAuthConfig()
		if err != nil {
			t.Fatalf("load the session: %v", err)
		}
		return cfg
	}
	// Well before the expiry the stored token is used as it is.
	s.now = s.now.Add(600*time.Second - renewBefore - time.Second)
	if cfg := load(); cfg.Token != "token-1" || f.exchanged() != 1 {
		t.Fatalf("token %q after %d exchanges, want the first token", cfg.Token, f.exchanged())
	}
	// Close to it, the key gives another one, which is stored.
	s.now = s.now.Add(time.Second)
	if cfg := load(); cfg.Token != "token-2" || cfg.TokenExpiresAt != s.now.Unix()+600 {
		t.Fatalf("session after the renewal = %+v", cfg)
	}
	if cfg := s.stored(); cfg.Token != "token-2" || cfg.Credential != testAPIKey {
		t.Fatalf("stored session after the renewal = %+v", cfg)
	}
	if load(); f.exchanged() != 2 {
		t.Fatalf("%d exchanges, want 2: the renewed token was not reused", f.exchanged())
	}
	// A command that keeps running takes the token of the moment.
	old := load()
	s.now = s.now.Add(time.Hour)
	if token, err := old.currentToken(context.Background()); err != nil || token != "token-3" {
		t.Fatalf("token of a long command = %q, %v", token, err)
	}
}

func TestFollowingLogsOutlivesTheToken(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--credential-file", s.keyFile(testAPIKey)}); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadAuthConfig()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, _, err := fetchLogChunks(t.Context(), cfg, "act_1", 0, 10); err != nil {
			t.Fatal(err)
		}
		s.now = s.now.Add(15 * time.Minute)
	}
	if want := []string{"Bearer token-1", "Bearer token-2"}; strings.Join(f.seen, ",") != strings.Join(want, ",") {
		t.Fatalf("the requests carried %q, want %q", f.seen, want)
	}
}

func TestARevokedKeyEndsTheSessionWithAnExplanation(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--credential-file", s.keyFile(testAPIKey)}); err != nil {
		t.Fatal(err)
	}
	cfg := s.stored()
	cfg.Credential = "tk_revoked"
	if err := saveAuthConfig(cfg); err != nil {
		t.Fatal(err)
	}
	s.now = s.now.Add(time.Hour)
	_, err := loadAuthConfig()
	var cli *cliError
	if !errors.As(err, &cli) || cli.Kind != kindClient || !strings.Contains(err.Error(), "Tikti refused the API key") || !strings.Contains(err.Error(), "cs auth login") {
		t.Fatalf("load with a revoked key = %v", err)
	}
	if strings.Contains(err.Error(), "tk_revoked") {
		t.Fatalf("the error shows the key: %v", err)
	}
}

func TestTiktiOutOfReachIsNotARefusedKey(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--credential-file", s.keyFile(testAPIKey)}); err != nil {
		t.Fatal(err)
	}
	cfg := s.stored()
	cfg.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	if err := saveAuthConfig(cfg); err != nil {
		t.Fatal(err)
	}
	s.now = s.now.Add(time.Hour)
	_, err := loadAuthConfig()
	if err == nil || exitCodeFor(err) != 2 || !strings.Contains(err.Error(), "could not get an access token from Tikti") {
		t.Fatalf("load without Tikti = %v (exit %d)", err, exitCodeFor(err))
	}
	if kept := s.stored(); kept.Credential != testAPIKey || kept.Token != "token-1" {
		t.Fatalf("the session changed: %+v", kept)
	}
}

func TestASessionWithATokenOnlyEndsWhenTheTokenExpires(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	token := jwt(s.now.Unix() + 3600)
	f.issued[token] = true
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--token", token}); err != nil {
		t.Fatal(err)
	}
	s.now = s.now.Add(3599 * time.Second)
	if cfg, err := loadAuthConfig(); err != nil || cfg.Token != token {
		t.Fatalf("a second before the expiry: %v", err)
	}
	s.now = s.now.Add(time.Second)
	_, err := loadAuthConfig()
	if err == nil || !strings.Contains(err.Error(), "the access token expired at") || !strings.Contains(err.Error(), "cs auth login") {
		t.Fatalf("at the expiry: %v", err)
	}
	if f.exchanged() != 0 {
		t.Fatal("Tikti was asked for a token without a key")
	}
}

func TestWarnsWhenTheKeyTravelsWithoutTLS(t *testing.T) {
	s := newSession(t)
	prev := authClient
	authClient = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"access_token":"t","expires_in":600}`))}, nil
	})}
	t.Cleanup(func() { authClient = prev })
	for tokenURL, warned := range map[string]bool{
		"http://tikti.example.com/v1/oauth2/token":  true,
		"http://10.0.0.5:8080/v1/oauth2/token":      true,
		"https://tikti.example.com/v1/oauth2/token": false,
		"http://127.0.0.1:18081/v1/oauth2/token":    false,
		"http://localhost:18081/v1/oauth2/token":    false,
		"http://[::1]:18081/v1/oauth2/token":        false,
	} {
		s.errOut.Reset()
		cfg := authConfig{TokenURL: tokenURL, Credential: testAPIKey}
		if err := cfg.renew(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(s.errOut.String(), "without TLS"); got != warned {
			t.Errorf("%s: warning %v, want %v (%q)", tokenURL, got, warned, s.errOut.String())
		}
	}
}

// The control plane says where the key goes. Asked in the clear, anyone on the
// way could answer.
func TestWarnsWhenTiktiIsNamedWithoutTLS(t *testing.T) {
	s := newSession(t)
	prev := authClient
	authClient = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		answer := `{"token_url":"https://tikti.example.com/v1/oauth2/token"}`
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(answer))}, nil
	})}
	t.Cleanup(func() { authClient = prev })
	for apiURL, warned := range map[string]bool{
		"http://sous.example.com":  true,
		"http://192.168.1.20:8080": true,
		"https://sous.example.com": false,
		"http://localhost:8080":    false,
		"http://127.0.0.1:8080":    false,
	} {
		s.errOut.Reset()
		tokenURL, err := tokenEndpoint(t.Context(), apiURL, "")
		if err != nil || tokenURL != "https://tikti.example.com/v1/oauth2/token" {
			t.Fatalf("%s: token endpoint %q, %v", apiURL, tokenURL, err)
		}
		if got := strings.Contains(s.errOut.String(), "without TLS"); got != warned {
			t.Errorf("%s: warning %v, want %v (%q)", apiURL, got, warned, s.errOut.String())
		}
		// Named by the user, Tikti does not depend on that answer.
		s.errOut.Reset()
		if _, err := tokenEndpoint(t.Context(), apiURL, "https://tikti.example.com"); err != nil || s.errOut.Len() != 0 {
			t.Errorf("%s with --tikti-url: %v, %q", apiURL, err, s.errOut.String())
		}
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWhoamiTokenAndLogout(t *testing.T) {
	f, s := newFakeInstallation(t), newSession(t)
	for _, command := range []string{"whoami", "token"} {
		if err := handleAuth([]string{command}); err == nil || !strings.Contains(err.Error(), "not logged in") || !strings.Contains(err.Error(), "cs auth login") {
			t.Fatalf("%s without a session = %v", command, err)
		}
	}
	if err := handleAuth([]string{"login", "--api-url", f.URL, "--credential-file", s.keyFile(testAPIKey)}); err != nil {
		t.Fatal(err)
	}
	s.out.Reset()
	if err := handleAuth([]string{"whoami"}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"subject: apikey:ak_1", "tenant:  acme-dev", "api_url: " + f.URL, "API key", "roles:   cs:function:read cs:function:create"} {
		if !strings.Contains(s.out.String(), want) {
			t.Fatalf("whoami printed %q, without %q", s.out.String(), want)
		}
	}
	if strings.Contains(s.out.String(), testAPIKey) || strings.Contains(s.out.String(), "token-1") {
		t.Fatalf("whoami printed a secret: %q", s.out.String())
	}
	s.out.Reset()
	if err := handleAuth([]string{"token"}); err != nil || s.out.String() != "token-1\n" {
		t.Fatalf("token printed %q, %v", s.out.String(), err)
	}
	if err := handleAuth([]string{"logout"}); err != nil {
		t.Fatal(err)
	}
	s.wantNoSession()
	if err := handleAuth([]string{"logout"}); err != nil {
		t.Fatalf("a second logout: %v", err)
	}
	if err := handleAuth(nil); err == nil {
		t.Fatal("auth without a subcommand succeeded")
	}
	if err := handleAuth([]string{"unknown"}); err == nil {
		t.Fatal("an unknown auth subcommand succeeded")
	}
}

func TestStoredSessionsThatCannotBeUsed(t *testing.T) {
	newSession(t)
	path, err := authPath()
	if err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"not JSON":                 "{",
		"no API URL":               `{"tenant":"acme-dev","token":"t"}`,
		"no tenant":                `{"api_url":"http://x","token":"t"}`,
		"neither token nor key":    `{"api_url":"http://x","tenant":"acme-dev"}`,
		"a key without its Tikti":  `{"api_url":"http://x","tenant":"acme-dev","credential":"k"}`,
		"a key and an empty token": `{"api_url":"http://x","tenant":"acme-dev","credential":"k","token_url":""}`,
	} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadAuthConfig(); err == nil || !strings.Contains(err.Error(), "cs auth login") {
			t.Errorf("%s: load = %v, want a hint to log in", name, err)
		}
	}
}

func TestTokenExpiry(t *testing.T) {
	for token, want := range map[string]int64{
		jwt(1_900_000_000): 1_900_000_000,
		"tok":              0,
		"a.b.c":            0,
		"a." + base64.RawURLEncoding.EncodeToString([]byte(`{"exp":"soon"}`)) + ".c": 0,
		"a." + base64.RawURLEncoding.EncodeToString([]byte(`{}`)) + ".c":             0,
	} {
		if got := tokenExpiry(token); got != want {
			t.Errorf("tokenExpiry(%q) = %d, want %d", token, got, want)
		}
	}
}
