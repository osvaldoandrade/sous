package cli

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
	"github.com/osvaldoandrade/sous/internal/cli/profile"
)

// whoami answers the whoami of the token with the subject apikey:1 of
// tenant acme, and refuses any other token.
func (f *fakeAPI) whoami(token string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes["GET /v1/auth/whoami"] = answer{status: 200, body: `{"sub":"apikey:1","tenant":"acme","roles":["cs:function:publish"],"expires_at":0}`}
	f.acceptedToken = token
}

func TestLoginWithAnAPIKeyStoresAVerifiedProfile(t *testing.T) {
	ctx := context.Background()
	fake := newFakeAPI(t)
	h := newHarness(t)
	token := jwt("apikey:1", h.now.Add(10*time.Minute))
	fake.tikti(token)
	fake.whoami(token)
	keyFile := filepath.Join(t.TempDir(), "key")
	writeFile(t, keyFile, "tk_good\n")
	out := h.ok("auth", "login", "--api-url", fake.srv.URL+"/", "--credential-file", keyFile, "-n", "payments")
	if !strings.Contains(out, "logged in to "+fake.srv.URL+" as apikey:1 (tenant acme), profile default") {
		t.Fatalf("printed %q", out)
	}
	p, cred, ok, err := profile.NewStore(h.config).Get(ctx, profile.DefaultName)
	wantP := profile.Profile{APIURL: fake.srv.URL, Tenant: "acme", Namespace: "payments", TokenURL: fake.srv.URL + "/v1/oauth2/token"}
	if err != nil || !ok || p != wantP {
		t.Fatalf("profile %+v %v %v", p, ok, err)
	}
	if cred.APIKey != "tk_good" || cred.Token != token || cred.TokenExpiresAt != h.now.Add(10*time.Minute).Unix() {
		t.Fatalf("credential %+v", cred)
	}
	if info, err := os.Stat(filepath.Join(h.config, "sous", "credentials.json")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("credentials.json: %v %v", info, err)
	}
	// The key went to Tikti with client_credentials, and the token to Sous.
	if body := fake.only("POST", "/v1/oauth2/token").Body; !strings.Contains(body, "grant_type=client_credentials") || !strings.Contains(body, "client_secret=tk_good") {
		t.Fatalf("exchange %q", body)
	}
	if got := fake.only("GET", "/v1/auth/whoami").bearer(); got != token {
		t.Fatalf("whoami with %q", got)
	}
	// whoami and token use the profile.
	who := h.ok("auth", "whoami")
	for _, want := range []string{"subject:   apikey:1", "tenant:    acme", "namespace: payments", "API key, the token is renewed", "cs:function:publish"} {
		if !strings.Contains(who, want) {
			t.Errorf("whoami %q lacks %q", who, want)
		}
	}
	if got := h.ok("auth", "token"); got != token+"\n" {
		t.Fatalf("token %q", got)
	}
}

// A login and a renewal with an API key store when the token expires as its
// exchange says: its expires_in from now. So a token that is not a JWT, or
// has no exp, is renewed ahead of time too, and an exp that says otherwise
// does not count.
func TestTheTokenOfAnAPIKeyExpiresWhenItsExchangeSays(t *testing.T) {
	claims := func(payload string) string {
		return "h." + base64.RawURLEncoding.EncodeToString([]byte(payload)) + ".s"
	}
	tests := []struct {
		name  string
		token string
	}{
		{"a token that is not a JWT", "opaque-token"},
		{"a JWT without exp", claims(`{"sub":"apikey:1"}`)},
		{"a JWT whose exp says otherwise", claims(`{"sub":"apikey:1","exp":4102444800}`)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			fake := newFakeAPI(t)
			h := newHarness(t)
			// The Tikti of the fake answers expires_in 600.
			fake.tikti(tt.token)
			fake.whoami(tt.token)
			keyFile := filepath.Join(t.TempDir(), "key")
			writeFile(t, keyFile, "tk_good\n")
			h.ok("auth", "login", "--api-url", fake.srv.URL, "--credential-file", keyFile)
			store := profile.NewStore(h.config)
			_, cred, _, err := store.Get(ctx, profile.DefaultName)
			if want := h.now.Add(10 * time.Minute).Unix(); err != nil || cred.Token != tt.token || cred.TokenExpiresAt != want {
				t.Fatalf("the login stored %+v (%v), want the token to expire at %d", cred, err, want)
			}

			// Half a minute before that, the next command renews the token.
			h.now = h.now.Add(9*time.Minute + 30*time.Second)
			renewed := "renewed-" + tt.token
			fake.tikti(renewed)
			fake.on("GET", nsPath+"/functions", 200, `{"items":[],"next_cursor":""}`)
			h.ok("fn", "list")
			if got := fake.only("GET", nsPath+"/functions").bearer(); got != renewed {
				t.Fatalf("the call carried %q", got)
			}
			_, cred, _, err = store.Get(ctx, profile.DefaultName)
			if want := h.now.Add(10 * time.Minute).Unix(); err != nil || cred.Token != renewed || cred.TokenExpiresAt != want {
				t.Fatalf("the renewal stored %+v (%v), want the token to expire at %d", cred, err, want)
			}
		})
	}
}

// cs auth token says when its token expires as what gave the token knows it:
// the profile that stores it, or the exchange of the key of CS_CREDENTIAL.
// Only a token given as it is, in CS_TOKEN, has to say so itself.
func TestAuthTokenSaysWhenTheTokenExpires(t *testing.T) {
	now := newHarness(t).now // the time of every harness
	tests := []struct {
		name string
		// stored is the credential of the profile, when the test has one.
		stored *profile.Credential
		env    map[string]string
		// exchanged is the token Tikti gives for the key tk_good.
		exchanged string
		want      accessToken
	}{
		{
			name:   "the token of a profile, with the expiry stored with it",
			stored: &profile.Credential{APIKey: "tk_good", Token: "opaque-token", TokenExpiresAt: now.Add(time.Hour).Unix()},
			want:   accessToken{Token: "opaque-token", ExpiresAt: now.Add(time.Hour).Unix()},
		},
		{
			name:   "the token of a profile, renewed",
			stored: &profile.Credential{APIKey: "tk_good", Token: "old", TokenExpiresAt: now.Add(30 * time.Second).Unix()},
			// The Tikti of the fake answers expires_in 600.
			exchanged: "renewed-token",
			want:      accessToken{Token: "renewed-token", ExpiresAt: now.Add(10 * time.Minute).Unix()},
		},
		{
			name:   "the token of a profile that does not say when it expires",
			stored: &profile.Credential{Token: "opaque-token"},
			want:   accessToken{Token: "opaque-token"},
		},
		{
			name:      "the token of the key of " + EnvCredential,
			env:       map[string]string{EnvCredential: "tk_good"},
			exchanged: "opaque-token",
			want:      accessToken{Token: "opaque-token", ExpiresAt: now.Add(10 * time.Minute).Unix()},
		},
		{
			name: "a JWT in " + EnvToken,
			env:  map[string]string{EnvToken: jwt("user:1", now.Add(5*time.Minute))},
			want: accessToken{Token: jwt("user:1", now.Add(5*time.Minute)), ExpiresAt: now.Add(5 * time.Minute).Unix()},
		},
		{
			name: "a token in " + EnvToken + " that is not a JWT",
			env:  map[string]string{EnvToken: "opaque-token"},
			want: accessToken{Token: "opaque-token"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			if tt.exchanged != "" {
				fake.tikti(tt.exchanged)
			}
			if tt.stored != nil {
				err := profile.NewStore(h.config).Save(context.Background(), profile.DefaultName,
					profile.Profile{APIURL: fake.srv.URL, Tenant: "acme", TokenURL: fake.srv.URL + "/v1/oauth2/token"}, *tt.stored)
				if err != nil {
					t.Fatal(err)
				}
			}
			h.env[EnvAPIURL], h.env[EnvTenant] = fake.srv.URL, "acme"
			for k, v := range tt.env {
				h.env[k] = v
			}
			var got accessToken
			if out := h.ok("auth", "token", "-o", "json"); json.Unmarshal([]byte(out), &got) != nil || got != tt.want {
				t.Fatalf("cs auth token printed %s, want %+v", out, tt.want)
			}
			if out := h.ok("auth", "token"); out != tt.want.Token+"\n" {
				t.Fatalf("cs auth token printed %q", out)
			}
		})
	}
}

// What is not accepted is not stored.
func TestLoginStoresNothingThatWasNotAccepted(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		env      map[string]string
		stdin    string
		wantCode int
		want     string
	}{
		{"a key Tikti refuses", []string{"--credential-file", "KEY:tk_bad"}, nil, "", failure.ExitUsage, "error: Tikti refused the API key"},
		{"a token Sous refuses", []string{"--token", "other"}, nil, "", failure.ExitUsage, "refused the token: CS_AUTHN_INVALID_TOKEN"},
		{"another tenant", []string{"--credential-file", "KEY:tk_good", "--tenant", "globex"}, nil, "", failure.ExitUsage, `the login is for tenant "acme", not "globex"`},
		{"no key", nil, nil, "", failure.ExitUsage, "no API key given"},
		{"a key file that is not there", []string{"--credential-file", "/nonexistent/key"}, nil, "", failure.ExitUsage, "could not read the API key"},
		{"an API URL that is not one", []string{"--api-url", "ftp://x", "--token", "t"}, nil, "", failure.ExitUsage, "--api-url must be an http or https URL"},
		{"a key from the environment Tikti refuses", nil, map[string]string{EnvCredential: "tk_bad"}, "", failure.ExitUsage, "Tikti refused the API key"},
		{"a key from standard input Tikti refuses", nil, nil, "tk_bad\n", failure.ExitUsage, "Tikti refused the API key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			token := jwt("apikey:1", h.now.Add(10*time.Minute))
			fake.tikti(token)
			fake.whoami(token)
			for k, v := range tt.env {
				h.env[k] = v
			}
			h.stdin = tt.stdin
			args := []string{"auth", "login", "--api-url", fake.srv.URL}
			for _, a := range tt.args {
				if key, ok := strings.CutPrefix(a, "KEY:"); ok {
					a = filepath.Join(t.TempDir(), "key")
					writeFile(t, a, key)
				}
				args = append(args, a)
			}
			if tt.name == "an API URL that is not one" {
				args = append([]string{"auth", "login"}, tt.args...)
			}
			r := h.run(args...)
			if r.code != tt.wantCode || !strings.Contains(r.stderr, tt.want) {
				t.Fatalf("exit %d: %q", r.code, r.stderr)
			}
			if _, err := os.Stat(filepath.Join(h.config, "sous", "config.json")); !os.IsNotExist(err) {
				t.Fatal("a profile was stored")
			}
		})
	}
}

func TestLoginWithATokenFromTheEnvironment(t *testing.T) {
	ctx := context.Background()
	fake := newFakeAPI(t)
	h := newHarness(t)
	token := jwt("user:1", h.now.Add(5*time.Minute))
	fake.whoami(token)
	h.env[EnvToken] = token
	if out := h.ok("auth", "login", "--api-url", fake.srv.URL, "--profile", "prod"); !strings.Contains(out, "the token expires at 2026-12-21T10:05:00Z") {
		t.Fatalf("printed %q", out)
	}
	_, cred, ok, _ := profile.NewStore(h.config).Get(ctx, "prod")
	if !ok || cred.APIKey != "" || cred.Token != token {
		t.Fatalf("credential %+v", cred)
	}
	if _, _, ok, _ := profile.NewStore(h.config).Get(ctx, profile.DefaultName); ok {
		t.Fatal("the login stored the default profile")
	}
}

func TestLoginWarnsOfWhatTravelsWithoutTLS(t *testing.T) {
	if host, plain := withoutTLS("http://sous.example.com:8080/x"); !plain || host != "sous.example.com:8080" {
		t.Fatalf("%q %v", host, plain)
	}
	for _, safe := range []string{"https://sous.example.com", "http://localhost:8080", "http://127.0.0.1:1", "http://[::1]:1"} {
		if _, plain := withoutTLS(safe); plain {
			t.Errorf("%s crosses the network in the clear", safe)
		}
	}
}

// A token about to expire is renewed with the API key before the call, and
// stored for the next command.
func TestAnExpiringTokenIsRenewedAndStored(t *testing.T) {
	ctx := context.Background()
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	store := profile.NewStore(h.config)
	p, cred, _, _ := store.Get(ctx, profile.DefaultName)
	cred.Token, cred.TokenExpiresAt = "old", h.now.Add(30*time.Second).Unix()
	if err := store.Save(ctx, profile.DefaultName, p, cred); err != nil {
		t.Fatal(err)
	}
	fresh := jwt("apikey:1", h.now.Add(10*time.Minute))
	fake.tikti(fresh)
	fake.on("GET", nsPath+"/functions", 200, `{"items":[],"next_cursor":""}`)
	h.ok("fn", "list")
	if got := fake.only("GET", nsPath+"/functions").bearer(); got != fresh {
		t.Fatalf("the call carried %q", got)
	}
	_, stored, _, _ := store.Get(ctx, profile.DefaultName)
	if stored.Token != fresh || stored.TokenExpiresAt != h.now.Add(10*time.Minute).Unix() {
		t.Fatalf("stored %+v", stored)
	}
	// The next command uses it, without asking Tikti again.
	h.ok("fn", "list")
	if n := len(fake.requests("POST", "/v1/oauth2/token")); n != 1 {
		t.Fatalf("%d exchanges", n)
	}
}

// A token that Sous refuses is replaced once, and the call sent again.
func TestARefusedTokenIsReplacedOnce(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	fresh := jwt("apikey:1", h.now.Add(10*time.Minute))
	fake.tikti(fresh)
	fake.mu.Lock()
	fake.routes["GET "+nsPath+"/functions"] = answer{status: 401, body: `{"error":{"code":"CS_AUTHN_EXPIRED_TOKEN","message":"expired"}}`, times: 1}
	fake.mu.Unlock()
	r := h.run("fn", "list")
	// The second answer is the fake's 404, after the renewal.
	calls := fake.requests("GET", nsPath+"/functions")
	if len(calls) != 2 || calls[1].bearer() != fresh || r.code != failure.ExitUsage {
		t.Fatalf("%d calls, exit %d: %s", len(calls), r.code, r.stderr)
	}
}

func TestATokenWithoutAKeyEnds(t *testing.T) {
	ctx := context.Background()
	fake := newFakeAPI(t)
	h := newHarness(t)
	store := profile.NewStore(h.config)
	_ = store.Save(ctx, profile.DefaultName, profile.Profile{APIURL: fake.srv.URL, Tenant: "acme"},
		profile.Credential{Token: "t", TokenExpiresAt: h.now.Add(-time.Minute).Unix()})
	r := h.run("fn", "list")
	if r.code != failure.ExitUsage || !strings.Contains(r.stderr, "the access token of profile default expired at 2026-12-21T09:59:00Z") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}

func TestTiktiOutOfReachIsNotARefusedKey(t *testing.T) {
	ctx := context.Background()
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	store := profile.NewStore(h.config)
	p, cred, _, _ := store.Get(ctx, profile.DefaultName)
	cred.TokenExpiresAt = h.now.Add(-time.Minute).Unix()
	p.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	_ = store.Save(ctx, profile.DefaultName, p, cred)
	r := h.run("fn", "list")
	if r.code != failure.ExitRetry || !strings.Contains(r.stderr, "could not get an access token from Tikti at http://127.0.0.1:1") {
		t.Fatalf("exit %d: %q", r.code, r.stderr)
	}
}

func TestLogs(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	h.login(fake)
	logs := tenantPath + "/activations/a1/logs"
	fake.on("GET", logs, 200, `{"offset":0,"line":"[info] one"}`+"\n"+`{"offset":1,"line":"[error] two\nlines"}`+"\n"+`{"eof":true,"next_cursor":"2"}`+"\n")
	if out := h.ok("logs", "a1"); out != "[info] one\n[error] two\nlines\n" {
		t.Fatalf("text %q", out)
	}
	out := h.ok("logs", "a1", "-o", "json")
	var first map[string]any
	if lines := strings.Split(strings.TrimSpace(out), "\n"); len(lines) != 2 || json.Unmarshal([]byte(lines[0]), &first) != nil || first["line"] != "[info] one" {
		t.Fatalf("json %q", out)
	}
	if q := fake.requests("GET", logs)[0].Query; !strings.Contains(q, "format=ndjson") {
		t.Fatalf("query %q", q)
	}
	// Followed, the log ends with its trailer, and each read asks the
	// server to hold it until there is a line, as the lines of a live log
	// come while the function runs.
	if out := h.ok("logs", "a1", "--follow"); !strings.Contains(out, "[info] one") {
		t.Fatalf("follow %q", out)
	}
	if reads := fake.requests("GET", logs); !strings.Contains(reads[len(reads)-1].Query, "wait=") {
		t.Fatalf("the follow read the log with %q", reads[len(reads)-1].Query)
	}
}

func TestHTTP(t *testing.T) {
	fake := newFakeAPI(t)
	h := newHarness(t)
	token := h.login(fake)
	path := "/v1/web/acme/default/hello/prod/orders/7"
	fake.mu.Lock()
	fake.routes["PUT "+path] = answer{status: 201, body: `{"ok":true}`, header: map[string]string{"X-Fn": "1"}}
	fake.mu.Unlock()
	body := filepath.Join(t.TempDir(), "order.json")
	writeFile(t, body, `{"id":7}`)
	out := h.ok("http", "hello@prod/orders/7?full=1", "-X", "put", "-d", "@"+body, "-H", "Content-Type: application/json")
	if out != `{"ok":true}`+"\n" {
		t.Fatalf("printed %q", out)
	}
	req := fake.only("PUT", path)
	if req.Body != `{"id":7}` || req.Query != "full=1" || req.Header.Get("Content-Type") != "application/json" || req.bearer() != token {
		t.Fatalf("sent %+v", req)
	}
	var got webAnswer
	if err := json.Unmarshal([]byte(h.ok("http", "hello@prod/orders/7", "-X", "PUT", "-o", "json")), &got); err != nil || got.Status != 201 || got.Headers["X-Fn"][0] != "1" {
		t.Fatalf("json %+v %v", got, err)
	}
	fake.on("GET", "/v1/web/acme/default/hello/3", 200, "plain")
	if out := h.ok("http", "hello@3"); out != "plain\n" {
		t.Fatalf("GET %q", out)
	}
	if r := h.run("http", "hello@prod", "-H", "nocolon"); r.code != 1 || !strings.Contains(r.stderr, "write 'Name: value'") {
		t.Fatalf("a header without a colon: %q", r.stderr)
	}
}

// The answer of a function outside 2xx ends cs http with 0, or with 3 and
// --fail; the answer is printed either way.
func TestHTTPFail(t *testing.T) {
	tests := []struct {
		status   int
		args     []string
		wantCode int
	}{
		{404, nil, 0},
		{404, []string{"--fail"}, failure.ExitFunction},
		{500, []string{"--fail"}, failure.ExitFunction},
		{302, []string{"--fail"}, failure.ExitFunction},
		{204, []string{"--fail"}, 0},
		{200, []string{"--fail"}, 0},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.status, tt.args), func(t *testing.T) {
			fake := newFakeAPI(t)
			h := newHarness(t)
			h.login(fake)
			fake.on("GET", "/v1/web/acme/default/hello/prod", tt.status, "answer of the function")
			r := h.run(append([]string{"http", "hello@prod"}, tt.args...)...)
			want := "answer of the function\n"
			if tt.status == 204 {
				want = "" // an answer 204 has no body
			}
			if r.code != tt.wantCode || r.stdout != want {
				t.Fatalf("exit %d, printed %q: %s", r.code, r.stdout, r.stderr)
			}
			if tt.wantCode != 0 && !strings.Contains(r.stderr, fmt.Sprintf("error: the function answered %d", tt.status)) {
				t.Fatalf("stderr %q", r.stderr)
			}
		})
	}
}
