package tikti

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// accounts plays Tikti's accounts API: it signs in the account a@x with the
// password "pw", and exchanges the sign-in for a token that names the event
// types it was asked for.
type accounts struct {
	mu sync.Mutex
	// signIns and exchanges count the requests that were answered with a
	// token, and asked those of both kinds that arrived.
	signIns, exchanges, asked int
	lastExchange              map[string]any
	// status, when set, is what the next request is answered with, once.
	status int
	header http.Header
	body   string
	// lifetime of a sign-in, in seconds.
	lifetime int
	// tenant is whose the tokens are.
	tenant string
}

// tokenOf returns a token of the tenant that names the event types, in the
// form of a JWT.
func tokenOf(tenant, events string) string {
	claims, _ := json.Marshal(map[string]any{"tid": tenant, "events": events})
	return "h." + base64.RawURLEncoding.EncodeToString(claims) + ".s"
}

func (a *accounts) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	var in map[string]any
	_ = json.Unmarshal(raw, &in)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.asked++
	if r.Header.Get("X-API-Key") != "key" {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"Invalid or missing API key"}`)
		return
	}
	if a.status != 0 {
		for name, values := range a.header {
			w.Header()[name] = values
		}
		w.WriteHeader(a.status)
		_, _ = io.WriteString(w, a.body)
		a.status = 0
		return
	}
	switch r.URL.Path {
	case "/signInWithPassword":
		if in["email"] != "a@x" || in["password"] != "pw" || in["returnSecureToken"] != true {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"invalid credentials"}`)
			return
		}
		a.signIns++
		_ = json.NewEncoder(w).Encode(map[string]any{"idToken": "identity", "expiresIn": a.lifetime})
	case "/token/exchange":
		if in["idToken"] != "identity" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"invalid token"}`)
			return
		}
		a.exchanges++
		a.lastExchange = in
		events, _ := json.Marshal(in["eventTypes"])
		_ = json.NewEncoder(w).Encode(map[string]any{"accessToken": tokenOf(a.tenant, string(events)), "expiresIn": a.lifetime})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (a *accounts) counts() (signIns, exchanges, asked int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.signIns, a.exchanges, a.asked
}

func (a *accounts) answerOnce(status int, body string, header http.Header) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.status, a.body, a.header = status, body, header
}

func newAccount(t *testing.T) (*Account, *accounts, *clock) {
	t.Helper()
	api, c := &accounts{lifetime: 3600, tenant: "x"}, &clock{now: time.Unix(1_800_000_000, 0)}
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	return &Account{
		AccountsURL: server.URL + "/", Client: NewHTTPClient(2), Now: c.Now,
		APIKey:     func(context.Context) (string, error) { return "key", nil },
		Credential: func(context.Context) (string, error) { return "a@x:pw", nil },
		Tenant:     func(context.Context) (string, error) { return "x", nil },
		Audience:   "codeq-worker", Scopes: []string{"codeq:claim", "codeq:result"},
	}, api, c
}

// An account signs in once and exchanges the sign-in for a token that lists
// the event types in use. The token is kept while it lists what is asked of
// it, and replaced by one that lists more when more is in use.
func TestAnAccountExchangesItsSignInForATokenWithEventTypes(t *testing.T) {
	account, api, _ := newAccount(t)
	ctx := context.Background()
	defer account.Use("render")()
	first, err := account.Token(ctx, "render")
	if err != nil || first != tokenOf("x", `["render"]`) {
		t.Fatalf("token = %q, %v", first, err)
	}
	want := map[string]any{
		"idToken": "identity", "audience": "codeq-worker", "tenantId": "x",
		"scopes": []any{"codeq:claim", "codeq:result"}, "eventTypes": []any{"render"},
	}
	if got, _ := json.Marshal(api.lastExchange); !jsonEqual(got, want) {
		t.Fatalf("the exchange asked for %s", got)
	}
	if again, err := account.Token(ctx, "render"); err != nil || again != first {
		t.Fatalf("the token is not kept: %q, %v", again, err)
	}
	done := account.Use("send", "render")
	both, err := account.Token(ctx, "send")
	if err != nil || both != tokenOf("x", `["render","send"]`) {
		t.Fatalf("the token for a second event type = %q, %v", both, err)
	}
	if kept, err := account.Token(ctx, "render"); err != nil || kept != both {
		t.Fatalf("the token that lists both is not shared: %q, %v", kept, err)
	}
	if signIns, exchanges, _ := api.counts(); signIns != 1 || exchanges != 2 {
		t.Fatalf("%d sign-ins and %d exchanges, want 1 and 2", signIns, exchanges)
	}
	// What is no longer in use is not in the next token, and "render" still
	// is: it has another user.
	done()
	account.cache().Forget()
	if next, err := account.Token(ctx, "render"); err != nil || next != tokenOf("x", `["render"]`) {
		t.Fatalf("the token after a user ended = %q, %v", next, err)
	}
	if _, err := account.Token(ctx, "never-used"); err == nil {
		t.Fatal("a token was returned for an event type that is not in use")
	}
}

// Tikti gives a token no longer than the sign-in behind it has left, so a
// sign-in serves the exchanges of the first half of its time only.
func TestASignInServesTheFirstHalfOfItsTime(t *testing.T) {
	account, api, c := newAccount(t)
	ctx := context.Background()
	defer account.Use("a")()
	if _, err := account.Token(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	c.advance(20 * time.Minute)
	defer account.Use("b")()
	if _, err := account.Token(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if signIns, exchanges, _ := api.counts(); signIns != 1 || exchanges != 2 {
		t.Fatalf("in the first half: %d sign-ins and %d exchanges, want 1 and 2", signIns, exchanges)
	}
	c.advance(20 * time.Minute)
	defer account.Use("c")()
	if _, err := account.Token(ctx, "c"); err != nil {
		t.Fatal(err)
	}
	if signIns, _, _ := api.counts(); signIns != 2 {
		t.Fatalf("in the second half: %d sign-ins, want 2", signIns)
	}
}

// Tikti allows few sign-ins and exchanges in a minute. Under its limit it is
// left alone for as long as it asks, and the calls say so meanwhile.
func TestALimitOfTiktiIsWaitedOut(t *testing.T) {
	account, api, c := newAccount(t)
	ctx := context.Background()
	defer account.Use("a")()
	api.answerOnce(http.StatusTooManyRequests, `{"error":"too many attempts"}`, http.Header{"Retry-After": {"90"}})
	var limited *LimitedError
	for range 5 {
		if _, err := account.Token(ctx, "a"); !errors.As(err, &limited) || limited.After != 90*time.Second || limited.What != "sign-ins" {
			t.Fatalf("under the limit: %v", err)
		}
	}
	if _, _, asked := api.counts(); asked != 1 {
		t.Fatalf("Tikti was asked %d times under its limit, want once", asked)
	}
	c.advance(89 * time.Second)
	if _, err := account.Token(ctx, "a"); !errors.As(err, &limited) {
		t.Fatalf("before the limit ended: %v", err)
	}
	c.advance(2 * time.Second)
	if token, err := account.Token(ctx, "a"); err != nil || token == "" {
		t.Fatalf("after the limit: %q, %v", token, err)
	}
	// Without a time in the answer, the wait is a minute.
	defer account.Use("b")()
	api.answerOnce(http.StatusTooManyRequests, ``, nil)
	if _, err := account.Token(ctx, "b"); !errors.As(err, &limited) || limited.After != time.Minute || limited.What != "token exchanges" {
		t.Fatalf("a limit without a time: %v", err)
	}
}

// What Tikti refuses is not asked again at once: every sign-in with a wrong
// password counts towards the lock of the account.
func TestRefusalsAndMalformedAnswers(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*Account, *accounts)
		want   string
	}{
		"a wrong password": {func(a *Account, _ *accounts) {
			a.Credential = func(context.Context) (string, error) { return "a@x:wrong", nil }
		}, "Tikti refused the account: invalid credentials"},
		"a credential that is no account": {func(a *Account, _ *accounts) {
			a.Credential = func(context.Context) (string, error) { return "tk_an_api_key", nil }
		}, "address:password"},
		"a wrong installation key": {func(a *Account, _ *accounts) {
			a.APIKey = func(context.Context) (string, error) { return "other", nil }
		}, "Invalid or missing API key"},
		"an audience the tenant has no client for": {func(_ *Account, api *accounts) {
			api.answerOnce(http.StatusBadRequest, `{"error":"invalid audience"}`, nil)
		}, "Tikti refused the account: invalid audience"},
	} {
		account, api, _ := newAccount(t)
		tc.change(account, api)
		defer account.Use("a")()
		_, err := account.Token(context.Background(), "a")
		var refused *AccountRefusedError
		if !errors.As(err, &refused) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want a refusal about %q", name, err, tc.want)
			continue
		}
		before, _, askedBefore := api.counts()
		if _, again := account.Token(context.Background(), "a"); !errors.As(again, &refused) {
			t.Errorf("%s: the second call = %v", name, again)
		}
		if after, _, askedAfter := api.counts(); after != before || askedAfter != askedBefore {
			t.Errorf("%s: Tikti was asked again right after it refused", name)
		}
	}

	for name, answer := range map[string]struct {
		status int
		body   string
		want   cserrors.Code
	}{
		"an outage":               {503, ``, cserrors.CSIdentityUnavailable},
		"a sign-in without token": {200, `{"expiresIn":3600}`, cserrors.CSIdentityUnavailable},
		"an answer that is none":  {200, `not json`, cserrors.CSIdentityUnavailable},
	} {
		account, api, _ := newAccount(t)
		api.answerOnce(answer.status, answer.body, nil)
		defer account.Use("a")()
		if _, err := account.Token(context.Background(), "a"); codeOf(err) != answer.want {
			t.Errorf("%s: err = %v", name, err)
		}
	}

	// A refused exchange ends the sign-in it was made with.
	account, api, c := newAccount(t)
	defer account.Use("a")()
	api.answerOnce(http.StatusOK, `{"idToken":"other","expiresIn":3600}`, nil)
	if _, err := account.Token(context.Background(), "a"); err == nil {
		t.Fatal("an exchange that Tikti refuses gave a token")
	}
	c.advance(refusedWait + time.Second)
	if _, err := account.Token(context.Background(), "a"); err != nil {
		t.Fatalf("after the refusal: %v", err)
	}
	if signIns, _, _ := api.counts(); signIns != 1 {
		t.Fatalf("%d sign-ins after a refused exchange, want a new one", signIns)
	}
	if !account.Replace("an older token") {
		t.Error("a call with an older token is not repeated")
	}

	// A tenant can name any account as its own. The token of an account of
	// another tenant is not used.
	account, api, _ = newAccount(t)
	api.tenant = "y"
	defer account.Use("a")()
	var other *OtherTenantError
	if _, err := account.Token(context.Background(), "a"); !errors.As(err, &other) || other.Tenant != "x" {
		t.Fatalf("a token of another tenant: %v", err)
	}
}

func jsonEqual(got []byte, want map[string]any) bool {
	var decoded map[string]any
	if json.Unmarshal(got, &decoded) != nil || len(decoded) != len(want) {
		return false
	}
	for key, value := range want {
		a, _ := json.Marshal(decoded[key])
		b, _ := json.Marshal(value)
		if !slices.Equal(a, b) {
			return false
		}
	}
	return true
}

func TestReadSecret(t *testing.T) {
	dir := t.TempDir()
	file := dir + "/secret"
	if err := os.WriteFile(file, []byte(" from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadSecret("a.b", "a secret", "", file); err != nil || got != "from-file" {
		t.Fatalf("from a file: %q, %v", got, err)
	}
	if got, err := ReadSecret("a.b", "a secret", " direct ", ""); err != nil || got != "direct" {
		t.Fatalf("direct: %q, %v", got, err)
	}
	for name, err := range map[string]error{
		"both":    second(ReadSecret("a.b", "a secret", "x", file)),
		"neither": second(ReadSecret("a.b", "a secret", "", "")),
		"no file": second(ReadSecret("a.b", "a secret", "", dir+"/missing")),
	} {
		if err == nil || !strings.Contains(err.Error(), "a.b") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func second(_ string, err error) error { return err }
