package tikti

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

// endpoint plays Tikti's token endpoint. Every answer is a new token unless
// broken is set. hold, if set, delays the answers until it is closed.
type endpoint struct {
	mu       sync.Mutex
	requests int
	broken   *struct {
		status int
		body   string
	}
	hold chan struct{}
}

func (e *endpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	e.requests++
	n, broken, hold := e.requests, e.broken, e.hold
	e.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-r.Context().Done():
			return
		}
	}
	if r.FormValue("grant_type") != "client_credentials" || r.FormValue("client_secret") != "tk_test" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if broken != nil {
		w.WriteHeader(broken.status)
		_, _ = w.Write([]byte(broken.body))
		return
	}
	_, _ = fmt.Fprintf(w, `{"access_token":"token-%d","expires_in":600}`, n)
}

func (e *endpoint) set(change func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	change()
}

func (e *endpoint) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.requests
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newKey(t *testing.T) (*APIKey, *endpoint, *clock) {
	t.Helper()
	e, c := &endpoint{}, &clock{now: time.Unix(1_800_000_000, 0)}
	server := httptest.NewServer(e)
	t.Cleanup(server.Close)
	return &APIKey{
		TokenURL: server.URL, Client: NewHTTPClient(2), Now: c.Now,
		Credential: func(context.Context) (string, error) { return "tk_test", nil },
	}, e, c
}

func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !check(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not %s", what)
		}
	}
}

// A token is renewed before it expires, without any call waiting for it.
func TestTokenIsRenewedInTheBackground(t *testing.T) {
	key, e, c := newKey(t)
	ctx := context.Background()
	get := func() string {
		t.Helper()
		token, err := key.Token(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	if first, second := get(), get(); first != "token-1" || second != "token-1" {
		t.Fatal("the token is not cached")
	}
	// Tikti accepts the connection and does not answer.
	hold := make(chan struct{})
	e.set(func() { e.hold = hold })
	c.advance(9 * time.Minute)
	start := time.Now()
	for i := 0; i < 50; i++ {
		if get() != "token-1" {
			t.Fatal("a valid token was dropped")
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("calls waited %v for a renewal", took)
	}
	eventually(t, "requesting a new token", func() bool { return e.count() == 2 })
	close(hold)
	eventually(t, "renewed", func() bool { return get() == "token-2" })
	if n := e.count(); n != 2 {
		t.Fatalf("%d tokens were requested, want 2", n)
	}
}

// While Tikti fails, a valid token keeps working and Tikti is asked once per
// pause, not once per call.
func TestFailedRenewalIsPaused(t *testing.T) {
	key, e, c := newKey(t)
	ctx := context.Background()
	if _, err := key.Token(ctx); err != nil {
		t.Fatal(err)
	}
	e.set(func() {
		e.broken = &struct {
			status int
			body   string
		}{503, ""}
	})
	c.advance(9 * time.Minute)
	for want := 2; want < 5; want++ {
		for i := 0; i < 20; i++ {
			if token, err := key.Token(ctx); err != nil || token != "token-1" {
				t.Fatalf("token = %q, err = %v", token, err)
			}
			eventually(t, "done asking", func() bool { key.tokens.mu.Lock(); defer key.tokens.mu.Unlock(); return key.tokens.request == nil })
		}
		if n := e.count(); n != want {
			t.Fatalf("%d requests, want %d", n, want)
		}
		c.advance(renewalPause)
	}
	c.advance(time.Minute)
	if _, err := key.Token(ctx); codeOf(err) != cserrors.CSIdentityUnavailable {
		t.Fatalf("an expired token with Tikti down: err = %v", err)
	}
	e.set(func() { e.broken = nil })
	if token, err := key.Token(ctx); err != nil || token == "token-1" {
		t.Fatalf("after the outage: token = %q, err = %v", token, err)
	}
}

// Calls without a valid token share one request, and each leaves when its own
// time is up.
func TestWaitingCallsShareOneRequest(t *testing.T) {
	key, e, _ := newKey(t)
	hold := make(chan struct{})
	e.hold = hold
	hurried, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := key.Token(hurried); !errors.Is(err, context.DeadlineExceeded) || codeOf(err) != cserrors.CSIdentityUnavailable {
		t.Fatalf("err = %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if token, err := key.Token(context.Background()); err != nil || token != "token-1" {
				t.Errorf("token = %q, err = %v", token, err)
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	close(hold)
	wg.Wait()
	if n := e.count(); n != 1 {
		t.Fatalf("%d requests, want 1", n)
	}
}

func TestRefusedKeyAndMalformedAnswers(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   string
	}{
		{401, `{"error":"invalid_client"}`, "Tikti refused the API key: invalid_client"},
		{500, ``, "Tikti answered 500"},
		{200, `{"access_token":"","expires_in":600}`, "without a token"},
		{200, `{"access_token":"x"}`, "without a token"},
	} {
		key, e, _ := newKey(t)
		e.broken = &struct {
			status int
			body   string
		}{tc.status, tc.body}
		_, err := key.Token(context.Background())
		var refused *RefusedError
		if err == nil || !strings.Contains(err.Error(), tc.want) || errors.As(err, &refused) != (tc.status == 401) {
			t.Errorf("%d %s: err = %v", tc.status, tc.body, err)
		}
	}
	key, _, _ := newKey(t)
	key.Accept = func(string) error { return errors.New("not this one") }
	if _, err := key.Token(context.Background()); err == nil {
		t.Error("a token that was not accepted is used")
	}
}

// A refused token is replaced once it is old enough that a fresh one can make a
// difference.
func TestReplace(t *testing.T) {
	key, _, c := newKey(t)
	token, err := key.Token(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if key.Replace(token) {
		t.Error("a token refused right after it was issued is replaced")
	}
	if !key.Replace("an older token") {
		t.Error("a call with an older token is not repeated")
	}
	c.advance(minTokenAge)
	if !key.Replace(token) {
		t.Error("a refused token is kept")
	}
	if next, err := key.Token(context.Background()); err != nil || next == token {
		t.Errorf("next = %q, err = %v", next, err)
	}
}

func TestTokenTenant(t *testing.T) {
	encode := func(claims string) string {
		return "h." + base64.RawURLEncoding.EncodeToString([]byte(claims)) + ".s"
	}
	if tenant, err := TokenTenant(encode(`{"tid":"acme"}`)); err != nil || tenant != "acme" {
		t.Errorf("tenant = %q, err = %v", tenant, err)
	}
	for _, malformed := range []string{"opaque", "a.%%%.c", encode("x")} {
		if _, err := TokenTenant(malformed); err == nil {
			t.Errorf("token %q was accepted", malformed)
		}
	}
}

func TestReadCredential(t *testing.T) {
	file := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(file, []byte(" tk_file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadCredential("x", " tk_value ", ""); err != nil || got != "tk_value" {
		t.Errorf("value: %q, %v", got, err)
	}
	if got, err := ReadCredential("x", "", file); err != nil || got != "tk_file" {
		t.Errorf("file: %q, %v", got, err)
	}
	for _, tc := range [][2]string{{"a", file}, {"", "/none"}, {"", ""}, {" ", " "}} {
		if got, err := ReadCredential("the.setting", tc[0], tc[1]); err == nil || !strings.Contains(err.Error(), "the.setting") {
			t.Errorf("%q: %q, %v", tc, got, err)
		}
	}
}

// Credentials must not follow a redirect to another address.
func TestHTTPClientDoesNotFollowRedirects(t *testing.T) {
	followed := false
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed = true }))
	defer target.Close()
	source := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusTemporaryRedirect))
	defer source.Close()
	key, _, _ := newKey(t)
	key.TokenURL = source.URL
	if _, err := key.Token(context.Background()); err == nil || followed {
		t.Fatalf("err = %v, followed = %v", err, followed)
	}
}

func codeOf(err error) cserrors.Code {
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return cserr.Code
	}
	return ""
}
