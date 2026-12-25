package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// tikti is a fake token URL that issues the tokens t1, t2... of the key
// "key", each valid for an hour.
type tikti struct {
	*httptest.Server
	exchanges atomic.Int32
	// fail answers the exchanges with this status when it is not 0.
	fail atomic.Int32
	// delay holds each answer, so that callers meet while it is under way.
	delay time.Duration
	// answering, when set, runs before each answer of an exchange, as the
	// time the answer takes on a clock of the test.
	answering func()
	forms     chan url.Values
}

func newTikti(t *testing.T) *tikti {
	t.Helper()
	k := &tikti{forms: make(chan url.Values, 100)}
	k.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != TokenPath || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Content-Type") != "application/x-www-form-urlencoded" {
			t.Errorf("Content-Type %q", r.Header.Get("Content-Type"))
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		k.forms <- r.PostForm
		time.Sleep(k.delay)
		if k.answering != nil {
			k.answering()
		}
		if status := int(k.fail.Load()); status != 0 {
			writeJSON(w, status, map[string]string{"error": "invalid_client", "error_description": "unknown key"})
			return
		}
		if r.PostForm.Get("client_secret") != "key" {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid_client"})
			return
		}
		n := k.exchanges.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{"access_token": "t" + strconv.Itoa(int(n)), "token_type": "Bearer", "expires_in": 3600})
	}))
	t.Cleanup(k.Close)
	return k
}

// clock is a time that tests move.
type clock struct {
	mu sync.Mutex
	at time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.at }

func (c *clock) advance(d time.Duration) { c.mu.Lock(); c.at = c.at.Add(d); c.mu.Unlock() }

func newSource(t *testing.T, key string, opts APIKeyOptions) (*APIKeySource, *clock) {
	t.Helper()
	s, err := NewAPIKeySource(key, opts)
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{at: now}
	s.now = c.now
	return s, c
}

func token(t *testing.T, s TokenSource) string {
	t.Helper()
	tok, err := s.Token(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestStaticToken(t *testing.T) {
	if got := token(t, StaticToken("abc")); got != "abc" {
		t.Errorf("token %q", got)
	}
}

func TestAnAPIKeyIsExchangedWithClientCredentials(t *testing.T) {
	k := newTikti(t)
	s, _ := newSource(t, " key\n", APIKeyOptions{TokenURL: k.URL + TokenPath})
	if got := token(t, s); got != "t1" {
		t.Fatalf("token %q", got)
	}
	form := <-k.forms
	if form.Get("grant_type") != "client_credentials" || form.Get("client_secret") != "key" {
		t.Errorf("form %v", form)
	}
}

func TestTheTokenIsKeptAndRenewedBeforeItExpires(t *testing.T) {
	k := newTikti(t)
	s, clk := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	steps := []struct {
		advance time.Duration
		want    string
	}{
		{0, "t1"},
		{30 * time.Minute, "t1"},
		// A minute before the hour ends, the token is renewed.
		{28*time.Minute + 59*time.Second, "t1"},
		{2 * time.Second, "t2"},
		{time.Minute, "t2"},
	}
	for _, step := range steps {
		clk.advance(step.advance)
		if got := token(t, s); got != step.want {
			t.Fatalf("after %v: token %q, want %q", step.advance, got, step.want)
		}
	}
	if k.exchanges.Load() != 2 {
		t.Errorf("%d exchanges", k.exchanges.Load())
	}
}

// AccessToken gives the token of Token with when it expires: the time the
// exchange started plus the lifetime the token URL answered.
func TestAccessTokenSaysWhenTheTokenExpires(t *testing.T) {
	k := newTikti(t)
	s, clk := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	steps := []struct {
		name    string
		advance time.Duration
		want    AccessToken
	}{
		{"the first token", 0, AccessToken{Token: "t1", ExpiresAt: now.Add(time.Hour)}},
		{"a token that is still valid keeps its expiry", 30 * time.Minute, AccessToken{Token: "t1", ExpiresAt: now.Add(time.Hour)}},
		// A minute before the hour ends, the token is renewed.
		{"a renewed token expires an hour after its renewal", 29*time.Minute + time.Second, AccessToken{Token: "t2", ExpiresAt: now.Add(59*time.Minute + time.Second + time.Hour)}},
		{"the renewed token keeps its expiry", time.Minute, AccessToken{Token: "t2", ExpiresAt: now.Add(59*time.Minute + time.Second + time.Hour)}},
	}
	for _, step := range steps {
		clk.advance(step.advance)
		got, err := s.AccessToken(context.Background())
		if err != nil || got != step.want {
			t.Fatalf("%s: AccessToken() = %+v, %v; want %+v", step.name, got, err, step.want)
		}
		// Token gives the same token, without another exchange.
		if tok := token(t, s); tok != step.want.Token {
			t.Fatalf("%s: Token() = %q, want %q", step.name, tok, step.want.Token)
		}
	}
	if k.exchanges.Load() != 2 {
		t.Errorf("%d exchanges", k.exchanges.Load())
	}
}

// The lifetime of a token counts from the start of its exchange: a token that
// took two seconds to come is taken to expire two seconds sooner, and is
// renewed two seconds sooner.
func TestTheLifetimeOfATokenCountsFromTheStartOfItsExchange(t *testing.T) {
	k := newTikti(t)
	s, clk := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	k.answering = func() { clk.advance(2 * time.Second) }
	got, err := s.AccessToken(context.Background())
	if want := (AccessToken{Token: "t1", ExpiresAt: now.Add(time.Hour)}); err != nil || got != want {
		t.Errorf("AccessToken() = %+v, %v; want %+v", got, err, want)
	}
	// A minute before the hour that started with the exchange ends, the
	// token is renewed.
	clk.advance(59*time.Minute - 2*time.Second - time.Second)
	if got := token(t, s); got != "t1" {
		t.Fatalf("token %q a minute and a second before the end", got)
	}
	clk.advance(2 * time.Second)
	if got := token(t, s); got != "t2" {
		t.Fatalf("token %q a second past the renewal", got)
	}
}

// While an exchange fails, the token that has not expired comes with the
// expiry it had.
func TestAccessTokenKeepsTheExpiryOfATokenThatOutlivesAFailedRenewal(t *testing.T) {
	k := newTikti(t)
	s, clk := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	token(t, s)
	k.fail.Store(http.StatusServiceUnavailable)
	clk.advance(59*time.Minute + 30*time.Second)
	got, err := s.AccessToken(context.Background())
	if want := (AccessToken{Token: "t1", ExpiresAt: now.Add(time.Hour)}); err != nil || got != want {
		t.Fatalf("AccessToken() = %+v, %v; want %+v", got, err, want)
	}
	clk.advance(time.Minute)
	if got, err := s.AccessToken(context.Background()); err == nil {
		t.Fatalf("an expired token, and no new one, gave %+v", got)
	}
}

// The expiry is on the clock of the options, the clock of the system without
// one, and is a time to store or to show: it carries no monotonic reading,
// which only compares within the process.
func TestTheExpiryIsOnTheClockOfTheSource(t *testing.T) {
	k := newTikti(t)
	ctx := context.Background()
	at := time.Date(2031, 2, 3, 4, 5, 6, 0, time.UTC)
	s, err := NewAPIKeySource("key", APIKeyOptions{TokenURL: k.URL + TokenPath, Now: func() time.Time { return at }})
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.AccessToken(ctx)
	if want := (AccessToken{Token: "t1", ExpiresAt: at.Add(time.Hour)}); err != nil || got != want {
		t.Fatalf("AccessToken() = %+v, %v; want %+v", got, err, want)
	}

	s, err = NewAPIKeySource("key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	got, err = s.AccessToken(ctx)
	after := time.Now()
	if err != nil || got.ExpiresAt.Before(before.Add(time.Hour)) || got.ExpiresAt.After(after.Add(time.Hour)) {
		t.Fatalf("AccessToken() = %+v, %v; want an expiry an hour after %v", got, err, before)
	}
	if got.ExpiresAt != got.ExpiresAt.Round(0) {
		t.Errorf("the expiry %v carries a monotonic reading", got.ExpiresAt)
	}
}

func TestRenewBeforeSetsWhenATokenIsRenewed(t *testing.T) {
	k := newTikti(t)
	s, clk := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath, RenewBefore: 10 * time.Minute})
	token(t, s)
	clk.advance(49 * time.Minute)
	if got := token(t, s); got != "t1" {
		t.Errorf("token %q", got)
	}
	clk.advance(2 * time.Minute)
	if got := token(t, s); got != "t2" {
		t.Errorf("token %q, want t2 ten minutes before the end", got)
	}
}

func TestAValidTokenOutlivesAFailedRenewal(t *testing.T) {
	k := newTikti(t)
	s, clk := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	token(t, s)
	k.fail.Store(http.StatusServiceUnavailable)
	clk.advance(59*time.Minute + 30*time.Second)
	if got := token(t, s); got != "t1" {
		t.Fatalf("token %q", got)
	}
	// The next renewal waits a while instead of following every call.
	before := len(k.forms)
	token(t, s)
	if len(k.forms) != before {
		t.Error("a second exchange right after a failed one")
	}
	clk.advance(time.Minute)
	if _, err := s.Token(context.Background()); err == nil {
		t.Fatal("an expired token, and no new one, gave no error")
	}
}

func TestARefusedKeyIsErrAPIKeyRefused(t *testing.T) {
	k := newTikti(t)
	s, _ := newSource(t, "wrong", APIKeyOptions{TokenURL: k.URL + TokenPath})
	_, err := s.Token(context.Background())
	if !errors.Is(err, ErrAPIKeyRefused) {
		t.Fatalf("error %v", err)
	}
	k.fail.Store(http.StatusInternalServerError)
	s, _ = newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	if _, err := s.Token(context.Background()); err == nil || errors.Is(err, ErrAPIKeyRefused) {
		t.Fatalf("a failing token URL: %v", err)
	}
}

func TestTheTokenURLComesFromTheProvider(t *testing.T) {
	k := newTikti(t)
	var lookups atomic.Int32
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/auth/provider" {
			http.NotFound(w, r)
			return
		}
		lookups.Add(1)
		writeJSON(w, http.StatusOK, api.LoginInfo{Provider: "tikti", Issuer: k.URL, TokenURL: k.URL + TokenPath, Audience: "sous"})
	}))
	defer control.Close()
	s, clk := newSource(t, "key", APIKeyOptions{BaseURL: control.URL + "/"})
	token(t, s)
	clk.advance(2 * time.Hour)
	if got := token(t, s); got != "t2" {
		t.Errorf("token %q", got)
	}
	if lookups.Load() != 1 {
		t.Errorf("%d lookups of the token URL", lookups.Load())
	}
}

func TestARenewBeforeLongerThanTheLifetimeKeepsHalfOfIt(t *testing.T) {
	k := newTikti(t)
	s, clk := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath, RenewBefore: 2 * time.Hour})
	token(t, s)
	clk.advance(29 * time.Minute)
	if got := token(t, s); got != "t1" {
		t.Errorf("token %q halfway through its hour", got)
	}
	clk.advance(2 * time.Minute)
	if got := token(t, s); got != "t2" {
		t.Errorf("token %q past half its hour", got)
	}
}

func TestAProviderThatFailsIsAnAPIError(t *testing.T) {
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusServiceUnavailable, string(api.CodeStorageUnavailable), "down")
	}))
	defer control.Close()
	s, _ := newSource(t, "key", APIKeyOptions{BaseURL: control.URL})
	_, err := s.Token(context.Background())
	if ErrorCodeOf(err) != api.CodeStorageUnavailable || !strings.Contains(err.Error(), "read the token URL") {
		t.Fatalf("error %v", err)
	}
}

func TestAProviderWithoutATokenURLIsAnError(t *testing.T) {
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, api.LoginInfo{Provider: "tikti"})
	}))
	defer control.Close()
	s, _ := newSource(t, "key", APIKeyOptions{BaseURL: control.URL})
	if _, err := s.Token(context.Background()); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("error %v", err)
	}
}

// The key goes only to the token URL: a redirect is not followed.
func TestTheKeyFollowsNoRedirect(t *testing.T) {
	var stolen atomic.Int32
	thief := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { stolen.Add(1) }))
	defer thief.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, thief.URL+TokenPath, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	s, _ := newSource(t, "key", APIKeyOptions{TokenURL: redirect.URL + TokenPath, HTTPClient: &http.Client{}})
	if _, err := s.Token(context.Background()); err == nil {
		t.Fatal("a redirect gave a token")
	}
	if stolen.Load() != 0 {
		t.Fatal("the key followed the redirect")
	}
}

// Calls that need a token at once share one exchange.
func TestConcurrentCallsShareAnExchange(t *testing.T) {
	k := newTikti(t)
	k.delay = 50 * time.Millisecond
	s, _ := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	var wg sync.WaitGroup
	tokens := make(chan string, 50)
	for range 50 {
		wg.Go(func() {
			tok, err := s.Token(context.Background())
			if err != nil {
				t.Error(err)
			}
			tokens <- tok
		})
	}
	wg.Wait()
	close(tokens)
	for tok := range tokens {
		if tok != "t1" {
			t.Errorf("token %q", tok)
		}
	}
	if k.exchanges.Load() != 1 {
		t.Errorf("%d exchanges", k.exchanges.Load())
	}
}

// Calls of AccessToken that need a token at once share one exchange too, and
// all get its token and its expiry.
func TestConcurrentCallsOfAccessTokenShareAnExchange(t *testing.T) {
	k := newTikti(t)
	k.delay = 50 * time.Millisecond
	s, _ := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	var wg sync.WaitGroup
	tokens := make(chan AccessToken, 50)
	for range 50 {
		wg.Go(func() {
			tok, err := s.AccessToken(context.Background())
			if err != nil {
				t.Error(err)
			}
			tokens <- tok
		})
	}
	wg.Wait()
	close(tokens)
	want := AccessToken{Token: "t1", ExpiresAt: now.Add(time.Hour)}
	for tok := range tokens {
		if tok != want {
			t.Errorf("AccessToken() = %+v, want %+v", tok, want)
		}
	}
	if k.exchanges.Load() != 1 {
		t.Errorf("%d exchanges", k.exchanges.Load())
	}
}

func TestRefreshReplacesTheRefusedTokenOnce(t *testing.T) {
	k := newTikti(t)
	s, _ := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	token(t, s)
	ctx := context.Background()
	first, err := s.Refresh(ctx, "t1")
	if err != nil || first != "t2" {
		t.Fatalf("Refresh(t1) = %q, %v", first, err)
	}
	// Another call refused with t1 gets the token the first renewal got.
	second, err := s.Refresh(ctx, "t1")
	if err != nil || second != "t2" || k.exchanges.Load() != 2 {
		t.Fatalf("Refresh(t1) again = %q, %v after %d exchanges", second, err, k.exchanges.Load())
	}
}

// Each request of an exchange, the read of the token URL and the exchange of
// the key, ends after 15 seconds, or sooner when the context of the call ends
// sooner.
func TestEachRequestOfAnExchangeEndsAfter15Seconds(t *testing.T) {
	for _, tc := range []struct {
		name string
		// deadline is the deadline of the context of the call, none when 0;
		// sooner says that it comes before the 15 seconds.
		deadline time.Duration
		sooner   bool
	}{
		{"a context without a deadline", 0, false},
		{"a context that ends later", time.Minute, false},
		{"a context that ends sooner", 5 * time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var deadlines []time.Time // of each request, zero for none
			hc := &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
				deadline, _ := r.Context().Deadline()
				mu.Lock()
				deadlines = append(deadlines, deadline)
				mu.Unlock()
				body := `{"access_token":"t1","token_type":"Bearer","expires_in":3600}`
				if r.URL.Path == "/v1/auth/provider" {
					body = `{"provider":"tikti","token_url":"https://tikti.example.com/v1/oauth2/token"}`
				}
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}
			s, _ := newSource(t, "key", APIKeyOptions{BaseURL: "https://sous.example.com", HTTPClient: hc})
			ctx := context.Background()
			if tc.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.deadline)
				defer cancel()
			}
			own, _ := ctx.Deadline()
			before := time.Now()
			if got, err := s.Token(ctx); err != nil || got != "t1" {
				t.Fatalf("token %q, %v", got, err)
			}
			after := time.Now()
			mu.Lock()
			defer mu.Unlock()
			if len(deadlines) != 2 {
				t.Fatalf("%d requests, want the read of the token URL and the exchange", len(deadlines))
			}
			for i, deadline := range deadlines {
				switch {
				case tc.sooner && !deadline.Equal(own):
					t.Errorf("request %d ends at %v, want the deadline of the call, %v", i+1, deadline, own)
				case !tc.sooner && (deadline.Before(before.Add(15*time.Second)) || deadline.After(after.Add(15*time.Second))):
					t.Errorf("request %d ends at %v, want 15 seconds after it started, between %v and %v",
						i+1, deadline, before.Add(15*time.Second), after.Add(15*time.Second))
				}
			}
		})
	}
}

func TestAWaitForATokenEndsWithItsContext(t *testing.T) {
	k := newTikti(t)
	s, _ := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	s.lock <- struct{}{} // an exchange under way
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Token(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v", err)
	}
}

func TestNewAPIKeySourceChecksItsOptions(t *testing.T) {
	for _, tc := range []struct {
		key  string
		opts APIKeyOptions
	}{
		{"", APIKeyOptions{TokenURL: "https://tikti.example.com/v1/oauth2/token"}},
		{"key", APIKeyOptions{}},
		{"key", APIKeyOptions{TokenURL: "tikti.example.com"}},
		{"key", APIKeyOptions{BaseURL: "file:///etc"}},
	} {
		if _, err := NewAPIKeySource(tc.key, tc.opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("NewAPIKeySource(%q, %+v): %v", tc.key, tc.opts, err)
		}
	}
}

// A key that the token URL refuses when a 401 asks for a new token fails the
// call with ErrAPIKeyRefused, the error of the source, and not with the 401.
func TestARenewalWithARefusedKeyIsErrAPIKeyRefused(t *testing.T) {
	k := newTikti(t)
	s, _ := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	token(t, s)
	k.fail.Store(http.StatusUnauthorized)
	h := newHarness(t, func(w http.ResponseWriter, _ request) {
		writeError(w, http.StatusUnauthorized, string(api.CodeAuthnExpiredToken), "expired")
	}, func(o *Options) { o.TokenSource = s })
	_, err := h.c.Auth.Whoami(context.Background())
	if !errors.Is(err, ErrAPIKeyRefused) || IsUnauthorized(err) || len(h.requests()) != 1 {
		t.Fatalf("error %v after %d requests", err, len(h.requests()))
	}
}

// A client with an API key renews a token the server refuses and repeats the
// call with the new one.
func TestAClientRenewsARefusedTokenOfItsAPIKey(t *testing.T) {
	k := newTikti(t)
	s, _ := newSource(t, "key", APIKeyOptions{TokenURL: k.URL + TokenPath})
	h := newHarness(t, func(w http.ResponseWriter, r request) {
		if r.Header.Get("Authorization") != "Bearer t2" {
			writeError(w, http.StatusUnauthorized, string(api.CodeAuthnExpiredToken), "expired")
			return
		}
		_ = json.NewEncoder(w).Encode(api.Whoami{Sub: "svc", Tenant: "acme"})
	}, func(o *Options) { o.TokenSource = s })
	who, err := h.c.Auth.Whoami(context.Background())
	if err != nil || who.Sub != "svc" {
		t.Fatalf("whoami %+v, %v", who, err)
	}
	if k.exchanges.Load() != 2 || len(h.requests()) != 2 {
		t.Errorf("%d exchanges, %d requests", k.exchanges.Load(), len(h.requests()))
	}
}
