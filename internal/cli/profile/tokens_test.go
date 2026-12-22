package profile

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// exchanger counts the exchanges of an API key and answers each with a new
// token that lasts ten minutes.
type exchanger struct {
	now   time.Time
	calls int
	err   error
}

func (e *exchanger) exchange(_ context.Context, tokenURL, apiKey string) (string, time.Time, error) {
	e.calls++
	if e.err != nil {
		return "", time.Time{}, e.err
	}
	return fmt.Sprintf("tok%d-%s-%s", e.calls, tokenURL, apiKey), e.now.Add(10 * time.Minute), nil
}

func TestTokens(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	tests := []struct {
		name      string
		cred      Credential
		wantToken string
		wantCalls int
		wantErr   string
	}{
		{"a token with time left", Credential{APIKey: "k", Token: "old", TokenExpiresAt: now.Add(5 * time.Minute).Unix()}, "old", 0, ""},
		{"a token that does not say when it expires", Credential{Token: "old"}, "old", 0, ""},
		{"a token about to expire is renewed", Credential{APIKey: "k", Token: "old", TokenExpiresAt: now.Add(30 * time.Second).Unix()}, "tok1-https://tikti/token-k", 1, ""},
		{"an expired token is renewed", Credential{APIKey: "k", Token: "old", TokenExpiresAt: now.Add(-time.Hour).Unix()}, "tok1-https://tikti/token-k", 1, ""},
		{"no token yet", Credential{APIKey: "k"}, "tok1-https://tikti/token-k", 1, ""},
		{"a token without a key is used to its end", Credential{Token: "old", TokenExpiresAt: now.Add(30 * time.Second).Unix()}, "old", 0, ""},
		{"a token without a key ends", Credential{Token: "old", TokenExpiresAt: now.Unix()}, "", 0, "the access token of profile p expired at 1970-01-12T13:46:40Z"},
		{"no credential", Credential{}, "", 0, "profile p is not logged in"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newStore(t)
			ex := &exchanger{now: now}
			tokens := s.Tokens("p", Profile{TokenURL: "https://tikti/token"}, tt.cred, Renewal{Exchange: ex.exchange, Now: func() time.Time { return now }})
			got, err := tokens.Token(context.Background())
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got %q, %v; want an error with %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.wantToken || ex.calls != tt.wantCalls {
				t.Fatalf("got %q, %v after %d exchanges; want %q after %d", got, err, ex.calls, tt.wantToken, tt.wantCalls)
			}
			// A renewed token is stored for the next command, and used
			// again by this one.
			if tt.wantCalls > 0 {
				creds, _ := s.readCredentials()
				stored := creds.Profiles["p"]
				if stored.Token != tt.wantToken || stored.TokenExpiresAt != now.Add(10*time.Minute).Unix() || stored.APIKey != "k" {
					t.Fatalf("stored %+v", stored)
				}
				if again, _ := tokens.Token(context.Background()); again != got || ex.calls != tt.wantCalls {
					t.Fatalf("the token was not kept: %q after %d exchanges", again, ex.calls)
				}
			}
		})
	}
}

func TestRefresh(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	ex := &exchanger{now: now}
	clock := func() time.Time { return now }
	s := newStore(t)
	tokens := s.Tokens("p", Profile{TokenURL: "u"}, Credential{APIKey: "k", Token: "refused", TokenExpiresAt: now.Add(time.Hour).Unix()}, Renewal{Exchange: ex.exchange, Now: clock})
	if got, err := tokens.Refresh(context.Background(), "refused"); err != nil || got != "tok1-u-k" {
		t.Fatalf("got %q %v", got, err)
	}
	// A token that another call already got is not refused.
	if got, err := tokens.Refresh(context.Background(), "refused"); err != nil || got != "tok1-u-k" || ex.calls != 1 {
		t.Fatalf("got %q %v after %d exchanges", got, err, ex.calls)
	}
	withoutKey := s.Tokens("p", Profile{}, Credential{Token: "refused"}, Renewal{Exchange: ex.exchange, Now: clock})
	if _, err := withoutKey.Refresh(context.Background(), "refused"); err == nil || !strings.Contains(err.Error(), "Sous refused the access token of profile p") {
		t.Fatalf("got %v", err)
	}
	ex.err = errors.New("tikti is down")
	if _, err := tokens.Refresh(context.Background(), "tok1-u-k"); !errors.Is(err, ex.err) {
		t.Fatalf("got %v", err)
	}
}

// A token that could not be stored still serves the command, and the
// command hears of it.
func TestARenewedTokenThatCannotBeStored(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	s := newStore(t)
	if err := os.MkdirAll(s.Dir(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(s.CredentialsPath(), 0o700); err != nil { // a directory where the file goes
		t.Fatal(err)
	}
	var warned error
	ex := &exchanger{now: now}
	tokens := s.Tokens("p", Profile{TokenURL: "u"}, Credential{APIKey: "k"}, Renewal{Exchange: ex.exchange, Now: func() time.Time { return now }, Warn: func(err error) { warned = err }})
	if got, err := tokens.Token(context.Background()); err != nil || got != "tok1-u-k" || warned == nil {
		t.Fatalf("got %q %v, warned %v", got, err, warned)
	}
}

func TestTokenExpiry(t *testing.T) {
	ctx := context.Background()
	jwt := func(claims string) string {
		return "h." + base64.RawURLEncoding.EncodeToString([]byte(claims)) + ".s"
	}
	tests := map[string]int64{
		jwt(`{"exp":1797559819}`):   1797559819,
		jwt(`{"exp":1797559819.5}`): 1797559819,
		jwt(`{"sub":"x"}`):          0,
		jwt(`{"exp":-1}`):           0,
		jwt(`not json`):             0,
		"h.!!!.s":                   0,
		"opaque":                    0,
	}
	for token, want := range tests {
		if got := TokenExpiry(token); got != want {
			t.Errorf("TokenExpiry(%q) = %d, want %d", token, got, want)
		}
	}
	// A renewal that does not say when its token expires reads the token.
	now := time.Unix(1_000_000, 0)
	s := newStore(t)
	tokens := s.Tokens("p", Profile{}, Credential{APIKey: "k"}, Renewal{
		Exchange: func(context.Context, string, string) (string, time.Time, error) {
			return jwt(`{"exp":2000000}`), time.Time{}, nil
		},
		Now: func() time.Time { return now },
	})
	if _, err := tokens.Token(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, c, _, _ := s.Get(ctx, "p"); c.TokenExpiresAt != 0 {
		// The profile itself was never saved, only its credential.
		t.Fatalf("got %+v", c)
	}
	creds, _ := s.readCredentials()
	if creds.Profiles["p"].TokenExpiresAt != 2000000 {
		t.Fatalf("stored %+v", creds.Profiles["p"])
	}
}
