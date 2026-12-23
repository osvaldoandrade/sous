package profile

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/cli/failure"
)

// RenewBefore is how long before its expiry a token is replaced, so that a
// command that starts with a token also finishes with it.
const RenewBefore = 60 * time.Second

// Exchange trades an API key for an access token at tokenURL, and says when
// the token expires: the zero time when it does not say.
type Exchange func(ctx context.Context, tokenURL, apiKey string) (token string, expiresAt time.Time, err error)

// Renewal is how Tokens renews and stores a token.
type Renewal struct {
	Exchange Exchange
	Now      func() time.Time
	// Warn hears of a renewed token that could not be stored: the command
	// goes on with it, and the next one renews it again. It may be nil.
	Warn func(error)
}

// Tokens gives the access token of a logged-in profile, and stores the ones
// it renews, so that the next command uses them too. It is safe for
// concurrent use.
type Tokens struct {
	store    *Store
	name     string
	tokenURL string
	renewal  Renewal

	mu   sync.Mutex
	cred Credential
}

// Tokens returns the tokens of the profile name, p, logged in with c.
func (s *Store) Tokens(name string, p Profile, c Credential, r Renewal) *Tokens {
	return &Tokens{store: s, name: name, tokenURL: p.TokenURL, renewal: r, cred: c}
}

// Token returns a token with more than RenewBefore left: the stored one, or
// a new one for the API key of the profile.
func (t *Tokens) Token(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.expiring() {
		return t.cred.Token, nil
	}
	if t.cred.APIKey == "" {
		if t.cred.Token != "" && t.renewal.Now().Before(time.Unix(t.cred.TokenExpiresAt, 0)) {
			return t.cred.Token, nil
		}
		return "", t.expired()
	}
	return t.renew(ctx)
}

// Refresh returns a token other than refused, which Sous answered with 401:
// the one another call already got, or a new one for the API key.
func (t *Tokens) Refresh(ctx context.Context, refused string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cred.Token != "" && t.cred.Token != refused && !t.expiring() {
		return t.cred.Token, nil
	}
	if t.cred.APIKey == "" {
		return "", failure.Usage("Sous refused the access token of profile "+t.name, "log in again with cs auth login")
	}
	return t.renew(ctx)
}

func (t *Tokens) renew(ctx context.Context) (string, error) {
	token, expiresAt, err := t.renewal.Exchange(ctx, t.tokenURL, t.cred.APIKey)
	if err != nil {
		return "", err
	}
	t.cred.Token = token
	t.cred.TokenExpiresAt = 0
	if !expiresAt.IsZero() {
		t.cred.TokenExpiresAt = expiresAt.Unix()
	} else if exp := TokenExpiry(token); exp > 0 {
		t.cred.TokenExpiresAt = exp
	}
	if err := t.store.SaveCredential(ctx, t.name, t.cred); err != nil && t.renewal.Warn != nil {
		t.renewal.Warn(err)
	}
	return token, nil
}

// expiring reports whether the token is missing or has less than
// RenewBefore left.
func (t *Tokens) expiring() bool {
	c := t.cred
	return c.Token == "" || c.TokenExpiresAt > 0 && !t.renewal.Now().Add(RenewBefore).Before(time.Unix(c.TokenExpiresAt, 0))
}

func (t *Tokens) expired() error {
	if t.cred.Token == "" {
		return failure.Usage("profile "+t.name+" is not logged in", "log in with cs auth login")
	}
	at := time.Unix(t.cred.TokenExpiresAt, 0).UTC().Format(time.RFC3339)
	return failure.Usage("the access token of profile "+t.name+" expired at "+at,
		"log in again with cs auth login; a login with an API key renews its tokens")
}

// TokenExpiry reads the exp claim of an access token, in Unix seconds, or
// returns 0 when the token is not a JWT with one. Nothing is verified here:
// Sous verifies the tokens it is sent.
func TokenExpiry(token string) int64 {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return 0
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return 0
	}
	var claims struct {
		Expiry float64 `json:"exp"`
	}
	if json.Unmarshal(raw, &claims) != nil || claims.Expiry <= 0 {
		return 0
	}
	return int64(claims.Expiry)
}
