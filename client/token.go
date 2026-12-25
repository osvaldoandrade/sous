package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/osvaldoandrade/sous/api"
)

// A TokenSource gives the bearer token of a call. A Client asks it before
// each attempt of a call, from many goroutines at once: it must be safe for
// concurrent use, and fast when it has a token.
type TokenSource interface {
	// Token returns the token to send, or "" to send none.
	Token(ctx context.Context) (string, error)
}

// A TokenRefresher is a TokenSource that can replace a token the server
// refused. A call answered with 401 asks it for a new token once, and is then
// sent once more. When Refresh fails, the call fails with its error, wrapped
// with what the call was doing, and not with the 401.
type TokenRefresher interface {
	TokenSource
	// Refresh returns a token to use instead of refused.
	Refresh(ctx context.Context, refused string) (string, error)
}

// StaticToken is a TokenSource of one token that does not change, such as an
// access token issued elsewhere.
type StaticToken string

// Token returns the token.
func (t StaticToken) Token(context.Context) (string, error) { return string(t), nil }

// TokenPath is where Tikti exchanges an API key for access tokens, relative to
// its URL.
const TokenPath = "/v1/oauth2/token" //nolint:gosec // G101: a URL path, not a credential

// ErrAPIKeyRefused is the cause of the error of an API key that the token URL
// does not accept: it is mistyped, expired or revoked, or of another
// identity provider.
var ErrAPIKeyRefused = errors.New("sous: the identity provider refused the API key")

const (
	// maxTokenAnswerBytes bounds the answers of the token URL and of GET
	// /v1/auth/provider.
	maxTokenAnswerBytes = 64 << 10
	// maxRenewBefore is the longest time before its expiry that a token is
	// renewed by default.
	maxRenewBefore = time.Minute
	// renewalPause spaces the attempts to renew a token that is still valid.
	renewalPause = 10 * time.Second
	// exchangeTimeout bounds each request of an exchange, the read of the
	// token URL and the exchange of the key, besides the context of the call:
	// callers that need a token wait for the exchange together.
	exchangeTimeout = 15 * time.Second
)

// APIKeyOptions configure an APIKeySource.
type APIKeyOptions struct {
	// TokenURL is where the key is exchanged, such as
	// https://tikti.example.com/v1/oauth2/token. When it is empty, the source
	// reads it from GET /v1/auth/provider of BaseURL the first time it needs
	// a token.
	TokenURL string
	// BaseURL is the control plane that names the token URL, when TokenURL is
	// empty.
	BaseURL string
	// HTTPClient makes the requests of the source. They carry the key, so they
	// follow no redirects: a copy of the client is used whose CheckRedirect
	// refuses them. When nil the source makes a client of its own.
	HTTPClient *http.Client
	// RenewBefore is how long before its expiry a token is replaced, half its
	// lifetime at most. When 0 it is a fifth of the lifetime, and a minute at
	// most.
	RenewBefore time.Duration
	// UserAgent is put before sous-go/<version> in the User-Agent header.
	UserAgent string
	// Now is the clock of the source, which the expiry of its tokens is on:
	// a caller that compares that expiry with a clock of its own gives it
	// here. When nil it is time.Now.
	Now func() time.Time
}

// AccessToken is an access token and when it expires.
type AccessToken struct {
	// Token is the bearer token.
	Token string
	// ExpiresAt is when the token expires: the time the exchange started plus
	// the lifetime the token URL answered, its expires_in, so that a token
	// that took two seconds to come is taken to expire two seconds sooner. It
	// is a time of the wall clock, without a monotonic reading, to store or to
	// show.
	ExpiresAt time.Time
}

// APIKeySource is a TokenSource that exchanges a Tikti API key of the tenant
// for access tokens (OAuth 2.0 client_credentials) and keeps the token until
// shortly before it expires. It is safe for concurrent use: callers that need
// a new token at once share one exchange. Each request of an exchange, the
// read of the token URL and the exchange of the key, ends after 15 seconds,
// or sooner when the context of the call ends sooner.
type APIKeySource struct {
	key         string
	baseURL     string
	http        *http.Client
	renewBefore time.Duration
	userAgent   string
	now         func() time.Time

	// lock is held by the goroutine that reads or changes the fields below:
	// a channel, so that a caller waiting for it can give up with its
	// context.
	lock      chan struct{}
	tokenURL  string
	token     string
	renewAt   time.Time
	expiresAt time.Time
}

// NewAPIKeySource returns the source of the access tokens of key. It needs
// opts.TokenURL, or opts.BaseURL to read it from.
func NewAPIKeySource(key string, opts APIKeyOptions) (*APIKeySource, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return nil, fmt.Errorf("%w: the API key is empty", ErrInvalidArgument)
	}
	s := &APIKeySource{
		key:         key,
		renewBefore: opts.RenewBefore,
		userAgent:   userAgent(opts.UserAgent),
		now:         opts.Now,
		lock:        make(chan struct{}, 1),
	}
	if s.now == nil {
		s.now = time.Now
	}
	switch {
	case opts.TokenURL != "":
		if err := checkURL("the token URL", opts.TokenURL); err != nil {
			return nil, err
		}
		s.tokenURL = opts.TokenURL
	case opts.BaseURL != "":
		if err := checkURL("the base URL", opts.BaseURL); err != nil {
			return nil, err
		}
		s.baseURL = strings.TrimRight(opts.BaseURL, "/")
	default:
		return nil, fmt.Errorf("%w: an API key source needs the token URL, or the base URL that names it", ErrInvalidArgument)
	}
	s.http = noRedirects(opts.HTTPClient)
	return s, nil
}

// Token returns a token that is not about to expire, exchanging the key for a
// new one when needed. While an exchange fails, a token that has not expired
// yet is still returned.
func (s *APIKeySource) Token(ctx context.Context) (string, error) {
	token, err := s.AccessToken(ctx)
	return token.Token, err
}

// AccessToken returns the token that Token returns, with when it expires,
// for a caller that stores the token or shows how long it lasts.
func (s *APIKeySource) AccessToken(ctx context.Context) (AccessToken, error) {
	if err := s.acquire(ctx); err != nil {
		return AccessToken{}, err
	}
	defer s.release()
	now := s.now()
	if s.token != "" && now.Before(s.renewAt) {
		return s.current(), nil
	}
	if _, err := s.exchange(ctx); err != nil {
		if s.token != "" && now.Before(s.expiresAt) {
			// Calls go on with the token they have, and the next exchange
			// waits a while instead of following each of them.
			s.renewAt = now.Add(min(renewalPause, s.expiresAt.Sub(now)/2))
			return s.current(), nil
		}
		return AccessToken{}, err
	}
	return s.current(), nil
}

// current is the token the source keeps, with its expiry on the wall clock.
// The caller holds the lock.
func (s *APIKeySource) current() AccessToken {
	return AccessToken{Token: s.token, ExpiresAt: s.expiresAt.Round(0)}
}

// Refresh returns a token other than refused: the one another call already
// got, or a new one.
func (s *APIKeySource) Refresh(ctx context.Context, refused string) (string, error) {
	if err := s.acquire(ctx); err != nil {
		return "", err
	}
	defer s.release()
	if s.token != "" && s.token != refused && s.now().Before(s.expiresAt) {
		return s.token, nil
	}
	return s.exchange(ctx)
}

func (s *APIKeySource) acquire(ctx context.Context) error {
	select {
	case s.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("sous: wait for an access token: %w", ctx.Err())
	}
}

func (s *APIKeySource) release() { <-s.lock }

// exchange trades the key for a new token and keeps it. The caller holds the
// lock.
func (s *APIKeySource) exchange(ctx context.Context) (string, error) {
	// The lifetime of the token counts from the start of the exchange, before
	// its requests: the token URL starts it when it answers, a while later,
	// and a token taken to expire too soon is renewed in time.
	started := s.now()
	if s.tokenURL == "" {
		tokenURL, err := s.providerTokenURL(ctx)
		if err != nil {
			return "", err
		}
		s.tokenURL = tokenURL
	}
	ctx, cancel := context.WithTimeout(ctx, exchangeTimeout)
	defer cancel()
	form := url.Values{"grant_type": {"client_credentials"}, "client_secret": {s.key}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("sous: exchange the API key: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", contentTypeJSON)
	req.Header.Set("User-Agent", s.userAgent)
	resp, err := s.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("sous: exchange the API key at %s: %w", s.tokenURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := readBounded(resp.Body, maxTokenAnswerBytes)
	if err != nil {
		return "", fmt.Errorf("sous: exchange the API key at %s: %w", s.tokenURL, err)
	}
	var body struct {
		AccessToken      string `json:"access_token"`
		ExpiresIn        int64  `json:"expires_in"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	decodeErr := json.Unmarshal(raw, &body)
	switch {
	case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnauthorized:
		reason := strings.TrimSpace(body.Error + " " + body.ErrorDescription)
		if reason == "" {
			reason = "status " + itoa64(int64(resp.StatusCode))
		}
		return "", fmt.Errorf("%w: %s", ErrAPIKeyRefused, reason)
	case resp.StatusCode != http.StatusOK:
		return "", fmt.Errorf("sous: exchange the API key at %s: status %d: %s", s.tokenURL, resp.StatusCode, bodyStart(raw))
	case decodeErr != nil:
		return "", fmt.Errorf("sous: exchange the API key at %s: decode the answer: %w", s.tokenURL, decodeErr)
	case body.AccessToken == "" || body.ExpiresIn <= 0:
		return "", fmt.Errorf("sous: exchange the API key at %s: the answer has no token or no lifetime", s.tokenURL)
	}
	lifetime := time.Duration(min(body.ExpiresIn, 366*86400)) * time.Second
	renewBefore := s.renewBefore
	if renewBefore <= 0 {
		renewBefore = min(lifetime/5, maxRenewBefore)
	}
	s.token = body.AccessToken
	s.expiresAt = started.Add(lifetime)
	// A token is used for half its lifetime at least, so that a RenewBefore
	// longer than the lifetime does not exchange the key on every call.
	s.renewAt = s.expiresAt.Add(-min(renewBefore, lifetime/2))
	return s.token, nil
}

// providerTokenURL reads the token URL from GET /v1/auth/provider.
func (s *APIKeySource) providerTokenURL(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, exchangeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/v1/auth/provider", nil)
	if err != nil {
		return "", fmt.Errorf("sous: read the token URL: %w", err)
	}
	req.Header.Set("Accept", contentTypeJSON)
	req.Header.Set("User-Agent", s.userAgent)
	resp, err := s.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("sous: read the token URL from %s: %w", s.baseURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := readBounded(resp.Body, maxTokenAnswerBytes)
	if err != nil {
		return "", fmt.Errorf("sous: read the token URL from %s: %w", s.baseURL, err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("sous: read the token URL from %s: %w", s.baseURL, decodeError(resp.StatusCode, resp.Header, raw, s.now()))
	}
	var info api.LoginInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return "", fmt.Errorf("sous: read the token URL from %s: %w", s.baseURL, err)
	}
	if err := checkURL("the token_url of "+s.baseURL, info.TokenURL); err != nil {
		return "", err
	}
	return info.TokenURL, nil
}

// noRedirects returns a client that makes the requests of hc, or of a client
// of its own, but follows no redirect.
func noRedirects(hc *http.Client) *http.Client {
	var c http.Client
	if hc != nil {
		c = *hc
	} else {
		c.Transport = newTransport()
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &c
}

// checkURL reports whether raw is an http or https URL with a host.
func checkURL(what, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: %s must be an http or https URL, not %q", ErrInvalidArgument, what, raw)
	}
	return nil
}
