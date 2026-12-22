// Package tikti gets access tokens from Tikti for the calls Sous makes to the
// services that trust the same Tikti: codeQ and CefasDB.
package tikti

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
)

const (
	tokenRequestTimeout = 10 * time.Second
	// minTokenAge is how old a refused token must be to be replaced. One
	// refused right after it was issued points at a wrong setup, which more
	// tokens would not fix and Tikti's limit per key would punish.
	minTokenAge = 30 * time.Second
	// renewalPause spaces the attempts to renew a token that is still valid.
	renewalPause  = 10 * time.Second
	maxTokenBytes = 64 << 10
)

// TokenPath is where Tikti exchanges an API key for access tokens, relative
// to its issuer URL.
const TokenPath = "/v1/oauth2/token" //nolint:gosec // G101: a URL path, not a credential

// RefusedError is Tikti's answer to an API key it does not accept.
type RefusedError struct{ Reason string }

func (e *RefusedError) Error() string { return "Tikti refused the API key: " + e.Reason }

// APIKey exchanges a Tikti API key for access tokens (OAuth 2.0
// client_credentials) and caches them. Audience, tenant and scopes of the
// tokens are those of the key.
//
// A token is renewed before it expires, while calls go on using it. They
// depend on Tikti only when there is no valid token.
type APIKey struct {
	TokenURL string
	Client   *http.Client
	Now      func() time.Time
	// Credential returns the API key. It is read again for every new token,
	// so a rotated key is picked up without a restart.
	Credential func(ctx context.Context) (string, error)
	// Accept, if set, checks a new token before it is used.
	Accept func(token string) error

	mu        sync.Mutex
	token     string
	issuedAt  time.Time
	refreshAt time.Time
	expiresAt time.Time
	// request is the token request under way, shared by all who wait for it.
	request *tokenRequest
}

// NewAPIKey returns the token source of one API key that does not change
// while the process runs.
func NewAPIKey(tokenURL, credential string) *APIKey {
	return &APIKey{
		TokenURL:   tokenURL,
		Client:     NewHTTPClient(2),
		Now:        time.Now,
		Credential: func(context.Context) (string, error) { return credential, nil },
	}
}

type tokenRequest struct {
	done  chan struct{}
	token string
	err   error
}

// Token returns an access token that has not expired.
func (k *APIKey) Token(ctx context.Context) (string, error) {
	k.mu.Lock()
	now := k.Now()
	token := k.token
	if token != "" && !now.Before(k.expiresAt) {
		token = ""
	}
	if token != "" && now.Before(k.refreshAt) {
		k.mu.Unlock()
		return token, nil
	}
	request := k.request
	if request == nil {
		request = &tokenRequest{done: make(chan struct{})}
		k.request = request
		// Others may wait for the same token, so it is not bound to the
		// call that happens to ask first.
		go k.renew(context.WithoutCancel(ctx), request)
	}
	k.mu.Unlock()
	if token != "" {
		return token, nil
	}
	select {
	case <-request.done:
		return request.token, request.err
	case <-ctx.Done():
		return "", cserrors.Wrap(cserrors.CSIdentityUnavailable, "wait for an access token from Tikti", ctx.Err())
	}
}

func (k *APIKey) renew(ctx context.Context, request *tokenRequest) {
	ctx, cancel := context.WithTimeout(ctx, tokenRequestTimeout)
	defer cancel()
	token, lifetime, err := k.issue(ctx)
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.Now()
	if err == nil {
		k.token = token
		k.issuedAt = now
		k.refreshAt = now.Add(lifetime * 4 / 5)
		k.expiresAt = now.Add(lifetime)
	} else {
		k.refreshAt = now.Add(renewalPause)
	}
	request.token, request.err = token, err
	k.request = nil
	close(request.done)
}

// Replace reports whether a call that was refused with this token is worth
// repeating with another one: a token that a concurrent call already fetched,
// or a new one when the refused token is old enough.
func (k *APIKey) Replace(refused string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.token != refused {
		return true
	}
	if k.Now().Sub(k.issuedAt) < minTokenAge {
		return false
	}
	k.token = ""
	return true
}

func (k *APIKey) issue(ctx context.Context) (string, time.Duration, error) {
	credential, err := k.Credential(ctx)
	if err != nil {
		return "", 0, err
	}
	token, lifetime, err := Exchange(ctx, k.Client, k.TokenURL, credential)
	if err != nil {
		return "", 0, err
	}
	if k.Accept != nil {
		if err := k.Accept(token); err != nil {
			return "", 0, err
		}
	}
	return token, lifetime, nil
}

// Exchange trades an API key for one access token and reports how long the
// token is valid. A key that Tikti does not accept gives a *RefusedError.
func Exchange(ctx context.Context, client *http.Client, tokenURL, credential string) (string, time.Duration, error) {
	form := url.Values{"grant_type": {"client_credentials"}, "client_secret": {credential}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := client.Do(req)
	if err != nil {
		return "", 0, cserrors.Wrap(cserrors.CSIdentityUnavailable, "request an access token from Tikti", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenBytes))
	if err != nil {
		return "", 0, cserrors.Wrap(cserrors.CSIdentityUnavailable, "read the access token from Tikti", err)
	}
	var body struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
		Error       string `json:"error"`
	}
	_ = json.Unmarshal(raw, &body)
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusBadRequest:
		return "", 0, &RefusedError{Reason: body.Error}
	case resp.StatusCode != http.StatusOK:
		return "", 0, cserrors.New(cserrors.CSIdentityUnavailable, fmt.Sprintf("Tikti answered %d to a token request", resp.StatusCode))
	case body.AccessToken == "" || body.ExpiresIn <= 0:
		return "", 0, cserrors.New(cserrors.CSIdentityUnavailable, "Tikti answered a token request without a token")
	}
	return body.AccessToken, time.Duration(body.ExpiresIn) * time.Second, nil
}

// TokenTenant reads the tid claim of a token that came straight from Tikti.
// The signature is not checked again: the service the token is for does that
// on every call.
func TokenTenant(token string) (string, error) {
	tenant, _, err := TokenIdentity(token)
	return tenant, err
}

// TokenIdentity reads the tenant and the audience of a token that came
// straight from Tikti, without checking its signature.
func TokenIdentity(token string) (tenant, audience string, err error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", "", cserrors.New(cserrors.CSIdentityUnavailable, "Tikti issued a malformed access token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", "", cserrors.Wrap(cserrors.CSIdentityUnavailable, "decode the access token issued by Tikti", err)
	}
	var claims struct {
		Tenant   string          `json:"tid"`
		Audience json.RawMessage `json:"aud"`
	}
	if err := json.Unmarshal(raw, &claims); err != nil {
		return "", "", cserrors.Wrap(cserrors.CSIdentityUnavailable, "decode the access token issued by Tikti", err)
	}
	// RFC 7519 allows one audience or a list of them.
	var many []string
	if json.Unmarshal(claims.Audience, &audience) != nil && json.Unmarshal(claims.Audience, &many) == nil && len(many) > 0 {
		audience = many[0]
	}
	return claims.Tenant, audience, nil
}

// ReadCredential returns the API key a configuration section names, given
// directly or as a file. setting is the path of the section, for messages.
func ReadCredential(setting, value, file string) (string, error) {
	value, file = strings.TrimSpace(value), strings.TrimSpace(file)
	if value != "" && file != "" {
		return "", fmt.Errorf("set either %s.credential or credential_file, not both", setting)
	}
	if file != "" {
		raw, err := os.ReadFile(filepath.Clean(file))
		if err != nil {
			return "", fmt.Errorf("read %s.credential_file: %w", setting, err)
		}
		value = strings.TrimSpace(string(raw))
	}
	if value == "" {
		return "", errors.New(setting + ".credential (a Tikti API key of the platform tenant) is required")
	}
	return value, nil
}

// NewHTTPClient returns a client for requests that carry credentials. They go
// only to the configured address, so redirects are not followed.
func NewHTTPClient(maxIdleConnsPerHost int) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = maxIdleConnsPerHost
	return &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
