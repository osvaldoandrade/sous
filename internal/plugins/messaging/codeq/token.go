package codeq

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/secrets"
)

const (
	// TenantCredentialPath is where a tenant keeps the Tikti API key that
	// lets Sous use the tenant's queues. Secret providers scope the path to
	// the tenant.
	TenantCredentialPath = "codeq/credential"

	tokenRequestTimeout = 10 * time.Second
	// minTokenAge is how old a refused token must be to be replaced. One
	// refused right after it was issued points at a wrong setup, which more
	// tokens would not fix and Tikti's limit per key would punish.
	minTokenAge   = 30 * time.Second
	maxTokenBytes = 64 << 10
)

// owner says whose queues a call reaches. The zero value is a tenant without
// a name, which has no credential, so a missing tenant can never fall back to
// the installation's queues.
type owner struct {
	platform bool
	tenant   string
}

var platform = owner{platform: true}

func tenantOwner(tenant string) owner { return owner{tenant: strings.TrimSpace(tenant)} }

func (o owner) String() string {
	if o.platform {
		return "this installation"
	}
	return "tenant " + o.tenant
}

// tokenSource exchanges Tikti API keys for access tokens (OAuth 2.0
// client_credentials) and caches each token until shortly before it expires.
// codeQ takes the tenant of a request only from its token, so the token used
// decides which queues a call can reach.
type tokenSource struct {
	tokenURL string
	platform string
	secrets  secrets.Provider
	client   *http.Client
	now      func() time.Time

	mu      sync.Mutex
	entries map[owner]*tokenEntry
}

type tokenEntry struct {
	mu        sync.Mutex
	token     string
	issuedAt  time.Time
	refreshAt time.Time
	expiresAt time.Time
}

// Token returns an access token for the owner's queues.
func (s *tokenSource) Token(ctx context.Context, o owner) (string, error) {
	entry := s.entry(o)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	now := s.now()
	if entry.token != "" && now.Before(entry.refreshAt) {
		return entry.token, nil
	}
	token, lifetime, err := s.issue(ctx, o)
	if err != nil {
		// A token that is still valid outlives a short Tikti outage.
		if entry.token != "" && now.Before(entry.expiresAt) {
			return entry.token, nil
		}
		return "", err
	}
	entry.token = token
	entry.issuedAt = now
	entry.refreshAt = now.Add(lifetime * 4 / 5)
	entry.expiresAt = now.Add(lifetime)
	return token, nil
}

// Replace reports whether a call that codeQ refused is worth repeating with
// another token: one that a concurrent call already fetched, or a new one when
// the refused token is old enough.
func (s *tokenSource) Replace(o owner, refused string) bool {
	entry := s.entry(o)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.token != refused {
		return true
	}
	if s.now().Sub(entry.issuedAt) < minTokenAge {
		return false
	}
	entry.token = ""
	return true
}

func (s *tokenSource) entry(o owner) *tokenEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[o]
	if !ok {
		entry = &tokenEntry{}
		s.entries[o] = entry
	}
	return entry
}

func (s *tokenSource) credential(ctx context.Context, o owner) (string, error) {
	if o.platform {
		return s.platform, nil
	}
	if o.tenant == "" {
		return "", cserrors.New(cserrors.CSCodeQNotConnected, "a tenant is required to use a codeQ queue")
	}
	value, err := s.secrets.Get(ctx, o.tenant, secrets.SecretRef{Name: "codeq_credential", Path: TenantCredentialPath})
	if err != nil {
		var cserr *cserrors.CSError
		if errors.As(err, &cserr) && cserr.Code == cserrors.CSSecretNotFound {
			return "", cserrors.New(cserrors.CSCodeQNotConnected,
				fmt.Sprintf("tenant %s has no codeQ credential: store a Tikti API key for its codeQ audience in the secret %q", o.tenant, TenantCredentialPath))
		}
		return "", cserrors.Wrap(cserrors.CSSecretUnavailable, "read codeQ credential of tenant "+o.tenant, err)
	}
	if value = strings.TrimSpace(value); value == "" {
		return "", cserrors.New(cserrors.CSCodeQNotConnected, "the codeQ credential of tenant "+o.tenant+" is empty")
	}
	return value, nil
}

func (s *tokenSource) issue(ctx context.Context, o owner) (string, time.Duration, error) {
	credential, err := s.credential(ctx, o)
	if err != nil {
		return "", 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, tokenRequestTimeout)
	defer cancel()
	form := url.Values{"grant_type": {"client_credentials"}, "client_secret": {credential}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.client.Do(req)
	if err != nil {
		return "", 0, cserrors.Wrap(cserrors.CSIdentityUnavailable, "request a codeQ access token from Tikti", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenBytes))
	if err != nil {
		return "", 0, cserrors.Wrap(cserrors.CSIdentityUnavailable, "read the codeQ access token from Tikti", err)
	}
	var body struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
		Error       string `json:"error"`
	}
	_ = json.Unmarshal(raw, &body)
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusBadRequest:
		return "", 0, cserrors.New(cserrors.CSCodeQNotConnected,
			fmt.Sprintf("Tikti refused the codeQ credential of %s: %s", o, body.Error))
	case resp.StatusCode != http.StatusOK:
		return "", 0, cserrors.New(cserrors.CSIdentityUnavailable, fmt.Sprintf("Tikti answered %d to a codeQ token request", resp.StatusCode))
	case body.AccessToken == "" || body.ExpiresIn <= 0:
		return "", 0, cserrors.New(cserrors.CSIdentityUnavailable, "Tikti answered a codeQ token request without a token")
	}
	// A tenant can store any credential in its own secret. Using one of
	// another tenant would route its messages to that tenant's queues.
	if !o.platform {
		issuedFor, err := tokenTenant(body.AccessToken)
		if err != nil {
			return "", 0, err
		}
		if issuedFor != o.tenant {
			return "", 0, cserrors.New(cserrors.CSCodeQNotConnected, "the codeQ credential of tenant "+o.tenant+" belongs to another tenant")
		}
	}
	return body.AccessToken, time.Duration(body.ExpiresIn) * time.Second, nil
}

// tokenTenant reads the tid claim. The token came straight from Tikti over
// the configured token URL, so its signature is not checked again; codeQ
// verifies it on every call.
func tokenTenant(token string) (string, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", cserrors.New(cserrors.CSIdentityUnavailable, "Tikti issued a malformed access token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", cserrors.Wrap(cserrors.CSIdentityUnavailable, "decode the access token issued by Tikti", err)
	}
	var claims struct {
		Tenant string `json:"tid"`
	}
	if err := json.Unmarshal(raw, &claims); err != nil {
		return "", cserrors.Wrap(cserrors.CSIdentityUnavailable, "decode the access token issued by Tikti", err)
	}
	return claims.Tenant, nil
}
