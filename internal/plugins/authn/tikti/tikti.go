// Package tikti authenticates requests with access tokens issued by Tikti,
// the identity provider of the ecosystem Sous runs in.
//
// Tikti signs access tokens with RS256 and publishes the public keys as a
// JWKS document. The driver verifies each token locally: signature, issuer,
// audience, expiry and the mandatory tenant claim. No request is made to
// Tikti on the request path; the key set is fetched once, cached, and
// fetched again when a token names a key the cache does not hold.
//
// The principal's tenant is the token's `tid` claim and its roles are the
// entries of the `scope` claim, so an action such as `cs:function:create`
// is granted by a scope of the same name on the Sous client in Tikti.
// Tikti's global `role` claim (ADMIN, COMPANY_ADMIN, ...) is deliberately
// not used: it describes the user inside Tikti, not what the user may do
// in Sous.
package tikti

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	tiktiapi "github.com/osvaldoandrade/sous/internal/tikti"
)

const (
	// jwksPath is where Tikti serves its signing keys, relative to the
	// issuer URL.
	jwksPath = "/v1/.well-known/jwks.json"

	defaultJWKSCache = 5 * time.Minute
	// minRefreshInterval bounds how often an unknown key id can trigger a
	// fetch, so a stream of forged tokens cannot be used to hammer Tikti.
	minRefreshInterval = 5 * time.Second
	// clockSkew tolerates small clock differences when checking exp/nbf.
	clockSkew = 30 * time.Second
	// minKeyBits rejects RSA keys too small to trust.
	minKeyBits = 2048
)

// Provider verifies Tikti access tokens.
type Provider struct {
	issuer   string
	audience string
	jwksURL  string
	cacheTTL time.Duration
	client   *http.Client
	now      func() time.Time

	mu          sync.Mutex
	keys        map[string]*rsa.PublicKey
	fetchedAt   time.Time
	lastAttempt time.Time
}

// NewFromConfig builds the provider from plugins.authn.tikti.
func NewFromConfig(cfg config.Config) (authz.Provider, error) {
	t := cfg.Plugins.AuthN.Tikti
	issuer := strings.TrimRight(strings.TrimSpace(t.IssuerURL), "/")
	if issuer == "" {
		return nil, fmt.Errorf("plugins.authn.tikti.issuer_url is required")
	}
	audience := strings.TrimSpace(t.Audience)
	if audience == "" {
		return nil, fmt.Errorf("plugins.authn.tikti.audience is required")
	}
	jwksURL := strings.TrimSpace(t.JWKSURL)
	if jwksURL == "" {
		jwksURL = issuer + jwksPath
	}
	cacheTTL := time.Duration(t.JWKSCacheSeconds) * time.Second
	if cacheTTL <= 0 {
		cacheTTL = defaultJWKSCache
	}
	return &Provider{
		issuer:   issuer,
		audience: audience,
		jwksURL:  jwksURL,
		cacheTTL: cacheTTL,
		// Its own transport: the key set is fetched rarely, and never over
		// connections that other code of the process shares.
		client: &http.Client{Timeout: 5 * time.Second, Transport: tiktiapi.NewTransport(2)},
		now:    time.Now,
	}, nil
}

// Name implements authz.Provider.
func (p *Provider) Name() string { return "tikti" }

type tokenHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
}

type tokenClaims struct {
	Issuer    string          `json:"iss"`
	Audience  json.RawMessage `json:"aud"`
	Subject   string          `json:"sub"`
	Email     string          `json:"email"`
	Tenant    string          `json:"tid"`
	Scope     string          `json:"scope"`
	Roles     []string        `json:"roles"`
	Expiry    float64         `json:"exp"`
	NotBefore float64         `json:"nbf"`
}

// Introspect implements authz.Provider. It verifies the access token and
// returns the principal it carries.
func (p *Provider) Introspect(ctx context.Context, token string) (authz.Principal, error) {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 3 {
		return authz.Principal{}, invalid("malformed token")
	}
	var header tokenHeader
	if err := decodeSegment(parts[0], &header); err != nil {
		return authz.Principal{}, invalid("malformed token header")
	}
	// Only RS256 is accepted. In particular the HS256 identity token that
	// Tikti issues at sign-in is not an access token and is refused here.
	if header.Alg != "RS256" {
		return authz.Principal{}, invalid("unsupported token algorithm")
	}
	if header.Kid == "" {
		return authz.Principal{}, invalid("token has no key id")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return authz.Principal{}, invalid("malformed token signature")
	}

	key, err := p.key(ctx, header.Kid)
	if err != nil {
		return authz.Principal{}, err
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature); err != nil {
		return authz.Principal{}, invalid("token signature is not valid")
	}

	var claims tokenClaims
	if err := decodeSegment(parts[1], &claims); err != nil {
		return authz.Principal{}, invalid("malformed token claims")
	}
	now := p.now()
	if claims.Expiry <= 0 {
		return authz.Principal{}, invalid("token has no expiry")
	}
	if now.After(time.Unix(int64(claims.Expiry), 0).Add(clockSkew)) {
		return authz.Principal{}, cserrors.New(cserrors.CSAuthnExpiredToken, "token expired")
	}
	if claims.NotBefore > 0 && now.Add(clockSkew).Before(time.Unix(int64(claims.NotBefore), 0)) {
		return authz.Principal{}, invalid("token is not valid yet")
	}
	if strings.TrimRight(claims.Issuer, "/") != p.issuer {
		return authz.Principal{}, invalid("token was not issued by the configured Tikti")
	}
	if !audienceContains(claims.Audience, p.audience) {
		return authz.Principal{}, invalid("token was not issued for this audience")
	}
	// A token without a tenant cannot act on any tenant.
	if err := domain.ValidateTenant(claims.Tenant); err != nil {
		return authz.Principal{}, invalid("token has no valid tenant")
	}

	sub := claims.Subject
	if sub == "" {
		sub = claims.Email
	}
	roles := strings.Fields(claims.Scope)
	for _, role := range claims.Roles {
		if role = strings.TrimSpace(role); role != "" {
			roles = append(roles, role)
		}
	}
	return authz.Principal{Sub: sub, Tenant: claims.Tenant, Roles: roles, Exp: int64(claims.Expiry)}, nil
}

func invalid(message string) error {
	return cserrors.New(cserrors.CSAuthnInvalidToken, message)
}

func decodeSegment(segment string, out any) error {
	raw, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

// audienceContains accepts the two shapes RFC 7519 allows for `aud`: a
// single string or an array of strings.
func audienceContains(raw json.RawMessage, want string) bool {
	var single string
	if json.Unmarshal(raw, &single) == nil {
		return single == want
	}
	var many []string
	if json.Unmarshal(raw, &many) == nil {
		for _, aud := range many {
			if aud == want {
				return true
			}
		}
	}
	return false
}

// key returns the public key for kid, fetching the key set when the cache
// is empty, stale, or does not know kid.
func (p *Provider) key(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.now()
	key, known := p.keys[kid]
	fresh := now.Sub(p.fetchedAt) < p.cacheTTL
	if known && fresh {
		return key, nil
	}
	// Refresh, unless a fetch was attempted moments ago. Without a usable
	// cached key that is reported as unavailable rather than as a bad
	// token, because the caller may hold a perfectly valid one.
	if now.Sub(p.lastAttempt) >= minRefreshInterval {
		p.lastAttempt = now
		keys, err := p.fetchKeys(ctx)
		if err == nil {
			p.keys, p.fetchedAt = keys, now
		} else if !known {
			return nil, cserrors.Wrap(cserrors.CSIdentityUnavailable, "tikti signing keys are unavailable", err)
		}
	}
	if key, ok := p.keys[kid]; ok {
		return key, nil
	}
	return nil, invalid("token was signed with an unknown key")
}

type jwksDocument struct {
	Keys []struct {
		Kty string `json:"kty"`
		Kid string `json:"kid"`
		Use string `json:"use"`
		N   string `json:"n"`
		E   string `json:"e"`
	} `json:"keys"`
}

func (p *Provider) fetchKeys(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.jwksURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("jwks endpoint answered %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	var doc jwksDocument
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("decode jwks: %w", err)
	}
	keys := map[string]*rsa.PublicKey{}
	for _, k := range doc.Keys {
		if k.Kty != "RSA" || k.Kid == "" || (k.Use != "" && k.Use != "sig") {
			continue
		}
		n, errN := base64.RawURLEncoding.DecodeString(k.N)
		e, errE := base64.RawURLEncoding.DecodeString(k.E)
		if errN != nil || errE != nil || len(e) == 0 || len(e) > 4 {
			continue
		}
		modulus := new(big.Int).SetBytes(n)
		if modulus.BitLen() < minKeyBits {
			continue
		}
		exponent := 0
		for _, b := range e {
			exponent = exponent<<8 | int(b)
		}
		keys[k.Kid] = &rsa.PublicKey{N: modulus, E: exponent}
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("jwks document has no usable RSA signing key")
	}
	return keys, nil
}
