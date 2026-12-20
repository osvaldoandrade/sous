package tikti

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/authz"
	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/httpx"
)

// issuer is a stand-in for Tikti's token endpoint and JWKS document. It
// signs tokens with the same algorithm and claim names Tikti v0.2 uses.
type issuer struct {
	t       *testing.T
	server  *httptest.Server
	keys    map[string]*rsa.PrivateKey
	fetches atomic.Int64
	fail    atomic.Bool
}

func newIssuer(t *testing.T) *issuer {
	t.Helper()
	iss := &issuer{t: t, keys: map[string]*rsa.PrivateKey{}}
	iss.addKey("kid-1")
	iss.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != jwksPath {
			http.NotFound(w, r)
			return
		}
		iss.fetches.Add(1)
		if iss.fail.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		type jwk struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			Alg string `json:"alg"`
			Use string `json:"use"`
			N   string `json:"n"`
			E   string `json:"e"`
		}
		doc := struct {
			Keys []jwk `json:"keys"`
		}{}
		for kid, key := range iss.keys {
			doc.Keys = append(doc.Keys, jwk{
				Kty: "RSA", Kid: kid, Alg: "RS256", Use: "sig",
				N: base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				E: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			})
		}
		_ = json.NewEncoder(w).Encode(doc)
	}))
	t.Cleanup(iss.server.Close)
	return iss
}

func (i *issuer) addKey(kid string) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		i.t.Fatal(err)
	}
	i.keys[kid] = key
}

func (i *issuer) claims() map[string]any {
	now := time.Now()
	return map[string]any{
		"iss": i.server.URL, "aud": "sous", "sub": "user-1", "email": "dev@example.com",
		"tid": "acme-dev", "role": "ADMIN",
		"scope": "cs:function:create cs:function:read",
		"iat":   now.Unix(), "exp": now.Add(time.Hour).Unix(),
	}
}

func segment(v any) string {
	raw, _ := json.Marshal(v)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func (i *issuer) sign(kid string, key *rsa.PrivateKey, claims map[string]any) string {
	input := segment(map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid}) + "." + segment(claims)
	digest := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		i.t.Fatal(err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func (i *issuer) token(mutate func(map[string]any)) string {
	claims := i.claims()
	if mutate != nil {
		mutate(claims)
	}
	return i.sign("kid-1", i.keys["kid-1"], claims)
}

func (i *issuer) provider() *Provider {
	cfg := config.Config{}
	cfg.Plugins.AuthN.Tikti.IssuerURL = i.server.URL + "/"
	cfg.Plugins.AuthN.Tikti.Audience = "sous"
	p, err := NewFromConfig(cfg)
	if err != nil {
		i.t.Fatal(err)
	}
	return p.(*Provider)
}

func codeOf(err error) cserrors.Code {
	var cserr *cserrors.CSError
	if errors.As(err, &cserr) {
		return cserr.Code
	}
	return ""
}

func TestNewFromConfigRequiresIssuerAndAudience(t *testing.T) {
	cfg := config.Config{}
	if _, err := NewFromConfig(cfg); err == nil {
		t.Fatal("expected an error without issuer_url")
	}
	cfg.Plugins.AuthN.Tikti.IssuerURL = "http://tikti.example.com"
	if _, err := NewFromConfig(cfg); err == nil {
		t.Fatal("expected an error without audience")
	}
	cfg.Plugins.AuthN.Tikti.Audience = "sous"
	p, err := NewFromConfig(cfg)
	if err != nil || p.Name() != "tikti" {
		t.Fatalf("provider=%v err=%v", p, err)
	}
	if got := p.(*Provider).jwksURL; got != "http://tikti.example.com/v1/.well-known/jwks.json" {
		t.Fatalf("default jwks url = %q", got)
	}
}

func TestAccessTokenBecomesTenantBoundPrincipal(t *testing.T) {
	iss := newIssuer(t)
	p := iss.provider()

	principal, err := p.Introspect(context.Background(), iss.token(nil))
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if principal.Sub != "user-1" || principal.Tenant != "acme-dev" || principal.Exp == 0 {
		t.Fatalf("principal = %+v", principal)
	}
	// Actions come from the scopes. Tikti's global role claim (ADMIN)
	// must not turn the caller into a Sous administrator.
	if !authz.CheckAction(principal, "cs:function:create") || !authz.CheckAction(principal, "cs:function:read") {
		t.Fatalf("scopes were not granted as actions: %+v", principal.Roles)
	}
	if authz.CheckAction(principal, "cs:function:publish") {
		t.Fatalf("an action outside the token's scopes was granted: %+v", principal.Roles)
	}
	if !authz.TenantMatches(principal, "acme-dev") || authz.TenantMatches(principal, "other-tenant") {
		t.Fatalf("principal must be bound to its own tenant: %+v", principal)
	}

	// Tenant roles, when Tikti emits them, are added to the scopes.
	withRoles, err := p.Introspect(context.Background(), iss.token(func(c map[string]any) { c["roles"] = []string{"payments-invoker"} }))
	if err != nil || len(withRoles.Roles) != 3 || withRoles.Roles[2] != "payments-invoker" {
		t.Fatalf("roles claim: %+v err=%v", withRoles, err)
	}
	// The audience may be an array.
	if _, err := p.Introspect(context.Background(), iss.token(func(c map[string]any) { c["aud"] = []string{"other", "sous"} })); err != nil {
		t.Fatalf("array audience: %v", err)
	}
}

func TestTokensThatMustBeRefused(t *testing.T) {
	iss := newIssuer(t)
	p := iss.provider()
	stranger, _ := rsa.GenerateKey(rand.Reader, 2048)

	hs256 := segment(map[string]any{"alg": "HS256", "typ": "JWT"}) + "." + segment(iss.claims()) + "." + base64.RawURLEncoding.EncodeToString([]byte("mac"))
	unsigned := segment(map[string]any{"alg": "none", "kid": "kid-1"}) + "." + segment(iss.claims()) + "."
	valid := iss.token(nil)
	tampered := valid[:len(valid)-6] + "AAAAAA"

	cases := map[string]struct {
		token string
		code  cserrors.Code
	}{
		"empty":                {"", cserrors.CSAuthnInvalidToken},
		"not a jwt":            {"abc.def", cserrors.CSAuthnInvalidToken},
		"identity token":       {hs256, cserrors.CSAuthnInvalidToken},
		"alg none":             {unsigned, cserrors.CSAuthnInvalidToken},
		"tampered signature":   {tampered, cserrors.CSAuthnInvalidToken},
		"signed by a stranger": {iss.sign("kid-1", stranger, iss.claims()), cserrors.CSAuthnInvalidToken},
		"unknown key id":       {iss.sign("kid-9", stranger, iss.claims()), cserrors.CSAuthnInvalidToken},
		"expired":              {iss.token(func(c map[string]any) { c["exp"] = time.Now().Add(-time.Hour).Unix() }), cserrors.CSAuthnExpiredToken},
		"no expiry":            {iss.token(func(c map[string]any) { delete(c, "exp") }), cserrors.CSAuthnInvalidToken},
		"not yet valid":        {iss.token(func(c map[string]any) { c["nbf"] = time.Now().Add(time.Hour).Unix() }), cserrors.CSAuthnInvalidToken},
		"other issuer":         {iss.token(func(c map[string]any) { c["iss"] = "http://evil.example.com" }), cserrors.CSAuthnInvalidToken},
		"other audience":       {iss.token(func(c map[string]any) { c["aud"] = "codeq" }), cserrors.CSAuthnInvalidToken},
		"no tenant":            {iss.token(func(c map[string]any) { delete(c, "tid") }), cserrors.CSAuthnInvalidToken},
		"malformed tenant":     {iss.token(func(c map[string]any) { c["tid"] = "Acme Dev" }), cserrors.CSAuthnInvalidToken},
	}
	for name, c := range cases {
		principal, err := p.Introspect(context.Background(), c.token)
		if err == nil {
			t.Errorf("%s: token accepted as %+v", name, principal)
			continue
		}
		if got := codeOf(err); got != c.code {
			t.Errorf("%s: code = %s, want %s (%v)", name, got, c.code, err)
		}
	}
}

func TestKeySetIsCachedAndRefreshedForNewKeys(t *testing.T) {
	iss := newIssuer(t)
	p := iss.provider()
	clock := time.Now()
	p.now = func() time.Time { return clock }

	for range 5 {
		if _, err := p.Introspect(context.Background(), iss.token(nil)); err != nil {
			t.Fatalf("Introspect: %v", err)
		}
	}
	if got := iss.fetches.Load(); got != 1 {
		t.Fatalf("the key set was fetched %d times for 5 tokens, want 1", got)
	}

	// Tikti rotates: a token signed with a key the cache has never seen
	// triggers one refresh, after the refresh interval.
	iss.addKey("kid-2")
	rotated := iss.sign("kid-2", iss.keys["kid-2"], iss.claims())
	if _, err := p.Introspect(context.Background(), rotated); codeOf(err) != cserrors.CSAuthnInvalidToken {
		t.Fatalf("an unknown key inside the refresh interval must be refused, got %v", err)
	}
	clock = clock.Add(minRefreshInterval + time.Second)
	if _, err := p.Introspect(context.Background(), rotated); err != nil {
		t.Fatalf("token signed with the rotated key: %v", err)
	}
	if got := iss.fetches.Load(); got != 2 {
		t.Fatalf("fetches = %d, want 2", got)
	}

	// A stream of tokens naming unknown keys cannot hammer the issuer.
	stranger, _ := rsa.GenerateKey(rand.Reader, 2048)
	for range 20 {
		_, _ = p.Introspect(context.Background(), iss.sign("kid-x", stranger, iss.claims()))
	}
	if got := iss.fetches.Load(); got != 2 {
		t.Fatalf("unknown key ids caused %d fetches inside the refresh interval", got-2)
	}
}

func TestUnreachableKeySetIsReportedAsUnavailable(t *testing.T) {
	iss := newIssuer(t)
	p := iss.provider()
	clock := time.Now()
	p.now = func() time.Time { return clock }
	token := iss.token(nil)

	// With no keys ever fetched, a failing JWKS endpoint is a 503, not a
	// verdict on the caller's token.
	iss.fail.Store(true)
	if _, err := p.Introspect(context.Background(), token); codeOf(err) != cserrors.CSIdentityUnavailable {
		t.Fatalf("expected CS_IDENTITY_UNAVAILABLE, got %v", err)
	}
	if httpx.StatusCode(cserrors.CSIdentityUnavailable) != http.StatusServiceUnavailable {
		t.Fatalf("CS_IDENTITY_UNAVAILABLE must map to 503")
	}

	iss.fail.Store(false)
	clock = clock.Add(minRefreshInterval + time.Second)
	if _, err := p.Introspect(context.Background(), token); err != nil {
		t.Fatalf("after recovery: %v", err)
	}

	// Once keys are cached, an outage during a refresh keeps serving the
	// keys already known instead of locking every caller out.
	iss.fail.Store(true)
	clock = clock.Add(p.cacheTTL + time.Minute)
	if _, err := p.Introspect(context.Background(), token); err != nil {
		t.Fatalf("known key during an outage: %v", err)
	}
}
