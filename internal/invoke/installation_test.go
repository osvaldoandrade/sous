package invoke

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osvaldoandrade/sous/internal/config"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	authntikti "github.com/osvaldoandrade/sous/internal/plugins/authn/tikti"
)

// fakeTikti issues and signs tokens for API keys, each key with its tenant
// and audience, as Tikti does.
type fakeTikti struct {
	*httptest.Server
	key  *rsa.PrivateKey
	keys map[string][2]string // credential -> tenant, audience
	down atomic.Bool
}

func newFakeTikti(t *testing.T) *fakeTikti {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeTikti{key: key, keys: map[string][2]string{
		"key-of-the-installation": {"sous-platform", "codeq-producer"},
		"another-key-of-it":       {"sous-platform", "codeq-producer"},
		"key-of-a-tenant":         {"acme-dev", "codeq-producer"},
		"key-for-the-database":    {"sous-platform", "cefasdb"},
	}}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f.down.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		switch r.URL.Path {
		case "/v1/.well-known/jwks.json":
			_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
				"kty": "RSA", "kid": "k1", "use": "sig",
				"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}}})
		case "/v1/oauth2/token":
			identity, ok := f.keys[r.PostFormValue("client_secret")]
			if !ok {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": f.token(identity[0], identity[1], time.Hour), "expires_in": 600})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeTikti) token(tenant, audience string, validFor time.Duration) string {
	segment := func(v any) string {
		raw, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	signed := segment(map[string]string{"alg": "RS256", "kid": "k1"}) + "." + segment(map[string]any{
		"iss": f.URL, "aud": audience, "tid": tenant, "sub": "apikey:ak_1", "exp": time.Now().Add(validFor).Unix(),
	})
	digest := sha256.Sum256([]byte(signed))
	signature, _ := rsa.SignPKCS1v15(rand.Reader, f.key, crypto.SHA256, digest[:])
	return signed + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func (f *fakeTikti) installation(t *testing.T, credential string) *Installation {
	t.Helper()
	cfg := config.Config{}
	cfg.Plugins.AuthN.Driver = "tikti"
	cfg.Plugins.AuthN.Tikti.IssuerURL = f.URL
	// What users log in for is another audience than the installation's own.
	cfg.Plugins.AuthN.Tikti.Audience = "sous"
	cfg.Plugins.Messaging.CodeQ.TokenURL = f.URL + "/v1/oauth2/token"
	cfg.Plugins.Messaging.CodeQ.Credential = credential
	installation, err := NewInstallation(cfg, authntikti.NewFromConfig)
	if err != nil {
		t.Fatal(err)
	}
	return installation
}

// A process is recognized by a token of the installation's own key: of the
// same Tikti, the same tenant and the same audience.
func TestProcessesOfOneInstallationRecognizeEachOther(t *testing.T) {
	tikti := newFakeTikti(t)
	invoker := tikti.installation(t, "key-of-the-installation")
	for name, credential := range map[string]string{"the same key": "key-of-the-installation", "another key of the installation": "another-key-of-it"} {
		token, err := tikti.installation(t, credential).Token(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := invoker.Verify(t.Context(), token); err != nil {
			t.Errorf("a process with %s was refused: %v", name, err)
		}
	}
}

func TestWhoIsNotOfTheInstallationIsRefused(t *testing.T) {
	tikti := newFakeTikti(t)
	invoker := tikti.installation(t, "key-of-the-installation")
	other := newFakeTikti(t)
	for name, tc := range map[string]struct {
		token string
		want  cserrors.Code
	}{
		// A tenant holds a key for the same queue service. Its token must
		// not let it run functions of other tenants here.
		"a tenant's key for codeQ":           {tikti.token("acme-dev", "codeq-producer", time.Hour), cserrors.CSAuthzDenied},
		"a user's token for Sous":            {tikti.token("sous-platform", "sous", time.Hour), cserrors.CSAuthnInvalidToken},
		"the installation's database key":    {tikti.token("sous-platform", "cefasdb", time.Hour), cserrors.CSAuthnInvalidToken},
		"an expired token":                   {tikti.token("sous-platform", "codeq-producer", -time.Hour), cserrors.CSAuthnExpiredToken},
		"a token of another Tikti":           {other.token("sous-platform", "codeq-producer", time.Hour), cserrors.CSAuthnInvalidToken},
		"a token with the signature removed": {withoutSignature(tikti.token("sous-platform", "codeq-producer", time.Hour)), cserrors.CSAuthnInvalidToken},
		"not a token":                        {"nonsense", cserrors.CSAuthnInvalidToken},
	} {
		if err := invoker.Verify(t.Context(), tc.token); code(err) != tc.want {
			t.Errorf("%s: %v, want %s", name, err, tc.want)
		}
	}
}

func withoutSignature(token string) string {
	for i := len(token) - 1; i >= 0; i-- {
		if token[i] == '.' {
			return token[:i+1] + base64.RawURLEncoding.EncodeToString([]byte("forged"))
		}
	}
	return token
}

// While Tikti is down, a process that never learned who it is cannot tell
// who the others are. That is an outage, not a refusal, and it ends when
// Tikti is back.
func TestWithoutTiktiNobodyIsRecognizedYet(t *testing.T) {
	tikti := newFakeTikti(t)
	token := tikti.token("sous-platform", "codeq-producer", time.Hour)
	invoker := tikti.installation(t, "key-of-the-installation")
	tikti.down.Store(true)
	if err := invoker.Verify(t.Context(), token); code(err) != cserrors.CSIdentityUnavailable {
		t.Fatalf("Verify without Tikti = %v", err)
	}
	tikti.down.Store(false)
	if err := invoker.Verify(t.Context(), token); err != nil {
		t.Fatalf("Verify once Tikti is back = %v", err)
	}
}

func TestAnInstallationNeedsItsCredential(t *testing.T) {
	cfg := config.Config{}
	cfg.Plugins.Messaging.CodeQ.TokenURL = "http://127.0.0.1:1/v1/oauth2/token"
	if _, err := NewInstallation(cfg, authntikti.NewFromConfig); err == nil {
		t.Fatal("an installation without a credential was accepted")
	}
}
