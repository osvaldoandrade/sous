package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osvaldoandrade/sous/api"
	"github.com/osvaldoandrade/sous/internal/app/invocation"
	"github.com/osvaldoandrade/sous/internal/domain"
	cserrors "github.com/osvaldoandrade/sous/internal/errors"
	"github.com/osvaldoandrade/sous/internal/plugins/persistence"
	"github.com/osvaldoandrade/sous/internal/signing"
	"github.com/osvaldoandrade/sous/internal/testutil"
)

// publishSigned stores version 1 of the function signed, a key pair kid that
// is the active key of the tenant at the time, on the real storage.
func publishSigned(t *testing.T, store persistence.Provider, function, kid string) {
	t.Helper()
	ctx := context.Background()
	pair := signing.Generate()
	if err := store.PutSigningKey(ctx, "t_abc123", domain.SigningKey{KID: kid, Algorithm: signing.Algorithm, PublicKey: pair.Public, CreatedAtMS: 1}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateFunction(ctx, domain.Function{Tenant: "t_abc123", Namespace: "ns1", Name: function}); err != nil {
		t.Fatal(err)
	}
	bundle := []byte("export default () => 1")
	sum := sha256.Sum256(bundle)
	sha, cfg := hex.EncodeToString(sum[:]), domain.VersionConfig{TimeoutMS: 1000}
	sig := signing.Sign(signedPayload(t, kid, sha, "t_abc123", "ns1", function, cfg), pair.Private)
	if err := store.PublishVersion(ctx, persistence.Publication{
		Tenant: "t_abc123", Namespace: "ns1", Function: function, DraftID: "drf_1", Bundle: bundle,
		Version: domain.Version{Version: 1, SHA256: sha, Config: cfg, Signature: &domain.BundleSignature{KID: kid, Algorithm: signing.Algorithm, Sig: sig}},
	}); err != nil {
		t.Fatal(err)
	}
}

// verify checks the code of version 1 of the function as an invoker does
// before it runs it.
func verify(t *testing.T, store persistence.Provider, function string) error {
	t.Helper()
	resolver := invocation.NewResolver(store, nil)
	target, err := resolver.Version(context.Background(), "t_abc123", "ns1", domain.Ref{Function: function, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = resolver.Code(context.Background(), target)
	return err
}

// A rotation leaves the versions of the old key running; revoking the key
// stops them, with CS_SIGNATURE_INVALID, and leaves the other keys alone.
func TestARevokedKeyStopsTheVersionsItSigned(t *testing.T) {
	a := newAdminRouter(t)
	publishSigned(t, a.store, "signed", "kid_old")
	if err := a.store.PutSigningKey(context.Background(), "t_abc123", domain.SigningKey{KID: "kid_new", Algorithm: signing.Algorithm, PublicKey: []byte("x"), CreatedAtMS: 2}); err != nil {
		t.Fatal(err)
	}
	if err := verify(t, a.store, "signed"); err != nil {
		t.Fatalf("a version of a replaced key does not verify: %v", err)
	}

	rec := a.do(http.MethodPost, "/v1/tenants/t_abc123/signing-keys/kid_old:revoke", "")
	var revoked api.SigningKey
	if err := json.Unmarshal(rec.Body.Bytes(), &revoked); err != nil || rec.Code != http.StatusOK || revoked.KID != "kid_old" || revoked.RevokedAtMS == 0 {
		t.Fatalf("revoke: %d %s", rec.Code, rec.Body)
	}
	err := verify(t, a.store, "signed")
	var csErr *cserrors.CSError
	if !errors.As(err, &csErr) || csErr.Code != cserrors.CSSignatureInvalid || !strings.Contains(csErr.Message, "revoked") {
		t.Fatalf("a version of a revoked key: %v, want CS_SIGNATURE_INVALID", err)
	}
	if active := a.want(http.StatusOK, http.MethodGet, "/v1/tenants/t_abc123/signing-keys/active", ""); active["kid"] != "kid_new" || active["revoked_at_ms"] != nil {
		t.Fatalf("the active key = %v", active)
	}

	for _, c := range []struct {
		kid    string
		status int
		code   cserrors.Code
	}{
		{"kid_never", http.StatusNotFound, cserrors.CSNotFound},
		{"kid.dot", http.StatusBadRequest, cserrors.CSValidationFailed},
	} {
		if rec := a.do(http.MethodPost, "/v1/tenants/t_abc123/signing-keys/"+c.kid+":revoke", ""); rec.Code != c.status || parseErrorCode(t, rec.Body.Bytes()) != c.code {
			t.Errorf("revoke %s: %d %s, want %d %s", c.kid, rec.Code, rec.Body, c.status, c.code)
		}
	}
}

// Revoking the active key stops new publishes signed with it until the
// tenant rotates; the active key shows when it was revoked.
func TestARevokedActiveKeySignsNothing(t *testing.T) {
	tenant, namespace, function := "t_abc123", "ns1", "fn1"
	fx := newSignatureFixture(t, tenant, namespace, function)
	fx.keyRec.RevokedAtMS = 1_700_000_000_000
	s := newControlServer(fx.newStore(fx.draft), &testutil.FakeMessaging{})
	w := httptest.NewRecorder()
	req := controlRequest(http.MethodPost, "/publish", `{"draft_id":"drf_1"}`, map[string]string{
		"tenant": tenant, "namespace": namespace, "name": function,
	}, principalWith(tenant, "cs:function:publish"))
	req.Header.Set(SignatureHeader, fx.signatureB)
	s.publishVersion(w, req)
	if w.Code != http.StatusBadRequest || parseErrorCode(t, w.Body.Bytes()) != cserrors.CSSignatureInvalid || !strings.Contains(w.Body.String(), "revoked") {
		t.Fatalf("a publish signed with a revoked key: %d %s", w.Code, w.Body)
	}
}

// Revoking takes its own action.
func TestRevokeSigningKeyNeedsItsAction(t *testing.T) {
	s, _ := newSigningTestServer(t)
	w := httptest.NewRecorder()
	s.revokeSigningKey(w, controlRequest(http.MethodPost, "/v1/tenants/t_abc123/signing-keys/kid_1:revoke", "",
		map[string]string{"tenant": "t_abc123", "kid": "kid_1"}, principalWith("t_abc123", "cs:tenant:signing-key:rotate")))
	if w.Code != http.StatusForbidden || parseErrorCode(t, w.Body.Bytes()) != cserrors.CSAuthzDenied {
		t.Fatalf("revoke without its action: %d %s", w.Code, w.Body)
	}
}
